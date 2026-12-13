const std = @import("std");
const Compression = @import("compression.zig").Compression;

pub const header_size = 5;

/// Borrows one complete, bounded identity payload. The caller must keep bytes
/// alive and unchanged until the payload is no longer used. Null requires decoding.
pub fn borrowIdentityUnary(bytes: []u8, max_message_size: usize) ?[]u8 {
    if (bytes.len < header_size or bytes[0] != 0) return null;
    const length = std.mem.readInt(u32, bytes[1..5], .big);
    if (length != bytes.len - header_size or length > max_message_size) return null;
    return bytes[header_size..];
}

/// Appends unary wire bytes, reserving a valid identity message's declared size
/// once its header is complete. The caller must enforce its total wire-byte limit.
pub fn appendUnaryData(
    allocator: std.mem.Allocator,
    buffer: *std.ArrayList(u8),
    bytes: []const u8,
    max_message_size: usize,
) !void {
    if (buffer.items.len < header_size and bytes.len >= header_size - buffer.items.len) {
        var header: [header_size]u8 = undefined;
        @memcpy(header[0..buffer.items.len], buffer.items);
        @memcpy(header[buffer.items.len..], bytes[0 .. header_size - buffer.items.len]);
        const length = std.mem.readInt(u32, header[1..5], .big);
        if (header[0] == 0 and length <= max_message_size) {
            const capacity = std.math.add(usize, length, header_size) catch 0;
            try buffer.ensureTotalCapacityPrecise(allocator, capacity);
        }
    }
    try buffer.appendSlice(allocator, bytes);
}

pub fn encode(allocator: std.mem.Allocator, payload: []const u8) ![]u8 {
    return encodeWithCompression(allocator, payload, .identity);
}

pub fn encodeWithCompression(
    allocator: std.mem.Allocator,
    payload: []const u8,
    compression: Compression,
) ![]u8 {
    return switch (compression) {
        .identity => encodePayload(allocator, payload, false),
        .gzip => encodeGzip(allocator, payload),
    };
}

/// State of a new gzip compressor without its buffers. Compress.init returns 230 kB
/// by value and the copies do not fit on the stack of the caller's thread, which has
/// only 512 kB by default on macOS.
const initial_compressor: std.compress.flate.Compress = blk: {
    var output_buffer: [64]u8 = undefined;
    var output: std.Io.Writer = .fixed(&output_buffer);
    var history: [std.compress.flate.max_window_len]u8 = undefined;
    var compressor = std.compress.flate.Compress.init(&output, &history, .gzip, .default) catch unreachable;
    compressor.writer.buffer = &.{};
    compressor.bit_writer.output = undefined;
    break :blk compressor;
};

fn encodeGzip(allocator: std.mem.Allocator, payload: []const u8) ![]u8 {
    var output = try std.Io.Writer.Allocating.initCapacity(allocator, 64);
    defer output.deinit();
    const history = try allocator.alloc(u8, std.compress.flate.max_window_len);
    defer allocator.free(history);
    const compressor = try allocator.create(std.compress.flate.Compress);
    defer allocator.destroy(compressor);
    compressor.* = initial_compressor;
    compressor.writer.buffer = history;
    compressor.bit_writer.output = &output.writer;
    output.writer.writeAll(std.compress.flate.Container.gzip.header()) catch return error.OutOfMemory;
    compressor.writer.writeAll(payload) catch return error.OutOfMemory;
    compressor.finish() catch return error.OutOfMemory;
    return encodePayload(allocator, output.written(), true);
}

pub fn encodeHeader(payload_length: usize, compressed: bool) ![header_size]u8 {
    if (payload_length > std.math.maxInt(u32)) return error.MessageTooLarge;
    var header: [header_size]u8 = undefined;
    header[0] = @intFromBool(compressed);
    std.mem.writeInt(u32, header[1..5], @intCast(payload_length), .big);
    return header;
}

fn encodePayload(allocator: std.mem.Allocator, payload: []const u8, compressed: bool) ![]u8 {
    const header = try encodeHeader(payload.len, compressed);
    const frame = try allocator.alloc(u8, header_size + payload.len);
    @memcpy(frame[0..header_size], &header);
    @memcpy(frame[header_size..], payload);
    return frame;
}

pub const Decoder = struct {
    pub const DecodedMessage = struct {
        /// Allocated by the decoder allocator and owned by the caller.
        payload: []u8,
        /// Complete wire size, including the five-byte message header.
        consumed_bytes: usize,
        compressed: bool,
    };

    allocator: std.mem.Allocator,
    max_message_size: usize,
    compression: Compression,
    buffer: std.ArrayList(u8) = .empty,
    offset: usize = 0,

    pub fn init(allocator: std.mem.Allocator, max_message_size: usize) Decoder {
        return initWithCompression(allocator, max_message_size, .identity);
    }

    pub fn initWithCompression(
        allocator: std.mem.Allocator,
        max_message_size: usize,
        compression: Compression,
    ) Decoder {
        return .{
            .allocator = allocator,
            .max_message_size = max_message_size,
            .compression = compression,
        };
    }

    pub fn deinit(self: *Decoder) void {
        self.buffer.deinit(self.allocator);
        self.* = undefined;
    }

    pub fn feed(self: *Decoder, bytes: []const u8) !void {
        return self.feedBounded(bytes, std.math.maxInt(usize));
    }

    /// Appends bytes only when the total unconsumed wire data remains within limit.
    pub fn feedBounded(self: *Decoder, bytes: []const u8, max_buffered_bytes: usize) !void {
        const buffered = self.bufferedBytes();
        if (buffered > max_buffered_bytes or bytes.len > max_buffered_bytes - buffered) {
            return error.BufferLimitExceeded;
        }

        if (self.offset == self.buffer.items.len) {
            self.buffer.clearRetainingCapacity();
            self.offset = 0;
        } else if (self.offset > 0 and self.offset >= self.buffer.items.len / 2) {
            const remaining = self.buffer.items[self.offset..];
            std.mem.copyForwards(u8, self.buffer.items[0..remaining.len], remaining);
            self.buffer.shrinkRetainingCapacity(remaining.len);
            self.offset = 0;
        }
        try self.buffer.appendSlice(self.allocator, bytes);
    }

    /// Returns the exact number of unconsumed wire bytes held by the decoder.
    pub fn bufferedBytes(self: *const Decoder) usize {
        return self.buffer.items.len - self.offset;
    }

    pub fn nextMessage(self: *Decoder) !?DecodedMessage {
        const available = self.buffer.items[self.offset..];
        if (available.len < header_size) return null;
        if (available[0] > 1) return error.InvalidCompressedFlag;
        const compressed = available[0] == 1;
        if (compressed and self.compression != .gzip) return error.CompressionMismatch;

        const length = (@as(u32, available[1]) << 24) |
            (@as(u32, available[2]) << 16) |
            (@as(u32, available[3]) << 8) |
            @as(u32, available[4]);
        if (!compressed and length > self.max_message_size) return error.MessageTooLarge;

        const end = header_size + @as(usize, length);
        if (available.len < end) return null;

        const payload = if (compressed)
            try decompressGzip(
                self.allocator,
                available[header_size..end],
                self.max_message_size,
            )
        else
            try self.allocator.dupe(u8, available[header_size..end]);
        self.offset += end;
        return .{
            .payload = payload,
            .consumed_bytes = end,
            .compressed = compressed,
        };
    }

    pub fn next(self: *Decoder) !?[]u8 {
        const message = try self.nextMessage() orelse return null;
        return message.payload;
    }

    pub fn finish(self: *const Decoder) !void {
        if (self.bufferedBytes() != 0) return error.TruncatedFrame;
    }
};

pub fn decodeUnary(
    allocator: std.mem.Allocator,
    bytes: []const u8,
    max_message_size: usize,
) ![]u8 {
    return decodeUnaryWithCompression(allocator, bytes, max_message_size, .identity);
}

pub fn decodeUnaryWithCompression(
    allocator: std.mem.Allocator,
    bytes: []const u8,
    max_message_size: usize,
    compression: Compression,
) ![]u8 {
    // Complete identity messages need only the caller-owned payload allocation.
    if (bytes.len >= header_size and bytes[0] == 0) {
        const length = std.mem.readInt(u32, bytes[1..5], .big);
        if (length == bytes.len - header_size) {
            if (length > max_message_size) return error.MessageTooLarge;
            return allocator.dupe(u8, bytes[header_size..]);
        }
    }
    var decoder = Decoder.initWithCompression(allocator, max_message_size, compression);
    defer decoder.deinit();

    try decoder.feed(bytes);
    const payload = try decoder.next() orelse return error.TruncatedFrame;
    errdefer allocator.free(payload);
    if (try decoder.next()) |extra| {
        allocator.free(extra);
        return error.ExpectedUnaryMessage;
    }
    try decoder.finish();
    return payload;
}

fn decompressGzip(
    allocator: std.mem.Allocator,
    payload: []const u8,
    max_message_size: usize,
) ![]u8 {
    // RFC 1952 requires rejecting nonzero reserved FLG bits. Zig's inflater
    // parses the flags but does not enforce this constraint.
    if (payload.len < 10 or payload[3] & 0xe0 != 0) return error.MalformedCompressedMessage;
    var input: std.Io.Reader = .fixed(payload);
    const history = try allocator.alloc(u8, std.compress.flate.max_window_len);
    defer allocator.free(history);
    var decompressor: std.compress.flate.Decompress = .init(&input, .gzip, history);
    const limit: std.Io.Limit = if (max_message_size == std.math.maxInt(usize))
        .unlimited
    else
        .limited(max_message_size + 1);
    const decompressed = decompressor.reader.allocRemaining(allocator, limit) catch |err| switch (err) {
        error.OutOfMemory => return error.OutOfMemory,
        error.StreamTooLong => return error.MessageTooLarge,
        else => return error.MalformedCompressedMessage,
    };
    errdefer allocator.free(decompressed);
    if (decompressed.len > max_message_size) return error.MessageTooLarge;
    if (input.seek != input.end) return error.MalformedCompressedMessage;
    // Zig's decompressor reads the gzip footer but leaves validation to callers.
    const footer = decompressor.container_metadata.gzip;
    if (footer.count != @as(u32, @truncate(decompressed.len)) or
        footer.crc != std.hash.Crc32.hash(decompressed))
    {
        return error.MalformedCompressedMessage;
    }
    return decompressed;
}

test "identity unary borrowing aliases only complete bounded identity frames" {
    var bytes = [_]u8{ 0, 0, 0, 0, 3, 'a', 0, 'b' };
    const payload = borrowIdentityUnary(&bytes, 3).?;
    try std.testing.expectEqual(bytes[header_size..].ptr, payload.ptr);
    try std.testing.expectEqualSlices(u8, "a\x00b", payload);
    try std.testing.expect(borrowIdentityUnary(&bytes, 2) == null);
    for (0..bytes.len) |length| {
        try std.testing.expect(borrowIdentityUnary(bytes[0..length], 3) == null);
    }
    for ([_]u8{ 1, 2, 255 }) |flag| {
        bytes[0] = flag;
        try std.testing.expect(borrowIdentityUnary(&bytes, 3) == null);
    }
    var empty = [_]u8{ 0, 0, 0, 0, 0 };
    try std.testing.expectEqual(@as(usize, 0), borrowIdentityUnary(&empty, 0).?.len);
    var repeated = [_]u8{ 0, 0, 0, 0, 0, 0, 0, 0, 0, 0 };
    try std.testing.expect(borrowIdentityUnary(&repeated, 3) == null);
    try std.testing.expect(borrowIdentityUnary(repeated[0..6], 3) == null);
}

test "frame round trips empty and binary payloads" {
    for ([_][]const u8{ "", "abc\x00xyz" }) |payload| {
        const encoded = try encode(std.testing.allocator, payload);
        defer std.testing.allocator.free(encoded);
        const decoded = try decodeUnary(std.testing.allocator, encoded, 1024);
        defer std.testing.allocator.free(decoded);
        try std.testing.expectEqualSlices(u8, payload, decoded);
    }
}

test "unary receive reservation handles every header split without payload growth" {
    const header = [_]u8{ 0, 0, 0, 16, 0 };
    const payload: [4096]u8 = @splat(0x5a);
    for (0..header_size + 1) |split| {
        var buffer: std.ArrayList(u8) = .empty;
        defer buffer.deinit(std.testing.allocator);
        try appendUnaryData(std.testing.allocator, &buffer, header[0..split], payload.len);
        try appendUnaryData(std.testing.allocator, &buffer, header[split..], payload.len);
        const capacity = buffer.capacity;
        try std.testing.expect(capacity >= header_size + payload.len);
        const pointer = buffer.items.ptr;
        var offset: usize = 0;
        while (offset < payload.len) : (offset += 128) {
            try appendUnaryData(std.testing.allocator, &buffer, payload[offset..][0..128], payload.len);
            try std.testing.expectEqual(capacity, buffer.capacity);
            try std.testing.expectEqual(pointer, buffer.items.ptr);
        }
        try std.testing.expectEqualSlices(u8, &header, buffer.items[0..header_size]);
        try std.testing.expectEqualSlices(u8, &payload, buffer.items[header_size..]);
    }
}

test "unary receive reservation ignores compressed invalid and oversized headers" {
    for ([_]u8{ 0, 1, 2 }) |flag| {
        var storage: [1024]u8 = undefined;
        var fixed = std.heap.FixedBufferAllocator.init(&storage);
        var buffer: std.ArrayList(u8) = .empty;
        defer buffer.deinit(fixed.allocator());
        // An oversized declaration must not reserve space even if it fits the wire limit.
        try appendUnaryData(fixed.allocator(), &buffer, &.{ flag, 0, 0, 16, 0 }, 4095);
        try std.testing.expectEqual(@as(usize, header_size), buffer.items.len);
        try std.testing.expect(buffer.capacity <= storage.len);
    }
    for ([_]u8{ 1, 2 }) |flag| {
        var storage: [1024]u8 = undefined;
        var fixed = std.heap.FixedBufferAllocator.init(&storage);
        var buffer: std.ArrayList(u8) = .empty;
        defer buffer.deinit(fixed.allocator());
        try appendUnaryData(fixed.allocator(), &buffer, &.{ flag, 0, 0, 16, 0 }, 4096);
        try std.testing.expect(buffer.capacity <= storage.len);
    }
}

test "unary receive reservation propagates allocation failure without consuming input" {
    var storage: [1024]u8 = undefined;
    var fixed = std.heap.FixedBufferAllocator.init(&storage);
    var buffer: std.ArrayList(u8) = .empty;
    defer buffer.deinit(fixed.allocator());
    try appendUnaryData(fixed.allocator(), &buffer, &.{ 0, 0 }, 4096);
    try std.testing.expectError(error.OutOfMemory, appendUnaryData(fixed.allocator(), &buffer, &.{ 0, 16, 0 }, 4096));
    try std.testing.expectEqualSlices(u8, &.{ 0, 0 }, buffer.items);
}

test "frame round trips a multi-byte payload length" {
    const payload = try std.testing.allocator.alloc(u8, 70_000);
    defer std.testing.allocator.free(payload);
    @memset(payload, 0x5a);

    const encoded = try encode(std.testing.allocator, payload);
    defer std.testing.allocator.free(encoded);
    const decoded = try decodeUnary(std.testing.allocator, encoded, payload.len);
    defer std.testing.allocator.free(decoded);
    try std.testing.expectEqualSlices(u8, payload, decoded);
}

test "gzip frame round trips and marks compressed payload" {
    const encoded = try encodeWithCompression(std.testing.allocator, "compress me compress me", .gzip);
    defer std.testing.allocator.free(encoded);
    try std.testing.expectEqual(@as(u8, 1), encoded[0]);

    const decoded = try decodeUnaryWithCompression(std.testing.allocator, encoded, 1024, .gzip);
    defer std.testing.allocator.free(decoded);
    try std.testing.expectEqualStrings("compress me compress me", decoded);
}

test "gzip decoding rejects malformed data and compression mismatches" {
    try std.testing.expectError(
        error.MalformedCompressedMessage,
        decodeUnaryWithCompression(
            std.testing.allocator,
            &.{ 1, 0, 0, 0, 3, 1, 2, 3 },
            1024,
            .gzip,
        ),
    );
    try std.testing.expectError(
        error.CompressionMismatch,
        decodeUnaryWithCompression(std.testing.allocator, &.{ 1, 0, 0, 0, 0 }, 1024, .identity),
    );
    const uncompressed = try decodeUnaryWithCompression(
        std.testing.allocator,
        &.{ 0, 0, 0, 0, 0 },
        1024,
        .gzip,
    );
    defer std.testing.allocator.free(uncompressed);
    try std.testing.expectEqual(@as(usize, 0), uncompressed.len);
}

test "gzip decoding enforces decompressed message size" {
    const encoded = try encodeWithCompression(std.testing.allocator, "123456789", .gzip);
    defer std.testing.allocator.free(encoded);
    try std.testing.expectError(
        error.MessageTooLarge,
        decodeUnaryWithCompression(std.testing.allocator, encoded, 8, .gzip),
    );
}

test "decoder accepts fragmented input and multiple messages" {
    const first = try encode(std.testing.allocator, "first");
    defer std.testing.allocator.free(first);
    const second = try encode(std.testing.allocator, "second");
    defer std.testing.allocator.free(second);

    var decoder = Decoder.init(std.testing.allocator, 1024);
    defer decoder.deinit();
    try decoder.feed(first[0..2]);
    try std.testing.expectEqual(@as(?[]u8, null), try decoder.next());
    try decoder.feed(first[2..]);
    try decoder.feed(second);

    const first_payload = (try decoder.next()).?;
    defer std.testing.allocator.free(first_payload);
    const second_payload = (try decoder.next()).?;
    defer std.testing.allocator.free(second_payload);
    try std.testing.expectEqualStrings("first", first_payload);
    try std.testing.expectEqualStrings("second", second_payload);
    try decoder.finish();
}

test "streaming decoder reports wire consumption and compression" {
    const identity = try encode(std.testing.allocator, "first");
    defer std.testing.allocator.free(identity);
    const gzip = try encodeWithCompression(std.testing.allocator, "second second second", .gzip);
    defer std.testing.allocator.free(gzip);
    const empty = try encode(std.testing.allocator, "");
    defer std.testing.allocator.free(empty);

    var decoder = Decoder.initWithCompression(std.testing.allocator, 1024, .gzip);
    defer decoder.deinit();

    try decoder.feed(identity[0..2]);
    try std.testing.expectEqual(@as(usize, 2), decoder.bufferedBytes());
    try std.testing.expectEqual(@as(?Decoder.DecodedMessage, null), try decoder.nextMessage());
    try decoder.feed(identity[2..6]);
    try std.testing.expectEqual(@as(?Decoder.DecodedMessage, null), try decoder.nextMessage());
    try decoder.feed(identity[6..]);
    try decoder.feed(gzip[0..header_size]);
    try decoder.feed(gzip[header_size .. gzip.len - 1]);

    const first = (try decoder.nextMessage()).?;
    defer std.testing.allocator.free(first.payload);
    try std.testing.expectEqualStrings("first", first.payload);
    try std.testing.expectEqual(identity.len, first.consumed_bytes);
    try std.testing.expect(!first.compressed);
    try std.testing.expectEqual(gzip.len - 1, decoder.bufferedBytes());
    try std.testing.expectEqual(@as(?Decoder.DecodedMessage, null), try decoder.nextMessage());

    try decoder.feed(gzip[gzip.len - 1 ..]);
    try decoder.feed(empty);
    const second = (try decoder.nextMessage()).?;
    defer std.testing.allocator.free(second.payload);
    try std.testing.expectEqualStrings("second second second", second.payload);
    try std.testing.expectEqual(gzip.len, second.consumed_bytes);
    try std.testing.expect(second.compressed);

    const third = (try decoder.nextMessage()).?;
    defer std.testing.allocator.free(third.payload);
    try std.testing.expectEqual(@as(usize, 0), third.payload.len);
    try std.testing.expectEqual(header_size, third.consumed_bytes);
    try std.testing.expect(!third.compressed);
    try std.testing.expectEqual(@as(usize, 0), decoder.bufferedBytes());
    try decoder.finish();
}

test "decoder enforces buffered byte admission atomically" {
    var decoder = Decoder.init(std.testing.allocator, 1024);
    defer decoder.deinit();

    try decoder.feedBounded(&.{ 0, 0, 0 }, header_size);
    try std.testing.expectEqual(@as(usize, 3), decoder.bufferedBytes());
    try std.testing.expectError(error.BufferLimitExceeded, decoder.feedBounded(&.{ 0, 0, 0 }, header_size));
    try std.testing.expectEqual(@as(usize, 3), decoder.bufferedBytes());
    try decoder.feedBounded(&.{ 0, 0 }, header_size);

    const first = (try decoder.nextMessage()).?;
    defer std.testing.allocator.free(first.payload);
    try std.testing.expectEqual(@as(usize, 0), decoder.bufferedBytes());

    try decoder.feedBounded(&.{ 0, 0, 0, 0, 0 }, header_size);
    const second = (try decoder.nextMessage()).?;
    defer std.testing.allocator.free(second.payload);
    try std.testing.expectEqual(@as(usize, 0), decoder.bufferedBytes());
    try decoder.finish();
}

test "decoder reports malformed frames" {
    var decoder = Decoder.init(std.testing.allocator, 3);
    defer decoder.deinit();

    try decoder.feed(&.{ 1, 0, 0, 0, 0 });
    try std.testing.expectError(error.CompressionMismatch, decoder.next());

    decoder.buffer.clearRetainingCapacity();
    decoder.offset = 0;
    try decoder.feed(&.{ 0, 0, 0, 0, 4 });
    try std.testing.expectError(error.MessageTooLarge, decoder.next());

    decoder.buffer.clearRetainingCapacity();
    decoder.offset = 0;
    try decoder.feed(&.{ 2, 0, 0, 0, 0 });
    try std.testing.expectError(error.InvalidCompressedFlag, decoder.next());
}

test "decoder enforces decompressed size limits" {
    const payload = try std.testing.allocator.alloc(u8, 4096);
    defer std.testing.allocator.free(payload);
    @memset(payload, 'a');
    const encoded = try encodeWithCompression(std.testing.allocator, payload, .gzip);
    defer std.testing.allocator.free(encoded);
    const compressed_length = encoded.len - header_size;
    try std.testing.expect(compressed_length < payload.len);

    var decompressed_decoder = Decoder.initWithCompression(std.testing.allocator, compressed_length, .gzip);
    defer decompressed_decoder.deinit();
    try decompressed_decoder.feed(encoded);
    try std.testing.expectError(error.MessageTooLarge, decompressed_decoder.nextMessage());
}

test "decoder finish rejects fragmented header and payload" {
    var header_decoder = Decoder.init(std.testing.allocator, 1024);
    defer header_decoder.deinit();
    try header_decoder.feed(&.{ 0, 0, 0, 0 });
    try std.testing.expectError(error.TruncatedFrame, header_decoder.finish());

    var payload_decoder = Decoder.init(std.testing.allocator, 1024);
    defer payload_decoder.deinit();
    try payload_decoder.feed(&.{ 0, 0, 0, 0, 2, 'a' });
    try std.testing.expectEqual(@as(?Decoder.DecodedMessage, null), try payload_decoder.nextMessage());
    try std.testing.expectError(error.TruncatedFrame, payload_decoder.finish());
}

test "unary decoding rejects truncated and repeated messages" {
    try std.testing.expectError(
        error.TruncatedFrame,
        decodeUnary(std.testing.allocator, &.{ 0, 0, 0, 0, 1 }, 1024),
    );

    const first = try encode(std.testing.allocator, "one");
    defer std.testing.allocator.free(first);
    const second = try encode(std.testing.allocator, "two");
    defer std.testing.allocator.free(second);
    const combined = try std.mem.concat(std.testing.allocator, u8, &.{ first, second });
    defer std.testing.allocator.free(combined);
    try std.testing.expectError(
        error.ExpectedUnaryMessage,
        decodeUnary(std.testing.allocator, combined, 1024),
    );
}

test "complete identity unary decoding allocates only its owned payload" {
    var encoded = [_]u8{ 0, 0, 0, 0, 3, 'a', 0, 'b' };
    var storage: [3]u8 = undefined;
    var fixed = std.heap.FixedBufferAllocator.init(&storage);
    const decoded = try decodeUnaryWithCompression(fixed.allocator(), &encoded, 3, .gzip);
    defer fixed.allocator().free(decoded);
    encoded[5] = 'z';
    try std.testing.expectEqualSlices(u8, "a\x00b", decoded);
    try std.testing.expectError(error.MessageTooLarge, decodeUnary(std.testing.allocator, &encoded, 2));

    var empty_storage: [0]u8 = .{};
    var empty_fixed = std.heap.FixedBufferAllocator.init(&empty_storage);
    const empty = try decodeUnary(empty_fixed.allocator(), &.{ 0, 0, 0, 0, 0 }, 0);
    defer empty_fixed.allocator().free(empty);
    try std.testing.expectEqual(@as(usize, 0), empty.len);
}

test "unary fast path preserves malformed and trailing frame errors" {
    const Case = struct { bytes: []const u8, expected: anyerror };
    for ([_]Case{
        .{ .bytes = &.{}, .expected = error.TruncatedFrame },
        .{ .bytes = &.{ 0, 0, 0, 0 }, .expected = error.TruncatedFrame },
        .{ .bytes = &.{ 0, 0, 0, 0, 2, 'a' }, .expected = error.TruncatedFrame },
        .{ .bytes = &.{ 2, 0, 0, 0, 0 }, .expected = error.InvalidCompressedFlag },
        .{ .bytes = &.{ 1, 0, 0, 0, 0 }, .expected = error.CompressionMismatch },
        .{ .bytes = &.{ 0, 0, 0, 0, 1, 'a', 0 }, .expected = error.TruncatedFrame },
        .{ .bytes = &.{ 0, 0, 0, 0, 0, 0, 0, 0, 0, 0 }, .expected = error.ExpectedUnaryMessage },
    }) |case| {
        try std.testing.expectError(case.expected, decodeUnary(std.testing.allocator, case.bytes, 1024));
    }
}

test "gzip decoding rejects corrupted checksum and uncompressed size" {
    for ([_][]const u8{ "", "payload with integrity" }) |payload| {
        const encoded = try encodeWithCompression(std.testing.allocator, payload, .gzip);
        defer std.testing.allocator.free(encoded);
        for (encoded.len - 8..encoded.len) |index| {
            encoded[index] ^= 1;
            if (decodeUnaryWithCompression(std.testing.allocator, encoded, 1024, .gzip)) |decoded| {
                std.testing.allocator.free(decoded);
                return error.TestUnexpectedResult;
            } else |err| {
                try std.testing.expectEqual(error.MalformedCompressedMessage, err);
            }
            encoded[index] ^= 1;
        }
    }
}

test "gzip decoding accepts exact decompressed size limits including empty messages" {
    for ([_][]const u8{ "", "123456789" }) |payload| {
        const encoded = try encodeWithCompression(std.testing.allocator, payload, .gzip);
        defer std.testing.allocator.free(encoded);
        const decoded = try decodeUnaryWithCompression(std.testing.allocator, encoded, payload.len, .gzip);
        defer std.testing.allocator.free(decoded);
        try std.testing.expectEqualSlices(u8, payload, decoded);
    }
}

test "gzip decoding rejects truncated footers even with a complete gRPC frame" {
    const encoded = try encodeWithCompression(std.testing.allocator, "payload", .gzip);
    defer std.testing.allocator.free(encoded);
    for (1..9) |missing| {
        const truncated = try encodePayload(std.testing.allocator, encoded[header_size .. encoded.len - missing], true);
        defer std.testing.allocator.free(truncated);
        try std.testing.expectError(
            error.MalformedCompressedMessage,
            decodeUnaryWithCompression(std.testing.allocator, truncated, 1024, .gzip),
        );
    }
}

test "gzip decoding rejects reserved header flags" {
    const encoded = try encodeWithCompression(std.testing.allocator, "payload", .gzip);
    defer std.testing.allocator.free(encoded);
    const flags_index = header_size + 3;
    const original_flags = encoded[flags_index];
    for ([_]u8{ 0x20, 0x40, 0x80, 0xe0 }) |reserved| {
        encoded[flags_index] = original_flags | reserved;
        if (decodeUnaryWithCompression(std.testing.allocator, encoded, 1024, .gzip)) |decoded| {
            std.testing.allocator.free(decoded);
            return error.TestUnexpectedResult;
        } else |err| {
            try std.testing.expectEqual(error.MalformedCompressedMessage, err);
        }
    }
    // FTEXT is advisory, not a reserved bit.
    encoded[flags_index] = original_flags | 0x01;
    const decoded = try decodeUnaryWithCompression(std.testing.allocator, encoded, 1024, .gzip);
    defer std.testing.allocator.free(decoded);
    try std.testing.expectEqualStrings("payload", decoded);
}

test "decoder compacts buffer when half consumed with remaining bytes" {
    const first = try encode(std.testing.allocator, "first-frame");
    defer std.testing.allocator.free(first);
    const second = try encode(std.testing.allocator, "second");
    defer std.testing.allocator.free(second);

    var decoder = Decoder.init(std.testing.allocator, 1024);
    defer decoder.deinit();

    // Feed the full first frame and a partial second frame so offset >= len / 2 after take().
    try decoder.feedBounded(first, 1024);
    try decoder.feedBounded(second[0..4], 1024);

    const taken_first = (try decoder.nextMessage()).?;
    defer std.testing.allocator.free(taken_first.payload);
    try std.testing.expectEqualStrings("first-frame", taken_first.payload);
    try std.testing.expect(decoder.offset >= decoder.buffer.items.len / 2);

    try decoder.feedBounded(second[4..], 1024);
    try std.testing.expectEqual(@as(usize, 0), decoder.offset);
    try std.testing.expectEqual(second.len, decoder.buffer.items.len);
    const taken_second = (try decoder.nextMessage()).?;
    defer std.testing.allocator.free(taken_second.payload);
    try std.testing.expectEqualStrings("second", taken_second.payload);
}

test "gzip decoding propagates allocation failure" {
    const encoded = try encodeWithCompression(std.testing.allocator, "payload for oom check", .gzip);
    defer std.testing.allocator.free(encoded);

    const Checks = struct {
        fn run(allocator: std.mem.Allocator, wire: []const u8) !void {
            const decoded = try decodeUnaryWithCompression(allocator, wire, 1024, .gzip);
            defer allocator.free(decoded);
            try std.testing.expectEqualStrings("payload for oom check", decoded);
        }
    };
    try std.testing.checkAllAllocationFailures(std.testing.allocator, Checks.run, .{encoded});
}
