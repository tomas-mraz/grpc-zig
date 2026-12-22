const std = @import("std");
const builtin = @import("builtin");
const build_options = @import("grpc_lite_options");
const c = @import("c.zig").api;
const connect_race = @import("connect_race.zig");
const resolver = @import("resolver.zig");
const transport = @import("transport_loop.zig");
const xev = transport.api;
const call = @import("call.zig");
const Compression = @import("compression.zig").Compression;
const deadline_wire = @import("deadline.zig");
const fast_clock = @import("fast_clock.zig");
const frame = @import("frame.zig");
const message = @import("message.zig");
const metadata = @import("metadata.zig");
const event_logger = @import("logger.zig");
const socket_options = @import("socket_options.zig");
const status = @import("status.zig");
const stream = @import("stream.zig");
const version = @import("version.zig");
const Runtime = @import("runtime.zig").Runtime;
const tls_record = if (build_options.tls) @import("tls_record.zig") else @import("tls_disabled.zig");

// Bounds socket-write aggregation only; HTTP/2 frame boundaries remain unchanged.
const socket_write_batch_target = 64 * 1024;
const request_header_stack_capacity = 10;
const encoded_value_stack_capacity = 4;

fn StackFirstBuilder(comptime T: type, comptime stack_capacity: usize) type {
    return struct {
        stack: [stack_capacity]T = undefined,
        stack_len: usize = 0,
        overflow: std.ArrayList(T) = .empty,
        overflowed: bool = false,

        fn append(self: *@This(), allocator: std.mem.Allocator, value: T) !void {
            if (self.overflowed) return self.overflow.append(allocator, value);
            if (self.stack_len < stack_capacity) {
                self.stack[self.stack_len] = value;
                self.stack_len += 1;
                return;
            }

            var overflow: std.ArrayList(T) = .empty;
            errdefer overflow.deinit(allocator);
            try overflow.ensureTotalCapacity(allocator, stack_capacity * 2);
            overflow.appendSliceAssumeCapacity(self.stack[0..self.stack_len]);
            overflow.appendAssumeCapacity(value);
            self.overflow = overflow;
            self.overflowed = true;
        }

        fn items(self: *@This()) []T {
            return if (self.overflowed) self.overflow.items else self.stack[0..self.stack_len];
        }

        fn deinit(self: *@This(), allocator: std.mem.Allocator) void {
            self.overflow.deinit(allocator);
            self.* = undefined;
        }
    };
}

const HeaderBuilder = StackFirstBuilder(c.nghttp2_nv, request_header_stack_capacity);
const EncodedValueBuilder = StackFirstBuilder(metadata.OutboundValue, encoded_value_stack_capacity);

threadlocal var receiving_http2_impl: ?*Impl = null;

pub const TlsOptions = struct {
    ca_certificates_pem: []const u8,
    /// Client certificate for mutual TLS, presented when the server requests one.
    identity: ?TlsIdentity = null,
    /// Host name sent as SNI and verified against the server certificate instead of the
    /// target host. Needed for IP literal targets whose certificate names a host.
    server_name: ?[]const u8 = null,
    handshake_timeout_ns: u64 = 10 * std.time.ns_per_s,
};

/// PEM certificate chain and unencrypted PEM private key; parsed during `Channel.init`.
pub const TlsIdentity = struct {
    certificate_chain_pem: []const u8,
    private_key_pem: []const u8,
};

pub const ReconnectOptions = struct {
    allow_initial_offline: bool = false,
    initial_backoff_ns: u64 = std.time.ns_per_s,
    max_backoff_ns: u64 = 120 * std.time.ns_per_s,
    multiplier_millis: u32 = 1600,
    jitter_percent: u8 = 20,
};

pub const UnaryAdmissionOptions = struct {
    max_calls: usize = 4096,
    max_request_bytes: usize = 64 * 1024 * 1024,
};

pub const UnaryAdmissionStats = struct {
    retained_calls: usize = 0,
    retained_request_bytes: usize = 0,
    rejected_calls: u64 = 0,
};

const UnaryAdmission = struct {
    limits: UnaryAdmissionOptions = .{},
    mutex: std.Io.Mutex = .init,
    stats: UnaryAdmissionStats = .{},

    fn reserve(self: *UnaryAdmission, bytes: usize) !void {
        self.mutex.lockUncancelable(syncIo());
        defer self.mutex.unlock(syncIo());
        if (self.stats.retained_calls >= self.limits.max_calls or
            bytes > self.limits.max_request_bytes - self.stats.retained_request_bytes)
        {
            self.stats.rejected_calls +|= 1;
            return error.UnaryAdmissionRejected;
        }
        self.stats.retained_calls += 1;
        self.stats.retained_request_bytes += bytes;
    }

    fn release(self: *UnaryAdmission, bytes: usize) void {
        self.mutex.lockUncancelable(syncIo());
        defer self.mutex.unlock(syncIo());
        std.debug.assert(self.stats.retained_calls > 0);
        std.debug.assert(self.stats.retained_request_bytes >= bytes);
        self.stats.retained_calls -= 1;
        self.stats.retained_request_bytes -= bytes;
    }

    fn snapshot(self: *UnaryAdmission) UnaryAdmissionStats {
        self.mutex.lockUncancelable(syncIo());
        defer self.mutex.unlock(syncIo());
        return self.stats;
    }
};

pub const StreamAdmissionOptions = struct {
    max_streams: usize = 1024,
    max_buffer_bytes: usize = 1024 * 1024 * 1024,
};

pub const StreamAdmissionStats = struct {
    retained_streams: usize = 0,
    reserved_buffer_bytes: usize = 0,
    rejected_streams: u64 = 0,
};

const StreamAdmission = struct {
    limits: StreamAdmissionOptions = .{},
    mutex: std.Io.Mutex = .init,
    stats: StreamAdmissionStats = .{},

    fn reserve(self: *StreamAdmission, bytes: usize) !void {
        self.mutex.lockUncancelable(syncIo());
        defer self.mutex.unlock(syncIo());
        if (self.stats.retained_streams >= self.limits.max_streams or
            bytes > self.limits.max_buffer_bytes - self.stats.reserved_buffer_bytes)
        {
            self.stats.rejected_streams +|= 1;
            return error.StreamAdmissionRejected;
        }
        self.stats.retained_streams += 1;
        self.stats.reserved_buffer_bytes += bytes;
    }

    fn release(self: *StreamAdmission, bytes: usize) void {
        self.mutex.lockUncancelable(syncIo());
        defer self.mutex.unlock(syncIo());
        std.debug.assert(self.stats.retained_streams > 0);
        std.debug.assert(self.stats.reserved_buffer_bytes >= bytes);
        self.stats.retained_streams -= 1;
        self.stats.reserved_buffer_bytes -= bytes;
    }

    fn snapshot(self: *StreamAdmission) StreamAdmissionStats {
        self.mutex.lockUncancelable(syncIo());
        defer self.mutex.unlock(syncIo());
        return self.stats;
    }
};

/// Caller-owned, allocation-free per-Channel snapshot. All new fields use u64:
/// gauges count current owners/bytes; counters count events since initialization.
/// Counters saturate at maxInt(u64); high-water marks never decrease; no reset API.
/// Gauges use checked arithmetic, not saturating subtraction. Admission snapshots
/// retain their existing units and release boundaries and are sampled separately.
///
/// Safe concurrently with supported operations, shutdown and wait, NOT deinit.
/// Query only a live Channel, including after wait; no borrowed mutable storage.
/// Operational fields are sampled under one accounting mutex; admission samples
/// are not one transaction with them. Snapshots never inspect transport maps.
///
/// Stream queue bytes include terminal/detached retained handles until destruction,
/// so they can remain nonzero after wait. Accounting lives with the refcounted
/// allocator, not the Channel pointer. These are logical queue charges, NOT heap
/// allocation or RSS: exclude spare capacity, decoder/metadata/HPACK storage,
/// compression scratch, TLS internals, kernel buffers and application copies.
pub const OperationalStats = struct {
    unary_admission: UnaryAdmissionStats = .{},
    stream_admission: StreamAdmissionStats = .{},
    /// Accepted enqueue/open through first terminal outcome, before callbacks.
    active_unary_calls: u64 = 0,
    active_streams: u64 = 0,
    /// Usable transport, including GOAWAY draining; excludes dialing/backoff.
    /// Replacement starts after old TCP close, so this gauge is at most one.
    active_connections: u64 = 0,
    /// Accepted unary work until submission starts or a pre-submit terminal.
    pending_unary_calls: u64 = 0,
    pending_unary_calls_high_water: u64 = 0,
    /// Paused decoded messages: uncompressed payload plus five-byte frame charge.
    stream_inbound_bytes: u64 = 0,
    stream_inbound_bytes_high_water: u64 = 0,
    /// Encoded whole frames, charged until fully consumed or destroyed.
    stream_outbound_bytes: u64 = 0,
    stream_outbound_bytes_high_water: u64 = 0,
    /// Owned socket-write buffers until completion/discard; TLS ciphertext if enabled.
    socket_write_bytes: u64 = 0,
    socket_write_bytes_high_water: u64 = 0,
    /// Mutually exclusive final status buckets for accepted unary and streaming RPCs.
    terminal_ok: u64 = 0,
    terminal_cancelled: u64 = 0,
    terminal_deadline_exceeded: u64 = 0,
    terminal_other: u64 = 0,
    /// TCP connect submissions after the initial TCP attempt (includes candidates).
    /// DNS-only failures and backoff scheduling are not attempts; no RPC replay.
    reconnect_attempts: u64 = 0,
    /// Activation of a transport from one of those later TCP attempts.
    reconnect_successes: u64 = 0,
    /// GOAWAY entering drain, and usable transport failures initiating recovery
    /// when reconnect is enabled. A draining transport can contribute to both;
    /// these are triggers, not an exhaustive or disjoint failed-dial taxonomy.
    reconnect_goaway: u64 = 0,
    reconnect_transport_failure: u64 = 0,
};

// Leaf lock: never acquire stream, Impl, admission or allocator locks while held.
// The allocator owner survives detached stream buffers, so queue updates never
// dereference a retired Impl. No allocation occurs under this mutex.
const OperationalAccounting = struct {
    mutex: std.Io.Mutex = .init,
    stats: OperationalStats = .{},

    fn snapshot(self: *OperationalAccounting) OperationalStats {
        self.mutex.lockUncancelable(syncIo());
        defer self.mutex.unlock(syncIo());
        return self.stats;
    }

    fn increment(self: *OperationalAccounting, comptime field: []const u8) void {
        self.mutex.lockUncancelable(syncIo());
        defer self.mutex.unlock(syncIo());
        @field(self.stats, field) +|= 1;
    }

    fn add(self: *OperationalAccounting, comptime field: []const u8, amount: usize) void {
        self.mutex.lockUncancelable(syncIo());
        defer self.mutex.unlock(syncIo());
        // Each aggregate is bounded by its existing checked admission reservation
        // or socket-write ownership. Panic rather than silently corrupt a gauge.
        @field(self.stats, field) = std.math.add(u64, @field(self.stats, field), @intCast(amount)) catch
            @panic("operational gauge overflow");
        if (@hasField(OperationalStats, field ++ "_high_water")) {
            @field(self.stats, field ++ "_high_water") = @max(
                @field(self.stats, field ++ "_high_water"),
                @field(self.stats, field),
            );
        }
    }

    fn subtract(self: *OperationalAccounting, comptime field: []const u8, amount: usize) void {
        self.mutex.lockUncancelable(syncIo());
        defer self.mutex.unlock(syncIo());
        @field(self.stats, field) = std.math.sub(u64, @field(self.stats, field), @intCast(amount)) catch
            @panic("operational gauge underflow");
    }

    fn setSocketBytes(self: *OperationalAccounting, bytes: usize) void {
        self.mutex.lockUncancelable(syncIo());
        defer self.mutex.unlock(syncIo());
        self.stats.socket_write_bytes = @intCast(bytes);
        self.stats.socket_write_bytes_high_water = @max(self.stats.socket_write_bytes_high_water, self.stats.socket_write_bytes);
    }

    fn setConnectionActive(self: *OperationalAccounting, active: bool) void {
        self.mutex.lockUncancelable(syncIo());
        defer self.mutex.unlock(syncIo());
        self.stats.active_connections = @intFromBool(active);
    }

    fn retireForRecovery(self: *OperationalAccounting) void {
        self.mutex.lockUncancelable(syncIo());
        defer self.mutex.unlock(syncIo());
        if (self.stats.active_connections != 0) self.stats.reconnect_transport_failure +|= 1;
        self.stats.active_connections = 0;
    }

    fn terminal(self: *OperationalAccounting, comptime active_field: []const u8, code: status.Code) void {
        self.mutex.lockUncancelable(syncIo());
        defer self.mutex.unlock(syncIo());
        @field(self.stats, active_field) = std.math.sub(u64, @field(self.stats, active_field), 1) catch
            @panic("operational active gauge underflow");
        switch (code) {
            .ok => self.stats.terminal_ok +|= 1,
            .cancelled => self.stats.terminal_cancelled +|= 1,
            .deadline_exceeded => self.stats.terminal_deadline_exceeded +|= 1,
            else => self.stats.terminal_other +|= 1,
        }
    }
};

const ChannelOptions = struct {
    stream_admission: StreamAdmissionOptions = .{},
    unary_admission: UnaryAdmissionOptions = .{},
    user_agent: []const u8 = version.user_agent,
    initial_stream_window_size: u32 = 64 * 1024,
    max_response_header_list_size: u32 = 64 * 1024,
    write_high_watermark_bytes: usize = 1024 * 1024,
    write_low_watermark_bytes: usize = 512 * 1024,
    /// Required for host name targets, which are resolved with the system resolver
    /// on the Runtime's threads. IP literal targets ignore it.
    runtime: ?*Runtime = null,
    tls: ?TlsOptions = null,
    reconnect: ?ReconnectOptions = null,
    logger: event_logger.Logger = .{},
};

pub const Options = ChannelOptions;

const AllocatorOperation = enum { alloc, resize, remap, free };

const SerializedAllocator = struct {
    operational: OperationalAccounting = .{},
    stream_admission: StreamAdmission = .{},
    backing: std.mem.Allocator,
    mutex: std.Io.Mutex = .init,
    references: std.atomic.Value(usize) = .init(1),
    test_hook_context: if (builtin.is_test) std.atomic.Value(?*anyopaque) else void = if (builtin.is_test) .init(null) else {},
    test_before_lock: if (builtin.is_test) std.atomic.Value(?*const fn (?*anyopaque, AllocatorOperation) void) else void = if (builtin.is_test) .init(null) else {},

    fn init(backing: std.mem.Allocator) SerializedAllocator {
        return .{ .backing = backing };
    }

    fn allocator(self: *SerializedAllocator) std.mem.Allocator {
        return .{
            .ptr = self,
            .vtable = &.{
                .alloc = alloc,
                .resize = resize,
                .remap = remap,
                .free = free,
            },
        };
    }

    fn retain(self: *SerializedAllocator) void {
        _ = self.references.fetchAdd(1, .monotonic);
    }

    fn release(self: *SerializedAllocator) void {
        if (self.references.fetchSub(1, .acq_rel) == 1) {
            const backing = self.backing;
            backing.destroy(self);
        }
    }

    fn lock(self: *SerializedAllocator, operation: AllocatorOperation) void {
        if (comptime builtin.is_test) {
            if (self.test_before_lock.load(.acquire)) |hook| {
                hook(self.test_hook_context.load(.acquire), operation);
            }
        }
        self.mutex.lockUncancelable(syncIo());
    }

    fn unlock(self: *SerializedAllocator) void {
        self.mutex.unlock(syncIo());
    }

    fn alloc(context: *anyopaque, len: usize, alignment: std.mem.Alignment, ret_addr: usize) ?[*]u8 {
        const self: *SerializedAllocator = @ptrCast(@alignCast(context));
        self.lock(.alloc);
        defer self.unlock();
        return self.backing.rawAlloc(len, alignment, ret_addr);
    }

    fn resize(
        context: *anyopaque,
        memory: []u8,
        alignment: std.mem.Alignment,
        new_len: usize,
        ret_addr: usize,
    ) bool {
        const self: *SerializedAllocator = @ptrCast(@alignCast(context));
        self.lock(.resize);
        defer self.unlock();
        return self.backing.rawResize(memory, alignment, new_len, ret_addr);
    }

    fn remap(
        context: *anyopaque,
        memory: []u8,
        alignment: std.mem.Alignment,
        new_len: usize,
        ret_addr: usize,
    ) ?[*]u8 {
        const self: *SerializedAllocator = @ptrCast(@alignCast(context));
        self.lock(.remap);
        defer self.unlock();
        return self.backing.rawRemap(memory, alignment, new_len, ret_addr);
    }

    fn free(context: *anyopaque, memory: []u8, alignment: std.mem.Alignment, ret_addr: usize) void {
        const self: *SerializedAllocator = @ptrCast(@alignCast(context));
        self.lock(.free);
        defer self.unlock();
        self.backing.rawFree(memory, alignment, ret_addr);
    }
};

pub const Channel = struct {
    pub const Options = ChannelOptions;

    impl: *Impl,

    /// Snapshot of retained unary operations, logical request bytes, and quota rejections.
    pub fn unaryAdmissionStats(self: *Channel) UnaryAdmissionStats {
        return self.impl.unary_admission.snapshot();
    }

    /// O(1), allocation-free value; see OperationalStats for scope and lifetime.
    pub fn operationalStats(self: *Channel) OperationalStats {
        var result = self.impl.serialized_allocator.operational.snapshot();
        result.unary_admission = self.unaryAdmissionStats();
        result.stream_admission = self.streamAdmissionStats();
        return result;
    }

    pub fn streamAdmissionStats(self: *Channel) StreamAdmissionStats {
        return self.impl.serialized_allocator.stream_admission.snapshot();
    }

    pub fn init(allocator: std.mem.Allocator, target: []const u8, options: ChannelOptions) !Channel {
        return initWithIo(allocator, null, target, options);
    }

    /// Uses `io` to suspend while connecting and during teardown. The I/O runtime
    /// must outlive the channel and support wakeups from foreign OS threads.
    pub fn initIo(allocator: std.mem.Allocator, io: std.Io, target: []const u8, options: ChannelOptions) !Channel {
        try io.checkCancel();
        return initWithIo(allocator, io, target, options);
    }

    fn initWithIo(allocator: std.mem.Allocator, io: ?std.Io, target: []const u8, options: ChannelOptions) !Channel {
        if (options.stream_admission.max_streams == 0 or options.stream_admission.max_buffer_bytes == 0)
            return error.InvalidStreamAdmissionLimits;
        if (options.unary_admission.max_calls == 0 or options.unary_admission.max_request_bytes == 0)
            return error.InvalidUnaryAdmissionLimits;
        if (options.tls != null and !build_options.tls) return error.TlsUnavailable;
        if (options.tls) |tls_options| {
            if (tls_options.handshake_timeout_ns == 0) return error.InvalidTlsHandshakeTimeout;
            if (tls_options.server_name) |name| try validateServerName(name);
        }
        if (options.reconnect) |reconnect| try validateReconnectOptions(reconnect);
        if (options.max_response_header_list_size == 0) {
            return error.InvalidMaxResponseHeaderListSize;
        }
        try validateTransportOptions(
            options.initial_stream_window_size,
            options.write_high_watermark_bytes,
            options.write_low_watermark_bytes,
        );
        fast_clock.warmup(syncIo());
        const parsed = try parseTarget(target);
        const literal_address = parsed.literal_address;
        if (literal_address == null) {
            const runtime = options.runtime orelse return error.RuntimeRequired;
            if (!runtime.isInitialized()) return error.RuntimeNotInitialized;
        }
        const impl = try allocator.create(Impl);
        errdefer allocator.destroy(impl);
        const serialized_allocator = try allocator.create(SerializedAllocator);
        errdefer allocator.destroy(serialized_allocator);
        serialized_allocator.* = .init(allocator);
        serialized_allocator.stream_admission.limits = options.stream_admission;

        impl.* = .{
            .lifecycle_io = io,
            .unary_admission = .{ .limits = options.unary_admission },
            .backing_allocator = allocator,
            .serialized_allocator = serialized_allocator,
            .allocator = undefined,
            .host = undefined,
            .port = parsed.port,
            .literal_address = literal_address,
            .authority = undefined,
            .user_agent = undefined,
            .initial_stream_window_size = options.initial_stream_window_size,
            .max_response_header_list_size = options.max_response_header_list_size,
            .write_high_watermark_bytes = options.write_high_watermark_bytes,
            .write_low_watermark_bytes = options.write_low_watermark_bytes,
            .tls_config = null,
            .tls_handshake_timeout_ns = if (options.tls) |tls_options| tls_options.handshake_timeout_ns else 0,
            .reconnect_options = options.reconnect,
            .reconnect_backoff_ns = if (options.reconnect) |reconnect| reconnect.initial_backoff_ns else 0,
            .reconnect_random_state = std.hash.Wyhash.hash(nowNs(), target),
            .logger = options.logger,
            .async_handle = undefined,
            .deadline_timer = undefined,
        };
        impl.allocator = serialized_allocator.allocator();

        if (comptime build_options.tls) {
            if (options.tls) |tls_options| {
                impl.tls_config = try tls_record.Config.createClient(
                    impl.allocator,
                    tls_options.ca_certificates_pem,
                    if (tls_options.identity) |identity| .{
                        .certificate_chain_pem = identity.certificate_chain_pem,
                        .private_key_pem = identity.private_key_pem,
                    } else null,
                );
            }
        }
        errdefer if (comptime build_options.tls) {
            if (impl.tls_config) |config| config.destroy();
        };

        const host = try impl.allocator.dupeSentinel(u8, parsed.host, 0);
        errdefer impl.allocator.free(host);
        const authority = try impl.allocator.dupe(u8, target);
        errdefer impl.allocator.free(authority);
        const tls_server_name: ?[:0]u8 = if (options.tls) |tls_options|
            if (tls_options.server_name) |name| try impl.allocator.dupeSentinel(u8, name, 0) else null
        else
            null;
        errdefer if (tls_server_name) |name| impl.allocator.free(name);
        const user_agent = try impl.allocator.dupe(u8, options.user_agent);
        errdefer impl.allocator.free(user_agent);

        var async_handle = try transport.initWatcher(xev.Async);
        errdefer async_handle.deinit();
        var deadline_timer = try transport.initWatcher(xev.Timer);
        errdefer deadline_timer.deinit();

        impl.host = host;
        impl.authority = authority;
        impl.tls_server_name = tls_server_name;
        impl.user_agent = user_agent;
        impl.async_handle = async_handle;
        impl.deadline_timer = deadline_timer;
        impl.thread = try std.Thread.spawn(.{}, runLoop, .{impl});

        var canceled = false;
        if (io) |task_io| {
            impl.startup_event.wait(task_io) catch {
                canceled = true;
                impl.mutex.lockUncancelable(syncIo());
                if (impl.state == .starting or impl.state == .running) impl.state = .stopping;
                impl.mutex.unlock(syncIo());
                impl.async_handle.notify() catch {};
            };
        }
        impl.mutex.lockUncancelable(syncIo());
        while (impl.state == .starting) impl.condition.waitUncancelable(syncIo(), &impl.mutex);
        const running = impl.state == .running;
        impl.mutex.unlock(syncIo());
        if (!running) {
            if (io) |task_io| impl.stopped_event.waitUncancelable(task_io);
            impl.thread.?.join();
            impl.thread = null;
            impl.pending.deinit(impl.allocator);
            std.debug.assert(impl.waiting_operation_head == null);
            std.debug.assert(impl.waiting_operation_tail == null);
            impl.operations.deinit(impl.allocator);
            impl.stream_states.deinit(impl.allocator);
            impl.streams.deinit(impl.allocator);
            drainWriteRequestPool(impl);
            impl.writes.deinit(impl.allocator);
            std.debug.assert(impl.deadline_heap.items.len == 0);
            std.debug.assert(impl.deadline_heap_index == null);
            std.debug.assert(impl.reconnect_heap_index == null);
            impl.deadline_heap.deinit(impl.allocator);
            return if (canceled) error.Canceled else error.ConnectionFailed;
        }

        return .{ .impl = impl };
    }

    /// May be called concurrently. Input slices are borrowed until this function returns.
    pub fn callUnary(
        self: *Channel,
        allocator: std.mem.Allocator,
        full_method_path: []const u8,
        request: []const u8,
        options: call.Options,
    ) !call.Result {
        if (!isValidMethodPath(full_method_path)) return error.InvalidMethodPath;
        if (options.max_response_size > std.math.maxInt(u32)) return error.InvalidMaxResponseSize;

        const operation = try Operation.init(self.impl, full_method_path, request, options);
        defer operation.deinit();

        const queued = try self.impl.enqueue(operation);
        if (!queued) operation.setOutcome(.unavailable, "channel is unavailable") catch {};
        if (!queued) operation.finish();
        operation.wait();

        return operation.copyResult(allocator);
    }

    /// Suspends the calling task through `io`. Cancellation resets only this RPC
    /// and waits for transport completion before releasing its retained storage.
    /// Result allocations happen on the calling task, never in a callback.
    pub fn callUnaryIo(
        self: *Channel,
        allocator: std.mem.Allocator,
        io: std.Io,
        full_method_path: []const u8,
        request: []const u8,
        options: call.Options,
    ) !call.Result {
        try io.checkCancel();
        if (!isValidMethodPath(full_method_path)) return error.InvalidMethodPath;
        if (options.max_response_size > std.math.maxInt(u32)) return error.InvalidMaxResponseSize;
        const operation = try Operation.init(self.impl, full_method_path, request, options);
        defer operation.deinit();
        operation.owner = .{ .io = io };
        const queued = try self.impl.enqueue(operation);
        if (!queued) {
            operation.setStaticOutcome(.unavailable, "channel is unavailable");
            operation.finish();
        }
        operation.completion_event.wait(io) catch {
            operation.cancel_requested.store(true, .release);
            self.impl.unary_cancel_pending.store(true, .release);
            self.impl.async_handle.notify() catch {};
            operation.completion_event.waitUncancelable(io);
            operation.synchronizeCompletion();
            return error.Canceled;
        };
        operation.synchronizeCompletion();
        try io.checkCancel();
        return operation.copyResult(allocator);
    }

    /// Starts an event-driven raw unary call and copies all inputs before return.
    ///
    /// A successful return means the call was accepted and `on_complete` will run
    /// exactly once on the transport loop thread. Result data is borrowed only for
    /// the callback. The callback must not block or call `Channel.deinit`.
    pub fn callUnaryAsync(
        self: *Channel,
        full_method_path: []const u8,
        request: []const u8,
        options: call.Options,
        callbacks: call.Callbacks,
    ) !void {
        if (!isValidMethodPath(full_method_path)) return error.InvalidMethodPath;
        if (options.max_response_size > std.math.maxInt(u32)) return error.InvalidMaxResponseSize;

        const operation = try Operation.initAsync(
            self.impl,
            full_method_path,
            request,
            options,
            callbacks,
        );
        errdefer operation.deinit();
        if (!try self.impl.enqueue(operation)) return error.ChannelUnavailable;
    }

    /// Opens an event-driven raw duplex stream. Input slices are copied before return.
    pub fn openStream(
        self: *Channel,
        full_method_path: []const u8,
        options: stream.Options,
        callbacks: stream.ClientCallbacks,
    ) !stream.ClientStream {
        if (!isValidMethodPath(full_method_path)) return error.InvalidMethodPath;
        try options.limits.validate();
        if (options.limits.max_inbound_buffer_size < self.impl.initial_stream_window_size) {
            return error.InvalidInboundBufferSize;
        }

        const client_stream = try ClientStreamState.init(
            self.impl,
            full_method_path,
            options,
            callbacks,
        );
        errdefer client_stream.destroyUnqueued();

        self.impl.mutex.lockUncancelable(syncIo());
        defer self.impl.mutex.unlock(syncIo());
        if (self.impl.state != .running or !self.impl.accepting_streams) {
            return error.ChannelUnavailable;
        }
        try self.impl.stream_states.put(self.impl.allocator, client_stream, {});
        errdefer _ = self.impl.stream_states.remove(client_stream);
        appendStreamWake(self.impl, client_stream);
        if (!self.impl.stream_wake_notify_pending) {
            self.impl.stream_wake_notify_pending = true;
            self.impl.notifyAdmission() catch {
                self.impl.stream_wake_notify_pending = false;
                removeStreamWake(self.impl, client_stream);
                return error.ChannelUnavailable;
            };
        }
        client_stream.operational_active = true;
        self.impl.serialized_allocator.operational.add("active_streams", 1);
        return client_stream.handle();
    }

    /// May be called concurrently with active calls and causes them to finish promptly.
    pub fn shutdown(self: *Channel) void {
        const impl = self.impl;
        impl.mutex.lockUncancelable(syncIo());
        var notify = false;
        if (impl.state == .running) {
            impl.state = .stopping;
            notify = true;
        }
        impl.mutex.unlock(syncIo());
        if (notify) {
            impl.logger.write(.info, "channel shutdown requested target={s}", .{impl.authority});
            impl.async_handle.notify() catch {};
        }
    }

    /// Waits for the channel event loop after shutdown.
    pub fn wait(self: *Channel) void {
        const impl = self.impl;
        if (impl.lifecycle_io) |io| impl.stopped_event.waitUncancelable(io);
        impl.mutex.lockUncancelable(syncIo());
        const thread = impl.thread;
        impl.thread = null;
        if (thread == null) {
            while (impl.state != .stopped) impl.condition.waitUncancelable(syncIo(), &impl.mutex);
        }
        impl.mutex.unlock(syncIo());
        if (thread) |running_thread| running_thread.join();
    }

    /// Requires exclusive access after all concurrent calls have returned.
    pub fn deinit(self: *Channel) void {
        const impl = self.impl;
        self.shutdown();
        self.wait();

        impl.pending.deinit(impl.allocator);
        std.debug.assert(impl.waiting_operation_head == null);
        std.debug.assert(impl.waiting_operation_tail == null);
        impl.operations.deinit(impl.allocator);
        impl.stream_states.deinit(impl.allocator);
        impl.streams.deinit(impl.allocator);
        drainWriteRequestPool(impl);
        impl.writes.deinit(impl.allocator);
        std.debug.assert(impl.deadline_heap.items.len == 0);
        std.debug.assert(impl.deadline_heap_index == null);
        std.debug.assert(impl.reconnect_heap_index == null);
        impl.deadline_heap.deinit(impl.allocator);
        if (comptime build_options.tls) {
            if (impl.tls_config) |config| config.destroy();
        }
        impl.async_handle.deinit();
        impl.deadline_timer.deinit();
        impl.allocator.free(impl.user_agent);
        impl.allocator.free(impl.authority);
        impl.allocator.free(impl.host);
        if (impl.tls_server_name) |name| impl.allocator.free(name);
        const backing_allocator = impl.backing_allocator;
        const serialized_allocator = impl.serialized_allocator;
        backing_allocator.destroy(impl);
        serialized_allocator.release();
        self.* = undefined;
    }
};

const State = enum { starting, running, stopping, stopped };
const ConnectionState = enum { resolving, connecting, handshaking, active, draining, backing_off, closing };
const ResolveState = enum { idle, pending, ready, failed, cancelled };

const TestObserver = if (builtin.is_test) struct {
    stall_first_candidate: bool = false,
    race_started: std.atomic.Value(bool) = .init(false),
    fail_socket_init: bool = false,
    // Per-channel one-shot faults; dormant unless a test arms them.
    fail_admission_notify: std.atomic.Value(bool) = .init(false),
    fail_cancellation_reset: std.atomic.Value(bool) = .init(false),
    write_requested: std.atomic.Value(bool) = .init(false),
    write_observed: std.atomic.Value(bool) = .init(false),
    write_observed_sem: std.Io.Semaphore = .{},
    connect_requested: std.atomic.Value(bool) = .init(false),
    connect_observed: std.atomic.Value(bool) = .init(false),
    connect_observed_sem: std.Io.Semaphore = .{},
    connect_release: std.Io.Semaphore = .{},
    connect_cancel_confirmed: std.atomic.Value(bool) = .init(false),
    reconnect_scheduled: std.atomic.Value(bool) = .init(false),
    operation_submitted: std.atomic.Value(bool) = .init(false),
    goaway_received: std.atomic.Value(bool) = .init(false),
    deadline_timer_callbacks: std.atomic.Value(usize) = .init(0),
    deadline_timer_armed: std.atomic.Value(bool) = .init(false),
    deadline_timer_target_ns: std.atomic.Value(u64) = .init(0),
} else struct {};

const Impl = struct {
    lifecycle_io: ?std.Io = null,
    startup_event: std.Io.Event = .unset,
    stopped_event: std.Io.Event = .unset,
    unary_cancel_pending: std.atomic.Value(bool) = .init(false),
    unary_admission: UnaryAdmission = .{},
    backing_allocator: std.mem.Allocator,
    serialized_allocator: *SerializedAllocator,
    allocator: std.mem.Allocator,
    host: [:0]u8,
    port: u16,
    /// Null for a host name target, which is resolved before each connection round.
    literal_address: ?std.Io.net.IpAddress,
    authority: []u8,
    user_agent: []u8,
    initial_stream_window_size: u32,
    max_response_header_list_size: u32,
    write_high_watermark_bytes: usize,
    write_low_watermark_bytes: usize,
    tls_config: ?*tls_record.Config = null,
    /// TlsOptions.server_name; SNI and certificate verification use `host` when null.
    tls_server_name: ?[:0]u8 = null,
    tls_handshake_timeout_ns: u64 = 0,
    tls_handshake_deadline_ns: ?u64 = null,
    deadline_heap_index: ?usize = null,
    reconnect_options: ?ReconnectOptions,
    reconnect_attempt: u32 = 0,
    reconnect_backoff_ns: u64,
    reconnect_deadline_ns: ?u64 = null,
    reconnect_heap_index: ?usize = null,
    reconnect_after_close: bool = false,
    discard_writes_after_cancel: bool = false,
    reconnect_backoff_pending_reset: bool = false,
    ever_active: bool = false,
    reconnect_random_state: u64,
    logger: event_logger.Logger,
    tls_handshake_needs_write: bool = false,
    tls_session: ?*tls_record.Session = null,
    tls_plaintext: ?[]u8 = null,
    tls_plaintext_offset: usize = 0,
    tls_send_batch: ?*std.ArrayList(u8) = null,
    mutex: std.Io.Mutex = .init,
    condition: std.Io.Condition = .init,
    state: State = .starting,
    thread: ?std.Thread = null,
    pending: std.ArrayList(*Operation) = .empty,
    waiting_operation_head: ?*Operation = null,
    waiting_operation_tail: ?*Operation = null,
    operations: std.AutoHashMapUnmanaged(i32, *Operation) = .empty,
    stream_states: std.AutoHashMapUnmanaged(*ClientStreamState, void) = .empty,
    streams: std.AutoHashMapUnmanaged(i32, *ClientStreamState) = .empty,
    stream_wake_head: ?*ClientStreamState = null,
    stream_wake_tail: ?*ClientStreamState = null,
    stream_wake_notify_pending: bool = false,
    accepting_streams: bool = false,
    loop: xev.Loop = undefined,
    tcp: xev.TCP = undefined,
    connect_completion: xev.Completion = .{},
    connect_cancel_completion: xev.Completion = .{},
    read_completion: xev.Completion = .{},
    read_cancel_completion: xev.Completion = .{},
    write_cancel_completion: xev.Completion = .{},
    close_completion: xev.Completion = .{},
    async_handle: xev.Async = undefined,
    async_completion: xev.Completion = .{},
    write_wake_queued: bool = false,
    deadline_timer: xev.Timer = undefined,
    deadline_completion: xev.Completion = .{},
    deadline_reset_completion: xev.Completion = .{},
    session: ?*c.nghttp2_session = null,
    loop_initialized: bool = false,
    tcp_initialized: bool = false,
    connect_active: bool = false,
    connect_cancel_submitted: bool = false,
    read_active: bool = false,
    read_cancel_submitted: bool = false,
    write_cancel_submitted: bool = false,
    write_cancel_target: ?*xev.Completion = null,
    close_submitted: bool = false,
    close_completed: bool = false,
    deadline_timer_armed: bool = false,
    deadline_timer_deadline_ns: ?u64 = null,
    deadline_heap: std.ArrayList(DeadlineEntry) = .empty,
    connected: bool = false,
    connection_state: ConnectionState = .connecting,
    resolve_request: ?*resolver.Request = null,
    resolve_state: ResolveState = .idle,
    resolved_addresses: []std.Io.net.IpAddress = &.{},
    next_address: usize = 0,
    race_ready: bool = false,
    connect_race: ?*connect_race.Race = null,
    connection_generation: std.atomic.Value(usize) = .init(0),
    // Loop-owned attempt classification must not depend on the wrapping I/O generation.
    tcp_attempt: enum { none, initial, subsequent } = .none,
    stopping_on_loop: bool = false,
    connect_count: std.atomic.Value(usize) = .init(0),
    read_buffer: [16 * 1024]u8 = undefined,
    plaintext_buffer: [16 * 1024]u8 = undefined,
    write_queue: transport.WriteQueue = .{},
    writes: std.AutoHashMapUnmanaged(*WriteRequest, void) = .empty,
    write_request_pool_head: ?*WriteRequest = null,
    write_request_pool_count: usize = 0,
    queued_write_bytes: usize = 0,
    test_observer: TestObserver = .{},

    fn notifyAdmission(self: *Impl) !void {
        if (comptime builtin.is_test) {
            if (self.test_observer.fail_admission_notify.swap(false, .monotonic)) return error.TestNotifyFailure;
        }
        try self.async_handle.notify();
    }

    fn enqueue(self: *Impl, operation: *Operation) !bool {
        self.mutex.lockUncancelable(syncIo());
        defer self.mutex.unlock(syncIo());
        if (self.state != .running) return false;
        try self.pending.append(self.allocator, operation);
        if (unaryCancelled(operation)) self.unary_cancel_pending.store(true, .release);
        if (receiving_http2_impl != self) {
            if (self.notifyAdmission()) |_| {} else |_| {
                _ = self.pending.pop();
                return false;
            }
        }
        operation.operational_active = true;
        operation.operational_pending = true;
        self.serialized_allocator.operational.add("active_unary_calls", 1);
        self.serialized_allocator.operational.add("pending_unary_calls", 1);
        return true;
    }

    fn recordTcpConnectAttempt(self: *Impl) void {
        self.tcp_attempt = if (self.tcp_attempt == .none) .initial else .subsequent;
        if (self.tcp_attempt == .subsequent)
            self.serialized_allocator.operational.increment("reconnect_attempts");
    }

    fn recordConnectionActivation(self: *Impl) void {
        self.serialized_allocator.operational.setConnectionActive(true);
        if (self.tcp_attempt == .subsequent)
            self.serialized_allocator.operational.increment("reconnect_successes");
    }

    fn signalStartup(self: *Impl, succeeded: bool) void {
        self.mutex.lockUncancelable(syncIo());
        if (self.state == .starting) self.state = if (succeeded) .running else .stopping;
        if (self.lifecycle_io) |io| self.startup_event.set(io);
        self.condition.broadcast(syncIo());
        self.mutex.unlock(syncIo());
    }

    fn markStopped(self: *Impl) void {
        self.mutex.lockUncancelable(syncIo());
        self.state = .stopped;
        if (self.lifecycle_io) |io| {
            self.startup_event.set(io);
            self.stopped_event.set(io);
        }
        self.condition.broadcast(syncIo());
        self.mutex.unlock(syncIo());
    }
};

const OutboundMessage = struct {
    frame_bytes: []u8,
    offset: usize = 0,
};

const InboundMessage = struct {
    payload: []u8,
    compression: Compression,
    buffered_size: usize,
};

threadlocal var active_client_callback: ?*ClientStreamState = null;

const ClientStreamState = struct {
    impl: ?*Impl,
    allocator: std.mem.Allocator,
    allocator_owner: *SerializedAllocator,
    admission_bytes: usize,
    path: []u8,
    request_metadata: metadata.Metadata,
    callbacks: stream.ClientCallbacks,
    limits: stream.BufferLimits,
    request_compression: Compression,
    deadline_ns: ?u64,
    deadline_heap_index: ?usize = null,
    timeout_header: [16]u8 = undefined,
    timeout_header_len: usize = 0,
    mutex: std.Io.Mutex = .init,
    callback_mutex: std.Io.Mutex = .init,
    app_owned: bool = true,
    loop_owned: bool = true,
    app_released: bool = false,
    terminal: bool = false,
    operational_active: bool = false,
    send_open: bool = true,
    cancel_requested: bool = false,
    resume_requested: bool = false,
    backpressure_requested: bool = false,
    outbound: std.ArrayList(OutboundMessage) = .empty,
    outbound_head: usize = 0,
    outbound_buffered: usize = 0,
    stream_id: i32 = -1,
    wake_queued: bool = false,
    wake_next: ?*ClientStreamState = null,
    provider_deferred: bool = false,
    provider_eof: bool = false,
    rst_submitted: bool = false,
    deadline_expired: bool = false,
    receive_paused: bool = false,
    deferred_stream_credit: usize = 0,
    inbound: std.ArrayList(InboundMessage) = .empty,
    inbound_head: usize = 0,
    inbound_buffered: usize = 0,
    decoder: frame.Decoder,
    response_compression: Compression = .identity,
    response_encoding_invalid: bool = false,
    response_metadata_invalid: bool = false,
    response_header_list_size: usize = 0,
    retained_response_metadata_size: usize = 0,
    response_headers_too_large: bool = false,
    saw_response_headers: bool = false,
    headers_called: bool = false,
    remote_end_seen: bool = false,
    remote_end_called: bool = false,
    transport_closed: bool = false,
    stream_error: u32 = c.NGHTTP2_NO_ERROR,
    http_status: ?u16 = null,
    content_type_grpc: bool = false,
    grpc_status: ?u32 = null,
    grpc_message: ?[]u8 = null,
    initial_metadata: metadata.Metadata,
    trailing_metadata: metadata.Metadata,
    block_kind: HeaderKind = .none,
    block_metadata: metadata.Metadata,
    block_grpc_status: ?u32 = null,
    block_grpc_message: ?[]u8 = null,
    forced_status: ?status.Status = null,

    fn init(
        impl: *Impl,
        path: []const u8,
        options: stream.Options,
        callbacks: stream.ClientCallbacks,
    ) !*ClientStreamState {
        const admission_bytes = std.math.add(usize, options.limits.max_inbound_buffer_size, options.limits.max_outbound_buffer_size) catch
            return error.InvalidStreamAdmissionLimits;
        try impl.serialized_allocator.stream_admission.reserve(admission_bytes);
        errdefer impl.serialized_allocator.stream_admission.release(admission_bytes);
        const self = try impl.allocator.create(ClientStreamState);
        errdefer impl.allocator.destroy(self);
        impl.serialized_allocator.retain();
        errdefer impl.serialized_allocator.release();
        const owned_path = try impl.allocator.dupe(u8, path);
        errdefer impl.allocator.free(owned_path);
        self.* = .{
            .impl = impl,
            .allocator = impl.allocator,
            .allocator_owner = impl.serialized_allocator,
            .admission_bytes = admission_bytes,
            .path = owned_path,
            .request_metadata = metadata.Metadata.init(impl.allocator),
            .callbacks = callbacks,
            .limits = options.limits,
            .request_compression = options.send_compression,
            .deadline_ns = if (options.timeout_ns) |timeout| nowNs() +| timeout else null,
            .decoder = frame.Decoder.init(impl.allocator, options.limits.max_message_size),
            .initial_metadata = metadata.Metadata.init(impl.allocator),
            .trailing_metadata = metadata.Metadata.init(impl.allocator),
            .block_metadata = metadata.Metadata.init(impl.allocator),
        };
        errdefer self.request_metadata.deinit();
        errdefer self.decoder.deinit();
        errdefer self.initial_metadata.deinit();
        errdefer self.trailing_metadata.deinit();
        errdefer self.block_metadata.deinit();
        for (options.metadata) |entry| {
            if (!isRequestMetadata(entry.key)) return error.InvalidMetadataKey;
            try self.request_metadata.append(entry.key, entry.value);
        }
        return self;
    }

    fn handle(self: *ClientStreamState) stream.ClientStream {
        return stream.ClientStream.init(
            self,
            clientStreamSend,
            clientStreamCloseSend,
            clientStreamCancel,
            clientStreamResumeReceive,
            clientStreamRelease,
        );
    }

    fn destroyUnqueued(self: *ClientStreamState) void {
        self.app_owned = false;
        self.loop_owned = false;
        self.destroy();
    }

    fn destroy(self: *ClientStreamState) void {
        std.debug.assert(self.deadline_heap_index == null);
        const allocator = self.allocator;
        const allocator_owner = self.allocator_owner;
        allocator_owner.operational.subtract("stream_outbound_bytes", self.outbound_buffered);
        allocator_owner.operational.subtract("stream_inbound_bytes", self.inbound_buffered);
        allocator.free(self.path);
        self.request_metadata.deinit();
        for (self.outbound.items[self.outbound_head..]) |item| allocator.free(item.frame_bytes);
        self.outbound.deinit(allocator);
        for (self.inbound.items[self.inbound_head..]) |item| allocator.free(item.payload);
        self.inbound.deinit(allocator);
        self.decoder.deinit();
        if (self.grpc_message) |value| allocator.free(value);
        if (self.block_grpc_message) |value| allocator.free(value);
        self.initial_metadata.deinit();
        self.trailing_metadata.deinit();
        self.block_metadata.deinit();
        allocator_owner.stream_admission.release(self.admission_bytes);
        allocator.destroy(self);
        allocator_owner.release();
    }

    fn resetHeaderBlock(self: *ClientStreamState, kind: HeaderKind) void {
        self.block_metadata.deinit();
        self.block_metadata = metadata.Metadata.init(self.allocator);
        if (self.block_grpc_message) |value| self.allocator.free(value);
        self.block_grpc_message = null;
        self.block_grpc_status = null;
        self.block_kind = kind;
    }
};

fn appendStreamWake(impl: *Impl, client_stream: *ClientStreamState) void {
    std.debug.assert(!client_stream.wake_queued);
    client_stream.wake_queued = true;
    client_stream.wake_next = null;
    if (impl.stream_wake_tail) |tail| {
        tail.wake_next = client_stream;
    } else {
        impl.stream_wake_head = client_stream;
    }
    impl.stream_wake_tail = client_stream;
}

fn removeStreamWake(impl: *Impl, client_stream: *ClientStreamState) void {
    var previous: ?*ClientStreamState = null;
    var current = impl.stream_wake_head;
    while (current) |item| : (current = item.wake_next) {
        if (item != client_stream) {
            previous = item;
            continue;
        }
        if (previous) |before| {
            before.wake_next = item.wake_next;
        } else {
            impl.stream_wake_head = item.wake_next;
        }
        if (impl.stream_wake_tail == item) impl.stream_wake_tail = previous;
        item.wake_queued = false;
        item.wake_next = null;
        return;
    }
}

fn wakeClientStreamLocked(client_stream: *ClientStreamState) void {
    const impl = client_stream.impl orelse return;
    if (!client_stream.loop_owned) return;
    impl.mutex.lockUncancelable(syncIo());
    defer impl.mutex.unlock(syncIo());
    if (impl.stream_states.contains(client_stream) and !client_stream.wake_queued) {
        appendStreamWake(impl, client_stream);
    }
    if (impl.stream_wake_head != null and !impl.stream_wake_notify_pending) {
        impl.stream_wake_notify_pending = true;
        impl.async_handle.notify() catch {
            impl.stream_wake_notify_pending = false;
        };
    }
}

fn clientStreamSend(context: *anyopaque, payload: []const u8, options: stream.SendOptions) !void {
    const client_stream: *ClientStreamState = @ptrCast(@alignCast(context));
    if (payload.len > client_stream.limits.max_message_size) return error.MessageTooLarge;
    if (options.compression != .identity and options.compression != client_stream.request_compression) {
        return error.CompressionNotConfigured;
    }
    {
        client_stream.mutex.lockUncancelable(syncIo());
        defer client_stream.mutex.unlock(syncIo());
        if (client_stream.impl == null or !client_stream.app_owned or client_stream.app_released or
            client_stream.cancel_requested or client_stream.terminal) return error.StreamClosed;
        if (!client_stream.send_open) return error.SendClosed;
        // Identity wire size is known before copying. Keep the post-encode check
        // below because concurrent senders can consume capacity while unlocked.
        if (options.compression == .identity) {
            const encoded_size = std.math.add(usize, payload.len, frame.header_size) catch return error.MessageTooLarge;
            if (encoded_size > client_stream.limits.max_outbound_buffer_size) return error.OutboundBufferLimitExceeded;
            if (encoded_size > client_stream.limits.max_outbound_buffer_size - client_stream.outbound_buffered) {
                client_stream.backpressure_requested = true;
                return error.WouldBlock;
            }
        }
    }

    const encoded = try frame.encodeWithCompression(client_stream.allocator, payload, options.compression);
    var owned = true;
    defer if (owned) client_stream.allocator.free(encoded);

    client_stream.mutex.lockUncancelable(syncIo());
    defer client_stream.mutex.unlock(syncIo());
    if (client_stream.impl == null or !client_stream.app_owned or client_stream.app_released or
        client_stream.cancel_requested or client_stream.terminal) return error.StreamClosed;
    if (!client_stream.send_open) return error.SendClosed;
    if (encoded.len > client_stream.limits.max_outbound_buffer_size) return error.OutboundBufferLimitExceeded;
    if (encoded.len > client_stream.limits.max_outbound_buffer_size - client_stream.outbound_buffered) {
        client_stream.backpressure_requested = true;
        return error.WouldBlock;
    }
    try client_stream.outbound.append(client_stream.allocator, .{ .frame_bytes = encoded });
    client_stream.outbound_buffered += encoded.len;
    client_stream.allocator_owner.operational.add("stream_outbound_bytes", encoded.len);
    owned = false;
    wakeClientStreamLocked(client_stream);
}

fn clientStreamCloseSend(context: *anyopaque) !void {
    const client_stream: *ClientStreamState = @ptrCast(@alignCast(context));
    client_stream.mutex.lockUncancelable(syncIo());
    defer client_stream.mutex.unlock(syncIo());
    if (client_stream.impl == null or !client_stream.app_owned or client_stream.app_released or
        client_stream.cancel_requested or client_stream.terminal) return error.StreamClosed;
    if (!client_stream.send_open) return error.SendClosed;
    client_stream.send_open = false;
    wakeClientStreamLocked(client_stream);
}

fn clientStreamCancel(context: *anyopaque) void {
    const client_stream: *ClientStreamState = @ptrCast(@alignCast(context));
    client_stream.mutex.lockUncancelable(syncIo());
    defer client_stream.mutex.unlock(syncIo());
    if (client_stream.impl == null or !client_stream.app_owned or client_stream.app_released or client_stream.terminal) return;
    client_stream.cancel_requested = true;
    wakeClientStreamLocked(client_stream);
}

fn clientStreamResumeReceive(context: *anyopaque) !void {
    const client_stream: *ClientStreamState = @ptrCast(@alignCast(context));
    client_stream.mutex.lockUncancelable(syncIo());
    defer client_stream.mutex.unlock(syncIo());
    if (client_stream.impl == null or !client_stream.app_owned or client_stream.app_released or
        client_stream.cancel_requested or client_stream.terminal) return error.StreamClosed;
    client_stream.resume_requested = true;
    wakeClientStreamLocked(client_stream);
}

fn clientStreamRelease(context: *anyopaque) void {
    const client_stream: *ClientStreamState = @ptrCast(@alignCast(context));
    const called_from_callback = active_client_callback == client_stream;
    if (!called_from_callback) client_stream.callback_mutex.lockUncancelable(syncIo());
    client_stream.mutex.lockUncancelable(syncIo());
    std.debug.assert(client_stream.app_owned);
    client_stream.app_owned = false;
    client_stream.app_released = true;
    client_stream.cancel_requested = true;
    const loop_owned = client_stream.loop_owned;
    if (loop_owned) wakeClientStreamLocked(client_stream);
    client_stream.mutex.unlock(syncIo());
    if (!called_from_callback) client_stream.callback_mutex.unlock(syncIo());
    if (!loop_owned) client_stream.destroy();
}

const HeaderKind = enum { none, response, trailers };

const OperationOwner = union(enum) {
    blocking,
    callback: call.Callbacks,
    io: std.Io,
};

const Operation = struct {
    references: std.atomic.Value(usize) = .init(1),
    cancellation: ?*call.Cancellation.State = null,
    impl: *Impl,
    path: []u8,
    request_frame: []u8,
    admission_bytes: usize,
    request_offset: usize = 0,
    request_metadata: metadata.Metadata,
    request_compression: Compression,
    max_response_size: usize,
    deadline_ns: ?u64,
    deadline_heap_index: ?usize = null,
    waiting_queued: bool = false,
    waiting_prev: ?*Operation = null,
    waiting_next: ?*Operation = null,
    timeout_header: [16]u8 = undefined,
    timeout_header_len: usize = 0,
    stream_id: i32 = -1,
    mutex: std.Io.Mutex = .init,
    condition: std.Io.Condition = .init,
    done: bool = false,
    finished: bool = false,
    operational_active: bool = false,
    operational_pending: bool = false,
    owner: OperationOwner = .blocking,
    completion_event: std.Io.Event = .unset,
    cancel_requested: std.atomic.Value(bool) = .init(false),
    cancel_submitted: bool = false,
    outcome_set: bool = false,
    deadline_expired: bool = false,
    response_code: status.Code = .unknown,
    response_message: []u8 = &.{},
    response_message_owned: bool = false,
    response_payload: ?[]u8 = null,
    response_payload_borrowed: bool = false,
    response_compression: Compression = .identity,
    response_encoding_invalid: bool = false,
    response_metadata_invalid: bool = false,
    response_body: std.ArrayList(u8) = .empty,
    response_too_large: bool = false,
    response_header_list_size: usize = 0,
    retained_response_metadata_size: usize = 0,
    response_headers_too_large: bool = false,
    response_header_reset_submitted: bool = false,
    saw_response_headers: bool = false,
    http_status: ?u16 = null,
    content_type_grpc: bool = false,
    grpc_status: ?u32 = null,
    grpc_message: ?[]u8 = null,
    initial_metadata: metadata.Metadata,
    trailing_metadata: metadata.Metadata,
    block_kind: HeaderKind = .none,
    block_metadata: metadata.Metadata,
    block_grpc_status: ?u32 = null,
    block_grpc_message: ?[]u8 = null,

    fn init(impl: *Impl, path: []const u8, payload: []const u8, options: call.Options) !*Operation {
        var admission_bytes = std.math.add(usize, path.len, frame.header_size) catch return error.UnaryRequestSizeOverflow;
        admission_bytes = std.math.add(usize, admission_bytes, payload.len) catch return error.UnaryRequestSizeOverflow;
        for (options.metadata) |entry| {
            admission_bytes = std.math.add(usize, admission_bytes, entry.key.len) catch return error.UnaryRequestSizeOverflow;
            admission_bytes = std.math.add(usize, admission_bytes, entry.value.len) catch return error.UnaryRequestSizeOverflow;
        }
        try impl.unary_admission.reserve(admission_bytes);
        errdefer impl.unary_admission.release(admission_bytes);
        const operation = try impl.allocator.create(Operation);
        errdefer impl.allocator.destroy(operation);
        const owned_path = try impl.allocator.dupe(u8, path);
        errdefer impl.allocator.free(owned_path);
        const request_frame = try frame.encodeWithCompression(
            impl.allocator,
            payload,
            options.request_compression,
        );
        errdefer impl.allocator.free(request_frame);

        operation.* = .{
            .impl = impl,
            .path = owned_path,
            .request_frame = request_frame,
            .admission_bytes = admission_bytes,
            .request_metadata = metadata.Metadata.init(impl.allocator),
            .request_compression = options.request_compression,
            .max_response_size = options.max_response_size,
            .deadline_ns = if (options.timeout_ns) |timeout| nowNs() +| timeout else null,
            .initial_metadata = metadata.Metadata.init(impl.allocator),
            .trailing_metadata = metadata.Metadata.init(impl.allocator),
            .block_metadata = metadata.Metadata.init(impl.allocator),
        };
        errdefer operation.request_metadata.deinit();
        errdefer operation.initial_metadata.deinit();
        errdefer operation.trailing_metadata.deinit();
        errdefer operation.block_metadata.deinit();

        for (options.metadata) |entry| {
            if (!isRequestMetadata(entry.key)) return error.InvalidMetadataKey;
            try operation.request_metadata.append(entry.key, entry.value);
        }
        if (options.cancellation) |source| {
            try source.state.bind(impl, notifyUnaryCancellation);
            operation.cancellation = source.state;
        }
        return operation;
    }

    fn initAsync(
        impl: *Impl,
        path: []const u8,
        payload: []const u8,
        options: call.Options,
        callbacks: call.Callbacks,
    ) !*Operation {
        const operation = try init(impl, path, payload, options);
        operation.owner = .{ .callback = callbacks };
        return operation;
    }

    fn deinit(self: *Operation) void {
        if (self.references.fetchSub(1, .acq_rel) != 1) return;
        if (self.cancellation) |source| {
            source.detach();
            source.release();
        }
        std.debug.assert(self.deadline_heap_index == null);
        std.debug.assert(!self.waiting_queued);
        std.debug.assert(self.waiting_prev == null);
        std.debug.assert(self.waiting_next == null);
        const allocator = self.impl.allocator;
        allocator.free(self.path);
        allocator.free(self.request_frame);
        self.request_metadata.deinit();
        self.response_body.deinit(allocator);
        if (self.response_message_owned) allocator.free(self.response_message);
        if (!self.response_payload_borrowed) {
            if (self.response_payload) |payload| allocator.free(payload);
        }
        if (self.grpc_message) |value| allocator.free(value);
        if (self.block_grpc_message) |value| allocator.free(value);
        self.initial_metadata.deinit();
        self.trailing_metadata.deinit();
        self.block_metadata.deinit();
        self.impl.unary_admission.release(self.admission_bytes);
        allocator.destroy(self);
    }

    fn setOutcome(self: *Operation, code: status.Code, text: []const u8) !void {
        if (self.outcome_set) return;
        const owned = try self.impl.allocator.dupe(u8, text);
        if (self.response_message_owned) self.impl.allocator.free(self.response_message);
        self.response_message = owned;
        self.response_message_owned = true;
        self.response_code = code;
        self.outcome_set = true;
    }

    fn setStaticOutcome(self: *Operation, code: status.Code, text: []const u8) void {
        if (self.outcome_set) return;
        std.debug.assert(!self.response_message_owned);
        self.response_message = @constCast(text);
        self.response_code = code;
        self.outcome_set = true;
    }

    fn endOperationalPending(self: *Operation) void {
        if (!self.operational_pending) return;
        self.operational_pending = false;
        self.impl.serialized_allocator.operational.subtract("pending_unary_calls", 1);
    }

    fn finish(self: *Operation) void {
        std.debug.assert(!self.finished);
        if (self.cancellation) |source| source.detach();
        self.finished = true;
        self.endOperationalPending();
        if (self.operational_active) {
            self.operational_active = false;
            self.impl.serialized_allocator.operational.terminal("active_unary_calls", self.response_code);
        }
        switch (self.owner) {
            .io => |io| {
                self.mutex.lockUncancelable(syncIo());
                self.completion_event.set(io);
                self.mutex.unlock(syncIo());
            },
            .blocking => {
                self.mutex.lockUncancelable(syncIo());
                self.done = true;
                self.condition.broadcast(syncIo());
                self.mutex.unlock(syncIo());
            },
            .callback => |callbacks| {
                callbacks.on_complete(callbacks.context, .{
                    .status = .init(self.response_code, self.response_message),
                    .payload = if (self.response_payload) |payload| payload else &.{},
                    .response_compression = self.response_compression,
                    .initial_metadata = &self.initial_metadata,
                    .trailing_metadata = &self.trailing_metadata,
                });
                self.deinit();
            },
        }
    }

    fn wait(self: *Operation) void {
        self.mutex.lockUncancelable(syncIo());
        while (!self.done) self.condition.waitUncancelable(syncIo(), &self.mutex);
        self.mutex.unlock(syncIo());
    }

    fn synchronizeCompletion(self: *Operation) void {
        // An event may wake the task before the signaling thread has returned
        // from futexWake. Keep both the event and its I/O runtime alive until then.
        self.mutex.lockUncancelable(syncIo());
        self.mutex.unlock(syncIo());
    }

    fn copyResult(self: *Operation, allocator: std.mem.Allocator) !call.Result {
        var result = try call.Result.initWithCompression(
            allocator,
            .init(self.response_code, self.response_message),
            if (self.response_payload) |payload| payload else &.{},
            self.response_compression,
        );
        errdefer result.deinit();
        try copyMetadata(&result.initial_metadata, &self.initial_metadata);
        try copyMetadata(&result.trailing_metadata, &self.trailing_metadata);
        return result;
    }

    fn resetHeaderBlock(self: *Operation, kind: HeaderKind) void {
        self.block_metadata.deinit();
        self.block_metadata = metadata.Metadata.init(self.impl.allocator);
        if (self.block_grpc_message) |value| self.impl.allocator.free(value);
        self.block_grpc_message = null;
        self.block_grpc_status = null;
        self.block_kind = kind;
    }

    fn finishHeaderBlock(self: *Operation, end_stream: bool) !bool {
        const trailers_only = self.block_kind == .response and self.block_grpc_status != null;
        if (trailers_only and !end_stream) {
            self.block_kind = .none;
            return false;
        }
        const destination = if (self.block_kind == .trailers or trailers_only)
            &self.trailing_metadata
        else
            &self.initial_metadata;
        try copyMetadata(destination, &self.block_metadata);
        if (self.block_grpc_status) |code| self.grpc_status = code;
        if (self.block_grpc_message) |value| {
            if (self.grpc_message) |old| self.impl.allocator.free(old);
            self.grpc_message = value;
            self.block_grpc_message = null;
        }
        self.block_kind = .none;
        return true;
    }

    fn finalize(self: *Operation, stream_error: u32) void {
        if (self.finished) {
            self.deinit();
            return;
        }
        if (self.outcome_set) {
            self.finish();
            return;
        }
        if (stream_error != c.NGHTTP2_NO_ERROR) {
            const mapped = streamErrorStatus(stream_error);
            self.setOutcome(mapped.code, mapped.message) catch {};
            self.finish();
            return;
        }
        if (!self.saw_response_headers) {
            self.setOutcome(.unknown, "missing response headers") catch {};
        } else if (self.http_status == null) {
            self.setOutcome(.unknown, "missing HTTP status") catch {};
        } else if (self.http_status.? != 200) {
            self.setOutcome(httpStatusCode(self.http_status.?), "HTTP request failed") catch {};
        } else if (!self.content_type_grpc) {
            self.setOutcome(.unknown, "invalid gRPC content-type") catch {};
        } else if (self.grpc_status == null) {
            self.setOutcome(.unknown, "missing grpc-status") catch {};
        } else if (self.response_encoding_invalid) {
            self.setOutcome(.unimplemented, "response compression is not supported") catch {};
        } else if (self.response_too_large) {
            self.setOutcome(.resource_exhausted, "response message too large") catch {};
        } else {
            const code = status.Code.fromInt(self.grpc_status.?);
            const allocator = self.impl.allocator;
            var decoded_message: ?[]u8 = null;
            defer if (decoded_message) |value| allocator.free(value);
            if (self.grpc_message) |encoded| {
                decoded_message = message.decode(allocator, encoded) catch {
                    self.setOutcome(.unknown, "invalid grpc-message") catch {};
                    self.finish();
                    return;
                };
            }
            if (code != .ok) {
                self.setOutcome(code, if (decoded_message) |value| value else "") catch {};
            } else {
                // response_body stays alive through callbacks and copyResult.
                const borrowed = frame.borrowIdentityUnary(self.response_body.items, self.max_response_size);
                const payload = borrowed orelse frame.decodeUnaryWithCompression(
                    self.impl.allocator,
                    self.response_body.items,
                    self.max_response_size,
                    self.response_compression,
                ) catch |err| {
                    const outcome: status.Status = switch (err) {
                        error.MessageTooLarge => .init(.resource_exhausted, "response message too large"),
                        else => .init(.internal, "malformed unary response"),
                    };
                    self.setOutcome(outcome.code, outcome.message) catch {};
                    self.finish();
                    return;
                };
                self.response_payload = payload;
                self.response_payload_borrowed = borrowed != null;
                self.response_compression = if (self.response_body.items[0] == 1) .gzip else .identity;
                self.setOutcome(.ok, if (decoded_message) |value| value else "") catch {};
            }
        }
        if (!self.outcome_set) self.setOutcome(.unknown, "response failed") catch {};
        self.finish();
    }
};

const DeadlineTarget = union(enum) {
    operation: *Operation,
    client_stream: *ClientStreamState,
    tls_handshake: *Impl,
    reconnect: *Impl,
};

const DeadlineEntry = struct {
    expires_at_ns: u64,
    target: DeadlineTarget,
};

fn deadlineTargetIndex(target: DeadlineTarget) *?usize {
    return switch (target) {
        .operation => |operation| &operation.deadline_heap_index,
        .client_stream => |client_stream| &client_stream.deadline_heap_index,
        .tls_handshake => |impl| &impl.deadline_heap_index,
        .reconnect => |impl| &impl.reconnect_heap_index,
    };
}

fn deadlineTargetsEqual(a: DeadlineTarget, b: DeadlineTarget) bool {
    return switch (a) {
        .operation => |operation| switch (b) {
            .operation => |other| operation == other,
            else => false,
        },
        .client_stream => |client_stream| switch (b) {
            .client_stream => |other| client_stream == other,
            else => false,
        },
        .tls_handshake => |impl| switch (b) {
            .tls_handshake => |other| impl == other,
            else => false,
        },
        .reconnect => |impl| switch (b) {
            .reconnect => |other| impl == other,
            else => false,
        },
    };
}

fn deadlineHeapSwap(impl: *Impl, a: usize, b: usize) void {
    if (a == b) return;
    std.mem.swap(DeadlineEntry, &impl.deadline_heap.items[a], &impl.deadline_heap.items[b]);
    deadlineTargetIndex(impl.deadline_heap.items[a].target).* = a;
    deadlineTargetIndex(impl.deadline_heap.items[b].target).* = b;
}

fn deadlineHeapSiftUp(impl: *Impl, start: usize) usize {
    var index = start;
    while (index != 0) {
        const parent = (index - 1) / 2;
        if (impl.deadline_heap.items[parent].expires_at_ns <= impl.deadline_heap.items[index].expires_at_ns) break;
        deadlineHeapSwap(impl, parent, index);
        index = parent;
    }
    return index;
}

fn deadlineHeapSiftDown(impl: *Impl, start: usize) usize {
    var index = start;
    while (true) {
        const left = index * 2 + 1;
        if (left >= impl.deadline_heap.items.len) break;
        const right = left + 1;
        const child = if (right < impl.deadline_heap.items.len and
            impl.deadline_heap.items[right].expires_at_ns < impl.deadline_heap.items[left].expires_at_ns)
            right
        else
            left;
        if (impl.deadline_heap.items[index].expires_at_ns <= impl.deadline_heap.items[child].expires_at_ns) break;
        deadlineHeapSwap(impl, index, child);
        index = child;
    }
    return index;
}

fn deadlineHeapInsertOrUpdate(impl: *Impl, target: DeadlineTarget, expires_at_ns: u64) !void {
    const target_index = deadlineTargetIndex(target);
    if (target_index.*) |index| {
        std.debug.assert(index < impl.deadline_heap.items.len);
        std.debug.assert(deadlineTargetsEqual(impl.deadline_heap.items[index].target, target));
        const previous = impl.deadline_heap.items[index].expires_at_ns;
        impl.deadline_heap.items[index].expires_at_ns = expires_at_ns;
        if (expires_at_ns < previous) {
            _ = deadlineHeapSiftUp(impl, index);
        } else if (expires_at_ns > previous) {
            _ = deadlineHeapSiftDown(impl, index);
        }
        return;
    }

    try impl.deadline_heap.append(impl.allocator, .{
        .expires_at_ns = expires_at_ns,
        .target = target,
    });
    const index = impl.deadline_heap.items.len - 1;
    target_index.* = index;
    _ = deadlineHeapSiftUp(impl, index);
}

fn deadlineHeapRemove(impl: *Impl, target: DeadlineTarget) bool {
    const target_index = deadlineTargetIndex(target);
    const index = target_index.* orelse return false;
    std.debug.assert(index < impl.deadline_heap.items.len);
    std.debug.assert(deadlineTargetsEqual(impl.deadline_heap.items[index].target, target));

    const removed = impl.deadline_heap.items[index];
    const replacement = impl.deadline_heap.pop().?;
    deadlineTargetIndex(removed.target).* = null;
    if (index < impl.deadline_heap.items.len) {
        impl.deadline_heap.items[index] = replacement;
        deadlineTargetIndex(replacement.target).* = index;
        if (index != 0 and impl.deadline_heap.items[index].expires_at_ns <
            impl.deadline_heap.items[(index - 1) / 2].expires_at_ns)
        {
            _ = deadlineHeapSiftUp(impl, index);
        } else {
            _ = deadlineHeapSiftDown(impl, index);
        }
    }
    return true;
}

fn deadlineHeapPeek(impl: *const Impl) ?DeadlineEntry {
    if (impl.deadline_heap.items.len == 0) return null;
    return impl.deadline_heap.items[0];
}

fn deadlineHeapPop(impl: *Impl) ?DeadlineEntry {
    const entry = deadlineHeapPeek(impl) orelse return null;
    std.debug.assert(deadlineHeapRemove(impl, entry.target));
    return entry;
}

fn appendWaitingOperation(impl: *Impl, operation: *Operation) void {
    std.debug.assert(!operation.waiting_queued);
    std.debug.assert(operation.waiting_prev == null);
    std.debug.assert(operation.waiting_next == null);
    operation.waiting_queued = true;
    operation.waiting_prev = impl.waiting_operation_tail;
    if (impl.waiting_operation_tail) |tail| {
        tail.waiting_next = operation;
    } else {
        impl.waiting_operation_head = operation;
    }
    impl.waiting_operation_tail = operation;
}

fn removeWaitingOperation(impl: *Impl, operation: *Operation) bool {
    if (!operation.waiting_queued) return false;
    if (operation.waiting_prev) |previous| {
        previous.waiting_next = operation.waiting_next;
    } else {
        std.debug.assert(impl.waiting_operation_head == operation);
        impl.waiting_operation_head = operation.waiting_next;
    }
    if (operation.waiting_next) |next| {
        next.waiting_prev = operation.waiting_prev;
    } else {
        std.debug.assert(impl.waiting_operation_tail == operation);
        impl.waiting_operation_tail = operation.waiting_prev;
    }
    operation.waiting_queued = false;
    operation.waiting_prev = null;
    operation.waiting_next = null;
    return true;
}

fn popWaitingOperation(impl: *Impl) ?*Operation {
    const operation = impl.waiting_operation_head orelse return null;
    std.debug.assert(removeWaitingOperation(impl, operation));
    return operation;
}

fn removeOperationDeadline(impl: *Impl, operation: *Operation) void {
    _ = deadlineHeapRemove(impl, .{ .operation = operation });
}

fn removeStreamDeadline(impl: *Impl, client_stream: *ClientStreamState) void {
    _ = deadlineHeapRemove(impl, .{ .client_stream = client_stream });
}

fn clearTlsHandshakeDeadline(impl: *Impl) void {
    _ = deadlineHeapRemove(impl, .{ .tls_handshake = impl });
    impl.tls_handshake_deadline_ns = null;
}

fn clearReconnectDeadline(impl: *Impl) void {
    _ = deadlineHeapRemove(impl, .{ .reconnect = impl });
    impl.reconnect_deadline_ns = null;
}

const WriteRequest = struct {
    request: transport.WriteRequest = undefined,
    impl: *Impl,
    bytes: []u8,
    generation: usize,
    free_next: ?*WriteRequest = null,
    in_pool: bool = false,
};

fn acquireWriteRequest(impl: *Impl, bytes: []u8) !*WriteRequest {
    const write = if (impl.write_request_pool_head) |pooled| pooled else try impl.allocator.create(WriteRequest);
    if (impl.write_request_pool_head != null) {
        std.debug.assert(write.in_pool);
        std.debug.assert(impl.write_request_pool_count > 0);
        impl.write_request_pool_head = write.free_next;
        impl.write_request_pool_count -= 1;
    }
    write.* = .{
        .request = .{ .full_write_buffer = .{ .slice = &.{} } },
        .impl = impl,
        .bytes = bytes,
        .generation = impl.connection_generation.load(.monotonic),
    };
    return write;
}

fn releaseWriteRequest(impl: *Impl, write: *WriteRequest) void {
    std.debug.assert(write.impl == impl);
    std.debug.assert(!write.in_pool);
    std.debug.assert(!impl.writes.contains(write));
    std.debug.assert(!isWriteRequestQueued(impl, write));
    std.debug.assert(write.request.completion.state() == .dead);
    write.bytes = &.{};
    write.free_next = impl.write_request_pool_head;
    write.in_pool = true;
    impl.write_request_pool_head = write;
    impl.write_request_pool_count += 1;
}

fn drainWriteRequestPool(impl: *Impl) void {
    std.debug.assert(impl.writes.count() == 0);
    std.debug.assert(impl.write_queue.head == null);
    var count: usize = 0;
    var current = impl.write_request_pool_head;
    while (current) |write| {
        std.debug.assert(write.in_pool);
        std.debug.assert(!impl.writes.contains(write));
        std.debug.assert(write.request.completion.state() == .dead);
        count += 1;
        std.debug.assert(count <= impl.write_request_pool_count);
        current = write.free_next;
    }
    std.debug.assert(count == impl.write_request_pool_count);

    while (impl.write_request_pool_head) |write| {
        impl.write_request_pool_head = write.free_next;
        impl.write_request_pool_count -= 1;
        impl.allocator.destroy(write);
    }
    std.debug.assert(impl.write_request_pool_count == 0);
}

fn isWriteRequestQueued(impl: *const Impl, write: *const WriteRequest) bool {
    var current = impl.write_queue.head;
    while (current) |request| : (current = request.next) {
        if (request == &write.request) return true;
    }
    return false;
}

const CleartextWriteBatch = struct {
    bytes: std.ArrayList(u8) = .empty,

    fn deinit(self: *CleartextWriteBatch, allocator: std.mem.Allocator) void {
        self.bytes.deinit(allocator);
    }

    fn pendingBytes(self: *const CleartextWriteBatch) usize {
        return self.bytes.items.len;
    }

    fn append(
        self: *CleartextWriteBatch,
        allocator: std.mem.Allocator,
        chunk: []const u8,
        target: usize,
    ) !?[]u8 {
        var completed: ?[]u8 = null;
        if (self.bytes.items.len != 0 and
            (self.bytes.items.len >= target or chunk.len > target - self.bytes.items.len))
        {
            completed = (try self.take(allocator)).?;
        }
        errdefer if (completed) |owned| allocator.free(owned);
        try self.bytes.appendSlice(allocator, chunk);
        return completed;
    }

    fn ready(self: *const CleartextWriteBatch, target: usize) bool {
        return self.bytes.items.len >= target;
    }

    fn take(self: *CleartextWriteBatch, allocator: std.mem.Allocator) !?[]u8 {
        if (self.bytes.items.len == 0) return null;
        return try self.bytes.toOwnedSlice(allocator);
    }
};

fn runLoop(impl: *Impl) void {
    impl.loop = transport.initLoop() catch {
        impl.logger.write(.err, "channel event loop initialization failed target={s}", .{impl.authority});
        impl.signalStartup(false);
        impl.markStopped();
        return;
    };
    impl.loop_initialized = true;
    impl.async_handle.wait(&impl.loop, &impl.async_completion, Impl, impl, onAsync);
    if (impl.reconnect_options) |options| {
        if (options.allow_initial_offline) impl.signalStartup(true);
    }
    startConnection(impl) catch {
        scheduleReconnect(impl, "connection failed");
    };
    impl.loop.run(.until_done) catch |err| {
        impl.logger.write(.err, "channel event loop failed target={s} error={s}", .{ impl.authority, @errorName(err) });
        beginStop(impl, "event loop failed");
        impl.loop.run(.until_done) catch @panic("event loop failed while stopping");
    };
    std.debug.assert(impl.writes.count() == 0);
    std.debug.assert(impl.write_queue.head == null);
    clearTlsConnection(impl);
    if (impl.session) |session| c.nghttp2_session_del(session);
    impl.session = null;
    impl.loop.deinit();
    impl.loop_initialized = false;
    // The request must be released before Channel.deinit destroys the wakeup handle.
    clearResolvedAddresses(impl);
    std.debug.assert(impl.connect_race == null);
    std.debug.assert(impl.deadline_heap.items.len == 0);
    std.debug.assert(impl.deadline_heap_index == null);
    std.debug.assert(impl.reconnect_heap_index == null);
    std.debug.assert(impl.waiting_operation_head == null);
    std.debug.assert(impl.waiting_operation_tail == null);
    impl.markStopped();
}

fn startConnection(impl: *Impl) !void {
    if (impl.race_ready) {
        impl.race_ready = false;
        impl.connection_state = .connecting;
        impl.next_address = impl.resolved_addresses.len;
        const race = try connect_race.Race.create(impl.allocator, &impl.loop, impl.resolved_addresses, impl, onRaceComplete, onRaceAttempt);
        impl.connect_race = race;
        if (comptime builtin.is_test) race.stall_first = impl.test_observer.stall_first_candidate;
        race.start();
        return;
    }
    const tcp = while (true) {
        const address = impl.literal_address orelse address: {
            switch (impl.resolve_state) {
                .idle => {
                    impl.resolve_request = try resolver.submit(impl.host, impl.port, impl, onResolverAnswer);
                    impl.resolve_state = .pending;
                    impl.connection_state = .resolving;
                    return;
                },
                .pending => return,
                .ready => {},
                .failed, .cancelled => return error.ConnectionFailed,
            }
            if (impl.next_address >= impl.resolved_addresses.len) return error.ConnectionFailed;
            const candidate = impl.resolved_addresses[impl.next_address];
            impl.next_address += 1;
            break :address candidate;
        };
        const socket = initCandidateSocket(impl, address) catch |err| {
            // A host may resolve to a family unavailable on this machine.
            // Try remaining candidates before abandoning this resolution round.
            if (impl.literal_address != null or impl.next_address >= impl.resolved_addresses.len) return err;
            continue;
        };
        break .{ .socket = socket, .address = address };
    };
    prepareConnection(impl, tcp.socket) catch {
        beginStop(impl, "connection setup failed");
        return;
    };
    impl.connect_active = true;
    impl.recordTcpConnectAttempt();
    impl.tcp.connect(&impl.loop, &impl.connect_completion, tcp.address, Impl, impl, onConnect);
    observeTestIo(impl);
}

fn prepareConnection(impl: *Impl, tcp: xev.TCP) !void {
    impl.tcp = tcp;
    impl.tcp_initialized = true;
    impl.close_submitted = false;
    impl.close_completed = false;
    impl.connected = false;
    impl.connection_state = .connecting;
    _ = impl.connection_generation.fetchAdd(1, .monotonic);

    try initializeSession(impl);
    if (comptime build_options.tls) {
        if (impl.tls_config) |config| {
            // SNI and certificate names carry no trailing dot (RFC 6066); the resolver keeps it.
            const target_name = std.mem.trimEnd(u8, impl.host, ".");
            impl.tls_session = try tls_record.Session.create(impl.allocator, config, impl.tls_server_name orelse target_name);
        }
    }
}

fn onRaceAttempt(context: ?*anyopaque) bool {
    const impl: *Impl = @ptrCast(@alignCast(context.?));
    impl.recordTcpConnectAttempt();
    if (comptime builtin.is_test) impl.test_observer.race_started.store(true, .release);
    return impl.tcp_attempt == .initial;
}

fn onRaceComplete(context: ?*anyopaque, result: connect_race.Result) void {
    const impl: *Impl = @ptrCast(@alignCast(context.?));
    impl.connect_race = null;
    switch (result) {
        .connected => |winner| {
            impl.tcp_attempt = if (winner.initial) .initial else .subsequent;
            // Keep the other candidates available for the existing sequential
            // fallback if TLS rejects the TCP winner. No RPC has been sent yet.
            for (impl.resolved_addresses, 0..) |address, index| {
                if (std.meta.eql(address, winner.address)) {
                    std.mem.copyBackwards(std.Io.net.IpAddress, impl.resolved_addresses[1 .. index + 1], impl.resolved_addresses[0..index]);
                    impl.resolved_addresses[0] = winner.address;
                    impl.next_address = 1;
                    break;
                }
            }
            prepareConnection(impl, winner.tcp) catch {
                beginStop(impl, "connection setup failed");
                return;
            };
            _ = onConnect(impl, &impl.loop, &impl.connect_completion, winner.tcp, {});
        },
        .failed => scheduleReconnect(impl, "connection failed"),
        .cancelled => submitCloseIfReady(impl, &impl.loop),
    }
}

fn initCandidateSocket(impl: *Impl, address: std.Io.net.IpAddress) !xev.TCP {
    if (comptime builtin.is_test) {
        if (impl.test_observer.fail_socket_init) {
            impl.test_observer.fail_socket_init = false;
            return error.AddressFamilyNotSupported;
        }
    }
    return transport.initTcp(address);
}

/// Runs on a resolver thread under its lock: only wakes the loop, which collects
/// the answer in `collectResolution`.
fn onResolverAnswer(context: ?*anyopaque) void {
    const impl: *Impl = @ptrCast(@alignCast(context.?));
    impl.async_handle.notify() catch @panic("resolver wakeup failed");
}

fn collectResolution(impl: *Impl) void {
    const request = impl.resolve_request orelse return;
    const outcome = request.poll() orelse return;
    request.release();
    impl.resolve_request = null;
    switch (outcome) {
        .addresses => |answer| {
            const addresses = impl.allocator.dupe(std.Io.net.IpAddress, answer.slice()) catch {
                impl.resolve_state = .failed;
                return;
            };
            if (impl.resolved_addresses.len != 0) impl.allocator.free(impl.resolved_addresses);
            impl.resolved_addresses = addresses;
            impl.next_address = 0;
            impl.resolve_state = .ready;
            impl.race_ready = true;
        },
        .failed => |code| {
            impl.logger.write(.warn, "channel name resolution failed target={s} code={d}", .{ impl.authority, code });
            impl.resolve_state = .failed;
        },
    }
}

fn continueResolvedConnection(impl: *Impl) void {
    if (impl.connection_state != .resolving) return;
    switch (impl.resolve_state) {
        .pending, .idle => return,
        .ready => startConnection(impl) catch {
            scheduleReconnect(impl, "name resolution failed");
        },
        .failed, .cancelled => {
            scheduleReconnect(impl, "name resolution failed");
        },
    }
}

/// Ends the current resolution round; a pending lookup is abandoned, not awaited.
fn clearResolvedAddresses(impl: *Impl) void {
    if (impl.resolve_request) |request| request.release();
    impl.resolve_request = null;
    if (impl.resolved_addresses.len != 0) impl.allocator.free(impl.resolved_addresses);
    impl.resolved_addresses = &.{};
    impl.next_address = 0;
    impl.resolve_state = .idle;
    impl.race_ready = false;
}

fn initializeSession(impl: *Impl) !void {
    var callbacks: ?*c.nghttp2_session_callbacks = null;
    if (c.nghttp2_session_callbacks_new(&callbacks) != 0) return error.OutOfMemory;
    defer c.nghttp2_session_callbacks_del(callbacks);
    var options: ?*c.nghttp2_option = null;
    if (c.nghttp2_option_new(&options) != 0) return error.OutOfMemory;
    defer c.nghttp2_option_del(options);
    c.nghttp2_option_set_no_auto_window_update(options, 1);
    c.nghttp2_session_callbacks_set_on_begin_headers_callback(callbacks, onBeginHeaders);
    c.nghttp2_session_callbacks_set_on_header_callback(callbacks, onHeader);
    c.nghttp2_session_callbacks_set_on_invalid_header_callback(callbacks, onInvalidHeader);
    c.nghttp2_session_callbacks_set_on_data_chunk_recv_callback(callbacks, onDataChunk);
    c.nghttp2_session_callbacks_set_on_frame_recv_callback(callbacks, onFrameReceived);
    c.nghttp2_session_callbacks_set_on_stream_close_callback(callbacks, onStreamClose);
    c.nghttp2_session_callbacks_set_send_data_callback(callbacks, sendRequestData);
    if (c.nghttp2_session_client_new2(&impl.session, callbacks, impl, options) != 0) return error.OutOfMemory;
    const settings = [_]c.nghttp2_settings_entry{
        .{
            .settings_id = c.NGHTTP2_SETTINGS_INITIAL_WINDOW_SIZE,
            .value = impl.initial_stream_window_size,
        },
        .{
            .settings_id = c.NGHTTP2_SETTINGS_MAX_HEADER_LIST_SIZE,
            .value = impl.max_response_header_list_size,
        },
    };
    if (c.nghttp2_submit_settings(impl.session, c.NGHTTP2_FLAG_NONE, &settings, settings.len) != 0) {
        return error.NativeFailure;
    }
}

fn onConnect(impl_: ?*Impl, loop: *xev.Loop, _: *xev.Completion, _: xev.TCP, result: xev.ConnectError!void) xev.CallbackAction {
    const impl = impl_.?;
    impl.connect_active = false;
    defer submitCloseIfReady(impl, loop);
    result catch {
        if (impl.literal_address != null) {
            handleTransportFailure(impl, "connection failed");
        } else {
            // The next resolved candidate is tried once the socket is closed.
            if (impl.session) |session| c.nghttp2_session_del(session);
            impl.session = null;
            clearTlsConnection(impl);
            impl.serialized_allocator.operational.setConnectionActive(false);
            impl.connection_state = .closing;
        }
        return .disarm;
    };
    socket_options.enableTcpNoDelay(transport.tcpFd(impl.tcp)) catch {
        handleTransportFailure(impl, "connection failed");
        return .disarm;
    };
    socket_options.disableSigpipe(transport.tcpFd(impl.tcp)) catch {
        handleTransportFailure(impl, "connection failed");
        return .disarm;
    };
    impl.mutex.lockUncancelable(syncIo());
    const stopping = impl.state == .stopping or impl.state == .stopped;
    impl.mutex.unlock(syncIo());
    if (stopping) {
        beginStop(impl, "channel closed");
        return .disarm;
    }
    impl.connected = true;
    _ = impl.connect_count.fetchAdd(1, .monotonic);
    impl.read_active = true;
    impl.tcp.read(&impl.loop, &impl.read_completion, .{ .slice = &impl.read_buffer }, Impl, impl, onRead);
    if (impl.tls_session != null) {
        impl.connection_state = .handshaking;
        const handshake_deadline = nowNs() +| impl.tls_handshake_timeout_ns;
        deadlineHeapInsertOrUpdate(impl, .{ .tls_handshake = impl }, handshake_deadline) catch {
            handleTransportFailure(impl, "TLS handshake failed");
            return .disarm;
        };
        impl.tls_handshake_deadline_ns = handshake_deadline;
        driveTlsHandshake(impl) catch {
            handleTransportFailure(impl, "TLS handshake failed");
        };
        scheduleDeadlineTimer(impl);
        return .disarm;
    }
    activateConnection(impl) catch {
        handleTransportFailure(impl, "connection failed");
    };
    return .disarm;
}

fn activateConnection(impl: *Impl) !void {
    clearTlsHandshakeDeadline(impl);
    clearReconnectDeadline(impl);
    clearResolvedAddresses(impl);
    impl.connection_state = .active;
    try flush(impl);
    impl.mutex.lockUncancelable(syncIo());
    impl.accepting_streams = true;
    impl.mutex.unlock(syncIo());
    impl.recordConnectionActivation();
    impl.ever_active = true;
    impl.logger.write(.info, "channel connected target={s}", .{impl.authority});
    impl.reconnect_backoff_pending_reset = impl.reconnect_attempt != 0;
    impl.signalStartup(true);
    processPending(impl);
}

fn onAsync(impl_: ?*Impl, _: *xev.Loop, _: *xev.Completion, result: xev.Async.WaitError!void) xev.CallbackAction {
    const impl = impl_.?;
    impl.write_wake_queued = false;
    result catch {
        beginStop(impl, "channel wakeup failed");
        return .disarm;
    };
    observeTestIo(impl);
    impl.mutex.lockUncancelable(syncIo());
    impl.stream_wake_notify_pending = false;
    const stopping = impl.state == .stopping or impl.state == .stopped;
    impl.mutex.unlock(syncIo());
    if (stopping) {
        beginStop(impl, "channel closed");
        return .disarm;
    }
    processUnaryCancellations(impl) catch {
        beginStop(impl, "unary cancellation failed");
        return .disarm;
    };
    processStreamWakes(impl);
    processPending(impl);
    switch (impl.connection_state) {
        .resolving => {
            collectResolution(impl);
            continueResolvedConnection(impl);
            scheduleDeadlineTimer(impl);
        },
        .active => {},
        .draining => {
            if (impl.operations.count() == 0 and impl.streams.count() == 0) beginReconnect(impl);
            scheduleDeadlineTimer(impl);
        },
        .handshaking => {
            if (impl.tls_handshake_needs_write) {
                driveTlsHandshake(impl) catch handleTransportFailure(impl, "TLS handshake failed");
            }
            scheduleDeadlineTimer(impl);
        },
        .connecting, .backing_off, .closing => scheduleDeadlineTimer(impl),
    }
    return .rearm;
}

fn processPending(impl: *Impl) void {
    var pending: std.ArrayList(*Operation) = .empty;
    impl.mutex.lockUncancelable(syncIo());
    std.mem.swap(std.ArrayList(*Operation), &pending, &impl.pending);
    impl.mutex.unlock(syncIo());
    defer pending.deinit(impl.allocator);

    for (pending.items, 0..) |operation, index| {
        pending.items[index] = undefined;
        if (unaryCancelled(operation)) {
            operation.setStaticOutcome(.cancelled, "call cancelled");
            operation.finish();
            continue;
        }
        appendWaitingOperation(impl, operation);
        if (operation.deadline_ns) |deadline| {
            deadlineHeapInsertOrUpdate(impl, .{ .operation = operation }, deadline) catch {
                std.debug.assert(removeWaitingOperation(impl, operation));
                operation.setOutcome(.unavailable, "request submission failed") catch {};
                operation.finish();
                continue;
            };
        }
    }

    processUnaryCancellations(impl) catch {
        handleTransportFailure(impl, "unary cancellation failed");
        return;
    };

    if (impl.connection_state != .active) {
        scheduleDeadlineTimer(impl);
        return;
    }

    var now: ?u64 = null;
    while (popWaitingOperation(impl)) |operation| {
        if (unaryCancelled(operation)) {
            removeOperationDeadline(impl, operation);
            operation.setStaticOutcome(.cancelled, "call cancelled");
            operation.finish();
            continue;
        }
        if (operation.deadline_ns) |deadline| {
            const current = cachedNow(&now);
            if (deadline <= current) {
                removeOperationDeadline(impl, operation);
                operation.deadline_expired = true;
                operation.setOutcome(.deadline_exceeded, "deadline exceeded") catch {};
                operation.finish();
                continue;
            }
            operation.timeout_header_len = deadline_wire.formatTimeout(
                &operation.timeout_header,
                deadline - current,
            ).len;
        }
        operation.endOperationalPending();
        submitOperation(impl, operation) catch {
            removeOperationDeadline(impl, operation);
            operation.setOutcome(.unavailable, "request submission failed") catch {};
            operation.finish();
            continue;
        };
    }
    flush(impl) catch {
        handleTransportFailure(impl, "connection failed");
        return;
    };
    scheduleDeadlineTimer(impl);
}

fn popStreamWake(impl: *Impl) ?*ClientStreamState {
    impl.mutex.lockUncancelable(syncIo());
    defer impl.mutex.unlock(syncIo());
    const client_stream = impl.stream_wake_head orelse return null;
    impl.stream_wake_head = client_stream.wake_next;
    if (impl.stream_wake_head == null) impl.stream_wake_tail = null;
    client_stream.wake_queued = false;
    client_stream.wake_next = null;
    return client_stream;
}

fn processStreamWakes(impl: *Impl) void {
    var now: ?u64 = null;
    while (popStreamWake(impl)) |client_stream| {
        if (client_stream.stream_id < 0) {
            if (client_stream.deadline_ns) |deadline| {
                deadlineHeapInsertOrUpdate(impl, .{ .client_stream = client_stream }, deadline) catch {
                    terminalizeStream(client_stream, .init(.unavailable, "stream submission failed"));
                    releaseStreamLoopOwnership(client_stream);
                    continue;
                };
            }
            client_stream.mutex.lockUncancelable(syncIo());
            const canceled = client_stream.cancel_requested or client_stream.app_released;
            client_stream.mutex.unlock(syncIo());
            if (canceled) {
                terminalizeStream(client_stream, .init(.cancelled, "stream cancelled"));
                releaseStreamLoopOwnership(client_stream);
                continue;
            }
            if (client_stream.deadline_ns) |deadline| {
                const current = cachedNow(&now);
                if (deadline <= current) {
                    client_stream.deadline_expired = true;
                    terminalizeStream(client_stream, .init(.deadline_exceeded, "deadline exceeded"));
                    releaseStreamLoopOwnership(client_stream);
                    continue;
                }
                client_stream.timeout_header_len = deadline_wire.formatTimeout(
                    &client_stream.timeout_header,
                    deadline - current,
                ).len;
            }
            if (impl.connection_state != .active) {
                terminalizeStream(client_stream, .init(.unavailable, "connection is unavailable"));
                releaseStreamLoopOwnership(client_stream);
                continue;
            }
            submitClientStream(impl, client_stream) catch {
                terminalizeStream(client_stream, .init(.unavailable, "stream submission failed"));
                releaseStreamLoopOwnership(client_stream);
                continue;
            };
        }
        processClientStreamCommands(client_stream) catch {
            handleTransportFailure(impl, "stream command failed");
            return;
        };
    }
    if (impl.connected and (impl.connection_state == .active or impl.connection_state == .draining)) flush(impl) catch {
        handleTransportFailure(impl, "connection failed");
        return;
    };
    scheduleDeadlineTimer(impl);
}

fn submitClientStream(impl: *Impl, client_stream: *ClientStreamState) !void {
    try impl.streams.ensureUnusedCapacity(impl.allocator, 1);
    var headers: HeaderBuilder = .{};
    defer headers.deinit(impl.allocator);
    var encoded_values: EncodedValueBuilder = .{};
    defer {
        for (encoded_values.items()) |value| value.deinit(impl.allocator);
        encoded_values.deinit(impl.allocator);
    }
    try headers.append(impl.allocator, nativeHeader(":method", "POST"));
    try headers.append(impl.allocator, nativeHeader(":scheme", if (impl.tls_config != null) "https" else "http"));
    try headers.append(impl.allocator, nativeHeader(":path", client_stream.path));
    try headers.append(impl.allocator, nativeHeader(":authority", impl.authority));
    try headers.append(impl.allocator, nativeHeader("content-type", "application/grpc"));
    try headers.append(impl.allocator, nativeHeader("te", "trailers"));
    try headers.append(impl.allocator, nativeHeader("grpc-encoding", client_stream.request_compression.name()));
    try headers.append(impl.allocator, nativeHeader("grpc-accept-encoding", "identity,gzip"));
    try headers.append(impl.allocator, nativeHeader("user-agent", impl.user_agent));
    if (client_stream.timeout_header_len != 0) {
        try headers.append(impl.allocator, nativeHeader(
            "grpc-timeout",
            client_stream.timeout_header[0..client_stream.timeout_header_len],
        ));
    }
    for (client_stream.request_metadata.items()) |entry| {
        try appendMetadataHeader(&headers, &encoded_values, impl.allocator, entry);
    }

    var provider: c.nghttp2_data_provider2 = .{
        .source = .{ .ptr = client_stream },
        .read_callback = readClientStreamData,
    };
    const stream_id = c.nghttp2_submit_request2(
        impl.session,
        null,
        headers.items().ptr,
        headers.items().len,
        &provider,
        client_stream,
    );
    if (stream_id < 0) return error.NativeFailure;
    client_stream.stream_id = stream_id;
    impl.streams.putAssumeCapacity(stream_id, client_stream);
}

fn processClientStreamCommands(client_stream: *ClientStreamState) !void {
    const impl = client_stream.impl orelse return;
    client_stream.mutex.lockUncancelable(syncIo());
    const app_released = client_stream.app_released;
    const cancel_requested = client_stream.cancel_requested or app_released;
    const should_resume_data = client_stream.provider_deferred and
        (client_stream.outbound_head < client_stream.outbound.items.len or !client_stream.send_open);
    const resume_receive = client_stream.resume_requested;
    client_stream.resume_requested = false;
    if (should_resume_data) client_stream.provider_deferred = false;
    client_stream.mutex.unlock(syncIo());

    if (cancel_requested) removeStreamDeadline(impl, client_stream);

    if (client_stream.transport_closed) {
        if (cancel_requested) {
            terminalizeStream(client_stream, .init(.cancelled, "stream cancelled"));
            releaseStreamLoopOwnership(client_stream);
        } else if (resume_receive) {
            try deliverInboundMessages(client_stream);
        }
        return;
    }

    if (cancel_requested and !client_stream.rst_submitted) {
        if (!app_released) setForcedStreamStatus(client_stream, .init(.cancelled, "stream cancelled"));
        if (submitCancellationReset(impl, client_stream.stream_id) != 0) return error.NativeFailure;
        client_stream.rst_submitted = true;
    }
    if (should_resume_data and !client_stream.rst_submitted) {
        if (c.nghttp2_session_resume_data(impl.session, client_stream.stream_id) != 0) {
            return error.NativeFailure;
        }
    }
    if (resume_receive and !client_stream.rst_submitted) {
        try deliverInboundMessages(client_stream);
        if (canReturnDeferredStreamCredit(
            client_stream.receive_paused,
            client_stream.transport_closed,
        ) and client_stream.deferred_stream_credit != 0) {
            if (c.nghttp2_session_consume_stream(
                impl.session,
                client_stream.stream_id,
                client_stream.deferred_stream_credit,
            ) != 0) return error.NativeFailure;
            client_stream.deferred_stream_credit = 0;
        }
    }
}

fn readClientStreamData(
    _: ?*c.nghttp2_session,
    _: i32,
    output: [*c]u8,
    output_length: usize,
    data_flags: ?*u32,
    source: ?*c.nghttp2_data_source,
    _: ?*anyopaque,
) callconv(.c) c.nghttp2_ssize {
    const client_stream: *ClientStreamState = @ptrCast(@alignCast(source.?.*.ptr.?));
    client_stream.mutex.lockUncancelable(syncIo());
    if (client_stream.outbound_head == client_stream.outbound.items.len) {
        if (!client_stream.send_open) {
            client_stream.provider_eof = true;
            data_flags.?.* |= c.NGHTTP2_DATA_FLAG_EOF;
            client_stream.mutex.unlock(syncIo());
            return 0;
        }
        client_stream.provider_deferred = true;
        client_stream.mutex.unlock(syncIo());
        return c.NGHTTP2_ERR_DEFERRED;
    }

    var item = &client_stream.outbound.items[client_stream.outbound_head];
    const remaining = item.frame_bytes[item.offset..];
    const length = @min(remaining.len, output_length);
    @memcpy(output[0..length], remaining[0..length]);
    item.offset += length;
    var notify_writable = false;
    if (item.offset == item.frame_bytes.len) {
        client_stream.outbound_buffered -= item.frame_bytes.len;
        client_stream.allocator_owner.operational.subtract("stream_outbound_bytes", item.frame_bytes.len);
        client_stream.allocator.free(item.frame_bytes);
        client_stream.outbound_head += 1;
        if (client_stream.outbound_head == client_stream.outbound.items.len) {
            client_stream.outbound.clearRetainingCapacity();
            client_stream.outbound_head = 0;
            if (!client_stream.send_open) {
                client_stream.provider_eof = true;
                data_flags.?.* |= c.NGHTTP2_DATA_FLAG_EOF;
            }
        }
        if (client_stream.backpressure_requested) {
            client_stream.backpressure_requested = false;
            notify_writable = true;
        }
    }
    const callbacks_enabled = client_stream.app_owned and !client_stream.app_released and !client_stream.terminal;
    client_stream.mutex.unlock(syncIo());
    if (notify_writable and callbacks_enabled) {
        invokeWritableCallback(client_stream);
    }
    return @intCast(length);
}

fn setForcedStreamStatus(client_stream: *ClientStreamState, value: status.Status) void {
    if (client_stream.forced_status == null) client_stream.forced_status = value;
}

fn callbacksEnabled(client_stream: *ClientStreamState) bool {
    client_stream.mutex.lockUncancelable(syncIo());
    defer client_stream.mutex.unlock(syncIo());
    return client_stream.app_owned and !client_stream.app_released and
        !client_stream.cancel_requested and !client_stream.terminal;
}

fn beginClientCallback(client_stream: *ClientStreamState) bool {
    client_stream.callback_mutex.lockUncancelable(syncIo());
    if (!callbacksEnabled(client_stream)) {
        client_stream.callback_mutex.unlock(syncIo());
        return false;
    }
    std.debug.assert(active_client_callback == null);
    active_client_callback = client_stream;
    return true;
}

fn endClientCallback(client_stream: *ClientStreamState) void {
    std.debug.assert(active_client_callback == client_stream);
    active_client_callback = null;
    client_stream.callback_mutex.unlock(syncIo());
}

fn beginTerminalCallback(client_stream: *ClientStreamState) bool {
    client_stream.callback_mutex.lockUncancelable(syncIo());
    client_stream.mutex.lockUncancelable(syncIo());
    const enabled = client_stream.app_owned and !client_stream.app_released;
    client_stream.mutex.unlock(syncIo());
    if (!enabled) {
        client_stream.callback_mutex.unlock(syncIo());
        return false;
    }
    std.debug.assert(active_client_callback == null);
    active_client_callback = client_stream;
    return true;
}

fn invokeWritableCallback(client_stream: *ClientStreamState) void {
    const callback = client_stream.callbacks.on_writable orelse return;
    if (!beginClientCallback(client_stream)) return;
    defer endClientCallback(client_stream);
    callback(client_stream.callbacks.context, client_stream.handle());
}

fn invokeHeadersCallback(client_stream: *ClientStreamState) void {
    const callback = client_stream.callbacks.on_headers orelse return;
    if (!beginClientCallback(client_stream)) return;
    defer endClientCallback(client_stream);
    callback(
        client_stream.callbacks.context,
        client_stream.handle(),
        &client_stream.initial_metadata,
    );
}

fn invokeMessageCallback(
    client_stream: *ClientStreamState,
    payload: []const u8,
    compression: Compression,
) ?stream.ReceiveAction {
    if (!beginClientCallback(client_stream)) return null;
    defer endClientCallback(client_stream);
    return client_stream.callbacks.on_message(
        client_stream.callbacks.context,
        client_stream.handle(),
        payload,
        compression,
    );
}

fn terminalizeStream(client_stream: *ClientStreamState, final_status: status.Status) void {
    if (client_stream.impl) |impl| removeStreamDeadline(impl, client_stream);
    client_stream.mutex.lockUncancelable(syncIo());
    if (client_stream.terminal) {
        client_stream.mutex.unlock(syncIo());
        return;
    }
    client_stream.terminal = true;
    if (client_stream.operational_active) {
        client_stream.operational_active = false;
        client_stream.allocator_owner.operational.terminal("active_streams", final_status.code);
    }
    const notify = client_stream.app_owned and !client_stream.app_released;
    client_stream.mutex.unlock(syncIo());
    if (notify) {
        if (!beginTerminalCallback(client_stream)) return;
        defer endClientCallback(client_stream);
        client_stream.callbacks.on_terminal(
            client_stream.callbacks.context,
            client_stream.handle(),
            final_status,
            &client_stream.trailing_metadata,
        );
    }
}

fn releaseStreamLoopOwnership(client_stream: *ClientStreamState) void {
    client_stream.mutex.lockUncancelable(syncIo());
    std.debug.assert(client_stream.loop_owned);
    const impl = client_stream.impl orelse unreachable;
    removeStreamDeadline(impl, client_stream);
    impl.mutex.lockUncancelable(syncIo());
    if (client_stream.wake_queued) removeStreamWake(impl, client_stream);
    _ = impl.stream_states.remove(client_stream);
    impl.mutex.unlock(syncIo());
    client_stream.loop_owned = false;
    client_stream.impl = null;
    const destroy = !client_stream.app_owned;
    client_stream.mutex.unlock(syncIo());
    if (destroy) {
        // Synchronize with an application release that still touches callback_mutex.
        client_stream.callback_mutex.lockUncancelable(syncIo());
        client_stream.callback_mutex.unlock(syncIo());
        client_stream.destroy();
    }
}

fn queueInboundMessage(client_stream: *ClientStreamState, decoded: frame.Decoder.DecodedMessage) !void {
    const buffered_size = std.math.add(usize, decoded.payload.len, frame.header_size) catch
        return error.BufferLimitExceeded;
    if (buffered_size > client_stream.limits.max_inbound_buffer_size -| client_stream.inbound_buffered) {
        return error.BufferLimitExceeded;
    }
    try client_stream.inbound.append(client_stream.allocator, .{
        .payload = decoded.payload,
        .compression = if (decoded.compressed) .gzip else .identity,
        .buffered_size = buffered_size,
    });
    client_stream.inbound_buffered += buffered_size;
    client_stream.allocator_owner.operational.add("stream_inbound_bytes", buffered_size);
}

fn decodeAvailableMessages(client_stream: *ClientStreamState) !void {
    while (try client_stream.decoder.nextMessage()) |decoded| {
        var owned = true;
        defer if (owned) client_stream.allocator.free(decoded.payload);
        if (!callbacksEnabled(client_stream)) continue;
        if (client_stream.receive_paused) {
            try queueInboundMessage(client_stream, decoded);
            owned = false;
            continue;
        }
        const action = invokeMessageCallback(
            client_stream,
            decoded.payload,
            if (decoded.compressed) .gzip else .identity,
        ) orelse continue;
        if (action == .pause) client_stream.receive_paused = true;
    }
}

fn deliverInboundMessages(client_stream: *ClientStreamState) !void {
    client_stream.receive_paused = false;
    while (client_stream.inbound_head < client_stream.inbound.items.len and
        !client_stream.receive_paused and callbacksEnabled(client_stream))
    {
        const item = client_stream.inbound.items[client_stream.inbound_head];
        client_stream.inbound_head += 1;
        client_stream.inbound_buffered -= item.buffered_size;
        client_stream.allocator_owner.operational.subtract("stream_inbound_bytes", item.buffered_size);
        const action = invokeMessageCallback(
            client_stream,
            item.payload,
            item.compression,
        ) orelse .continue_receiving;
        client_stream.allocator.free(item.payload);
        if (action == .pause) client_stream.receive_paused = true;
    }
    if (client_stream.inbound_head == client_stream.inbound.items.len) {
        client_stream.inbound.clearRetainingCapacity();
        client_stream.inbound_head = 0;
    }
    if (!client_stream.receive_paused) try decodeAvailableMessages(client_stream);
    if (client_stream.transport_closed and !client_stream.receive_paused and
        client_stream.inbound_head == client_stream.inbound.items.len)
    {
        finalizeClientStream(client_stream);
        releaseStreamLoopOwnership(client_stream);
    }
}

fn notifyRemoteEnd(client_stream: *ClientStreamState) void {
    if (!client_stream.remote_end_seen or client_stream.remote_end_called) return;
    client_stream.remote_end_called = true;
    const callback = client_stream.callbacks.on_remote_end orelse return;
    if (!beginClientCallback(client_stream)) return;
    defer endClientCallback(client_stream);
    callback(client_stream.callbacks.context, client_stream.handle());
}

fn finalizeClientStream(client_stream: *ClientStreamState) void {
    notifyRemoteEnd(client_stream);
    if (client_stream.forced_status) |forced| {
        terminalizeStream(client_stream, forced);
        return;
    }
    if (client_stream.stream_error != c.NGHTTP2_NO_ERROR) {
        terminalizeStream(client_stream, streamErrorStatus(client_stream.stream_error));
        return;
    }
    if (!client_stream.saw_response_headers) {
        terminalizeStream(client_stream, .init(.unknown, "missing response headers"));
    } else if (client_stream.http_status == null) {
        terminalizeStream(client_stream, .init(.unknown, "missing HTTP status"));
    } else if (client_stream.http_status.? != 200) {
        terminalizeStream(client_stream, .init(
            httpStatusCode(client_stream.http_status.?),
            "HTTP request failed",
        ));
    } else if (!client_stream.content_type_grpc) {
        terminalizeStream(client_stream, .init(.unknown, "invalid gRPC content-type"));
    } else if (client_stream.grpc_status == null) {
        terminalizeStream(client_stream, .init(.unknown, "missing grpc-status"));
    } else if (client_stream.response_encoding_invalid) {
        terminalizeStream(client_stream, .init(.unimplemented, "response compression is not supported"));
    } else if (client_stream.response_metadata_invalid) {
        terminalizeStream(client_stream, .init(.internal, "invalid response metadata"));
    } else if (client_stream.decoder.finish()) |_| {
        var decoded_message: ?[]u8 = null;
        defer if (decoded_message) |value| client_stream.allocator.free(value);
        if (client_stream.grpc_message) |encoded| {
            decoded_message = message.decode(client_stream.allocator, encoded) catch {
                terminalizeStream(client_stream, .init(.unknown, "invalid grpc-message"));
                return;
            };
        }
        terminalizeStream(client_stream, .init(
            status.Code.fromInt(client_stream.grpc_status.?),
            if (decoded_message) |value| value else "",
        ));
    } else |_| {
        terminalizeStream(client_stream, .init(.internal, "malformed streaming response"));
    }
}

fn submitOperation(impl: *Impl, operation: *Operation) !void {
    try impl.operations.ensureUnusedCapacity(impl.allocator, 1);
    var headers: HeaderBuilder = .{};
    defer headers.deinit(impl.allocator);
    var encoded_values: EncodedValueBuilder = .{};
    defer {
        for (encoded_values.items()) |value| value.deinit(impl.allocator);
        encoded_values.deinit(impl.allocator);
    }
    try headers.append(impl.allocator, nativeHeader(":method", "POST"));
    try headers.append(impl.allocator, nativeHeader(":scheme", if (impl.tls_config != null) "https" else "http"));
    try headers.append(impl.allocator, nativeHeader(":path", operation.path));
    try headers.append(impl.allocator, nativeHeader(":authority", impl.authority));
    try headers.append(impl.allocator, nativeHeader("content-type", "application/grpc"));
    try headers.append(impl.allocator, nativeHeader("te", "trailers"));
    try headers.append(impl.allocator, nativeHeader("grpc-encoding", operation.request_compression.name()));
    try headers.append(impl.allocator, nativeHeader("grpc-accept-encoding", "identity,gzip"));
    try headers.append(impl.allocator, nativeHeader("user-agent", impl.user_agent));
    if (operation.timeout_header_len != 0) {
        try headers.append(impl.allocator, nativeHeader("grpc-timeout", operation.timeout_header[0..operation.timeout_header_len]));
    }
    for (operation.request_metadata.items()) |entry| {
        try appendMetadataHeader(&headers, &encoded_values, impl.allocator, entry);
    }

    var provider: c.nghttp2_data_provider2 = .{
        .source = .{ .ptr = operation },
        .read_callback = readRequestData,
    };
    const stream_id = c.nghttp2_submit_request2(
        impl.session,
        null,
        headers.items().ptr,
        headers.items().len,
        &provider,
        operation,
    );
    if (stream_id < 0) return error.NativeFailure;
    operation.stream_id = stream_id;
    impl.operations.putAssumeCapacity(stream_id, operation);
    if (comptime builtin.is_test) impl.test_observer.operation_submitted.store(true, .release);
}

fn readRequestData(
    _: ?*c.nghttp2_session,
    _: i32,
    output: [*c]u8,
    output_length: usize,
    data_flags: ?*u32,
    source: ?*c.nghttp2_data_source,
    _: ?*anyopaque,
) callconv(.c) c.nghttp2_ssize {
    const operation: *Operation = @ptrCast(@alignCast(source.?.*.ptr.?));
    const remaining = operation.request_frame[operation.request_offset..];
    var length = @min(remaining.len, output_length);
    if (operation.impl.tls_send_batch != null) {
        // Leave room for the HTTP/2 header in a record-sized DATA frame.
        length = @min(length, 16 * 1024 - 9);
        data_flags.?.* |= c.NGHTTP2_DATA_FLAG_NO_COPY;
    } else {
        @memcpy(output[0..length], remaining[0..length]);
    }
    operation.request_offset += length;
    if (operation.request_offset == operation.request_frame.len) data_flags.?.* |= c.NGHTTP2_DATA_FLAG_EOF;
    return @intCast(length);
}

fn sendRequestData(
    _: ?*c.nghttp2_session,
    outgoing: ?*c.nghttp2_frame,
    header: [*c]const u8,
    length: usize,
    source: ?*c.nghttp2_data_source,
    _: ?*anyopaque,
) callconv(.c) c_int {
    const operation: *Operation = @ptrCast(@alignCast(source.?.*.ptr.?));
    const batch = operation.impl.tls_send_batch orelse return c.NGHTTP2_ERR_CALLBACK_FAILURE;
    // No outgoing padding callback is installed.
    std.debug.assert(outgoing.?.data.padlen == 0);
    batch.ensureUnusedCapacity(operation.impl.allocator, 9 + length) catch return c.NGHTTP2_ERR_CALLBACK_FAILURE;
    batch.appendSliceAssumeCapacity(header[0..9]);
    batch.appendSliceAssumeCapacity(operation.request_frame[operation.request_offset - length .. operation.request_offset]);
    // Recheck the batch target and write budget before asking for another frame.
    return c.NGHTTP2_ERR_PAUSE;
}

fn flush(impl: *Impl) !void {
    if (comptime build_options.tls) {
        if (impl.tls_session != null) return flushTls(impl);
    }
    var batch: CleartextWriteBatch = .{};
    defer batch.deinit(impl.allocator);
    while (!impl.stopping_on_loop) {
        if (!canFlushWritesWithPending(
            impl.queued_write_bytes,
            batch.pendingBytes(),
            impl.write_high_watermark_bytes,
        )) break;
        var data: [*c]const u8 = null;
        const length = c.nghttp2_session_mem_send2(impl.session, &data);
        if (length < 0) return error.NativeFailure;
        if (length == 0) break;
        if (try batch.append(
            impl.allocator,
            data[0..@intCast(length)],
            socket_write_batch_target,
        )) |bytes| try queueOwnedSocketWrite(impl, bytes);
        if (batch.ready(socket_write_batch_target)) {
            try queueOwnedSocketWrite(impl, (try batch.take(impl.allocator)).?);
        }
    }
    if (try batch.take(impl.allocator)) |bytes| try queueOwnedSocketWrite(impl, bytes);
}

fn flushTls(impl: *Impl) !void {
    const tls_session = impl.tls_session.?;
    while (!impl.stopping_on_loop) {
        if (tls_session.pendingCiphertextBytes() >= socket_write_batch_target) try drainTlsCiphertext(impl);
        if (tls_session.hasPendingWrite()) {
            const result = try tls_session.continueWrite();
            if (try finishTlsWrite(impl, result)) continue;
            return;
        }
        if (impl.tls_plaintext) |plaintext| {
            if (impl.tls_plaintext_offset == plaintext.len) {
                impl.allocator.free(plaintext);
                impl.tls_plaintext = null;
                impl.tls_plaintext_offset = 0;
                continue;
            }
            const result = try tls_session.beginWrite(plaintext[impl.tls_plaintext_offset..]);
            if (try finishTlsWrite(impl, result)) continue;
            return;
        }
        var plaintext: std.ArrayList(u8) = .empty;
        defer plaintext.deinit(impl.allocator);
        impl.tls_send_batch = &plaintext;
        defer impl.tls_send_batch = null;
        // Coalesce ready HTTP/2 chunks without waiting for another loop turn.
        while (!impl.stopping_on_loop and plaintext.items.len < 16 * 1024 and canFlushWritesWithPending(
            impl.queued_write_bytes,
            tls_session.pendingCiphertextBytes() + plaintext.items.len,
            impl.write_high_watermark_bytes,
        )) {
            var data: [*c]const u8 = null;
            const previous_length = plaintext.items.len;
            const length = c.nghttp2_session_mem_send2(impl.session, &data);
            if (length < 0) return error.NativeFailure;
            if (length == 0) {
                if (plaintext.items.len == previous_length) break;
                continue;
            }
            try plaintext.appendSlice(impl.allocator, data[0..@intCast(length)]);
        }
        if (plaintext.items.len == 0) break;
        impl.tls_plaintext = try plaintext.toOwnedSlice(impl.allocator);
    }
    if (!impl.stopping_on_loop) try drainTlsCiphertext(impl);
}

fn finishTlsWrite(impl: *Impl, result: tls_record.Result) !bool {
    switch (result) {
        .bytes => |count| {
            impl.tls_plaintext_offset += count;
            return true;
        },
        .want_write => {
            try drainTlsCiphertext(impl);
            return true;
        },
        .want_read => {
            try drainTlsCiphertext(impl);
            return false;
        },
        else => return error.TlsWriteFailed,
    }
}

fn queueSocketWrite(impl: *Impl, source: []const u8) !void {
    const bytes = try impl.allocator.dupe(u8, source);
    try queueOwnedSocketWrite(impl, bytes);
}

fn queueOwnedSocketWrite(impl: *Impl, bytes: []u8) !void {
    const write = acquireWriteRequest(impl, bytes) catch |err| {
        impl.allocator.free(bytes);
        return err;
    };
    errdefer releaseWriteRequest(impl, write);
    errdefer impl.allocator.free(bytes);
    try impl.writes.put(impl.allocator, write, {});
    errdefer {
        const removed = impl.writes.remove(write);
        std.debug.assert(removed);
    }
    impl.queued_write_bytes = try addQueuedWriteBytes(impl.queued_write_bytes, bytes.len);
    impl.serialized_allocator.operational.setSocketBytes(impl.queued_write_bytes);
    transport.queueWrite(
        impl.tcp,
        &impl.loop,
        &impl.write_queue,
        &write.request,
        bytes,
        WriteRequest,
        write,
        onWrite,
    );
}

fn drainTlsCiphertext(impl: *Impl) !void {
    if (comptime !build_options.tls) return;
    const tls_session = impl.tls_session orelse return;
    while (true) {
        const ciphertext = tls_session.ciphertext();
        if (ciphertext.len == 0) return;
        try queueSocketWrite(impl, ciphertext);
        tls_session.consumeCiphertext(ciphertext.len);
    }
}

fn driveTlsHandshake(impl: *Impl) !void {
    if (comptime !build_options.tls) return error.TlsUnavailable;
    const tls_session = impl.tls_session orelse return error.TlsUnavailable;
    while (true) {
        impl.tls_handshake_needs_write = false;
        const result = tls_session.handshake();
        try drainTlsCiphertext(impl);
        switch (result) {
            .complete => {
                try activateConnection(impl);
                if (impl.stopping_on_loop) return error.TlsHandshakeFailed;
                try receiveTlsPlaintext(impl);
                return;
            },
            .want_write => {
                impl.tls_handshake_needs_write = true;
                return;
            },
            .want_read => return,
            else => return error.TlsHandshakeFailed,
        }
    }
}

fn clearTlsConnection(impl: *Impl) void {
    if (comptime build_options.tls) {
        if (impl.tls_session) |session| session.destroy();
    }
    impl.tls_session = null;
    clearTlsHandshakeDeadline(impl);
    impl.tls_handshake_needs_write = false;
    if (impl.tls_plaintext) |plaintext| impl.allocator.free(plaintext);
    impl.tls_plaintext = null;
    impl.tls_plaintext_offset = 0;
}

fn onRead(impl_: ?*Impl, loop: *xev.Loop, _: *xev.Completion, _: xev.TCP, _: xev.ReadBuffer, result: xev.ReadError!usize) xev.CallbackAction {
    const impl = impl_.?;
    impl.read_active = false;
    defer submitCloseIfReady(impl, loop);
    const bytes_read = result catch {
        if (impl.connection_state == .closing or impl.stopping_on_loop) return .disarm;
        if (impl.connection_state == .handshaking) {
            handleTransportFailure(impl, "TLS handshake failed");
            return .disarm;
        }
        closeOrReconnectAfterReadFailure(impl, "connection closed");
        return .disarm;
    };
    if (bytes_read == 0) {
        if (impl.connection_state == .closing or impl.stopping_on_loop) return .disarm;
        if (impl.connection_state == .handshaking) {
            handleTransportFailure(impl, "TLS handshake failed");
            return .disarm;
        }
        if (comptime build_options.tls) {
            if (impl.tls_session) |tls_session| tls_session.markTransportEof();
        }
        closeOrReconnectAfterReadFailure(impl, "connection closed");
        return .disarm;
    }
    if (impl.connection_state == .closing or impl.stopping_on_loop) return .disarm;
    if (comptime build_options.tls) {
        if (impl.tls_session) |tls_session| {
            tls_session.feedCiphertext(impl.read_buffer[0..bytes_read]) catch {
                if (impl.connection_state == .handshaking)
                    handleTransportFailure(impl, "TLS handshake failed")
                else
                    closeOrReconnectAfterReadFailure(impl, "TLS connection failed");
                return .disarm;
            };
            if (impl.connection_state == .handshaking) {
                driveTlsHandshake(impl) catch {
                    handleTransportFailure(impl, "TLS handshake failed");
                    return .disarm;
                };
            } else {
                receiveTlsPlaintext(impl) catch {
                    closeOrReconnectAfterReadFailure(impl, "TLS connection failed");
                    return .disarm;
                };
            }
            if (impl.connection_state == .closing or impl.stopping_on_loop) return .disarm;
            impl.read_active = true;
            return .rearm;
        }
    }
    receiveHttp2(impl, impl.read_buffer[0..bytes_read]) catch {
        handleTransportFailure(impl, "HTTP/2 connection failed");
        return .disarm;
    };
    impl.read_active = true;
    return .rearm;
}

fn closeOrReconnectAfterReadFailure(impl: *Impl, reason: []const u8) void {
    if (impl.connection_state == .draining and impl.operations.count() == 0 and impl.streams.count() == 0) {
        beginReconnect(impl);
    } else {
        handleTransportFailure(impl, reason);
    }
}

fn receiveTlsPlaintext(impl: *Impl) !void {
    if (comptime !build_options.tls) return error.TlsUnavailable;
    const tls_session = impl.tls_session orelse return error.TlsUnavailable;
    while (true) {
        switch (try tls_session.read(&impl.plaintext_buffer)) {
            .bytes => |length| {
                try receiveHttp2(impl, impl.plaintext_buffer[0..length]);
            },
            .want_read => break,
            .want_write => try drainTlsCiphertext(impl),
            else => return error.TlsConnectionClosed,
        }
    }
}

fn receiveHttp2(impl: *Impl, input: []const u8) !void {
    std.debug.assert(receiving_http2_impl == null);
    const consumed = received: {
        receiving_http2_impl = impl;
        defer receiving_http2_impl = null;
        break :received c.nghttp2_session_mem_recv2(impl.session, input.ptr, input.len);
    };
    if (consumed < 0 or consumed != @as(c.nghttp2_ssize, @intCast(input.len))) {
        return error.Http2ConnectionFailed;
    }
    processPending(impl);
    if (impl.stopping_on_loop) return error.Http2ConnectionFailed;
}

fn needsWriteWake(impl: *Impl) bool {
    if (impl.tls_handshake_needs_write) return true;
    if (impl.queued_write_bytes >= impl.write_low_watermark_bytes) return false;
    // Draining also needs the deferred callback to replace the connection.
    if (impl.connection_state == .draining) return true;
    if (impl.tls_plaintext != null) return true;
    if (comptime build_options.tls) {
        if (impl.tls_session) |session| {
            if (session.hasPendingWrite() or session.pendingCiphertextBytes() != 0) return true;
        }
    }
    return impl.session != null and c.nghttp2_session_want_write(impl.session) != 0;
}

fn onWrite(write_: ?*WriteRequest, loop: *xev.Loop, _: *xev.Completion, _: xev.TCP, _: xev.WriteBuffer, result: xev.WriteError!usize) xev.CallbackAction {
    const write = write_.?;
    const impl = write.impl;
    const generation = write.generation;
    const removed = impl.writes.remove(write);
    std.debug.assert(removed);
    impl.queued_write_bytes = completeQueuedWrite(impl.queued_write_bytes, write.bytes.len);
    impl.serialized_allocator.operational.setSocketBytes(impl.queued_write_bytes);
    // WriteQueue retries partial writes and calls back with the full buffer length.
    const completed: ?usize = result catch null;
    const write_succeeded = completed != null and completed.? == write.bytes.len;
    impl.allocator.free(write.bytes);
    releaseWriteRequest(impl, write);
    if (!write_succeeded and generation == impl.connection_generation.load(.monotonic) and impl.connection_state != .closing) {
        handleTransportFailure(impl, "connection write failed");
    }
    if (write_succeeded and
        generation == impl.connection_generation.load(.monotonic) and
        impl.connected and
        needsWriteWake(impl))
    {
        // WriteQueue schedules its next head after this callback returns.
        // Wake the async callback so queueWrite cannot reenter that ordering.
        if (!impl.write_wake_queued) {
            impl.write_wake_queued = true;
            impl.async_handle.notify() catch {
                impl.write_wake_queued = false;
                handleTransportFailure(impl, "connection write failed");
            };
        }
    }
    if (impl.stopping_on_loop or impl.discard_writes_after_cancel) {
        discardQueuedWrites(impl);
        impl.discard_writes_after_cancel = false;
    }
    submitCloseIfReady(impl, loop);
    return .disarm;
}

fn onBeginHeaders(_: ?*c.nghttp2_session, received_frame: ?*const c.nghttp2_frame, user_data: ?*anyopaque) callconv(.c) c_int {
    const native_frame = received_frame.?;
    if (native_frame.*.hd.type != c.NGHTTP2_HEADERS) return 0;
    const kind: HeaderKind = switch (native_frame.*.headers.cat) {
        c.NGHTTP2_HCAT_RESPONSE => .response,
        c.NGHTTP2_HCAT_HEADERS => .trailers,
        else => return 0,
    };
    const impl: *Impl = @ptrCast(@alignCast(user_data.?));
    if (impl.operations.get(native_frame.*.hd.stream_id)) |operation| {
        if (operation.finished) return 0;
        operation.resetHeaderBlock(kind);
        if (kind == .response) operation.saw_response_headers = true;
    } else if (impl.streams.get(native_frame.*.hd.stream_id)) |client_stream| {
        client_stream.resetHeaderBlock(kind);
        if (kind == .response) client_stream.saw_response_headers = true;
    }
    return 0;
}

const response_headers_too_large_message = "received metadata size exceeds hard limit";

fn accountResponseHeaderField(total: *usize, name_length: usize, value_length: usize, limit: u32) bool {
    const field_size = std.math.add(usize, name_length, value_length) catch return false;
    const charged_size = std.math.add(usize, field_size, 32) catch return false;
    const maximum: usize = limit;
    if (charged_size > maximum or total.* > maximum - charged_size) return false;
    total.* += charged_size;
    return true;
}

fn rejectOperationResponseHeaders(session: ?*c.nghttp2_session, operation: *Operation) c_int {
    operation.response_headers_too_large = true;
    operation.resetHeaderBlock(.none);
    operation.setStaticOutcome(.resource_exhausted, response_headers_too_large_message);
    if (!operation.response_header_reset_submitted) {
        if (c.nghttp2_submit_rst_stream(
            session,
            c.NGHTTP2_FLAG_NONE,
            operation.stream_id,
            c.NGHTTP2_CANCEL,
        ) != 0) return c.NGHTTP2_ERR_CALLBACK_FAILURE;
        operation.response_header_reset_submitted = true;
    }
    return c.NGHTTP2_ERR_TEMPORAL_CALLBACK_FAILURE;
}

fn rejectClientStreamResponseHeaders(client_stream: *ClientStreamState) c_int {
    client_stream.response_headers_too_large = true;
    client_stream.resetHeaderBlock(.none);

    // Serialize with application cancellation so the first local condition wins even
    // when its wake has not reached the transport loop yet.
    client_stream.mutex.lockUncancelable(syncIo());
    if (client_stream.forced_status == null) {
        client_stream.forced_status = if (client_stream.cancel_requested and !client_stream.app_released)
            .init(.cancelled, "stream cancelled")
        else
            .init(.resource_exhausted, response_headers_too_large_message);
    }
    client_stream.mutex.unlock(syncIo());

    if (!failClientStreamOnLoop(
        client_stream,
        .init(.resource_exhausted, response_headers_too_large_message),
    )) return c.NGHTTP2_ERR_CALLBACK_FAILURE;
    return c.NGHTTP2_ERR_TEMPORAL_CALLBACK_FAILURE;
}

fn accountResponseHeader(
    session: ?*c.nghttp2_session,
    impl: *Impl,
    stream_id: i32,
    name_length: usize,
    value_length: usize,
) ?c_int {
    if (impl.operations.get(stream_id)) |operation| {
        if (operation.finished) return 0;
        if (operation.response_headers_too_large) return 0;
        if (!accountResponseHeaderField(
            &operation.response_header_list_size,
            name_length,
            value_length,
            impl.max_response_header_list_size,
        )) return rejectOperationResponseHeaders(session, operation);
    } else if (impl.streams.get(stream_id)) |client_stream| {
        if (client_stream.response_headers_too_large) return 0;
        if (!accountResponseHeaderField(
            &client_stream.response_header_list_size,
            name_length,
            value_length,
            impl.max_response_header_list_size,
        )) return rejectClientStreamResponseHeaders(client_stream);
    }
    return null;
}

fn parseGrpcStatus(value: []const u8) u32 {
    const invalid = std.math.maxInt(u32);
    // grpc-status is decimal digits without signs, separators, or leading zeros.
    if (value.len == 0 or (value.len > 1 and value[0] == '0')) return invalid;
    for (value) |byte| {
        if (!std.ascii.isDigit(byte)) return invalid;
    }
    return std.fmt.parseInt(u32, value, 10) catch invalid;
}

fn onHeader(
    session: ?*c.nghttp2_session,
    received_frame: ?*const c.nghttp2_frame,
    name_pointer: [*c]const u8,
    name_length: usize,
    value_pointer: [*c]const u8,
    value_length: usize,
    _: u8,
    user_data: ?*anyopaque,
) callconv(.c) c_int {
    const stream_id = received_frame.?.*.hd.stream_id;
    const impl: *Impl = @ptrCast(@alignCast(user_data.?));
    if (accountResponseHeader(session, impl, stream_id, name_length, value_length)) |result| {
        return result;
    }
    const name = name_pointer[0..name_length];
    const value = value_pointer[0..value_length];
    if (impl.operations.get(stream_id)) |operation| {
        if (operation.finished) return 0;
        if (std.mem.eql(u8, name, ":status")) {
            operation.http_status = std.fmt.parseInt(u16, value, 10) catch null;
        } else if (std.mem.eql(u8, name, "content-type")) {
            operation.content_type_grpc = std.mem.startsWith(u8, value, "application/grpc");
        } else if (std.mem.eql(u8, name, "grpc-status")) {
            operation.block_grpc_status = parseGrpcStatus(value);
        } else if (std.mem.eql(u8, name, "grpc-message")) {
            if (operation.block_grpc_message) |old| operation.impl.allocator.free(old);
            operation.block_grpc_message = operation.impl.allocator.dupe(u8, value) catch return c.NGHTTP2_ERR_CALLBACK_FAILURE;
        } else if (std.mem.eql(u8, name, "grpc-encoding")) {
            operation.response_compression = Compression.parse(value) orelse {
                operation.response_encoding_invalid = true;
                return 0;
            };
        } else {
            processResponseMetadata(operation, name, value) catch |err| switch (err) {
                error.ResponseHeadersTooLarge => return rejectOperationResponseHeaders(session, operation),
                else => return c.NGHTTP2_ERR_CALLBACK_FAILURE,
            };
        }
    } else if (impl.streams.get(stream_id)) |client_stream| {
        if (std.mem.eql(u8, name, ":status")) {
            client_stream.http_status = std.fmt.parseInt(u16, value, 10) catch null;
        } else if (std.mem.eql(u8, name, "content-type")) {
            client_stream.content_type_grpc = std.mem.startsWith(u8, value, "application/grpc");
        } else if (std.mem.eql(u8, name, "grpc-status")) {
            client_stream.block_grpc_status = parseGrpcStatus(value);
        } else if (std.mem.eql(u8, name, "grpc-message")) {
            if (client_stream.block_grpc_message) |old| client_stream.allocator.free(old);
            client_stream.block_grpc_message = client_stream.allocator.dupe(u8, value) catch return c.NGHTTP2_ERR_CALLBACK_FAILURE;
        } else if (std.mem.eql(u8, name, "grpc-encoding")) {
            client_stream.response_compression = Compression.parse(value) orelse {
                client_stream.response_encoding_invalid = true;
                return 0;
            };
            client_stream.decoder.compression = client_stream.response_compression;
        } else {
            processClientResponseMetadata(client_stream, name, value) catch |err| switch (err) {
                error.ResponseHeadersTooLarge => return rejectClientStreamResponseHeaders(client_stream),
                else => return c.NGHTTP2_ERR_CALLBACK_FAILURE,
            };
        }
    }
    return 0;
}

fn onInvalidHeader(
    session: ?*c.nghttp2_session,
    received_frame: ?*const c.nghttp2_frame,
    _: [*c]const u8,
    name_length: usize,
    _: [*c]const u8,
    value_length: usize,
    _: u8,
    user_data: ?*anyopaque,
) callconv(.c) c_int {
    const stream_id = received_frame.?.*.hd.stream_id;
    const impl: *Impl = @ptrCast(@alignCast(user_data.?));
    return accountResponseHeader(session, impl, stream_id, name_length, value_length) orelse 0;
}

fn onDataChunk(
    session: ?*c.nghttp2_session,
    _: u8,
    stream_id: i32,
    data_pointer: [*c]const u8,
    data_length: usize,
    user_data: ?*anyopaque,
) callconv(.c) c_int {
    const impl: *Impl = @ptrCast(@alignCast(user_data.?));
    if (impl.operations.get(stream_id)) |operation| {
        if (operation.finished or operation.response_headers_too_large) {
            if (c.nghttp2_session_consume_connection(session, data_length) != 0) {
                return c.NGHTTP2_ERR_CALLBACK_FAILURE;
            }
            return 0;
        }
        const limit = wireMessageLimit(operation.max_response_size);
        if (data_length > limit -| operation.response_body.items.len) {
            operation.response_too_large = true;
        } else {
            frame.appendUnaryData(
                operation.impl.allocator,
                &operation.response_body,
                data_pointer[0..data_length],
                operation.max_response_size,
            ) catch return c.NGHTTP2_ERR_CALLBACK_FAILURE;
        }
        if (c.nghttp2_session_consume_connection(session, data_length) != 0 or
            c.nghttp2_session_consume_stream(session, stream_id, data_length) != 0)
        {
            return c.NGHTTP2_ERR_CALLBACK_FAILURE;
        }
    } else if (impl.streams.get(stream_id)) |client_stream| {
        if (client_stream.response_headers_too_large) {
            if (c.nghttp2_session_consume_connection(session, data_length) != 0) {
                return c.NGHTTP2_ERR_CALLBACK_FAILURE;
            }
            return 0;
        }
        const decoder_limit = client_stream.limits.max_inbound_buffer_size -| client_stream.inbound_buffered;
        client_stream.decoder.feedBounded(data_pointer[0..data_length], decoder_limit) catch |err| {
            const failure: status.Status = switch (err) {
                error.BufferLimitExceeded => .init(.resource_exhausted, "inbound stream buffer is full"),
                else => .init(.internal, "malformed streaming response"),
            };
            if (!failClientStreamOnLoop(client_stream, failure)) return c.NGHTTP2_ERR_CALLBACK_FAILURE;
            if (c.nghttp2_session_consume_connection(session, data_length) != 0) {
                return c.NGHTTP2_ERR_CALLBACK_FAILURE;
            }
            return 0;
        };
        if (c.nghttp2_session_consume_connection(session, data_length) != 0) {
            return c.NGHTTP2_ERR_CALLBACK_FAILURE;
        }
        decodeAvailableMessages(client_stream) catch |err| {
            const failure: status.Status = switch (err) {
                error.MessageTooLarge, error.BufferLimitExceeded => .init(.resource_exhausted, "response message too large"),
                else => .init(.internal, "malformed streaming response"),
            };
            if (!failClientStreamOnLoop(client_stream, failure)) return c.NGHTTP2_ERR_CALLBACK_FAILURE;
            return 0;
        };
        if (client_stream.receive_paused) {
            client_stream.deferred_stream_credit = std.math.add(
                usize,
                client_stream.deferred_stream_credit,
                data_length,
            ) catch return c.NGHTTP2_ERR_CALLBACK_FAILURE;
        } else if (c.nghttp2_session_consume_stream(session, stream_id, data_length) != 0) {
            return c.NGHTTP2_ERR_CALLBACK_FAILURE;
        }
    }
    return 0;
}

fn onFrameReceived(session: ?*c.nghttp2_session, received_frame: ?*const c.nghttp2_frame, user_data: ?*anyopaque) callconv(.c) c_int {
    const native_frame = received_frame.?;
    const impl: *Impl = @ptrCast(@alignCast(user_data.?));
    if (native_frame.*.hd.type == c.NGHTTP2_SETTINGS and impl.reconnect_backoff_pending_reset) {
        impl.reconnect_attempt = 0;
        impl.reconnect_backoff_ns = impl.reconnect_options.?.initial_backoff_ns;
        impl.reconnect_backoff_pending_reset = false;
    }
    if (native_frame.*.hd.type == c.NGHTTP2_GOAWAY) {
        if (impl.connection_state == .active) {
            impl.logger.write(
                .info,
                "channel received GOAWAY target={s} last_stream_id={d} error_code={d}",
                .{ impl.authority, native_frame.*.goaway.last_stream_id, native_frame.*.goaway.error_code },
            );
            impl.serialized_allocator.operational.increment("reconnect_goaway");
            impl.connection_state = .draining;
            impl.mutex.lockUncancelable(syncIo());
            impl.accepting_streams = false;
            impl.mutex.unlock(syncIo());
            if (!terminalizeStreamsForGoAway(impl, native_frame.*.goaway.last_stream_id)) {
                return c.NGHTTP2_ERR_CALLBACK_FAILURE;
            }
            if (comptime builtin.is_test) impl.test_observer.goaway_received.store(true, .release);
            impl.async_handle.notify() catch {};
        }
        return 0;
    }
    if (native_frame.*.hd.type == c.NGHTTP2_HEADERS) {
        const end_stream = native_frame.*.hd.flags & c.NGHTTP2_FLAG_END_STREAM != 0;
        if (impl.operations.get(native_frame.*.hd.stream_id)) |operation| {
            if (operation.finished) return 0;
            const valid_header_block = operation.finishHeaderBlock(end_stream) catch return c.NGHTTP2_ERR_CALLBACK_FAILURE;
            if ((!valid_header_block or operation.response_metadata_invalid) and !operation.outcome_set) {
                operation.setOutcome(
                    .internal,
                    if (valid_header_block) "invalid response metadata" else "grpc-status before end of stream",
                ) catch return c.NGHTTP2_ERR_CALLBACK_FAILURE;
                if (!end_stream and
                    c.nghttp2_submit_rst_stream(session, c.NGHTTP2_FLAG_NONE, native_frame.*.hd.stream_id, c.NGHTTP2_CANCEL) != 0)
                {
                    return c.NGHTTP2_ERR_CALLBACK_FAILURE;
                }
            }
        } else if (impl.streams.get(native_frame.*.hd.stream_id)) |client_stream| {
            const valid_header_block = finishClientHeaderBlock(client_stream, end_stream) catch
                return c.NGHTTP2_ERR_CALLBACK_FAILURE;
            if (!valid_header_block and !failClientStreamOnLoop(
                client_stream,
                .init(.internal, "grpc-status before end of stream"),
            )) return c.NGHTTP2_ERR_CALLBACK_FAILURE;
        }
    }
    if (native_frame.*.hd.flags & c.NGHTTP2_FLAG_END_STREAM != 0) {
        if (impl.streams.get(native_frame.*.hd.stream_id)) |client_stream| {
            client_stream.remote_end_seen = true;
        }
    }
    return 0;
}

fn onStreamClose(_: ?*c.nghttp2_session, stream_id: i32, error_code: u32, user_data: ?*anyopaque) callconv(.c) c_int {
    const impl: *Impl = @ptrCast(@alignCast(user_data.?));
    if (impl.operations.fetchRemove(stream_id)) |entry| {
        removeOperationDeadline(impl, entry.value);
        entry.value.finalize(error_code);
        scheduleDeadlineTimer(impl);
        if (impl.connection_state == .draining and impl.operations.count() == 0 and impl.streams.count() == 0) {
            impl.async_handle.notify() catch {};
        }
    } else if (impl.streams.fetchRemove(stream_id)) |entry| {
        const client_stream = entry.value;
        removeStreamDeadline(impl, client_stream);
        client_stream.transport_closed = true;
        client_stream.stream_error = error_code;
        client_stream.mutex.lockUncancelable(syncIo());
        client_stream.send_open = false;
        const released = client_stream.app_released;
        const cancel_requested = client_stream.cancel_requested;
        client_stream.mutex.unlock(syncIo());
        if (cancel_requested and !released) {
            setForcedStreamStatus(client_stream, .init(.cancelled, "stream cancelled"));
        } else if (error_code == c.NGHTTP2_CANCEL) {
            // A peer reset can arrive before the local deadline timer callback.
            // Preserve explicit cancellation and any previously selected outcome.
            if (client_stream.deadline_ns) |deadline| {
                if (fast_clock.validatedNow(syncIo()) >= deadline) {
                    client_stream.deadline_expired = true;
                    setForcedStreamStatus(client_stream, .init(.deadline_exceeded, "deadline exceeded"));
                }
            }
        }
        if (client_stream.terminal or client_stream.forced_status != null or released or
            (!client_stream.receive_paused and client_stream.inbound_head == client_stream.inbound.items.len))
        {
            finalizeClientStream(client_stream);
            releaseStreamLoopOwnership(client_stream);
        }
        scheduleDeadlineTimer(impl);
        if (impl.connection_state == .draining and impl.operations.count() == 0 and impl.streams.count() == 0) {
            impl.async_handle.notify() catch {};
        }
    }
    return 0;
}

fn scheduleDeadlineTimer(impl: *Impl) void {
    if (impl.stopping_on_loop) return;
    var now: ?u64 = null;
    while (deadlineHeapPeek(impl)) |entry| {
        const earliest = entry.expires_at_ns;
        const current = cachedNow(&now);
        const delay_ms = deadlineDelayMs(earliest, current) orelse {
            expireDeadlines(impl, current) catch |err| {
                beginStop(impl, if (err == error.DeadlineCancellationFailed)
                    "deadline cancellation failed"
                else
                    "connection failed");
                return;
            };
            continue;
        };
        if (!impl.deadline_timer_armed) {
            impl.deadline_timer_armed = true;
            impl.deadline_timer_deadline_ns = earliest;
            observeDeadlineTimerScheduled(impl, earliest);
            impl.deadline_timer.run(
                &impl.loop,
                &impl.deadline_completion,
                delay_ms,
                Impl,
                impl,
                onDeadlineTimer,
            );
        } else if (earliest < impl.deadline_timer_deadline_ns.?) {
            impl.deadline_timer_deadline_ns = earliest;
            observeDeadlineTimerScheduled(impl, earliest);
            impl.deadline_timer.reset(
                &impl.loop,
                &impl.deadline_completion,
                &impl.deadline_reset_completion,
                delay_ms,
                Impl,
                impl,
                onDeadlineTimer,
            );
        }
        return;
    }
}

fn deadlineDelayMs(deadline_ns: u64, now_ns: u64) ?u64 {
    const remaining_ns = deadline_ns -| now_ns;
    if (remaining_ns == 0) return null;
    return @max(
        @as(u64, 1),
        std.math.divCeil(u64, remaining_ns, std.time.ns_per_ms) catch 1,
    );
}

fn onDeadlineTimer(impl_: ?*Impl, _: *xev.Loop, _: *xev.Completion, result: xev.Timer.RunError!void) xev.CallbackAction {
    const impl = impl_.?;
    impl.deadline_timer_armed = false;
    impl.deadline_timer_deadline_ns = null;
    if (comptime builtin.is_test) {
        _ = impl.test_observer.deadline_timer_callbacks.fetchAdd(1, .release);
        impl.test_observer.deadline_timer_target_ns.store(0, .release);
        impl.test_observer.deadline_timer_armed.store(false, .release);
    }
    result catch |err| switch (err) {
        error.Canceled => {
            scheduleDeadlineTimer(impl);
            return .disarm;
        },
        else => {
            beginStop(impl, "deadline timer failed");
            return .disarm;
        },
    };
    expireDeadlines(impl, fast_clock.validatedNow(syncIo())) catch |err| {
        beginStop(impl, if (err == error.DeadlineCancellationFailed)
            "deadline cancellation failed"
        else
            "connection failed");
        return .disarm;
    };
    scheduleDeadlineTimer(impl);
    return .disarm;
}

fn submitCancellationReset(impl: *Impl, stream_id: i32) c_int {
    if (comptime builtin.is_test) {
        if (impl.test_observer.fail_cancellation_reset.swap(false, .monotonic)) return c.NGHTTP2_ERR_NOMEM;
    }
    return c.nghttp2_submit_rst_stream(impl.session, c.NGHTTP2_FLAG_NONE, stream_id, c.NGHTTP2_CANCEL);
}

fn notifyUnaryCancellation(context: *anyopaque) void {
    const impl: *Impl = @ptrCast(@alignCast(context));
    impl.unary_cancel_pending.store(true, .release);
    impl.async_handle.notify() catch {};
}

fn unaryCancelled(operation: *Operation) bool {
    if (operation.cancel_requested.load(.acquire)) return true;
    return if (operation.cancellation) |source| source.cancelled.load(.acquire) else false;
}

fn processUnaryCancellations(impl: *Impl) !void {
    // Only scan retained work when a source has requested cancellation.
    if (!impl.unary_cancel_pending.swap(false, .acq_rel)) return;
    var waiting = impl.waiting_operation_head;
    while (waiting) |operation| {
        waiting = operation.waiting_next;
        if (!unaryCancelled(operation)) continue;
        std.debug.assert(removeWaitingOperation(impl, operation));
        removeOperationDeadline(impl, operation);
        operation.setStaticOutcome(.cancelled, "call cancelled");
        operation.finish();
    }
    var operations = impl.operations.valueIterator();
    var flush_needed = false;
    while (operations.next()) |entry| {
        const operation = entry.*;
        if (operation.outcome_set or operation.cancel_submitted or !unaryCancelled(operation)) continue;
        operation.cancel_submitted = true;
        removeOperationDeadline(impl, operation);
        operation.setStaticOutcome(.cancelled, "call cancelled");
        if (submitCancellationReset(impl, operation.stream_id) != 0) return error.UnaryCancellationFailed;
        // Keep the data provider alive until stream retirement, but deliver the
        // terminal result without waiting for socket write capacity.
        _ = operation.references.fetchAdd(1, .monotonic);
        operation.finish();
        flush_needed = true;
    }
    // Flushing may close streams and invalidate the operations iterator.
    if (flush_needed and impl.connected) try flush(impl);
}

fn expireDeadlines(impl: *Impl, now: u64) !void {
    var flush_needed = false;
    while (deadlineHeapPeek(impl)) |next| {
        if (next.expires_at_ns > now) break;
        const entry = deadlineHeapPop(impl).?;
        switch (entry.target) {
            .tls_handshake => |target_impl| {
                std.debug.assert(target_impl == impl);
                if (impl.tls_handshake_deadline_ns != entry.expires_at_ns) continue;
                impl.tls_handshake_deadline_ns = null;
                if (impl.connection_state != .handshaking or impl.tls_session == null) continue;
                handleTransportFailure(impl, "TLS handshake timed out");
            },
            .reconnect => |target_impl| {
                std.debug.assert(target_impl == impl);
                if (impl.reconnect_deadline_ns != entry.expires_at_ns) continue;
                impl.reconnect_deadline_ns = null;
                if (impl.connection_state != .backing_off) continue;
                startConnection(impl) catch scheduleReconnect(impl, "connection failed");
            },
            .operation => |operation| {
                if (operation.deadline_ns != entry.expires_at_ns or operation.deadline_expired) continue;
                if (operation.waiting_queued) {
                    std.debug.assert(removeWaitingOperation(impl, operation));
                    operation.deadline_expired = true;
                    operation.setOutcome(.deadline_exceeded, "deadline exceeded") catch {};
                    operation.finish();
                    continue;
                }
                if (operation.stream_id < 0 or impl.operations.get(operation.stream_id) != operation) continue;
                operation.deadline_expired = true;
                operation.setOutcome(.deadline_exceeded, "deadline exceeded") catch {};
                if (submitCancellationReset(impl, operation.stream_id) != 0) {
                    return error.DeadlineCancellationFailed;
                }
                flush_needed = true;
            },
            .client_stream => |client_stream| {
                if (client_stream.deadline_ns != entry.expires_at_ns or
                    client_stream.deadline_expired or client_stream.terminal or
                    client_stream.impl != impl) continue;
                client_stream.deadline_expired = true;
                if (client_stream.stream_id < 0 or client_stream.transport_closed) {
                    terminalizeStream(client_stream, .init(.deadline_exceeded, "deadline exceeded"));
                    releaseStreamLoopOwnership(client_stream);
                    continue;
                }
                if (impl.streams.get(client_stream.stream_id) != client_stream) continue;
                setForcedStreamStatus(client_stream, .init(.deadline_exceeded, "deadline exceeded"));
                if (!client_stream.rst_submitted) {
                    if (submitCancellationReset(impl, client_stream.stream_id) != 0) return error.DeadlineCancellationFailed;
                    client_stream.rst_submitted = true;
                    flush_needed = true;
                }
            },
        }
    }
    if (flush_needed and impl.connected) try flush(impl);
}

fn beginReconnect(impl: *Impl) void {
    if (impl.connection_state != .draining or impl.operations.count() != 0 or impl.streams.count() != 0) return;
    impl.serialized_allocator.operational.setConnectionActive(false);
    impl.connection_state = .closing;
    impl.reconnect_after_close = false;
    impl.connected = false;
    clearResolvedAddresses(impl);
    if (impl.session) |session| {
        c.nghttp2_session_del(session);
        impl.session = null;
    }
    clearTlsConnection(impl);
    if (impl.read_active and !impl.read_cancel_submitted) {
        impl.read_cancel_submitted = true;
        transport.cancel(
            &impl.loop,
            &impl.read_completion,
            &impl.read_cancel_completion,
            Impl,
            impl,
            onReadCanceled,
        );
    }
    submitCloseIfReady(impl, &impl.loop);
}

fn handleTransportFailure(impl: *Impl, reason: []const u8) void {
    if (impl.stopping_on_loop or impl.connection_state == .closing or impl.connection_state == .backing_off) return;
    if (impl.connection_state == .connecting or impl.connection_state == .handshaking)
        return failConnectionCandidate(impl, reason);
    if (!canReconnect(impl)) {
        impl.logger.write(.err, "channel stopped target={s} reason={s}", .{ impl.authority, reason });
        beginStop(impl, reason);
        return;
    }

    impl.serialized_allocator.operational.retireForRecovery();
    impl.connection_state = .closing;
    impl.logger.write(.warn, "channel connection lost target={s} reason={s}", .{ impl.authority, reason });
    impl.reconnect_after_close = true;
    impl.connected = false;
    clearResolvedAddresses(impl);
    clearTlsHandshakeDeadline(impl);
    impl.mutex.lockUncancelable(syncIo());
    impl.accepting_streams = false;
    impl.mutex.unlock(syncIo());

    while (impl.operations.count() != 0) {
        var iterator = impl.operations.iterator();
        const entry = iterator.next().?;
        const operation = entry.value_ptr.*;
        std.debug.assert(impl.operations.remove(entry.key_ptr.*));
        removeOperationDeadline(impl, operation);
        if (operation.finished) {
            operation.deinit();
            continue;
        }
        operation.setOutcome(.unavailable, reason) catch {};
        operation.finish();
    }
    while (true) {
        impl.mutex.lockUncancelable(syncIo());
        var iterator = impl.stream_states.keyIterator();
        const client_stream = if (iterator.next()) |entry| entry.* else null;
        impl.mutex.unlock(syncIo());
        const target = client_stream orelse break;
        terminalizeStream(target, .init(.unavailable, reason));
        releaseStreamLoopOwnership(target);
    }
    impl.streams.clearRetainingCapacity();

    if (impl.session) |session| c.nghttp2_session_del(session);
    impl.session = null;
    clearTlsConnection(impl);
    if (impl.read_active and !impl.read_cancel_submitted) {
        impl.read_cancel_submitted = true;
        transport.cancel(
            &impl.loop,
            &impl.read_completion,
            &impl.read_cancel_completion,
            Impl,
            impl,
            onReadCanceled,
        );
    }
    if (impl.write_queue.head) |request| {
        if (request.completion.state() == .active) {
            if (!impl.write_cancel_submitted) {
                impl.discard_writes_after_cancel = true;
                impl.write_cancel_submitted = true;
                impl.write_cancel_target = &request.completion;
                transport.cancel(
                    &impl.loop,
                    &request.completion,
                    &impl.write_cancel_completion,
                    Impl,
                    impl,
                    onWriteCanceled,
                );
            }
        } else {
            discardQueuedWrites(impl);
            impl.discard_writes_after_cancel = false;
        }
    }
    submitCloseIfReady(impl, &impl.loop);
    scheduleDeadlineTimer(impl);
}

fn canReconnect(impl: *const Impl) bool {
    const options = impl.reconnect_options orelse return false;
    return impl.ever_active or options.allow_initial_offline;
}

fn scheduleReconnect(impl: *Impl, reason: []const u8) void {
    if (!canReconnect(impl)) {
        impl.signalStartup(false);
        beginStop(impl, reason);
        return;
    }
    clearResolvedAddresses(impl);
    impl.connection_state = .backing_off;
    impl.reconnect_after_close = false;
    impl.signalStartup(true);
    const options = impl.reconnect_options.?;
    const delay = jitterReconnectBackoffNs(options, impl.reconnect_backoff_ns, nextReconnectRandom(impl));
    impl.reconnect_backoff_ns = nextReconnectBackoffNs(options, impl.reconnect_backoff_ns);
    impl.reconnect_attempt +|= 1;
    const deadline = nowNs() +| delay;
    impl.logger.write(
        .debug,
        "channel reconnect scheduled target={s} attempt={d} delay_ns={d} reason={s}",
        .{ impl.authority, impl.reconnect_attempt, delay, reason },
    );
    deadlineHeapInsertOrUpdate(impl, .{ .reconnect = impl }, deadline) catch {
        impl.logger.write(.err, "channel reconnect scheduling failed target={s}", .{impl.authority});
        beginStop(impl, "reconnect scheduling failed");
        return;
    };
    impl.reconnect_deadline_ns = deadline;
    if (comptime builtin.is_test) impl.test_observer.reconnect_scheduled.store(true, .release);
    scheduleDeadlineTimer(impl);
}

fn nextReconnectRandom(impl: *Impl) u64 {
    var value = impl.reconnect_random_state;
    if (value == 0) value = 0x9e3779b97f4a7c15;
    value ^= value << 13;
    value ^= value >> 7;
    value ^= value << 17;
    impl.reconnect_random_state = value;
    return value;
}

fn nextReconnectBackoffNs(options: ReconnectOptions, current: u64) u64 {
    const scaled = std.math.mul(u64, current, options.multiplier_millis) catch return options.max_backoff_ns;
    return @min(scaled / 1000, options.max_backoff_ns);
}

fn jitterReconnectBackoffNs(options: ReconnectOptions, base: u64, random: u64) u64 {
    const spread = base / 100 * options.jitter_percent;
    if (spread == 0) return base;
    const width = std.math.mul(u64, spread, 2) catch std.math.maxInt(u64);
    const offset = random % (width +| 1);
    return @min(base - spread +| offset, options.max_backoff_ns);
}

fn failConnectionCandidate(impl: *Impl, reason: []const u8) void {
    if (impl.literal_address != null or impl.next_address >= impl.resolved_addresses.len) {
        if (!canReconnect(impl)) {
            impl.signalStartup(false);
            beginStop(impl, reason);
            return;
        }
        impl.reconnect_after_close = true;
    } else {
        // Another resolved candidate remains: try it once this socket is closed.
        impl.reconnect_after_close = false;
    }
    impl.connection_state = .closing;
    impl.connected = false;
    if (impl.session) |session| {
        c.nghttp2_session_del(session);
        impl.session = null;
    }
    clearTlsConnection(impl);
    if (impl.read_active and !impl.read_cancel_submitted) {
        impl.read_cancel_submitted = true;
        transport.cancel(
            &impl.loop,
            &impl.read_completion,
            &impl.read_cancel_completion,
            Impl,
            impl,
            onReadCanceled,
        );
    }
    submitCloseIfReady(impl, &impl.loop);
}

fn submitCloseIfReady(impl: *Impl, loop: *xev.Loop) void {
    if (impl.connect_race != null) return;
    if (!impl.tcp_initialized) {
        if (impl.stopping_on_loop and
            !impl.connect_active and
            !impl.connect_cancel_submitted and
            !impl.read_active and
            !impl.read_cancel_submitted and
            !impl.write_cancel_submitted and
            impl.writes.count() == 0)
        {
            loop.stop();
        }
        return;
    }
    if (impl.close_submitted or
        impl.connect_active or
        impl.connect_cancel_submitted or
        impl.read_active or
        impl.read_cancel_submitted or
        impl.write_cancel_submitted or
        impl.writes.count() != 0) return;
    impl.close_submitted = true;
    impl.tcp.close(loop, &impl.close_completion, Impl, impl, onTcpClosed);
}

fn onTcpClosed(impl_: ?*Impl, loop: *xev.Loop, _: *xev.Completion, _: xev.TCP, _: xev.CloseError!void) xev.CallbackAction {
    const impl = impl_.?;
    impl.close_completed = true;
    impl.tcp_initialized = false;
    impl.connected = false;
    if (impl.stopping_on_loop) {
        loop.stop();
        return .disarm;
    }
    if (impl.connection_state != .closing) return .disarm;

    impl.mutex.lockUncancelable(syncIo());
    const running = impl.state == .starting or impl.state == .running;
    impl.mutex.unlock(syncIo());
    if (!running) return .disarm;

    if (impl.reconnect_after_close) {
        scheduleReconnect(impl, "connection failed");
    } else {
        startConnection(impl) catch scheduleReconnect(impl, "connection failed");
    }
    return .disarm;
}

fn onConnectCanceled(impl_: ?*Impl, loop: *xev.Loop, _: *xev.Completion, _: xev.CancelError!void) xev.CallbackAction {
    const impl = impl_.?;
    impl.connect_cancel_submitted = false;
    if (comptime builtin.is_test) impl.test_observer.connect_cancel_confirmed.store(true, .release);
    submitCloseIfReady(impl, loop);
    return .disarm;
}

fn onReadCanceled(impl_: ?*Impl, loop: *xev.Loop, _: *xev.Completion, _: xev.CancelError!void) xev.CallbackAction {
    const impl = impl_.?;
    impl.read_cancel_submitted = false;
    submitCloseIfReady(impl, loop);
    return .disarm;
}

fn onWriteCanceled(impl_: ?*Impl, loop: *xev.Loop, _: *xev.Completion, result: xev.CancelError!void) xev.CallbackAction {
    const impl = impl_.?;
    if (result) |_| {} else |err| {
        if (err == error.NotFound) {
            if (impl.write_cancel_target) |target| {
                if (target.state() == .active) return .rearm;
            }
        }
    }
    impl.write_cancel_submitted = false;
    impl.write_cancel_target = null;
    submitCloseIfReady(impl, loop);
    return .disarm;
}

fn beginStop(impl: *Impl, reason: []const u8) void {
    if (impl.stopping_on_loop) return;
    impl.stopping_on_loop = true;
    impl.serialized_allocator.operational.setConnectionActive(false);
    impl.connection_state = .closing;
    impl.connected = false;
    clearTlsHandshakeDeadline(impl);
    clearReconnectDeadline(impl);
    clearResolvedAddresses(impl);
    if (impl.connect_race) |race| race.cancel();
    impl.mutex.lockUncancelable(syncIo());
    impl.accepting_streams = false;
    if (impl.state == .starting) {
        impl.state = .stopping;
        impl.condition.broadcast(syncIo());
        if (impl.lifecycle_io) |io| impl.startup_event.set(io);
    } else if (impl.state == .running) {
        impl.state = .stopping;
    }
    var pending: std.ArrayList(*Operation) = .empty;
    std.mem.swap(std.ArrayList(*Operation), &pending, &impl.pending);
    impl.mutex.unlock(syncIo());

    while (pending.pop()) |operation| {
        operation.setOutcome(.unavailable, reason) catch {};
        operation.finish();
    }
    pending.deinit(impl.allocator);

    while (popWaitingOperation(impl)) |operation| {
        removeOperationDeadline(impl, operation);
        operation.setOutcome(.unavailable, reason) catch {};
        operation.finish();
    }

    if (impl.session) |session| {
        c.nghttp2_session_del(session);
        impl.session = null;
    }
    while (impl.operations.count() != 0) {
        var iterator = impl.operations.iterator();
        const entry = iterator.next().?;
        const stream_id = entry.key_ptr.*;
        const operation = entry.value_ptr.*;
        std.debug.assert(impl.operations.remove(stream_id));
        removeOperationDeadline(impl, operation);
        if (operation.finished) {
            operation.deinit();
            continue;
        }
        operation.setOutcome(.unavailable, reason) catch {};
        operation.finish();
    }

    while (impl.streams.count() != 0) {
        var stream_iterator = impl.streams.iterator();
        const entry = stream_iterator.next().?;
        const stream_id = entry.key_ptr.*;
        const client_stream = entry.value_ptr.*;
        _ = impl.streams.remove(stream_id);
        client_stream.transport_closed = true;
        client_stream.stream_error = c.NGHTTP2_CANCEL;
        terminalizeStream(client_stream, .init(.unavailable, reason));
        releaseStreamLoopOwnership(client_stream);
    }
    while (true) {
        var pending_stream: ?*ClientStreamState = null;
        impl.mutex.lockUncancelable(syncIo());
        var state_iterator = impl.stream_states.keyIterator();
        while (state_iterator.next()) |client_stream_ptr| {
            pending_stream = client_stream_ptr.*;
            break;
        }
        impl.mutex.unlock(syncIo());
        const client_stream = pending_stream orelse break;
        terminalizeStream(client_stream, .init(.unavailable, reason));
        releaseStreamLoopOwnership(client_stream);
    }
    std.debug.assert(impl.deadline_heap.items.len == 0);

    if (impl.connect_active and !impl.connect_cancel_submitted) {
        impl.connect_cancel_submitted = true;
        transport.cancel(
            &impl.loop,
            &impl.connect_completion,
            &impl.connect_cancel_completion,
            Impl,
            impl,
            onConnectCanceled,
        );
    }
    if (impl.read_active and !impl.read_cancel_submitted) {
        impl.read_cancel_submitted = true;
        transport.cancel(
            &impl.loop,
            &impl.read_completion,
            &impl.read_cancel_completion,
            Impl,
            impl,
            onReadCanceled,
        );
    }
    if (impl.write_queue.head) |request| {
        if (request.completion.state() == .active) {
            if (!impl.write_cancel_submitted) {
                impl.write_cancel_submitted = true;
                impl.write_cancel_target = &request.completion;
                transport.cancel(
                    &impl.loop,
                    &request.completion,
                    &impl.write_cancel_completion,
                    Impl,
                    impl,
                    onWriteCanceled,
                );
            }
        } else {
            discardQueuedWrites(impl);
        }
    }
    submitCloseIfReady(impl, &impl.loop);
}

fn discardQueuedWrites(impl: *Impl) void {
    while (impl.write_queue.pop()) |request| {
        const write: *WriteRequest = @fieldParentPtr("request", request);
        const removed = impl.writes.remove(write);
        std.debug.assert(removed);
        impl.queued_write_bytes = completeQueuedWrite(impl.queued_write_bytes, write.bytes.len);
        impl.serialized_allocator.operational.setSocketBytes(impl.queued_write_bytes);
        impl.allocator.free(write.bytes);
        releaseWriteRequest(impl, write);
    }
}

fn observeTestIo(impl: *Impl) void {
    if (comptime builtin.is_test) {
        if (impl.test_observer.write_requested.swap(false, .acq_rel)) {
            if (impl.write_queue.head) |request| {
                if (request.completion.state() == .active) {
                    impl.test_observer.write_observed.store(true, .release);
                    impl.test_observer.write_observed_sem.post(std.testing.io);
                }
            }
        }
        if (impl.test_observer.connect_requested.load(.acquire) and
            impl.connect_active and
            impl.connect_completion.state() == .active)
        {
            impl.test_observer.connect_requested.store(false, .release);
            impl.test_observer.connect_observed.store(true, .release);
            impl.test_observer.connect_observed_sem.post(std.testing.io);
            impl.test_observer.connect_release.waitUncancelable(std.testing.io);
        }
    }
}

fn observeDeadlineTimerScheduled(impl: *Impl, deadline_ns: u64) void {
    if (comptime builtin.is_test) {
        impl.test_observer.deadline_timer_target_ns.store(deadline_ns, .release);
        impl.test_observer.deadline_timer_armed.store(true, .release);
    }
}

fn syncIo() std.Io {
    return std.Io.Threaded.global_single_threaded.io();
}

fn nowNs() u64 {
    return fast_clock.now(syncIo());
}

fn cachedNow(cached: *?u64) u64 {
    if (cached.*) |value| return value;
    const value = nowNs();
    cached.* = value;
    return value;
}

fn waitForTestFlag(flag: *const std.atomic.Value(bool), timeout_ns: u64) bool {
    const deadline = nowNs() +| timeout_ns;
    while (!flag.load(.acquire)) {
        if (nowNs() >= deadline) return false;
        std.Io.sleep(std.testing.io, .fromMilliseconds(1), .awake) catch return false;
    }
    return true;
}

fn nativeHeader(name: []const u8, value: []const u8) c.nghttp2_nv {
    return .{
        .name = @ptrCast(@constCast(name.ptr)),
        .value = @ptrCast(@constCast(value.ptr)),
        .namelen = name.len,
        .valuelen = value.len,
        .flags = c.NGHTTP2_NV_FLAG_NONE,
    };
}

fn appendMetadataHeader(
    headers: *HeaderBuilder,
    encoded_values: *EncodedValueBuilder,
    allocator: std.mem.Allocator,
    entry: metadata.Entry,
) !void {
    const encoded = try metadata.encodeOutboundValue(allocator, entry.key, entry.value);
    encoded_values.append(allocator, encoded) catch |err| {
        encoded.deinit(allocator);
        return err;
    };
    try headers.append(allocator, nativeHeader(entry.key, encoded.bytes()));
}

fn testHeaderBuilderAllocations(allocator: std.mem.Allocator) !void {
    var headers: HeaderBuilder = .{};
    defer headers.deinit(allocator);
    for (0..request_header_stack_capacity * 4) |_| {
        try headers.append(allocator, nativeHeader("x-test", "value"));
    }
}

fn testMixedMetadataHeaderCleanup(allocator: std.mem.Allocator) !void {
    var headers: HeaderBuilder = .{};
    defer headers.deinit(allocator);
    var encoded_values: EncodedValueBuilder = .{};
    defer {
        for (encoded_values.items()) |value| value.deinit(allocator);
        encoded_values.deinit(allocator);
    }
    for (0..request_header_stack_capacity) |_| {
        try headers.append(allocator, nativeHeader("x-fixed", "value"));
    }
    const entries = [_]metadata.Entry{
        .{ .key = "x-first", .value = "one" },
        .{ .key = "first-bin", .value = "first" },
        .{ .key = "x-second", .value = "two" },
        .{ .key = "second-bin", .value = "second" },
        .{ .key = "x-third", .value = "three" },
    };
    for (entries) |entry| try appendMetadataHeader(&headers, &encoded_values, allocator, entry);
}

test "client header builder stack path does not allocate" {
    var failing = std.testing.FailingAllocator.init(std.testing.allocator, .{
        .fail_index = 0,
    });
    var headers: HeaderBuilder = .{};
    defer headers.deinit(failing.allocator());

    for (0..request_header_stack_capacity) |_| {
        try headers.append(failing.allocator(), nativeHeader("x-test", "value"));
    }
    try std.testing.expect(!headers.overflowed);
    try std.testing.expectEqual(request_header_stack_capacity, headers.items().len);
}

test "client header builder overflow preserves order" {
    const values = [_][]const u8{ "0", "1", "2", "3", "4", "5", "6", "7", "8", "9", "10" };
    var headers: HeaderBuilder = .{};
    defer headers.deinit(std.testing.allocator);

    for (values) |value| try headers.append(std.testing.allocator, nativeHeader("x-test", value));
    try std.testing.expect(headers.overflowed);
    for (headers.items(), values) |header, value| {
        try std.testing.expectEqualStrings(value, header.value[0..header.valuelen]);
    }
}

test "client header builder handles every overflow allocation failure" {
    try std.testing.checkAllAllocationFailures(
        std.testing.allocator,
        testHeaderBuilderAllocations,
        .{},
    );
}

test "client mixed metadata header cleanup handles every allocation failure" {
    try std.testing.checkAllAllocationFailures(
        std.testing.allocator,
        testMixedMetadataHeaderCleanup,
        .{},
    );
}

fn copyMetadata(destination: *metadata.Metadata, source: *const metadata.Metadata) !void {
    for (source.items()) |entry| try destination.append(entry.key, entry.value);
}

/// A DNS host name: SNI carries no IP literals (RFC 6066) and no trailing dot.
fn validateServerName(name: []const u8) !void {
    if (name.len == 0 or name.len > 253) return error.InvalidServerName;
    if (std.Io.net.IpAddress.parse(name, 0)) |_| return error.InvalidServerName else |_| {}
    var labels = std.mem.splitScalar(u8, name, '.');
    while (labels.next()) |label| {
        if (label.len == 0 or label.len > 63) return error.InvalidServerName;
        if (label[0] == '-' or label[label.len - 1] == '-') return error.InvalidServerName;
        for (label) |char| {
            if (!std.ascii.isAlphanumeric(char) and char != '-') return error.InvalidServerName;
        }
    }
}

/// A target host that is not an IP literal is resolved with getaddrinfo, which also
/// takes legacy numeric forms such as `127.1` or `0x7f000001`. Requiring a final
/// label that starts with a letter (RFC 3696) keeps those out, so only the strict
/// literal parser turns a target into an address without resolution.
fn validateTargetHostName(host: []const u8) !void {
    const name = if (std.mem.endsWith(u8, host, ".")) host[0 .. host.len - 1] else host;
    if (name.len == 0 or name.len > 253) return error.InvalidHostName;
    var labels = std.mem.splitScalar(u8, name, '.');
    var last: []const u8 = "";
    while (labels.next()) |label| {
        if (label.len == 0 or label.len > 63) return error.InvalidHostName;
        for (label) |char| {
            if (!std.ascii.isAlphanumeric(char) and char != '-' and char != '_') return error.InvalidHostName;
        }
        last = label;
    }
    if (!std.ascii.isAlphabetic(last[0])) return error.InvalidHostName;
}

fn parseTarget(target: []const u8) !struct { host: []const u8, port: u16, literal_address: ?std.Io.net.IpAddress } {
    const separator = std.mem.lastIndexOfScalar(u8, target, ':') orelse return error.InvalidTarget;
    var host = target[0..separator];
    if (host.len == 0) return error.InvalidTarget;
    const bracketed = host[0] == '[';
    if (bracketed) {
        if (host.len < 3 or host[host.len - 1] != ']') return error.InvalidTarget;
        host = host[1 .. host.len - 1];
    } else if (std.mem.indexOfAny(u8, host, ":[]%") != null) {
        return error.InvalidTarget;
    }
    const port = std.fmt.parseInt(u16, target[separator + 1 ..], 10) catch return error.InvalidTarget;
    if (port == 0) return error.InvalidTarget;
    const address = @import("ip_address.zig").parse(host, port) catch null;
    if (address) |literal| {
        if (bracketed != (literal == .ip6)) return error.InvalidTarget;
    } else {
        if (bracketed) return error.InvalidTarget;
        validateTargetHostName(host) catch return error.InvalidTarget;
    }
    return .{ .host = host, .port = port, .literal_address = address };
}

fn validateTransportOptions(initial_stream_window_size: u32, high: usize, low: usize) !void {
    if (initial_stream_window_size == 0 or initial_stream_window_size > std.math.maxInt(i32)) {
        return error.InvalidInitialStreamWindowSize;
    }
    if (low == 0 or low >= high) return error.InvalidWriteWatermarks;
}

fn validateReconnectOptions(options: ReconnectOptions) !void {
    if (options.initial_backoff_ns == 0 or
        options.max_backoff_ns < options.initial_backoff_ns or
        options.multiplier_millis < 1000 or options.jitter_percent > 100)
    {
        return error.InvalidReconnectOptions;
    }
}

fn canFlushWrites(queued: usize, high: usize) bool {
    return queued < high;
}

fn canFlushWritesWithPending(queued: usize, pending: usize, high: usize) bool {
    return queued < high and pending < high - queued;
}

fn addQueuedWriteBytes(queued: usize, length: usize) !usize {
    return std.math.add(usize, queued, length) catch error.WriteQueueSizeOverflow;
}

fn completeQueuedWrite(queued: usize, length: usize) usize {
    std.debug.assert(length <= queued);
    return queued - length;
}

fn canReturnDeferredStreamCredit(receive_paused: bool, transport_closed: bool) bool {
    return !receive_paused and !transport_closed;
}

fn isValidMethodPath(path: []const u8) bool {
    if (path.len < 4 or path[0] != '/') return false;
    const separator = std.mem.indexOfScalarPos(u8, path, 1, '/') orelse return false;
    return separator > 1 and separator + 1 < path.len and std.mem.indexOfScalarPos(u8, path, separator + 1, '/') == null;
}

fn isRequestMetadata(name: []const u8) bool {
    return metadata.isApplicationKey(name) and !isReservedRequestHeader(name);
}

fn isResponseMetadata(name: []const u8) bool {
    return metadata.isApplicationKey(name) and !isReservedResponseHeader(name);
}

fn isReservedRequestHeader(name: []const u8) bool {
    const protocol_headers = [_][]const u8{ "content-type", "te", "user-agent" };
    for (protocol_headers) |header| if (std.mem.eql(u8, name, header)) return true;
    return std.mem.startsWith(u8, name, "grpc-");
}

fn isReservedResponseHeader(name: []const u8) bool {
    if (std.mem.eql(u8, name, "content-type")) return true;
    return std.mem.startsWith(u8, name, "grpc-");
}

fn isMalformedResponseMetadataName(name: []const u8) bool {
    if (name.len == 0 or name[0] == ':' or isReservedResponseHeader(name)) return false;
    return !metadata.isValidKey(name);
}

fn retainedMetadataFieldSize(name: []const u8, value: []const u8) !usize {
    if (!metadata.isBinaryKey(name)) {
        if (!metadata.isValidAsciiValue(value)) return 0;
        const field_size = try std.math.add(usize, name.len, value.len);
        return std.math.add(usize, field_size, 32);
    }

    var total: usize = 0;
    var values = std.mem.splitScalar(u8, value, ',');
    while (values.next()) |encoded| {
        const decoder = if (std.mem.endsWith(u8, encoded, "="))
            std.base64.standard.Decoder
        else
            std.base64.standard_no_pad.Decoder;
        const decoded_length = try decoder.calcSizeForSlice(encoded);
        const entry_size = try std.math.add(usize, name.len, decoded_length);
        const charged_size = try std.math.add(usize, entry_size, 32);
        total = try std.math.add(usize, total, charged_size);
    }
    return total;
}

fn preflightRetainedMetadata(
    total: *usize,
    name: []const u8,
    value: []const u8,
    limit: u32,
) !void {
    const charged_size = retainedMetadataFieldSize(name, value) catch |err| switch (err) {
        error.Overflow => return error.ResponseHeadersTooLarge,
        else => return err,
    };
    const maximum: usize = limit;
    if (charged_size > maximum or total.* > maximum - charged_size) {
        return error.ResponseHeadersTooLarge;
    }
    total.* += charged_size;
}

fn processResponseMetadata(operation: *Operation, name: []const u8, value: []const u8) !void {
    if (isResponseMetadata(name)) {
        preflightRetainedMetadata(
            &operation.retained_response_metadata_size,
            name,
            value,
            operation.impl.max_response_header_list_size,
        ) catch |err| switch (err) {
            error.ResponseHeadersTooLarge => return error.ResponseHeadersTooLarge,
            else => {
                operation.response_metadata_invalid = true;
                return;
            },
        };
        _ = operation.block_metadata.appendDecoded(name, value) catch |err| switch (err) {
            error.OutOfMemory => return error.OutOfMemory,
            else => {
                operation.response_metadata_invalid = true;
                return;
            },
        };
    } else if (isMalformedResponseMetadataName(name)) {
        operation.response_metadata_invalid = true;
    }
}

fn processClientResponseMetadata(
    client_stream: *ClientStreamState,
    name: []const u8,
    value: []const u8,
) !void {
    if (isResponseMetadata(name)) {
        preflightRetainedMetadata(
            &client_stream.retained_response_metadata_size,
            name,
            value,
            client_stream.impl.?.max_response_header_list_size,
        ) catch |err| switch (err) {
            error.ResponseHeadersTooLarge => return error.ResponseHeadersTooLarge,
            else => {
                client_stream.response_metadata_invalid = true;
                return;
            },
        };
        _ = client_stream.block_metadata.appendDecoded(name, value) catch |err| switch (err) {
            error.OutOfMemory => return error.OutOfMemory,
            else => {
                client_stream.response_metadata_invalid = true;
                return;
            },
        };
    } else if (isMalformedResponseMetadataName(name)) {
        client_stream.response_metadata_invalid = true;
    }
}

fn finishClientHeaderBlock(client_stream: *ClientStreamState, end_stream: bool) !bool {
    const trailers_only = client_stream.block_kind == .response and
        client_stream.block_grpc_status != null;
    if (trailers_only and !end_stream) {
        client_stream.block_kind = .none;
        return false;
    }
    const initial = client_stream.block_kind == .response and !trailers_only;
    const destination = if (initial)
        &client_stream.initial_metadata
    else
        &client_stream.trailing_metadata;
    try copyMetadata(destination, &client_stream.block_metadata);
    if (client_stream.block_grpc_status) |code| client_stream.grpc_status = code;
    if (client_stream.block_grpc_message) |value| {
        if (client_stream.grpc_message) |old| client_stream.allocator.free(old);
        client_stream.grpc_message = value;
        client_stream.block_grpc_message = null;
    }
    client_stream.block_kind = .none;
    if (initial and !client_stream.headers_called) {
        client_stream.headers_called = true;
        invokeHeadersCallback(client_stream);
    }
    return true;
}

fn failClientStreamOnLoop(client_stream: *ClientStreamState, failure: status.Status) bool {
    setForcedStreamStatus(client_stream, failure);
    if (client_stream.rst_submitted or client_stream.transport_closed) return true;
    if (c.nghttp2_submit_rst_stream(
        client_stream.impl.?.session,
        c.NGHTTP2_FLAG_NONE,
        client_stream.stream_id,
        c.NGHTTP2_CANCEL,
    ) != 0) return false;
    client_stream.rst_submitted = true;
    return true;
}

fn goAwayRejectsStream(stream_id: i32, last_stream_id: i32) bool {
    return stream_id < 0 or stream_id > last_stream_id;
}

fn terminalizeStreamsForGoAway(impl: *Impl, last_stream_id: i32) bool {
    var active = impl.streams.valueIterator();
    while (active.next()) |client_stream_ptr| {
        const client_stream = client_stream_ptr.*;
        if (!goAwayRejectsStream(client_stream.stream_id, last_stream_id)) continue;
        setForcedStreamStatus(client_stream, .init(.unavailable, "connection received GOAWAY"));
        terminalizeStream(client_stream, client_stream.forced_status.?);
        if (!client_stream.rst_submitted) {
            if (c.nghttp2_submit_rst_stream(
                impl.session,
                c.NGHTTP2_FLAG_NONE,
                client_stream.stream_id,
                c.NGHTTP2_CANCEL,
            ) != 0) return false;
            client_stream.rst_submitted = true;
        }
    }
    while (true) {
        var pending: ?*ClientStreamState = null;
        impl.mutex.lockUncancelable(syncIo());
        var states = impl.stream_states.keyIterator();
        while (states.next()) |client_stream_ptr| {
            if (client_stream_ptr.*.stream_id < 0) {
                pending = client_stream_ptr.*;
                break;
            }
        }
        impl.mutex.unlock(syncIo());
        const client_stream = pending orelse break;
        terminalizeStream(client_stream, .init(.unavailable, "connection received GOAWAY"));
        releaseStreamLoopOwnership(client_stream);
    }
    return true;
}

fn httpStatusCode(http_status: u16) status.Code {
    return switch (http_status) {
        400 => .internal,
        401 => .unauthenticated,
        403 => .permission_denied,
        404 => .unimplemented,
        429, 502, 503, 504 => .unavailable,
        else => .unknown,
    };
}

fn streamErrorStatus(error_code: u32) status.Status {
    return switch (error_code) {
        c.NGHTTP2_CANCEL => .init(.cancelled, "stream cancelled"),
        c.NGHTTP2_ENHANCE_YOUR_CALM => .init(.resource_exhausted, "stream rejected by peer"),
        else => .init(.unavailable, "stream closed"),
    };
}

fn wireMessageLimit(max_message_size: usize) usize {
    const overhead = std.math.add(usize, max_message_size / 8, 1024) catch return std.math.maxInt(usize);
    const total_overhead = std.math.add(usize, overhead, frame.header_size) catch return std.math.maxInt(usize);
    return std.math.add(usize, max_message_size, total_overhead) catch std.math.maxInt(usize);
}

const StreamTestCallbacks = struct {
    fn onMessage(
        context: ?*anyopaque,
        _: stream.ClientStream,
        payload: []const u8,
        _: Compression,
    ) stream.ReceiveAction {
        const count: *usize = @ptrCast(@alignCast(context.?));
        count.* += payload.len;
        return .continue_receiving;
    }

    fn onTerminal(
        _: ?*anyopaque,
        _: stream.ClientStream,
        _: status.Status,
        _: *const metadata.Metadata,
    ) void {}
};

fn initTestImpl(impl: *Impl, serialized_allocator: *SerializedAllocator, host: [:0]u8) void {
    serialized_allocator.* = .init(std.testing.allocator);
    impl.* = .{
        .backing_allocator = std.testing.allocator,
        .serialized_allocator = serialized_allocator,
        .allocator = undefined,
        .host = host,
        .port = 1,
        .literal_address = std.Io.net.IpAddress.parseIp4("127.0.0.1", 1) catch unreachable,
        .authority = &.{},
        .user_agent = &.{},
        .initial_stream_window_size = 64 * 1024,
        .max_response_header_list_size = 64 * 1024,
        .write_high_watermark_bytes = 1024 * 1024,
        .write_low_watermark_bytes = 512 * 1024,
        .reconnect_options = null,
        .reconnect_backoff_ns = 0,
        .reconnect_random_state = 1,
        .logger = .{},
    };
    impl.allocator = serialized_allocator.allocator();
}

test "channel rejects a zero response header list size" {
    try std.testing.expectError(error.InvalidMaxResponseHeaderListSize, Channel.init(
        std.testing.allocator,
        "invalid",
        .{ .max_response_header_list_size = 0 },
    ));
}

test "client stream open validates its synchronous inputs" {
    var channel: Channel = undefined;
    var received: usize = 0;
    const callbacks: stream.ClientCallbacks = .{
        .context = &received,
        .on_message = StreamTestCallbacks.onMessage,
        .on_terminal = StreamTestCallbacks.onTerminal,
    };
    try std.testing.expectError(
        error.InvalidMethodPath,
        channel.openStream("invalid", .{}, callbacks),
    );
    try std.testing.expectError(
        error.InvalidMaxMessageSize,
        channel.openStream(
            "/test.Stream/Duplex",
            .{ .limits = .{ .max_message_size = 0 } },
            callbacks,
        ),
    );
}

test "flush watermarks permit one chunk of overshoot and resume below low" {
    const high = 10;
    const low = 4;
    var queued: usize = 9;
    try std.testing.expect(canFlushWrites(queued, high));

    const chunk = 5;
    queued = try addQueuedWriteBytes(queued, chunk);
    try std.testing.expectEqual(@as(usize, 14), queued);
    try std.testing.expect(queued - high <= chunk);
    try std.testing.expect(!canFlushWrites(queued, high));

    queued = completeQueuedWrite(queued, chunk);
    try std.testing.expect(!(queued < low));
    queued = completeQueuedWrite(queued, 6);
    try std.testing.expect(queued < low);
    try std.testing.expectError(error.WriteQueueSizeOverflow, addQueuedWriteBytes(std.math.maxInt(usize), 1));
}

test "client write request pool reuses descriptors without allocation" {
    var serialized_allocator: SerializedAllocator = undefined;
    var impl: Impl = undefined;
    var host = [_:0]u8{'x'};
    initTestImpl(&impl, &serialized_allocator, host[0..1 :0]);
    const owner_allocator = impl.allocator;
    defer {
        impl.allocator = owner_allocator;
        drainWriteRequestPool(&impl);
        impl.writes.deinit(impl.allocator);
    }

    const first = try acquireWriteRequest(&impl, &.{});
    releaseWriteRequest(&impl, first);

    var failing = std.testing.FailingAllocator.init(std.testing.allocator, .{ .fail_index = 0 });
    impl.allocator = failing.allocator();
    const reused = try acquireWriteRequest(&impl, &.{});
    try std.testing.expect(reused == first);
    try std.testing.expectEqual(@as(usize, 0), impl.write_request_pool_count);
    releaseWriteRequest(&impl, reused);
    try std.testing.expectEqual(@as(usize, 1), impl.write_request_pool_count);
}

test "client write request pool is LIFO without duplicates" {
    var serialized_allocator: SerializedAllocator = undefined;
    var impl: Impl = undefined;
    var host = [_:0]u8{'x'};
    initTestImpl(&impl, &serialized_allocator, host[0..1 :0]);
    defer {
        drainWriteRequestPool(&impl);
        impl.writes.deinit(impl.allocator);
    }

    const first = try acquireWriteRequest(&impl, &.{});
    const second = try acquireWriteRequest(&impl, &.{});
    const third = try acquireWriteRequest(&impl, &.{});
    releaseWriteRequest(&impl, first);
    releaseWriteRequest(&impl, second);
    releaseWriteRequest(&impl, third);

    const reused_third = try acquireWriteRequest(&impl, &.{});
    const reused_second = try acquireWriteRequest(&impl, &.{});
    const reused_first = try acquireWriteRequest(&impl, &.{});
    try std.testing.expect(reused_third == third);
    try std.testing.expect(reused_second == second);
    try std.testing.expect(reused_first == first);
    try std.testing.expect(reused_third != reused_second);
    try std.testing.expect(reused_second != reused_first);
    releaseWriteRequest(&impl, reused_third);
    releaseWriteRequest(&impl, reused_second);
    releaseWriteRequest(&impl, reused_first);

    drainWriteRequestPool(&impl);
    try std.testing.expect(impl.write_request_pool_head == null);
    try std.testing.expectEqual(@as(usize, 0), impl.write_request_pool_count);
}

test "client write queue setup failure returns descriptor to owner pool" {
    var serialized_allocator: SerializedAllocator = undefined;
    var impl: Impl = undefined;
    var host = [_:0]u8{'x'};
    initTestImpl(&impl, &serialized_allocator, host[0..1 :0]);
    const owner_allocator = impl.allocator;
    defer {
        impl.allocator = owner_allocator;
        drainWriteRequestPool(&impl);
        impl.writes.deinit(impl.allocator);
    }

    const pooled = try acquireWriteRequest(&impl, &.{});
    releaseWriteRequest(&impl, pooled);
    const bytes = try std.testing.allocator.dupe(u8, "owned");
    var failing = std.testing.FailingAllocator.init(std.testing.allocator, .{ .fail_index = 0 });
    impl.allocator = failing.allocator();
    try std.testing.expectError(error.OutOfMemory, queueOwnedSocketWrite(&impl, bytes));
    try std.testing.expectEqual(@as(usize, 1), impl.write_request_pool_count);
    try std.testing.expect(impl.write_request_pool_head == pooled);
    try std.testing.expectEqual(@as(usize, 0), impl.writes.count());
    try std.testing.expectEqual(@as(usize, 0), impl.queued_write_bytes);
    try std.testing.expectEqual(@as(usize, 1), failing.deallocations);
}

test "client write wake skips exhausted output and preserves deferred progress" {
    var serialized_allocator: SerializedAllocator = undefined;
    var impl: Impl = undefined;
    var host = [_:0]u8{'x'};
    initTestImpl(&impl, &serialized_allocator, host[0..1 :0]);
    try initializeSession(&impl);
    defer c.nghttp2_session_del(impl.session);
    impl.connection_state = .active;
    try std.testing.expect(needsWriteWake(&impl));
    var data: [*c]const u8 = null;
    while (true) {
        const length = c.nghttp2_session_mem_send2(impl.session, &data);
        try std.testing.expect(length >= 0);
        if (length == 0) break;
    }
    try std.testing.expect(!needsWriteWake(&impl));
    impl.connection_state = .draining;
    try std.testing.expect(needsWriteWake(&impl));
    impl.connection_state = .active;
    var plaintext = [_]u8{1};
    impl.tls_plaintext = &plaintext;
    try std.testing.expect(needsWriteWake(&impl));
    impl.tls_plaintext = null;
    try std.testing.expectEqual(@as(c_int, 0), c.nghttp2_submit_ping(impl.session, 0, null));
    try std.testing.expect(needsWriteWake(&impl));
    impl.queued_write_bytes = impl.write_low_watermark_bytes;
    try std.testing.expect(!needsWriteWake(&impl));
    impl.tls_handshake_needs_write = true;
    try std.testing.expect(needsWriteWake(&impl));
}

test "client write callback and discard each release once" {
    var serialized_allocator: SerializedAllocator = undefined;
    var impl: Impl = undefined;
    var host = [_:0]u8{'x'};
    initTestImpl(&impl, &serialized_allocator, host[0..1 :0]);
    defer {
        drainWriteRequestPool(&impl);
        impl.writes.deinit(impl.allocator);
    }

    const callback_bytes = try impl.allocator.dupe(u8, "callback");
    const callback_write = try acquireWriteRequest(&impl, callback_bytes);
    try impl.writes.put(impl.allocator, callback_write, {});
    impl.queued_write_bytes = callback_bytes.len;
    impl.serialized_allocator.operational.setSocketBytes(impl.queued_write_bytes);
    var loop: xev.Loop = undefined;
    _ = onWrite(
        callback_write,
        &loop,
        &callback_write.request.completion,
        undefined,
        .{ .slice = callback_bytes },
        callback_bytes.len,
    );
    try std.testing.expectEqual(@as(usize, 1), impl.write_request_pool_count);

    const discarded_bytes = try impl.allocator.dupe(u8, "discarded");
    const discarded_write = try acquireWriteRequest(&impl, discarded_bytes);
    try impl.writes.put(impl.allocator, discarded_write, {});
    impl.queued_write_bytes = discarded_bytes.len;
    impl.serialized_allocator.operational.setSocketBytes(impl.queued_write_bytes);
    impl.write_queue.push(&discarded_write.request);
    discardQueuedWrites(&impl);
    try std.testing.expectEqual(@as(usize, 1), impl.write_request_pool_count);
    try std.testing.expect(impl.write_request_pool_head == discarded_write);
    try std.testing.expectEqual(@as(usize, 0), impl.writes.count());
    try std.testing.expectEqual(@as(usize, 0), impl.queued_write_bytes);
    const stats = serialized_allocator.operational.snapshot();
    try std.testing.expectEqual(@as(u64, 0), stats.socket_write_bytes);
    try std.testing.expectEqual(@as(u64, 9), stats.socket_write_bytes_high_water);
}

test "cleartext write batch coalesces chunks below target" {
    var batch: CleartextWriteBatch = .{};
    defer batch.deinit(std.testing.allocator);

    try std.testing.expectEqual(null, try batch.append(std.testing.allocator, "abc", 8));
    try std.testing.expectEqual(null, try batch.append(std.testing.allocator, "def", 8));
    const owned = (try batch.take(std.testing.allocator)).?;
    defer std.testing.allocator.free(owned);
    try std.testing.expectEqualStrings("abcdef", owned);
}

test "cleartext write batch splits before crossing target" {
    var batch: CleartextWriteBatch = .{};
    defer batch.deinit(std.testing.allocator);

    try std.testing.expectEqual(null, try batch.append(std.testing.allocator, "12345", 8));
    const completed = (try batch.append(std.testing.allocator, "6789", 8)).?;
    defer std.testing.allocator.free(completed);
    try std.testing.expectEqualStrings("12345", completed);
    try std.testing.expectEqualStrings("6789", batch.bytes.items);
}

test "cleartext write batch keeps an oversized chunk intact" {
    var batch: CleartextWriteBatch = .{};
    defer batch.deinit(std.testing.allocator);

    try std.testing.expectEqual(null, try batch.append(std.testing.allocator, "123456789", 8));
    try std.testing.expect(batch.ready(8));
    const owned = (try batch.take(std.testing.allocator)).?;
    defer std.testing.allocator.free(owned);
    try std.testing.expectEqualStrings("123456789", owned);
}

test "empty cleartext write batch has nothing to submit" {
    var batch: CleartextWriteBatch = .{};
    defer batch.deinit(std.testing.allocator);
    try std.testing.expectEqual(null, try batch.take(std.testing.allocator));
}

test "cleartext write batch transfers ownership only once" {
    var batch: CleartextWriteBatch = .{};
    defer batch.deinit(std.testing.allocator);

    try std.testing.expectEqual(null, try batch.append(std.testing.allocator, "owned", 8));
    const owned = (try batch.take(std.testing.allocator)).?;
    try std.testing.expectEqual(null, try batch.take(std.testing.allocator));
    std.testing.allocator.free(owned);
}

test "flush watermark includes pending cleartext batch bytes" {
    const high = 10;
    var batch: CleartextWriteBatch = .{};
    defer batch.deinit(std.testing.allocator);

    try std.testing.expect(canFlushWritesWithPending(8, batch.pendingBytes(), high));
    try std.testing.expectEqual(null, try batch.append(std.testing.allocator, "abc", 8));
    try std.testing.expect(!canFlushWritesWithPending(8, batch.pendingBytes(), high));
    try std.testing.expectEqual(@as(usize, 1), 8 + batch.pendingBytes() - high);
}

test "channel transport options reject unsafe windows and watermarks" {
    try std.testing.expectError(
        error.InvalidInitialStreamWindowSize,
        Channel.init(std.testing.allocator, "127.0.0.1:1", .{ .initial_stream_window_size = 0 }),
    );
    try std.testing.expectError(
        error.InvalidWriteWatermarks,
        Channel.init(std.testing.allocator, "127.0.0.1:1", .{
            .write_high_watermark_bytes = 8,
            .write_low_watermark_bytes = 8,
        }),
    );
}

test "reconnect backoff is bounded exponential with deterministic jitter" {
    const options: ReconnectOptions = .{
        .initial_backoff_ns = 100,
        .max_backoff_ns = 1_000,
        .multiplier_millis = 2000,
        .jitter_percent = 20,
    };
    try std.testing.expectEqual(@as(u64, 80), jitterReconnectBackoffNs(options, 100, 0));
    try std.testing.expectEqual(@as(u64, 120), jitterReconnectBackoffNs(options, 100, 40));
    try std.testing.expectEqual(@as(u64, 200), nextReconnectBackoffNs(options, 100));
    try std.testing.expectEqual(@as(u64, 1_000), nextReconnectBackoffNs(options, 800));
    try std.testing.expectEqual(@as(u64, 1_000), jitterReconnectBackoffNs(options, 1_000, 400));
    try std.testing.expectError(error.InvalidReconnectOptions, validateReconnectOptions(.{
        .initial_backoff_ns = 2,
        .max_backoff_ns = 1,
    }));
}

test "allow_initial_offline queues unary until the server becomes available" {
    const server = @import("server.zig");
    const service = @import("service.zig");
    const Handler = struct {
        calls: std.atomic.Value(usize) = .init(0),

        fn handle(
            self: *@This(),
            allocator: std.mem.Allocator,
            _: *service.ServerContext,
            request: []const u8,
        ) !service.UnaryResponse {
            _ = self.calls.fetchAdd(1, .monotonic);
            return service.UnaryResponse.ok(allocator, request);
        }
    };
    const Worker = struct {
        channel: *Channel,
        done: std.atomic.Value(bool) = .init(false),
        code: status.Code = .unknown,

        fn run(self: *@This()) void {
            var result = self.channel.callUnary(
                std.testing.allocator,
                "/test.Reconnect/InitialOffline",
                "queued",
                .{ .timeout_ns = 5 * std.time.ns_per_s },
            ) catch {
                self.done.store(true, .release);
                return;
            };
            defer result.deinit();
            self.code = result.status.code;
            self.done.store(true, .release);
        }
    };

    var address = try std.Io.net.IpAddress.parseIp4("127.0.0.1", 0);
    var reservation = try address.listen(std.testing.io, .{});
    var local_address: std.posix.sockaddr.in = undefined;
    var address_length: std.posix.socklen_t = @sizeOf(std.posix.sockaddr.in);
    if (std.posix.errno(std.posix.system.getsockname(
        reservation.socket.handle,
        @ptrCast(&local_address),
        &address_length,
    )) != .SUCCESS) return error.AddressQueryFailed;
    const port = std.mem.bigToNative(u16, local_address.port);
    reservation.deinit(std.testing.io);

    var target_buffer: [32]u8 = undefined;
    const target = try std.fmt.bufPrint(&target_buffer, "127.0.0.1:{d}", .{port});
    var channel = try Channel.init(std.testing.allocator, target, .{
        .reconnect = .{
            .allow_initial_offline = true,
            .initial_backoff_ns = std.time.ns_per_s,
            .max_backoff_ns = std.time.ns_per_s,
            .jitter_percent = 0,
        },
    });
    defer channel.deinit();
    // Let the initial socket close before starting the server loop. TSan cannot
    // distinguish an io_uring fd reuse from the socket it replaced.
    try std.testing.expect(waitForTestFlag(
        &channel.impl.test_observer.reconnect_scheduled,
        5 * std.time.ns_per_s,
    ));

    var worker = Worker{ .channel = &channel };
    const worker_thread = try std.Thread.spawn(.{}, Worker.run, .{&worker});
    var handler = Handler{};
    var test_server = try server.Server.init(std.testing.allocator, .{ .port = port });
    defer test_server.deinit();
    try test_server.registerUnary(
        "/test.Reconnect/InitialOffline",
        service.UnaryHandler.bind(Handler, &handler, Handler.handle),
    );
    try test_server.start();
    const completed = waitForTestFlag(&worker.done, 5 * std.time.ns_per_s);
    if (!completed) channel.shutdown();
    worker_thread.join();

    try std.testing.expect(completed);
    try std.testing.expectEqual(status.Code.ok, worker.code);
    try std.testing.expectEqual(@as(usize, 1), handler.calls.load(.acquire));
    channel.shutdown();
    channel.wait();
    try std.testing.expectEqual(@as(u32, 0), channel.impl.reconnect_attempt);
}

test "ordinary connection loss reconnects without replaying a submitted unary" {
    const server = @import("server.zig");
    const service = @import("service.zig");
    const Handler = struct {
        calls: std.atomic.Value(usize) = .init(0),

        fn handle(
            self: *@This(),
            allocator: std.mem.Allocator,
            _: *service.ServerContext,
            request: []const u8,
        ) !service.UnaryResponse {
            _ = self.calls.fetchAdd(1, .monotonic);
            return service.UnaryResponse.ok(allocator, request);
        }
    };
    const Worker = struct {
        channel: *Channel,
        done: std.atomic.Value(bool) = .init(false),
        code: status.Code = .unknown,

        fn run(self: *@This()) void {
            var result = self.channel.callUnary(
                std.testing.allocator,
                "/test.Reconnect/NoReplay",
                "first",
                .{ .timeout_ns = 5 * std.time.ns_per_s },
            ) catch {
                self.done.store(true, .release);
                return;
            };
            defer result.deinit();
            self.code = result.status.code;
            self.done.store(true, .release);
        }
    };

    var address = try std.Io.net.IpAddress.parseIp4("127.0.0.1", 0);
    var listener = try address.listen(std.testing.io, .{});
    var listener_open = true;
    defer if (listener_open) listener.deinit(std.testing.io);
    var local_address: std.posix.sockaddr.in = undefined;
    var address_length: std.posix.socklen_t = @sizeOf(std.posix.sockaddr.in);
    if (std.posix.errno(std.posix.system.getsockname(
        listener.socket.handle,
        @ptrCast(&local_address),
        &address_length,
    )) != .SUCCESS) return error.AddressQueryFailed;
    const port = std.mem.bigToNative(u16, local_address.port);
    var target_buffer: [32]u8 = undefined;
    const target = try std.fmt.bufPrint(&target_buffer, "127.0.0.1:{d}", .{port});

    const InitWorker = struct {
        target: []const u8,
        channel: ?Channel = null,

        fn run(self: *@This()) void {
            self.channel = Channel.init(std.testing.allocator, self.target, .{
                .reconnect = .{
                    .initial_backoff_ns = 10 * std.time.ns_per_ms,
                    .max_backoff_ns = 10 * std.time.ns_per_ms,
                    .jitter_percent = 0,
                },
            }) catch null;
        }
    };
    var init_worker = InitWorker{ .target = target };
    const init_thread = try std.Thread.spawn(.{}, InitWorker.run, .{&init_worker});
    var peer = try listener.accept(std.testing.io);
    init_thread.join();
    var channel = init_worker.channel orelse return error.ChannelInitFailed;
    defer channel.deinit();

    var worker = Worker{ .channel = &channel };
    const worker_thread = try std.Thread.spawn(.{}, Worker.run, .{&worker});
    try std.testing.expect(waitForTestFlag(
        &channel.impl.test_observer.operation_submitted,
        5 * std.time.ns_per_s,
    ));
    peer.close(std.testing.io);
    const first_completed = waitForTestFlag(&worker.done, 5 * std.time.ns_per_s);
    if (!first_completed) channel.shutdown();
    worker_thread.join();
    try std.testing.expect(first_completed);
    try std.testing.expectEqual(status.Code.unavailable, worker.code);

    listener.deinit(std.testing.io);
    listener_open = false;
    var handler = Handler{};
    var test_server = try server.Server.init(std.testing.allocator, .{ .port = port });
    defer test_server.deinit();
    try test_server.registerUnary(
        "/test.Reconnect/NoReplay",
        service.UnaryHandler.bind(Handler, &handler, Handler.handle),
    );
    try test_server.start();

    var second = try channel.callUnary(
        std.testing.allocator,
        "/test.Reconnect/NoReplay",
        "second",
        .{ .timeout_ns = 5 * std.time.ns_per_s },
    );
    defer second.deinit();
    try std.testing.expect(second.status.isOk());
    try std.testing.expectEqualStrings("second", second.payload);
    try std.testing.expectEqual(@as(usize, 1), handler.calls.load(.acquire));
    const stats = channel.operationalStats();
    try std.testing.expect(stats.reconnect_attempts >= 1);
    try std.testing.expect(stats.reconnect_successes >= 1);
    try std.testing.expect(stats.reconnect_transport_failure >= 1);
    try std.testing.expectEqual(@as(u64, 0), stats.reconnect_goaway);
    try std.testing.expectEqual(@as(u64, 1), stats.terminal_other);
    try std.testing.expectEqual(@as(u64, 1), stats.terminal_ok);
}

test "queued unary deadline expires during reconnect backoff" {
    var address = try std.Io.net.IpAddress.parseIp4("127.0.0.1", 0);
    var reservation = try address.listen(std.testing.io, .{});
    var local_address: std.posix.sockaddr.in = undefined;
    var address_length: std.posix.socklen_t = @sizeOf(std.posix.sockaddr.in);
    if (std.posix.errno(std.posix.system.getsockname(
        reservation.socket.handle,
        @ptrCast(&local_address),
        &address_length,
    )) != .SUCCESS) return error.AddressQueryFailed;
    const port = std.mem.bigToNative(u16, local_address.port);
    reservation.deinit(std.testing.io);
    var target_buffer: [32]u8 = undefined;
    const target = try std.fmt.bufPrint(&target_buffer, "127.0.0.1:{d}", .{port});
    var channel = try Channel.init(std.testing.allocator, target, .{
        .reconnect = .{
            .allow_initial_offline = true,
            .initial_backoff_ns = std.time.ns_per_s,
            .max_backoff_ns = std.time.ns_per_s,
            .jitter_percent = 0,
        },
    });
    defer channel.deinit();

    var result = try channel.callUnary(
        std.testing.allocator,
        "/test.Reconnect/Deadline",
        "expires",
        .{ .timeout_ns = 10 * std.time.ns_per_ms },
    );
    defer result.deinit();
    try std.testing.expectEqual(status.Code.deadline_exceeded, result.status.code);
    const stats = channel.operationalStats();
    try std.testing.expectEqual(@as(u64, 0), stats.active_unary_calls);
    try std.testing.expectEqual(@as(u64, 0), stats.pending_unary_calls);
    try std.testing.expectEqual(@as(u64, 1), stats.pending_unary_calls_high_water);
    try std.testing.expectEqual(@as(u64, 1), stats.terminal_deadline_exceeded);
}

test "channel shutdown cancels reconnect backoff and drains" {
    var address = try std.Io.net.IpAddress.parseIp4("127.0.0.1", 0);
    var reservation = try address.listen(std.testing.io, .{});
    var local_address: std.posix.sockaddr.in = undefined;
    var address_length: std.posix.socklen_t = @sizeOf(std.posix.sockaddr.in);
    if (std.posix.errno(std.posix.system.getsockname(
        reservation.socket.handle,
        @ptrCast(&local_address),
        &address_length,
    )) != .SUCCESS) return error.AddressQueryFailed;
    const port = std.mem.bigToNative(u16, local_address.port);
    reservation.deinit(std.testing.io);
    var target_buffer: [32]u8 = undefined;
    const target = try std.fmt.bufPrint(&target_buffer, "127.0.0.1:{d}", .{port});
    var channel = try Channel.init(std.testing.allocator, target, .{
        .reconnect = .{
            .allow_initial_offline = true,
            .initial_backoff_ns = std.time.ns_per_hour,
            .max_backoff_ns = std.time.ns_per_hour,
            .jitter_percent = 0,
        },
    });
    defer channel.deinit();

    channel.shutdown();
    const first_waiter = try std.Thread.spawn(.{}, Channel.wait, .{&channel});
    const second_waiter = try std.Thread.spawn(.{}, Channel.wait, .{&channel});
    first_waiter.join();
    second_waiter.join();
    try std.testing.expectEqual(State.stopped, channel.impl.state);
    try std.testing.expectEqual(@as(usize, 0), channel.impl.deadline_heap.items.len);
    try std.testing.expect(channel.impl.reconnect_heap_index == null);
}

test "client stream handle outlives channel teardown" {
    const server = @import("server.zig");
    const TerminalState = struct {
        terminals: usize = 0,

        fn onMessage(
            _: ?*anyopaque,
            _: stream.ClientStream,
            _: []const u8,
            _: Compression,
        ) stream.ReceiveAction {
            return .continue_receiving;
        }

        fn onTerminal(
            context: ?*anyopaque,
            _: stream.ClientStream,
            _: status.Status,
            _: *const metadata.Metadata,
        ) void {
            const self: *@This() = @ptrCast(@alignCast(context.?));
            self.terminals += 1;
        }
    };

    var test_server = try server.Server.init(std.testing.allocator, .{});
    defer test_server.deinit();
    try test_server.start();

    var target_buffer: [32]u8 = undefined;
    const target = try std.fmt.bufPrint(&target_buffer, "127.0.0.1:{d}", .{try test_server.port()});
    var channel = try Channel.init(std.testing.allocator, target, .{});
    var terminal_state = TerminalState{};
    var client_stream = try channel.openStream(
        "/test.Stream/OutlivesChannel",
        .{},
        .{
            .context = &terminal_state,
            .on_message = TerminalState.onMessage,
            .on_terminal = TerminalState.onTerminal,
        },
    );

    const owner = channel.impl.serialized_allocator;
    owner.retain();
    defer owner.release();
    try std.testing.expectEqual(@as(usize, 1), channel.streamAdmissionStats().retained_streams);
    channel.shutdown();
    channel.wait();
    const stats = channel.operationalStats();
    try std.testing.expectEqual(@as(u64, 0), stats.active_streams);
    try std.testing.expectEqual(@as(u64, 0), stats.active_connections);
    try std.testing.expectEqual(@as(u64, 1), stats.terminal_other);
    try std.testing.expectEqual(@as(usize, 1), stats.stream_admission.retained_streams);
    channel.deinit();
    try std.testing.expectEqual(@as(usize, 1), owner.stream_admission.snapshot().retained_streams);
    const client_state: *ClientStreamState = @ptrCast(@alignCast(client_stream.context));
    try std.testing.expect(client_state.impl == null);
    try std.testing.expectEqual(@as(usize, 1), terminal_state.terminals);
    try std.testing.expectError(error.StreamClosed, client_stream.send("late", .{}));
    try std.testing.expectError(error.StreamClosed, client_stream.closeSend());
    try std.testing.expectError(error.StreamClosed, client_stream.resumeReceive());
    client_stream.cancel();
    client_stream.deinit();
    try std.testing.expectEqual(@as(usize, 0), owner.stream_admission.snapshot().retained_streams);
    try std.testing.expectEqual(@as(usize, 0), owner.stream_admission.snapshot().reserved_buffer_bytes);
}

test "client stream cancellation closes command surface" {
    var host = [_:0]u8{'x'};
    var serialized_allocator: SerializedAllocator = undefined;
    var impl: Impl = undefined;
    initTestImpl(&impl, &serialized_allocator, host[0..1 :0]);
    var received: usize = 0;
    const client_stream = try ClientStreamState.init(
        &impl,
        "/test.Stream/Cancel",
        .{},
        .{
            .context = &received,
            .on_message = StreamTestCallbacks.onMessage,
            .on_terminal = StreamTestCallbacks.onTerminal,
        },
    );
    client_stream.loop_owned = false;
    var handle = client_stream.handle();
    defer handle.deinit();

    handle.cancel();
    try std.testing.expectError(error.StreamClosed, handle.send("late", .{}));
    try std.testing.expectError(error.StreamClosed, handle.closeSend());
    try std.testing.expectError(error.StreamClosed, handle.resumeReceive());
}

test "client stream requires configured message compression" {
    var host = [_:0]u8{'x'};
    var serialized_allocator: SerializedAllocator = undefined;
    var impl: Impl = undefined;
    initTestImpl(&impl, &serialized_allocator, host[0..1 :0]);
    var received: usize = 0;

    const identity_stream = try ClientStreamState.init(
        &impl,
        "/test.Stream/Identity",
        .{},
        .{
            .context = &received,
            .on_message = StreamTestCallbacks.onMessage,
            .on_terminal = StreamTestCallbacks.onTerminal,
        },
    );
    identity_stream.loop_owned = false;
    var identity_handle = identity_stream.handle();
    defer identity_handle.deinit();
    try std.testing.expectError(
        error.CompressionNotConfigured,
        identity_handle.send("compressed", .{ .compression = .gzip }),
    );

    const gzip_stream = try ClientStreamState.init(
        &impl,
        "/test.Stream/Gzip",
        .{ .send_compression = .gzip },
        .{
            .context = &received,
            .on_message = StreamTestCallbacks.onMessage,
            .on_terminal = StreamTestCallbacks.onTerminal,
        },
    );
    gzip_stream.loop_owned = false;
    var gzip_handle = gzip_stream.handle();
    defer gzip_handle.deinit();
    try gzip_handle.send("compressed", .{ .compression = .gzip });
}

test "GOAWAY rejects only unaccepted client stream IDs" {
    try std.testing.expect(goAwayRejectsStream(-1, 3));
    try std.testing.expect(!goAwayRejectsStream(1, 3));
    try std.testing.expect(!goAwayRejectsStream(3, 3));
    try std.testing.expect(goAwayRejectsStream(5, 3));
}

test "initial grpc-status requires trailers-only END_STREAM" {
    var host = [_:0]u8{'x'};
    var serialized_allocator: SerializedAllocator = undefined;
    var impl: Impl = undefined;
    initTestImpl(&impl, &serialized_allocator, host[0..1 :0]);
    var received: usize = 0;
    const client_stream = try ClientStreamState.init(
        &impl,
        "/test.Stream/Duplex",
        .{},
        .{
            .context = &received,
            .on_message = StreamTestCallbacks.onMessage,
            .on_terminal = StreamTestCallbacks.onTerminal,
        },
    );
    client_stream.loop_owned = false;
    var handle = client_stream.handle();
    defer handle.deinit();

    client_stream.resetHeaderBlock(.response);
    try client_stream.block_metadata.append("x-invalid", "present");
    client_stream.block_grpc_status = @backingInt(status.Code.ok);
    try std.testing.expect(!try finishClientHeaderBlock(client_stream, false));
    try std.testing.expectEqual(@as(usize, 0), client_stream.initial_metadata.items().len);
    try std.testing.expectEqual(@as(usize, 0), client_stream.trailing_metadata.items().len);

    client_stream.resetHeaderBlock(.response);
    try client_stream.block_metadata.append("x-trailers-only", "present");
    client_stream.block_grpc_status = @backingInt(status.Code.ok);
    try std.testing.expect(try finishClientHeaderBlock(client_stream, true));
    try std.testing.expectEqualStrings(
        "present",
        client_stream.trailing_metadata.getFirst("x-trailers-only").?,
    );
}

test "RST error codes map to gRPC status" {
    try std.testing.expectEqual(status.Code.cancelled, streamErrorStatus(c.NGHTTP2_CANCEL).code);
    try std.testing.expectEqual(
        status.Code.resource_exhausted,
        streamErrorStatus(c.NGHTTP2_ENHANCE_YOUR_CALM).code,
    );
    try std.testing.expectEqual(
        status.Code.unavailable,
        streamErrorStatus(c.NGHTTP2_REFUSED_STREAM).code,
    );
    try std.testing.expectEqual(
        status.Code.unavailable,
        streamErrorStatus(c.NGHTTP2_INTERNAL_ERROR).code,
    );
}

test "client stream command state owns bounded outbound frames" {
    var host = [_:0]u8{'x'};
    var serialized_allocator: SerializedAllocator = undefined;
    var impl: Impl = undefined;
    initTestImpl(&impl, &serialized_allocator, host[0..1 :0]);
    var received: usize = 0;
    const client_stream = try ClientStreamState.init(
        &impl,
        "/test.Stream/Duplex",
        .{ .limits = .{
            .max_message_size = 16,
            .max_inbound_buffer_size = 21,
            .max_outbound_buffer_size = 21,
        } },
        .{
            .context = &received,
            .on_message = StreamTestCallbacks.onMessage,
            .on_terminal = StreamTestCallbacks.onTerminal,
        },
    );
    client_stream.loop_owned = false;
    var handle = client_stream.handle();
    defer handle.deinit();

    try handle.send("payload", .{});
    try std.testing.expectEqual(@as(usize, frame.header_size + 7), client_stream.outbound_buffered);
    try std.testing.expectError(error.WouldBlock, handle.send("12345678", .{}));
    try std.testing.expect(client_stream.backpressure_requested);
    try handle.closeSend();
    try std.testing.expectError(error.SendClosed, handle.send("later", .{}));
}

test "client stream provider defers and emits EOF only after drain" {
    var host = [_:0]u8{'x'};
    var serialized_allocator: SerializedAllocator = undefined;
    var impl: Impl = undefined;
    initTestImpl(&impl, &serialized_allocator, host[0..1 :0]);
    var received: usize = 0;
    const client_stream = try ClientStreamState.init(
        &impl,
        "/test.Stream/Duplex",
        .{},
        .{
            .context = &received,
            .on_message = StreamTestCallbacks.onMessage,
            .on_terminal = StreamTestCallbacks.onTerminal,
        },
    );
    defer client_stream.destroyUnqueued();

    var source: c.nghttp2_data_source = .{ .ptr = client_stream };
    var output: [64]u8 = undefined;
    var data_flags: u32 = 0;
    try std.testing.expectEqual(
        @as(c.nghttp2_ssize, c.NGHTTP2_ERR_DEFERRED),
        readClientStreamData(null, 1, &output, output.len, &data_flags, &source, null),
    );
    try std.testing.expectEqual(@as(u32, 0), data_flags);

    const encoded = try frame.encode(impl.allocator, "request");
    try client_stream.outbound.append(impl.allocator, .{ .frame_bytes = encoded });
    client_stream.outbound_buffered = encoded.len;
    client_stream.allocator_owner.operational.add("stream_outbound_bytes", encoded.len);
    client_stream.send_open = false;
    data_flags = 0;
    try std.testing.expectEqual(
        @as(c.nghttp2_ssize, @intCast(encoded.len)),
        readClientStreamData(null, 1, &output, output.len, &data_flags, &source, null),
    );
    try std.testing.expect(data_flags & c.NGHTTP2_DATA_FLAG_EOF != 0);
    try std.testing.expectEqual(@as(usize, 0), client_stream.outbound_buffered);
    try std.testing.expectEqual(@as(u64, 0), serialized_allocator.operational.snapshot().stream_outbound_bytes);
    try std.testing.expectEqual(@as(u64, 12), serialized_allocator.operational.snapshot().stream_outbound_bytes_high_water);
}

test "client receive resume retains credit when delivery pauses again" {
    const ReceiveState = struct {
        messages: usize = 0,

        fn onMessage(
            context: ?*anyopaque,
            _: stream.ClientStream,
            payload: []const u8,
            _: Compression,
        ) stream.ReceiveAction {
            const self: *@This() = @ptrCast(@alignCast(context.?));
            self.messages += payload.len;
            return if (self.messages == payload.len) .pause else .continue_receiving;
        }
    };

    var host = [_:0]u8{'x'};
    var serialized_allocator: SerializedAllocator = undefined;
    var impl: Impl = undefined;
    initTestImpl(&impl, &serialized_allocator, host[0..1 :0]);
    var receive_state = ReceiveState{};
    const client_stream = try ClientStreamState.init(
        &impl,
        "/test.Stream/Duplex",
        .{ .limits = .{
            .max_message_size = 16,
            .max_inbound_buffer_size = 42,
            .max_outbound_buffer_size = 21,
        } },
        .{
            .context = &receive_state,
            .on_message = ReceiveState.onMessage,
            .on_terminal = StreamTestCallbacks.onTerminal,
        },
    );
    client_stream.loop_owned = false;
    var handle = client_stream.handle();
    defer handle.deinit();

    const first = try frame.encode(impl.allocator, "one");
    defer impl.allocator.free(first);
    const second = try frame.encode(impl.allocator, "two");
    defer impl.allocator.free(second);
    try client_stream.decoder.feed(first);
    try client_stream.decoder.feed(second);
    client_stream.receive_paused = true;
    client_stream.deferred_stream_credit = first.len + second.len;
    try decodeAvailableMessages(client_stream);
    try std.testing.expectEqual(@as(usize, 2), client_stream.inbound.items.len);
    try std.testing.expectEqual(@as(u64, 16), serialized_allocator.operational.snapshot().stream_inbound_bytes);
    try std.testing.expectEqual(@as(usize, 0), receive_state.messages);

    try deliverInboundMessages(client_stream);
    try std.testing.expect(client_stream.receive_paused);
    try std.testing.expectEqual(@as(usize, 3), receive_state.messages);
    try std.testing.expectEqual(first.len + second.len, client_stream.deferred_stream_credit);
    try std.testing.expect(!canReturnDeferredStreamCredit(
        client_stream.receive_paused,
        client_stream.transport_closed,
    ));

    try deliverInboundMessages(client_stream);
    try std.testing.expect(!client_stream.receive_paused);
    try std.testing.expectEqual(@as(usize, 6), receive_state.messages);
    try std.testing.expectEqual(@as(usize, 0), client_stream.inbound.items.len);
    try std.testing.expect(canReturnDeferredStreamCredit(
        client_stream.receive_paused,
        client_stream.transport_closed,
    ));
    try std.testing.expect(!canReturnDeferredStreamCredit(false, true));
    try client_stream.decoder.finish();
    try std.testing.expectEqual(@as(u64, 0), serialized_allocator.operational.snapshot().stream_inbound_bytes);
    try std.testing.expectEqual(@as(u64, 16), serialized_allocator.operational.snapshot().stream_inbound_bytes_high_water);
}

fn expectDeadlineHeapConsistent(impl: *const Impl) !void {
    for (impl.deadline_heap.items, 0..) |entry, index| {
        try std.testing.expectEqual(@as(?usize, index), deadlineTargetIndex(entry.target).*);
        if (index != 0) {
            try std.testing.expect(impl.deadline_heap.items[(index - 1) / 2].expires_at_ns <= entry.expires_at_ns);
        }
    }
}

test "TLS unary request DATA fits records without losing bytes" {
    var host = [_:0]u8{'x'};
    var serialized_allocator: SerializedAllocator = undefined;
    var impl: Impl = undefined;
    initTestImpl(&impl, &serialized_allocator, host[0..1 :0]);
    var payload: [32 * 1024]u8 = undefined;
    for (&payload, 0..) |*byte, index| byte.* = @truncate(index ^ (index >> 8));
    const operation = try Operation.init(&impl, "/test.Tls/Unary", &payload, .{});
    defer operation.deinit();
    var batch: std.ArrayList(u8) = .empty;
    defer batch.deinit(impl.allocator);
    impl.tls_send_batch = &batch;
    var received: std.ArrayList(u8) = .empty;
    defer received.deinit(std.testing.allocator);
    var source: c.nghttp2_data_source = .{ .ptr = operation };
    var outgoing = std.mem.zeroes(c.nghttp2_frame);
    const header: [9]u8 = @splat(0);
    var output: [16 * 1024]u8 = undefined;
    var flags: u32 = 0;
    while (flags & c.NGHTTP2_DATA_FLAG_EOF == 0) {
        batch.clearRetainingCapacity();
        const count = readRequestData(null, 1, &output, output.len, &flags, &source, null);
        try std.testing.expect(count > 0);
        try std.testing.expect(flags & c.NGHTTP2_DATA_FLAG_NO_COPY != 0);
        try std.testing.expectEqual(c.NGHTTP2_ERR_PAUSE, sendRequestData(null, &outgoing, &header, @intCast(count), &source, null));
        try std.testing.expect(batch.items.len <= 16 * 1024);
        try received.appendSlice(std.testing.allocator, batch.items[header.len..]);
    }
    try std.testing.expectEqualSlices(u8, operation.request_frame, received.items);
    impl.tls_send_batch = null;
    operation.request_offset = 0;
    flags = 0;
    try std.testing.expectEqual(@as(c.nghttp2_ssize, output.len), readRequestData(null, 1, &output, output.len, &flags, &source, null));
    try std.testing.expectEqual(@as(u32, 0), flags);
    try std.testing.expectEqualSlices(u8, operation.request_frame[0..output.len], &output);
}

test "client deadline heap orders updates and mixed targets" {
    var host = [_:0]u8{'x'};
    var serialized_allocator: SerializedAllocator = undefined;
    var impl: Impl = undefined;
    initTestImpl(&impl, &serialized_allocator, host[0..1 :0]);
    defer impl.deadline_heap.deinit(impl.allocator);
    const first = try Operation.init(&impl, "/test.Deadline/First", "", .{});
    defer first.deinit();
    const second = try Operation.init(&impl, "/test.Deadline/Second", "", .{});
    defer second.deinit();
    var received: usize = 0;
    const client_stream = try ClientStreamState.init(
        &impl,
        "/test.Deadline/Stream",
        .{},
        .{
            .context = &received,
            .on_message = StreamTestCallbacks.onMessage,
            .on_terminal = StreamTestCallbacks.onTerminal,
        },
    );
    defer client_stream.destroyUnqueued();

    try deadlineHeapInsertOrUpdate(&impl, .{ .operation = first }, 40);
    try deadlineHeapInsertOrUpdate(&impl, .{ .tls_handshake = &impl }, 20);
    try deadlineHeapInsertOrUpdate(&impl, .{ .client_stream = client_stream }, 30);
    try deadlineHeapInsertOrUpdate(&impl, .{ .operation = second }, 10);
    try expectDeadlineHeapConsistent(&impl);
    try std.testing.expect(deadlineTargetsEqual(deadlineHeapPeek(&impl).?.target, .{ .operation = second }));

    try deadlineHeapInsertOrUpdate(&impl, .{ .operation = first }, 5);
    try expectDeadlineHeapConsistent(&impl);
    try std.testing.expect(deadlineTargetsEqual(deadlineHeapPeek(&impl).?.target, .{ .operation = first }));

    try deadlineHeapInsertOrUpdate(&impl, .{ .operation = first }, 50);
    try expectDeadlineHeapConsistent(&impl);
    try std.testing.expect(deadlineTargetsEqual(deadlineHeapPeek(&impl).?.target, .{ .operation = second }));

    const expected = [_]u64{ 10, 20, 30, 50 };
    for (expected) |expiry| {
        const entry = deadlineHeapPop(&impl).?;
        try std.testing.expectEqual(expiry, entry.expires_at_ns);
        try std.testing.expectEqual(@as(?usize, null), deadlineTargetIndex(entry.target).*);
        try expectDeadlineHeapConsistent(&impl);
    }
}

test "client deadline heap removes root middle and last" {
    var host = [_:0]u8{'x'};
    var serialized_allocator: SerializedAllocator = undefined;
    var impl: Impl = undefined;
    initTestImpl(&impl, &serialized_allocator, host[0..1 :0]);
    defer impl.deadline_heap.deinit(impl.allocator);
    var operations: [7]*Operation = undefined;
    var initialized: usize = 0;
    defer for (operations[0..initialized]) |operation| operation.deinit();
    for (&operations, 0..) |*operation, index| {
        operation.* = try Operation.init(&impl, "/test.Deadline/Remove", "", .{});
        initialized += 1;
        try deadlineHeapInsertOrUpdate(&impl, .{ .operation = operation.* }, @intCast((index + 1) * 10));
    }

    const root = impl.deadline_heap.items[0].target;
    try std.testing.expect(deadlineHeapRemove(&impl, root));
    try std.testing.expectEqual(@as(?usize, null), deadlineTargetIndex(root).*);
    try expectDeadlineHeapConsistent(&impl);
    const middle = impl.deadline_heap.items[impl.deadline_heap.items.len / 2].target;
    try std.testing.expect(deadlineHeapRemove(&impl, middle));
    try std.testing.expectEqual(@as(?usize, null), deadlineTargetIndex(middle).*);
    try expectDeadlineHeapConsistent(&impl);
    const last = impl.deadline_heap.items[impl.deadline_heap.items.len - 1].target;
    try std.testing.expect(deadlineHeapRemove(&impl, last));
    try std.testing.expectEqual(@as(?usize, null), deadlineTargetIndex(last).*);
    try expectDeadlineHeapConsistent(&impl);
    while (deadlineHeapPop(&impl)) |entry| {
        try std.testing.expectEqual(@as(?usize, null), deadlineTargetIndex(entry.target).*);
    }
}

test "waiting operation queue preserves FIFO and middle unlink" {
    var host = [_:0]u8{'x'};
    var serialized_allocator: SerializedAllocator = undefined;
    var impl: Impl = undefined;
    initTestImpl(&impl, &serialized_allocator, host[0..1 :0]);
    const first = try Operation.init(&impl, "/test.Waiting/First", "", .{});
    defer first.deinit();
    const middle = try Operation.init(&impl, "/test.Waiting/Middle", "", .{});
    defer middle.deinit();
    const last = try Operation.init(&impl, "/test.Waiting/Last", "", .{});
    defer last.deinit();

    appendWaitingOperation(&impl, first);
    appendWaitingOperation(&impl, middle);
    appendWaitingOperation(&impl, last);
    try std.testing.expect(impl.waiting_operation_head == first);
    try std.testing.expect(impl.waiting_operation_tail == last);
    try std.testing.expect(first.waiting_prev == null);
    try std.testing.expect(first.waiting_next == middle);
    try std.testing.expect(middle.waiting_prev == first);
    try std.testing.expect(middle.waiting_next == last);
    try std.testing.expect(last.waiting_prev == middle);
    try std.testing.expect(last.waiting_next == null);

    try std.testing.expect(removeWaitingOperation(&impl, middle));
    try std.testing.expect(!middle.waiting_queued);
    try std.testing.expect(middle.waiting_prev == null);
    try std.testing.expect(middle.waiting_next == null);
    try std.testing.expect(first.waiting_next == last);
    try std.testing.expect(last.waiting_prev == first);
    try std.testing.expect(impl.waiting_operation_head == first);
    try std.testing.expect(impl.waiting_operation_tail == last);

    try std.testing.expect(popWaitingOperation(&impl) == first);
    try std.testing.expect(impl.waiting_operation_head == last);
    try std.testing.expect(impl.waiting_operation_tail == last);
    try std.testing.expect(last.waiting_prev == null);
    try std.testing.expect(popWaitingOperation(&impl) == last);
    try std.testing.expect(popWaitingOperation(&impl) == null);
    try std.testing.expect(impl.waiting_operation_head == null);
    try std.testing.expect(impl.waiting_operation_tail == null);
}

test "waiting unary deadline removes ownership before completion" {
    var host = [_:0]u8{'x'};
    var serialized_allocator: SerializedAllocator = undefined;
    var impl: Impl = undefined;
    initTestImpl(&impl, &serialized_allocator, host[0..1 :0]);
    defer impl.deadline_heap.deinit(impl.allocator);
    const operation = try Operation.init(&impl, "/test.Deadline/Waiting", "", .{});
    operation.deadline_ns = 100;
    appendWaitingOperation(&impl, operation);
    try deadlineHeapInsertOrUpdate(&impl, .{ .operation = operation }, operation.deadline_ns.?);

    try expireDeadlines(&impl, 100);
    try std.testing.expect(operation.done);
    try std.testing.expect(operation.deadline_expired);
    try std.testing.expectEqual(status.Code.deadline_exceeded, operation.response_code);
    try std.testing.expect(!operation.waiting_queued);
    try std.testing.expect(operation.waiting_prev == null);
    try std.testing.expect(operation.waiting_next == null);
    try std.testing.expectEqual(@as(?usize, null), operation.deadline_heap_index);
    try std.testing.expect(impl.waiting_operation_head == null);
    try std.testing.expect(impl.waiting_operation_tail == null);
    try std.testing.expectEqual(@as(usize, 0), impl.deadline_heap.items.len);
    operation.deinit();
}

test "unary cancellation removes queued work and rejects source reuse" {
    var host = [_:0]u8{'x'};
    var serialized_allocator: SerializedAllocator = undefined;
    var impl: Impl = undefined;
    initTestImpl(&impl, &serialized_allocator, host[0..1 :0]);
    impl.async_handle = try transport.initWatcher(xev.Async);
    defer impl.async_handle.deinit();
    defer impl.deadline_heap.deinit(impl.allocator);
    var source = try call.Cancellation.init(std.testing.allocator);
    defer source.deinit();
    const operation = try Operation.init(&impl, "/test.Cancel/Waiting", "", .{ .cancellation = &source });
    defer operation.deinit();
    try std.testing.expectError(error.CancellationAlreadyUsed, Operation.init(&impl, "/test.Cancel/Waiting", "", .{ .cancellation = &source }));
    appendWaitingOperation(&impl, operation);
    try deadlineHeapInsertOrUpdate(&impl, .{ .operation = operation }, 100);
    source.cancel();
    source.cancel();
    try processUnaryCancellations(&impl);
    try std.testing.expect(operation.done);
    try std.testing.expectEqual(status.Code.cancelled, operation.response_code);
    try std.testing.expect(impl.waiting_operation_head == null);
    try std.testing.expectEqual(@as(usize, 0), impl.deadline_heap.items.len);
    try expireDeadlines(&impl, 100);
    try std.testing.expectEqual(status.Code.cancelled, operation.response_code);
}

test "draining unary cancellation survives a scan before pending transfer" {
    var host = [_:0]u8{'x'};
    var serialized_allocator: SerializedAllocator = undefined;
    var impl: Impl = undefined;
    initTestImpl(&impl, &serialized_allocator, host[0..1 :0]);
    impl.state = .running;
    impl.connection_state = .draining;
    impl.async_handle = try transport.initWatcher(xev.Async);
    defer impl.async_handle.deinit();
    defer impl.pending.deinit(impl.allocator);
    var source = try call.Cancellation.init(std.testing.allocator);
    defer source.deinit();
    const operation = try Operation.init(&impl, "/test.Cancel/Pending", "", .{ .cancellation = &source });
    defer {
        _ = removeWaitingOperation(&impl, operation);
        operation.deinit();
    }
    const unaffected = try Operation.init(&impl, "/test.Cancel/Unaffected", "", .{});
    defer unaffected.deinit();
    appendWaitingOperation(&impl, unaffected);
    defer _ = removeWaitingOperation(&impl, unaffected);

    // Reproduce the interleaving without scheduler timing: the loop takes its
    // current batch, then a producer enqueues cancelled work before the scan.
    var batch: std.ArrayList(*Operation) = .empty;
    defer batch.deinit(impl.allocator);
    impl.mutex.lockUncancelable(syncIo());
    std.mem.swap(std.ArrayList(*Operation), &batch, &impl.pending);
    impl.mutex.unlock(syncIo());
    source.cancel();
    try std.testing.expect(try impl.enqueue(operation));
    try std.testing.expectEqual(@as(usize, 0), batch.items.len);
    try std.testing.expect(impl.unary_cancel_pending.load(.acquire));
    try processUnaryCancellations(&impl);
    try std.testing.expect(!impl.unary_cancel_pending.load(.acquire));
    try std.testing.expect(!operation.done);
    try std.testing.expect(operation.deadline_ns == null);

    // The next transfer must notice cancellation even though the wake flag is
    // clear and draining prevents request submission or deadline-based progress.
    processPending(&impl);
    try std.testing.expect(operation.done);
    try std.testing.expectEqual(status.Code.cancelled, operation.response_code);
    try std.testing.expect(!operation.waiting_queued);
    try std.testing.expectEqual(@as(usize, 0), impl.pending.items.len);
    try std.testing.expectEqual(ConnectionState.draining, impl.connection_state);
    try std.testing.expect(!unaffected.done);
    try std.testing.expect(impl.waiting_operation_head == unaffected);
    try std.testing.expect(impl.waiting_operation_tail == unaffected);
    processPending(&impl);
    try std.testing.expectEqual(status.Code.cancelled, operation.response_code);
}

test "raw unary cancellation supports blocking and async calls without closing the connection" {
    const server = @import("server.zig");
    const service = @import("service.zig");
    const Handler = struct {
        entered: std.Io.Semaphore = .{},
        release: std.Io.Semaphore = .{},

        fn handle(self: *@This(), allocator: std.mem.Allocator, _: *service.ServerContext, request: []const u8) !service.UnaryResponse {
            if (std.mem.eql(u8, request, "blocked")) {
                self.entered.post(std.testing.io);
                self.release.waitUncancelable(std.testing.io);
            }
            return service.UnaryResponse.ok(allocator, request);
        }
    };
    const Completion = struct {
        done: std.Io.Semaphore = .{},
        code: status.Code = .unknown,
        count: usize = 0,

        fn complete(context: ?*anyopaque, result: call.AsyncResult) void {
            const self: *@This() = @ptrCast(@alignCast(context.?));
            self.code = result.status.code;
            self.count += 1;
            self.done.post(std.testing.io);
        }

        fn run(self: *@This(), channel: *Channel, source: *call.Cancellation) void {
            var result = channel.callUnary(std.testing.allocator, "/test.Cancel/Unary", "blocked", .{
                .cancellation = source,
                .timeout_ns = 5 * std.time.ns_per_s,
            }) catch {
                self.done.post(std.testing.io);
                return;
            };
            defer result.deinit();
            self.code = result.status.code;
            self.count += 1;
            self.done.post(std.testing.io);
        }
    };
    var handler: Handler = .{};
    var test_server = try server.Server.init(std.testing.allocator, .{});
    defer test_server.deinit();
    try test_server.registerUnary("/test.Cancel/Unary", service.UnaryHandler.bind(Handler, &handler, Handler.handle));
    try test_server.start();
    var target_buffer: [32]u8 = undefined;
    const target = try std.fmt.bufPrint(&target_buffer, "127.0.0.1:{d}", .{try test_server.port()});
    var channel = try Channel.init(std.testing.allocator, target, .{});
    var channel_alive = true;
    defer if (channel_alive) channel.deinit();

    var pre = try call.Cancellation.init(std.testing.allocator);
    defer pre.deinit();
    pre.cancel();
    var cancelled = try channel.callUnary(std.testing.allocator, "/test.Cancel/Unary", "blocked", .{ .cancellation = &pre });
    defer cancelled.deinit();
    try std.testing.expectEqual(status.Code.cancelled, cancelled.status.code);

    for ([_]bool{ false, true }) |asynchronous| {
        var source = try call.Cancellation.init(std.testing.allocator);
        defer source.deinit();
        var completion: Completion = .{};
        var thread: ?std.Thread = null;
        if (asynchronous) {
            try channel.callUnaryAsync("/test.Cancel/Unary", "blocked", .{
                .cancellation = &source,
                .timeout_ns = 5 * std.time.ns_per_s,
            }, .{ .context = &completion, .on_complete = Completion.complete });
        } else {
            thread = try std.Thread.spawn(.{}, Completion.run, .{ &completion, &channel, &source });
        }
        handler.entered.waitUncancelable(std.testing.io);
        var other: Completion = .{};
        try channel.callUnaryAsync("/test.Cancel/Unary", "healthy", .{}, .{
            .context = &other,
            .on_complete = Completion.complete,
        });
        source.cancel();
        source.cancel();
        completion.done.waitUncancelable(std.testing.io);
        handler.release.post(std.testing.io);
        if (thread) |worker| worker.join();
        other.done.waitUncancelable(std.testing.io);
        try std.testing.expectEqual(status.Code.ok, other.code);
        try std.testing.expectEqual(status.Code.cancelled, completion.code);
        var healthy = try channel.callUnary(std.testing.allocator, "/test.Cancel/Unary", "healthy", .{});
        defer healthy.deinit();
        try std.testing.expectEqualStrings("healthy", healthy.payload);
        try std.testing.expectEqual(@as(usize, 1), completion.count);
        try std.testing.expectEqual(@as(usize, 0), channel.unaryAdmissionStats().retained_calls);
    }
    var completed_source = try call.Cancellation.init(std.testing.allocator);
    defer completed_source.deinit();
    var healthy = try channel.callUnary(std.testing.allocator, "/test.Cancel/Unary", "healthy", .{ .cancellation = &completed_source });
    defer healthy.deinit();
    try std.testing.expectEqual(status.Code.ok, healthy.status.code);
    // Race cancellation against normal responses; either terminal may win.
    for (0..32) |_| {
        var source = try call.Cancellation.init(std.testing.allocator);
        defer source.deinit();
        var completion: Completion = .{};
        try channel.callUnaryAsync("/test.Cancel/Unary", "healthy", .{ .cancellation = &source }, .{
            .context = &completion,
            .on_complete = Completion.complete,
        });
        const canceller = try std.Thread.spawn(.{}, call.Cancellation.cancel, .{&source});
        completion.done.waitUncancelable(std.testing.io);
        canceller.join();
        try std.testing.expect(completion.code == .ok or completion.code == .cancelled);
        try std.testing.expectEqual(@as(usize, 1), completion.count);
    }
    try std.testing.expectEqual(@as(usize, 1), channel.impl.connect_count.load(.monotonic));
    // The call owns its state even when the application drops the source early.
    var dropped_source = try call.Cancellation.init(std.testing.allocator);
    var shutdown_completion: Completion = .{};
    try channel.callUnaryAsync("/test.Cancel/Unary", "blocked", .{ .cancellation = &dropped_source }, .{
        .context = &shutdown_completion,
        .on_complete = Completion.complete,
    });
    dropped_source.deinit();
    handler.entered.waitUncancelable(std.testing.io);
    channel.deinit();
    channel_alive = false;
    handler.release.post(std.testing.io);
    try std.testing.expectEqual(@as(usize, 1), shutdown_completion.count);
    completed_source.cancel();
}

test "unary cancellation completes under write backpressure before stream retirement" {
    const Completion = struct {
        count: usize = 0,
        code: status.Code = .unknown,

        fn complete(context: ?*anyopaque, result: call.AsyncResult) void {
            const self: *@This() = @ptrCast(@alignCast(context.?));
            self.count += 1;
            self.code = result.status.code;
        }
    };
    for ([_]bool{ false, true }) |asynchronous| {
        var host = [_:0]u8{'x'};
        var serialized_allocator: SerializedAllocator = undefined;
        var impl: Impl = undefined;
        initTestImpl(&impl, &serialized_allocator, host[0..1 :0]);
        impl.async_handle = try transport.initWatcher(xev.Async);
        defer impl.async_handle.deinit();
        defer impl.operations.deinit(impl.allocator);
        defer impl.deadline_heap.deinit(impl.allocator);
        try initializeSession(&impl);
        defer c.nghttp2_session_del(impl.session);
        impl.connected = true;
        impl.queued_write_bytes = impl.write_high_watermark_bytes;
        var source = try call.Cancellation.init(std.testing.allocator);
        defer source.deinit();
        var completion: Completion = .{};
        const operation = try Operation.init(&impl, "/test.Cancel/Backpressure", "request", .{ .cancellation = &source });
        if (asynchronous) operation.owner = .{ .callback = .{ .context = &completion, .on_complete = Completion.complete } };
        try submitOperation(&impl, operation);
        const stream_id = operation.stream_id;
        source.cancel();
        try processUnaryCancellations(&impl);
        try std.testing.expect(operation.finished);
        try std.testing.expectEqual(status.Code.cancelled, operation.response_code);
        if (asynchronous) {
            try std.testing.expectEqual(@as(usize, 1), completion.count);
            try std.testing.expectEqual(status.Code.cancelled, completion.code);
        } else {
            try std.testing.expect(operation.done);
            operation.deinit();
        }
        // Completion releases caller ownership, but the native data provider
        // remains valid until reset delivery or connection teardown retires it.
        try std.testing.expectEqualStrings("request", operation.request_frame[5..]);
        try std.testing.expectEqual(@as(usize, 1), impl.operations.count());
        try std.testing.expectEqual(@as(usize, 1), impl.unary_admission.stats.retained_calls);
        try processUnaryCancellations(&impl);
        try std.testing.expectEqual(@as(c_int, 0), onStreamClose(impl.session, stream_id, c.NGHTTP2_CANCEL, &impl));
        try std.testing.expectEqual(@as(usize, 0), impl.operations.count());
        try std.testing.expectEqual(@as(usize, 0), impl.unary_admission.stats.retained_calls);
        if (asynchronous) try std.testing.expectEqual(@as(usize, 1), completion.count);
    }
}

test "unary cancellation reset failure preserves cancellation outcome" {
    var host = [_:0]u8{'x'};
    var serialized_allocator: SerializedAllocator = undefined;
    var impl: Impl = undefined;
    initTestImpl(&impl, &serialized_allocator, host[0..1 :0]);
    impl.async_handle = try transport.initWatcher(xev.Async);
    defer impl.async_handle.deinit();
    defer impl.operations.deinit(impl.allocator);
    defer impl.deadline_heap.deinit(impl.allocator);
    try initializeSession(&impl);
    var source = try call.Cancellation.init(std.testing.allocator);
    defer source.deinit();
    const operation = try Operation.init(&impl, "/test.Cancel/ResetFailure", "", .{ .cancellation = &source });
    defer {
        c.nghttp2_session_del(impl.session);
        impl.session = null;
        operation.deinit();
    }
    try deadlineHeapInsertOrUpdate(&impl, .{ .operation = operation }, 100);
    try submitOperation(&impl, operation);
    impl.test_observer.fail_cancellation_reset.store(true, .monotonic);
    source.cancel();
    try std.testing.expectError(error.UnaryCancellationFailed, processUnaryCancellations(&impl));
    try std.testing.expectEqual(status.Code.cancelled, operation.response_code);
    try std.testing.expectEqual(@as(usize, 0), impl.deadline_heap.items.len);
    _ = impl.operations.remove(operation.stream_id);
}

test "pre-submit stream deadline removes loop ownership" {
    var host = [_:0]u8{'x'};
    var serialized_allocator: SerializedAllocator = undefined;
    var impl: Impl = undefined;
    initTestImpl(&impl, &serialized_allocator, host[0..1 :0]);
    defer impl.stream_states.deinit(impl.allocator);
    defer impl.deadline_heap.deinit(impl.allocator);
    var received: usize = 0;
    const client_stream = try ClientStreamState.init(
        &impl,
        "/test.Deadline/PreSubmit",
        .{},
        .{
            .context = &received,
            .on_message = StreamTestCallbacks.onMessage,
            .on_terminal = StreamTestCallbacks.onTerminal,
        },
    );
    client_stream.deadline_ns = 100;
    try impl.stream_states.put(impl.allocator, client_stream, {});
    try deadlineHeapInsertOrUpdate(&impl, .{ .client_stream = client_stream }, client_stream.deadline_ns.?);

    try expireDeadlines(&impl, 100);
    try std.testing.expect(client_stream.deadline_expired);
    try std.testing.expect(client_stream.terminal);
    try std.testing.expect(!client_stream.loop_owned);
    try std.testing.expect(client_stream.impl == null);
    try std.testing.expectEqual(@as(usize, 0), impl.stream_states.count());
    try std.testing.expectEqual(@as(usize, 0), impl.deadline_heap.items.len);
    var handle = client_stream.handle();
    handle.deinit();
}

test "active unary deadline pops before submitting reset" {
    var host = [_:0]u8{'x'};
    var serialized_allocator: SerializedAllocator = undefined;
    var impl: Impl = undefined;
    initTestImpl(&impl, &serialized_allocator, host[0..1 :0]);
    defer impl.operations.deinit(impl.allocator);
    defer impl.deadline_heap.deinit(impl.allocator);
    try initializeSession(&impl);
    const operation = try Operation.init(&impl, "/test.Deadline/ActiveUnary", "", .{});
    defer {
        c.nghttp2_session_del(impl.session);
        impl.session = null;
        operation.deinit();
    }
    operation.deadline_ns = 100;
    try deadlineHeapInsertOrUpdate(&impl, .{ .operation = operation }, operation.deadline_ns.?);
    try submitOperation(&impl, operation);

    try expireDeadlines(&impl, 100);
    try std.testing.expect(operation.deadline_expired);
    try std.testing.expectEqual(status.Code.deadline_exceeded, operation.response_code);
    try std.testing.expectEqual(@as(?usize, null), operation.deadline_heap_index);
    try std.testing.expectEqual(@as(usize, 0), impl.deadline_heap.items.len);
    _ = impl.operations.remove(operation.stream_id);
}

test "active stream deadline pops before submitting reset" {
    var host = [_:0]u8{'x'};
    var serialized_allocator: SerializedAllocator = undefined;
    var impl: Impl = undefined;
    initTestImpl(&impl, &serialized_allocator, host[0..1 :0]);
    defer impl.stream_states.deinit(impl.allocator);
    defer impl.streams.deinit(impl.allocator);
    defer impl.deadline_heap.deinit(impl.allocator);
    try initializeSession(&impl);
    defer if (impl.session) |session| c.nghttp2_session_del(session);
    var received: usize = 0;
    const client_stream = try ClientStreamState.init(
        &impl,
        "/test.Deadline/ActiveStream",
        .{},
        .{
            .context = &received,
            .on_message = StreamTestCallbacks.onMessage,
            .on_terminal = StreamTestCallbacks.onTerminal,
        },
    );
    client_stream.deadline_ns = 100;
    try impl.stream_states.put(impl.allocator, client_stream, {});
    try deadlineHeapInsertOrUpdate(&impl, .{ .client_stream = client_stream }, client_stream.deadline_ns.?);
    try submitClientStream(&impl, client_stream);

    try expireDeadlines(&impl, 100);
    try std.testing.expect(client_stream.deadline_expired);
    try std.testing.expect(client_stream.rst_submitted);
    try std.testing.expectEqual(status.Code.deadline_exceeded, client_stream.forced_status.?.code);
    try std.testing.expectEqual(@as(?usize, null), client_stream.deadline_heap_index);
    try std.testing.expectEqual(@as(usize, 0), impl.deadline_heap.items.len);
    _ = impl.streams.remove(client_stream.stream_id);
    client_stream.transport_closed = true;
    terminalizeStream(client_stream, client_stream.forced_status.?);
    releaseStreamLoopOwnership(client_stream);
    c.nghttp2_session_del(impl.session);
    impl.session = null;
    var handle = client_stream.handle();
    handle.deinit();
}

test "deadline expiration pops only an expired root among many waiting calls" {
    var host = [_:0]u8{'x'};
    var serialized_allocator: SerializedAllocator = undefined;
    var impl: Impl = undefined;
    initTestImpl(&impl, &serialized_allocator, host[0..1 :0]);
    defer impl.deadline_heap.deinit(impl.allocator);
    const expired = try Operation.init(&impl, "/test.Deadline/Expired", "", .{});
    expired.deadline_ns = 10;
    appendWaitingOperation(&impl, expired);
    try deadlineHeapInsertOrUpdate(&impl, .{ .operation = expired }, expired.deadline_ns.?);
    var future: [256]*Operation = undefined;
    var initialized: usize = 0;
    defer for (future[0..initialized]) |operation| operation.deinit();
    for (&future) |*operation| {
        operation.* = try Operation.init(&impl, "/test.Deadline/Future", "", .{});
        initialized += 1;
        operation.*.deadline_ns = 1000;
        appendWaitingOperation(&impl, operation.*);
        try deadlineHeapInsertOrUpdate(&impl, .{ .operation = operation.* }, operation.*.deadline_ns.?);
    }

    try expireDeadlines(&impl, 10);
    try std.testing.expect(expired.done);
    try std.testing.expectEqual(future.len, impl.deadline_heap.items.len);
    for (&future) |operation| {
        try std.testing.expect(operation.deadline_heap_index != null);
        try std.testing.expect(operation.waiting_queued);
    }
    try std.testing.expect(impl.waiting_operation_head == future[0]);
    try std.testing.expect(impl.waiting_operation_tail == future[future.len - 1]);
    expired.deinit();
    while (popWaitingOperation(&impl)) |operation| {
        removeOperationDeadline(&impl, operation);
    }
    try expectDeadlineHeapConsistent(&impl);
}

test "deadline timer delay rounds up and handles boundaries" {
    try std.testing.expectEqual(@as(?u64, null), deadlineDelayMs(100, 100));
    try std.testing.expectEqual(@as(?u64, null), deadlineDelayMs(99, 100));
    try std.testing.expectEqual(@as(?u64, 1), deadlineDelayMs(101, 100));
    try std.testing.expectEqual(@as(?u64, 1), deadlineDelayMs(std.time.ns_per_ms, 0));
    try std.testing.expectEqual(@as(?u64, 2), deadlineDelayMs(std.time.ns_per_ms + 1, 0));
    try std.testing.expectEqual(
        @as(?u64, std.math.divCeil(u64, std.math.maxInt(u64), std.time.ns_per_ms) catch unreachable),
        deadlineDelayMs(std.math.maxInt(u64), 0),
    );
}

test "serialized allocator forwards every vtable operation" {
    const OperationKind = enum { none, alloc, resize, remap, free };
    const Probe = struct {
        storage: [64]u8 align(16) = undefined,
        operation: OperationKind = .none,
        len: usize = 0,
        memory_address: usize = 0,
        alignment: std.mem.Alignment = .@"1",
        new_len: usize = 0,
        ret_addr: usize = 0,

        fn allocator(self: *@This()) std.mem.Allocator {
            return .{
                .ptr = self,
                .vtable = &.{
                    .alloc = alloc,
                    .resize = resize,
                    .remap = remap,
                    .free = free,
                },
            };
        }

        fn alloc(context: *anyopaque, len: usize, alignment: std.mem.Alignment, ret_addr: usize) ?[*]u8 {
            const self: *@This() = @ptrCast(@alignCast(context));
            self.operation = .alloc;
            self.len = len;
            self.alignment = alignment;
            self.ret_addr = ret_addr;
            return self.storage[0..].ptr;
        }

        fn resize(
            context: *anyopaque,
            memory: []u8,
            alignment: std.mem.Alignment,
            new_len: usize,
            ret_addr: usize,
        ) bool {
            const self: *@This() = @ptrCast(@alignCast(context));
            self.operation = .resize;
            self.memory_address = @intFromPtr(memory.ptr);
            self.len = memory.len;
            self.alignment = alignment;
            self.new_len = new_len;
            self.ret_addr = ret_addr;
            return true;
        }

        fn remap(
            context: *anyopaque,
            memory: []u8,
            alignment: std.mem.Alignment,
            new_len: usize,
            ret_addr: usize,
        ) ?[*]u8 {
            const self: *@This() = @ptrCast(@alignCast(context));
            self.operation = .remap;
            self.memory_address = @intFromPtr(memory.ptr);
            self.len = memory.len;
            self.alignment = alignment;
            self.new_len = new_len;
            self.ret_addr = ret_addr;
            return self.storage[16..].ptr;
        }

        fn free(context: *anyopaque, memory: []u8, alignment: std.mem.Alignment, ret_addr: usize) void {
            const self: *@This() = @ptrCast(@alignCast(context));
            self.operation = .free;
            self.memory_address = @intFromPtr(memory.ptr);
            self.len = memory.len;
            self.alignment = alignment;
            self.ret_addr = ret_addr;
        }
    };

    var probe = Probe{};
    var serialized = SerializedAllocator.init(probe.allocator());
    const allocator = serialized.allocator();
    const memory = probe.storage[0..8];

    const allocated = allocator.rawAlloc(8, .@"16", 11).?;
    try std.testing.expectEqual(@intFromPtr(probe.storage[0..].ptr), @intFromPtr(allocated));
    try std.testing.expectEqual(OperationKind.alloc, probe.operation);
    try std.testing.expectEqual(@as(usize, 8), probe.len);
    try std.testing.expectEqual(std.mem.Alignment.@"16", probe.alignment);
    try std.testing.expectEqual(@as(usize, 11), probe.ret_addr);

    try std.testing.expect(allocator.rawResize(memory, .@"8", 12, 22));
    try std.testing.expectEqual(OperationKind.resize, probe.operation);
    try std.testing.expectEqual(@intFromPtr(memory.ptr), probe.memory_address);
    try std.testing.expectEqual(memory.len, probe.len);
    try std.testing.expectEqual(std.mem.Alignment.@"8", probe.alignment);
    try std.testing.expectEqual(@as(usize, 12), probe.new_len);
    try std.testing.expectEqual(@as(usize, 22), probe.ret_addr);

    const remapped = allocator.rawRemap(memory, .@"4", 24, 33).?;
    try std.testing.expectEqual(@intFromPtr(probe.storage[16..].ptr), @intFromPtr(remapped));
    try std.testing.expectEqual(OperationKind.remap, probe.operation);
    try std.testing.expectEqual(@intFromPtr(memory.ptr), probe.memory_address);
    try std.testing.expectEqual(memory.len, probe.len);
    try std.testing.expectEqual(std.mem.Alignment.@"4", probe.alignment);
    try std.testing.expectEqual(@as(usize, 24), probe.new_len);
    try std.testing.expectEqual(@as(usize, 33), probe.ret_addr);

    allocator.rawFree(memory, .@"2", 44);
    try std.testing.expectEqual(OperationKind.free, probe.operation);
    try std.testing.expectEqual(@intFromPtr(memory.ptr), probe.memory_address);
    try std.testing.expectEqual(memory.len, probe.len);
    try std.testing.expectEqual(std.mem.Alignment.@"2", probe.alignment);
    try std.testing.expectEqual(@as(usize, 44), probe.ret_addr);
}

test "response header accounting is exact cumulative and overflow safe" {
    var total: usize = 0;
    try std.testing.expect(accountResponseHeaderField(&total, 20, 48, 100));
    try std.testing.expectEqual(@as(usize, 100), total);
    try std.testing.expect(!accountResponseHeaderField(&total, 0, 0, 100));
    try std.testing.expectEqual(@as(usize, 100), total);

    total = 0;
    try std.testing.expect(accountResponseHeaderField(&total, 1, 1, 100));
    try std.testing.expect(accountResponseHeaderField(&total, 1, 33, 100));
    try std.testing.expectEqual(@as(usize, 100), total);
    try std.testing.expect(!accountResponseHeaderField(
        &total,
        std.math.maxInt(usize),
        1,
        std.math.maxInt(u32),
    ));
}

test "response header block reset preserves RPC accounting" {
    var host = [_:0]u8{'x'};
    var serialized_allocator: SerializedAllocator = undefined;
    var impl: Impl = undefined;
    initTestImpl(&impl, &serialized_allocator, host[0..1 :0]);
    const operation = try Operation.init(&impl, "/test.Metadata/Reset", "", .{});
    defer operation.deinit();

    operation.response_header_list_size = 91;
    operation.retained_response_metadata_size = 47;
    operation.resetHeaderBlock(.response);
    operation.resetHeaderBlock(.trailers);
    try std.testing.expectEqual(@as(usize, 91), operation.response_header_list_size);
    try std.testing.expectEqual(@as(usize, 47), operation.retained_response_metadata_size);
}

test "unary response header quota crossing records allocation-free local outcome" {
    var host = [_:0]u8{'x'};
    var serialized_allocator: SerializedAllocator = undefined;
    var impl: Impl = undefined;
    initTestImpl(&impl, &serialized_allocator, host[0..1 :0]);
    impl.max_response_header_list_size = 64;
    defer impl.operations.deinit(impl.allocator);
    try initializeSession(&impl);
    defer c.nghttp2_session_del(impl.session);

    const operation = try Operation.init(&impl, "/test.Metadata/UnaryLimit", "", .{});
    defer operation.deinit();
    try submitOperation(&impl, operation);
    operation.resetHeaderBlock(.response);
    try operation.block_metadata.append("x-before", "discarded");
    var native_frame: c.nghttp2_frame = undefined;
    native_frame.hd.stream_id = operation.stream_id;
    const encoded_unicode_message = "%E2%98%83%E2%98%83%E2%98%83%E2%98%83";
    try std.testing.expectEqual(
        @as(c_int, c.NGHTTP2_ERR_TEMPORAL_CALLBACK_FAILURE),
        onHeader(
            impl.session,
            &native_frame,
            "grpc-message".ptr,
            "grpc-message".len,
            encoded_unicode_message.ptr,
            encoded_unicode_message.len,
            0,
            &impl,
        ),
    );
    try std.testing.expect(operation.response_headers_too_large);
    try std.testing.expect(operation.response_header_reset_submitted);
    try std.testing.expect(operation.outcome_set);
    try std.testing.expectEqual(status.Code.resource_exhausted, operation.response_code);
    try std.testing.expectEqualStrings(response_headers_too_large_message, operation.response_message);
    try std.testing.expect(!operation.response_message_owned);
    try std.testing.expectEqual(HeaderKind.none, operation.block_kind);
    try std.testing.expectEqual(@as(usize, 0), operation.block_metadata.items().len);
    try std.testing.expect(operation.block_grpc_message == null);

    const rejected_size = operation.response_header_list_size;
    for ([_][2][]const u8{
        .{ "x-after", "hidden" },
        .{ "grpc-status", "0" },
    }) |header| {
        try std.testing.expectEqual(
            @as(c_int, 0),
            onHeader(
                impl.session,
                &native_frame,
                header[0].ptr,
                header[0].len,
                header[1].ptr,
                header[1].len,
                0,
                &impl,
            ),
        );
        try std.testing.expectEqual(rejected_size, operation.response_header_list_size);
        try std.testing.expectEqual(@as(usize, 0), operation.block_metadata.items().len);
        try std.testing.expect(operation.block_grpc_status == null);
    }
    try std.testing.expectEqual(@as(usize, 0), operation.initial_metadata.items().len);
    try std.testing.expectEqual(@as(usize, 0), operation.trailing_metadata.items().len);
    _ = impl.operations.remove(operation.stream_id);
}

test "invalid response headers share the aggregate quota" {
    var host = [_:0]u8{'x'};
    var serialized_allocator: SerializedAllocator = undefined;
    var impl: Impl = undefined;
    initTestImpl(&impl, &serialized_allocator, host[0..1 :0]);
    impl.max_response_header_list_size = 64;
    defer impl.operations.deinit(impl.allocator);
    try initializeSession(&impl);
    defer c.nghttp2_session_del(impl.session);

    const operation = try Operation.init(&impl, "/test.Metadata/InvalidLimit", "", .{});
    defer operation.deinit();
    try submitOperation(&impl, operation);
    operation.resetHeaderBlock(.response);
    var native_frame: c.nghttp2_frame = undefined;
    native_frame.hd.stream_id = operation.stream_id;
    try std.testing.expectEqual(
        @as(c_int, 0),
        onInvalidHeader(
            impl.session,
            &native_frame,
            "x!invalid".ptr,
            "x!invalid".len,
            "value".ptr,
            "value".len,
            0,
            &impl,
        ),
    );
    try std.testing.expectEqual(@as(usize, "x!invalid".len + "value".len + 32), operation.response_header_list_size);
    try std.testing.expectEqual(
        @as(c_int, c.NGHTTP2_ERR_TEMPORAL_CALLBACK_FAILURE),
        onInvalidHeader(
            impl.session,
            &native_frame,
            "x".ptr,
            1,
            "".ptr,
            0,
            0,
            &impl,
        ),
    );
    try std.testing.expect(operation.response_headers_too_large);
    try std.testing.expectEqual(status.Code.resource_exhausted, operation.response_code);
    _ = impl.operations.remove(operation.stream_id);
}

test "streaming response header quota terminalizes once and closes sends" {
    const TerminalState = struct {
        count: usize = 0,
        code: status.Code = .unknown,

        fn onMessage(
            _: ?*anyopaque,
            _: stream.ClientStream,
            _: []const u8,
            _: Compression,
        ) stream.ReceiveAction {
            return .continue_receiving;
        }

        fn onTerminal(
            context: ?*anyopaque,
            _: stream.ClientStream,
            final_status: status.Status,
            _: *const metadata.Metadata,
        ) void {
            const self: *@This() = @ptrCast(@alignCast(context.?));
            self.count += 1;
            self.code = final_status.code;
        }
    };

    var host = [_:0]u8{'x'};
    var serialized_allocator: SerializedAllocator = undefined;
    var impl: Impl = undefined;
    initTestImpl(&impl, &serialized_allocator, host[0..1 :0]);
    impl.max_response_header_list_size = 64;
    defer impl.stream_states.deinit(impl.allocator);
    defer impl.streams.deinit(impl.allocator);
    try initializeSession(&impl);
    defer c.nghttp2_session_del(impl.session);
    var terminal_state = TerminalState{};
    const client_stream = try ClientStreamState.init(
        &impl,
        "/test.Metadata/StreamingLimit",
        .{},
        .{
            .context = &terminal_state,
            .on_message = TerminalState.onMessage,
            .on_terminal = TerminalState.onTerminal,
        },
    );
    try impl.stream_states.put(impl.allocator, client_stream, {});
    try submitClientStream(&impl, client_stream);
    client_stream.resetHeaderBlock(.response);
    var native_frame: c.nghttp2_frame = undefined;
    native_frame.hd.stream_id = client_stream.stream_id;
    const large_value = &@as([33]u8, @splat('x'));
    try std.testing.expectEqual(
        @as(c_int, c.NGHTTP2_ERR_TEMPORAL_CALLBACK_FAILURE),
        onHeader(
            impl.session,
            &native_frame,
            "grpc-message".ptr,
            "grpc-message".len,
            large_value.ptr,
            large_value.len,
            0,
            &impl,
        ),
    );
    try std.testing.expect(client_stream.response_headers_too_large);
    try std.testing.expect(client_stream.rst_submitted);
    try std.testing.expectEqual(status.Code.resource_exhausted, client_stream.forced_status.?.code);
    try std.testing.expect(!client_stream.headers_called);
    try std.testing.expect(!client_stream.remote_end_seen);

    const rejected_size = client_stream.response_header_list_size;
    for ([_][2][]const u8{
        .{ "x-after", "hidden" },
        .{ "grpc-status", "0" },
    }) |header| {
        try std.testing.expectEqual(
            @as(c_int, 0),
            onHeader(
                impl.session,
                &native_frame,
                header[0].ptr,
                header[0].len,
                header[1].ptr,
                header[1].len,
                0,
                &impl,
            ),
        );
        try std.testing.expectEqual(rejected_size, client_stream.response_header_list_size);
        try std.testing.expectEqual(@as(usize, 0), client_stream.block_metadata.items().len);
        try std.testing.expect(client_stream.block_grpc_status == null);
    }
    try std.testing.expectEqual(@as(usize, 0), client_stream.initial_metadata.items().len);
    try std.testing.expectEqual(@as(usize, 0), client_stream.trailing_metadata.items().len);

    const stream_id = client_stream.stream_id;
    _ = onStreamClose(impl.session, stream_id, c.NGHTTP2_CANCEL, &impl);
    try std.testing.expectEqual(@as(usize, 1), terminal_state.count);
    try std.testing.expectEqual(status.Code.resource_exhausted, terminal_state.code);
    var handle = client_stream.handle();
    try std.testing.expectError(error.StreamClosed, handle.send("late", .{}));
    try std.testing.expectError(error.StreamClosed, handle.closeSend());
    handle.deinit();
}

test "streaming oversized trailers preserve accepted initial metadata" {
    var host = [_:0]u8{'x'};
    var serialized_allocator: SerializedAllocator = undefined;
    var impl: Impl = undefined;
    initTestImpl(&impl, &serialized_allocator, host[0..1 :0]);
    impl.max_response_header_list_size = 160;
    defer impl.stream_states.deinit(impl.allocator);
    defer impl.streams.deinit(impl.allocator);
    try initializeSession(&impl);
    defer c.nghttp2_session_del(impl.session);

    var received: usize = 0;
    const client_stream = try ClientStreamState.init(
        &impl,
        "/test.Metadata/StreamingTrailersLimit",
        .{},
        .{
            .context = &received,
            .on_message = StreamTestCallbacks.onMessage,
            .on_terminal = StreamTestCallbacks.onTerminal,
        },
    );
    try impl.stream_states.put(impl.allocator, client_stream, {});
    try submitClientStream(&impl, client_stream);
    var native_frame: c.nghttp2_frame = undefined;
    native_frame.hd.stream_id = client_stream.stream_id;

    client_stream.resetHeaderBlock(.response);
    for ([_][2][]const u8{
        .{ ":status", "200" },
        .{ "content-type", "application/grpc" },
        .{ "x-a", "v" },
    }) |header| {
        try std.testing.expectEqual(
            @as(c_int, 0),
            onHeader(
                impl.session,
                &native_frame,
                header[0].ptr,
                header[0].len,
                header[1].ptr,
                header[1].len,
                0,
                &impl,
            ),
        );
    }
    try std.testing.expect(try finishClientHeaderBlock(client_stream, false));
    try std.testing.expectEqualStrings("v", client_stream.initial_metadata.getFirst("x-a").?);
    const encoded = try frame.encode(impl.allocator, "before");
    defer impl.allocator.free(encoded);
    try client_stream.decoder.feed(encoded);
    try decodeAvailableMessages(client_stream);
    try std.testing.expectEqual("before".len, received);

    client_stream.resetHeaderBlock(.trailers);
    try std.testing.expectEqual(
        @as(c_int, c.NGHTTP2_ERR_TEMPORAL_CALLBACK_FAILURE),
        onHeader(
            impl.session,
            &native_frame,
            "grpc-status".ptr,
            "grpc-status".len,
            "0".ptr,
            1,
            0,
            &impl,
        ),
    );
    try std.testing.expectEqual(status.Code.resource_exhausted, client_stream.forced_status.?.code);
    try std.testing.expectEqualStrings("v", client_stream.initial_metadata.getFirst("x-a").?);
    try std.testing.expectEqual(@as(usize, 0), client_stream.trailing_metadata.items().len);
    try std.testing.expectEqual(HeaderKind.none, client_stream.block_kind);

    const stream_id = client_stream.stream_id;
    _ = onStreamClose(impl.session, stream_id, c.NGHTTP2_CANCEL, &impl);
    var handle = client_stream.handle();
    handle.deinit();
}

test "peer cancellation observes expired streaming deadline before timer callback" {
    const Case = struct {
        deadline: ?u64,
        cancel: bool = false,
        forced: ?status.Status = null,
        expected: status.Code,
    };
    for ([_]Case{
        .{ .deadline = 0, .expected = .deadline_exceeded },
        .{ .deadline = null, .expected = .cancelled },
        .{ .deadline = std.math.maxInt(u64), .expected = .cancelled },
        .{ .deadline = 0, .cancel = true, .expected = .cancelled },
        .{ .deadline = 0, .forced = .init(.resource_exhausted, "quota"), .expected = .resource_exhausted },
    }) |case| {
        const TerminalState = struct {
            count: usize = 0,
            code: status.Code = .unknown,

            fn onTerminal(context: ?*anyopaque, _: stream.ClientStream, final_status: status.Status, _: *const metadata.Metadata) void {
                const self: *@This() = @ptrCast(@alignCast(context.?));
                self.count += 1;
                self.code = final_status.code;
            }
        };
        var host = [_:0]u8{'x'};
        var serialized_allocator: SerializedAllocator = undefined;
        var impl: Impl = undefined;
        initTestImpl(&impl, &serialized_allocator, host[0..1 :0]);
        defer impl.stream_states.deinit(impl.allocator);
        defer impl.streams.deinit(impl.allocator);
        try initializeSession(&impl);
        defer c.nghttp2_session_del(impl.session);
        var state: TerminalState = .{};
        const client_stream = try ClientStreamState.init(&impl, "/test.Deadline/Reset", .{}, .{
            .context = &state,
            .on_message = StreamTestCallbacks.onMessage,
            .on_terminal = TerminalState.onTerminal,
        });
        try impl.stream_states.put(impl.allocator, client_stream, {});
        try submitClientStream(&impl, client_stream);
        client_stream.deadline_ns = case.deadline;
        client_stream.cancel_requested = case.cancel;
        client_stream.forced_status = case.forced;
        _ = onStreamClose(impl.session, client_stream.stream_id, c.NGHTTP2_CANCEL, &impl);
        var handle = client_stream.handle();
        defer handle.deinit();
        try std.testing.expectEqual(@as(usize, 1), state.count);
        try std.testing.expectEqual(case.expected, state.code);
        try std.testing.expectEqual(@as(usize, 0), impl.streams.count());
    }
}

test "pending streaming cancellation wins over response header quota" {
    var host = [_:0]u8{'x'};
    var serialized_allocator: SerializedAllocator = undefined;
    var impl: Impl = undefined;
    initTestImpl(&impl, &serialized_allocator, host[0..1 :0]);
    impl.max_response_header_list_size = 64;
    impl.stream_wake_notify_pending = true;
    defer impl.stream_states.deinit(impl.allocator);
    defer impl.streams.deinit(impl.allocator);
    try initializeSession(&impl);
    defer c.nghttp2_session_del(impl.session);

    const client_stream = try ClientStreamState.init(
        &impl,
        "/test.Metadata/CancelBeforeLimit",
        .{},
        .{
            .on_message = StreamTestCallbacks.onMessage,
            .on_terminal = StreamTestCallbacks.onTerminal,
        },
    );
    try impl.stream_states.put(impl.allocator, client_stream, {});
    try submitClientStream(&impl, client_stream);
    client_stream.resetHeaderBlock(.response);

    var handle = client_stream.handle();
    handle.cancel();
    try std.testing.expect(client_stream.cancel_requested);
    try std.testing.expect(client_stream.wake_queued);

    var native_frame: c.nghttp2_frame = undefined;
    native_frame.hd.stream_id = client_stream.stream_id;
    const large_value = &@as([33]u8, @splat('x'));
    try std.testing.expectEqual(
        @as(c_int, c.NGHTTP2_ERR_TEMPORAL_CALLBACK_FAILURE),
        onHeader(
            impl.session,
            &native_frame,
            "grpc-message".ptr,
            "grpc-message".len,
            large_value.ptr,
            large_value.len,
            0,
            &impl,
        ),
    );
    try std.testing.expect(client_stream.response_headers_too_large);
    try std.testing.expect(client_stream.rst_submitted);
    try std.testing.expectEqual(status.Code.cancelled, client_stream.forced_status.?.code);

    _ = onStreamClose(impl.session, client_stream.stream_id, c.NGHTTP2_CANCEL, &impl);
    handle.deinit();
}

test "retained response metadata accounting bounds binary comma amplification" {
    try std.testing.expectEqual(
        @as(usize, "x-ascii".len + "value".len + 32),
        try retainedMetadataFieldSize("x-ascii", "value"),
    );
    try std.testing.expectEqual(
        @as(usize, 2 * ("x-bin".len + 1 + 32)),
        try retainedMetadataFieldSize("x-bin", "YQ==,Yg"),
    );

    var total: usize = 0;
    const one_entry = "very-long-binary-metadata-key-bin".len + 32;
    try preflightRetainedMetadata(
        &total,
        "very-long-binary-metadata-key-bin",
        ",,,",
        @intCast(4 * one_entry),
    );
    try std.testing.expectEqual(4 * one_entry, total);
    try std.testing.expectError(error.ResponseHeadersTooLarge, preflightRetainedMetadata(
        &total,
        "very-long-binary-metadata-key-bin",
        "",
        @intCast(4 * one_entry),
    ));
}

fn transferNghttp2Sessions(source: ?*c.nghttp2_session, destination: ?*c.nghttp2_session) !usize {
    var transferred: usize = 0;
    while (true) {
        var data: [*c]const u8 = null;
        const length = c.nghttp2_session_mem_send2(source, &data);
        if (length < 0) return error.NativeFailure;
        if (length == 0) return transferred;
        const consumed = c.nghttp2_session_mem_recv2(destination, data, @intCast(length));
        if (consumed != length) return error.Http2ConnectionFailed;
        transferred += @intCast(length);
    }
}

fn transferClientPrefaceWithUnboundedPeerSetting(
    source: ?*c.nghttp2_session,
    destination: ?*c.nghttp2_session,
) !void {
    var data: [*c]const u8 = null;
    const preface_length = c.nghttp2_session_mem_send2(source, &data);
    if (preface_length <= 0 or
        c.nghttp2_session_mem_recv2(destination, data, @intCast(preface_length)) != preface_length)
    {
        return error.Http2ConnectionFailed;
    }
    const settings_length = c.nghttp2_session_mem_send2(source, &data);
    if (settings_length < 9) return error.Http2ConnectionFailed;
    const settings = try std.testing.allocator.dupe(u8, data[0..@intCast(settings_length)]);
    defer std.testing.allocator.free(settings);
    var offset: usize = 9;
    while (offset + 6 <= settings.len) : (offset += 6) {
        const id = (@as(u16, settings[offset]) << 8) | settings[offset + 1];
        if (id != c.NGHTTP2_SETTINGS_MAX_HEADER_LIST_SIZE) continue;
        @memset(settings[offset + 2 .. offset + 6], 0xff);
    }
    if (c.nghttp2_session_mem_recv2(destination, settings.ptr, settings.len) != settings.len) {
        return error.Http2ConnectionFailed;
    }
    _ = try transferNghttp2Sessions(source, destination);
}

test "raw nghttp2 peer covers response header boundaries isolation and HPACK reuse" {
    var host = [_:0]u8{'x'};
    var serialized_allocator: SerializedAllocator = undefined;
    var impl: Impl = undefined;
    initTestImpl(&impl, &serialized_allocator, host[0..1 :0]);
    impl.max_response_header_list_size = 300;
    defer impl.operations.deinit(impl.allocator);
    try initializeSession(&impl);
    defer c.nghttp2_session_del(impl.session);

    const PeerState = struct {
        closes: usize = 0,

        fn onStreamClose(
            _: ?*c.nghttp2_session,
            _: i32,
            _: u32,
            user_data: ?*anyopaque,
        ) callconv(.c) c_int {
            const self: *@This() = @ptrCast(@alignCast(user_data.?));
            self.closes += 1;
            return 0;
        }
    };
    var peer_state = PeerState{};
    var callbacks: ?*c.nghttp2_session_callbacks = null;
    try std.testing.expectEqual(@as(c_int, 0), c.nghttp2_session_callbacks_new(&callbacks));
    defer c.nghttp2_session_callbacks_del(callbacks);
    c.nghttp2_session_callbacks_set_on_stream_close_callback(callbacks, PeerState.onStreamClose);
    var peer_options: ?*c.nghttp2_option = null;
    try std.testing.expectEqual(@as(c_int, 0), c.nghttp2_option_new(&peer_options));
    defer c.nghttp2_option_del(peer_options);
    c.nghttp2_option_set_no_http_messaging(peer_options, 1);
    var peer: ?*c.nghttp2_session = null;
    try std.testing.expectEqual(
        @as(c_int, 0),
        c.nghttp2_session_server_new2(&peer, callbacks, &peer_state, peer_options),
    );
    defer c.nghttp2_session_del(peer);
    try std.testing.expectEqual(
        @as(c_int, 0),
        c.nghttp2_submit_settings(peer, c.NGHTTP2_FLAG_NONE, null, 0),
    );

    const exact = try Operation.init(&impl, "/test.Metadata/ExactBoundary", "", .{});
    try submitOperation(&impl, exact);
    const over = try Operation.init(&impl, "/test.Metadata/OverBoundary", "", .{});
    try submitOperation(&impl, over);
    try transferClientPrefaceWithUnboundedPeerSetting(impl.session, peer);
    try std.testing.expectEqual(
        std.math.maxInt(u32),
        c.nghttp2_session_get_remote_settings(peer, c.NGHTTP2_SETTINGS_MAX_HEADER_LIST_SIZE),
    );
    try std.testing.expectEqual(@as(usize, 0), peer_state.closes);

    // These trailers-only responses total exactly 300 and 301 charged bytes.
    const exact_boundary_value = &@as([112]u8, @splat('b'));
    const over_boundary_value = &@as([113]u8, @splat('b'));
    const exact_headers = [_]c.nghttp2_nv{
        nativeHeader(":status", "200"),
        nativeHeader("content-type", "application/grpc"),
        nativeHeader("x-boundary", exact_boundary_value),
        nativeHeader("grpc-status", "5"),
    };
    const over_headers = [_]c.nghttp2_nv{
        nativeHeader(":status", "200"),
        nativeHeader("content-type", "application/grpc"),
        nativeHeader("x-boundary", over_boundary_value),
        nativeHeader("grpc-status", "5"),
    };
    try std.testing.expectEqual(
        @as(c_int, 0),
        c.nghttp2_submit_headers(
            peer,
            c.NGHTTP2_FLAG_END_STREAM,
            over.stream_id,
            null,
            &over_headers,
            over_headers.len,
            null,
        ),
    );
    try std.testing.expectEqual(
        @as(c_int, 0),
        c.nghttp2_submit_headers(
            peer,
            c.NGHTTP2_FLAG_END_STREAM,
            exact.stream_id,
            null,
            &exact_headers,
            exact_headers.len,
            null,
        ),
    );
    _ = try transferNghttp2Sessions(peer, impl.session);
    _ = try transferNghttp2Sessions(impl.session, peer);
    try std.testing.expect(over.done);
    try std.testing.expect(over.response_headers_too_large);
    try std.testing.expectEqual(status.Code.resource_exhausted, over.response_code);
    try std.testing.expect(exact.done);
    try std.testing.expectEqual(@as(usize, 300), exact.response_header_list_size);
    try std.testing.expectEqual(status.Code.not_found, exact.response_code);
    try std.testing.expectEqualStrings(
        exact_boundary_value,
        exact.trailing_metadata.getFirst("x-boundary").?,
    );
    try std.testing.expectEqual(@as(usize, 0), impl.operations.count());
    over.deinit();
    exact.deinit();

    const rejected = try Operation.init(&impl, "/test.Metadata/Rejected", "", .{});
    try submitOperation(&impl, rejected);
    _ = try transferNghttp2Sessions(impl.session, peer);

    // The preceding fields total 266 bytes. The large field is completed in a
    // CONTINUATION callback and crosses the configured 300-byte limit there.
    const large_value = &@as([(20 * 1024)]u8, @splat('x'));
    const rejected_headers = [_]c.nghttp2_nv{
        nativeHeader(":status", "200"),
        nativeHeader("content-type", "application/grpc"),
        // Repeated values compress to indexed fields but each decoded field is charged.
        nativeHeader("x-repeat", "v"),
        nativeHeader("x-repeat", "v"),
        nativeHeader("x-repeat", "v"),
        nativeHeader("x-repeat", "v"),
        nativeHeader("x-large", large_value),
        // This insertion follows the rejected field. A later stream references it.
        nativeHeader("x-dynamic", "shared"),
        nativeHeader("grpc-status", "8"),
    };
    try std.testing.expectEqual(
        @as(c_int, 0),
        c.nghttp2_submit_headers(
            peer,
            c.NGHTTP2_FLAG_END_STREAM,
            rejected.stream_id,
            null,
            &rejected_headers,
            rejected_headers.len,
            null,
        ),
    );
    _ = try transferNghttp2Sessions(peer, impl.session);
    _ = try transferNghttp2Sessions(impl.session, peer);
    try std.testing.expect(rejected.done);
    try std.testing.expect(rejected.response_headers_too_large);
    try std.testing.expectEqual(status.Code.resource_exhausted, rejected.response_code);
    try std.testing.expectEqualStrings(response_headers_too_large_message, rejected.response_message);
    try std.testing.expectEqual(@as(usize, 0), impl.operations.count());
    rejected.deinit();

    const accepted = try Operation.init(&impl, "/test.Metadata/Accepted", "", .{});
    try submitOperation(&impl, accepted);
    _ = try transferNghttp2Sessions(impl.session, peer);
    const accepted_headers = [_]c.nghttp2_nv{
        nativeHeader(":status", "200"),
        nativeHeader("content-type", "application/grpc"),
        nativeHeader("x-dynamic", "shared"),
        nativeHeader("grpc-status", "5"),
    };
    try std.testing.expectEqual(
        @as(c_int, 0),
        c.nghttp2_submit_headers(
            peer,
            c.NGHTTP2_FLAG_END_STREAM,
            accepted.stream_id,
            null,
            &accepted_headers,
            accepted_headers.len,
            null,
        ),
    );
    _ = try transferNghttp2Sessions(peer, impl.session);
    _ = try transferNghttp2Sessions(impl.session, peer);
    try std.testing.expect(accepted.done);
    try std.testing.expectEqual(status.Code.not_found, accepted.response_code);
    try std.testing.expectEqualStrings("shared", accepted.trailing_metadata.getFirst("x-dynamic").?);
    try std.testing.expectEqual(@as(usize, 0), impl.operations.count());
    accepted.deinit();
}

test "streaming termination ordering with blocked send cancel deadline and GOAWAY" {
    const Schedule = enum { cancel_deadline_goaway, deadline_cancel_goaway, goaway_cancel_deadline, accepted_goaway_cancel_deadline };
    const Capture = struct {
        requests: usize = 0,
        terminals: usize = 0,
        other_callbacks: usize = 0,
        code: status.Code = .unknown,

        fn onRequest(_: ?*c.nghttp2_session, native_frame: ?*const c.nghttp2_frame, context: ?*anyopaque) callconv(.c) c_int {
            const self: *@This() = @ptrCast(@alignCast(context.?));
            if (native_frame.?.*.headers.cat == c.NGHTTP2_HCAT_REQUEST) self.requests += 1;
            return 0;
        }

        fn onMessage(context: ?*anyopaque, _: stream.ClientStream, _: []const u8, _: Compression) stream.ReceiveAction {
            const self: *@This() = @ptrCast(@alignCast(context.?));
            self.other_callbacks += 1;
            return .continue_receiving;
        }

        fn onWritable(context: ?*anyopaque, _: stream.ClientStream) void {
            const self: *@This() = @ptrCast(@alignCast(context.?));
            self.other_callbacks += 1;
        }

        fn onTerminal(context: ?*anyopaque, _: stream.ClientStream, result: status.Status, _: *const metadata.Metadata) void {
            const self: *@This() = @ptrCast(@alignCast(context.?));
            self.terminals += 1;
            self.code = result.code;
        }
    };

    for (std.enums.values(Schedule)) |schedule| {
        var host = [_:0]u8{'x'};
        var serialized_allocator: SerializedAllocator = undefined;
        var impl: Impl = undefined;
        initTestImpl(&impl, &serialized_allocator, host[0..1 :0]);
        // Manually pump the existing nghttp2 fixture: no socket/loop or wall clock race.
        // GOAWAY may notify the async handle, but only this thread advances callbacks.
        impl.async_handle = try transport.initWatcher(xev.Async);
        defer impl.async_handle.deinit();
        impl.connection_state = .active;
        impl.stream_wake_notify_pending = true;
        defer impl.stream_states.deinit(impl.allocator);
        defer impl.streams.deinit(impl.allocator);
        defer impl.deadline_heap.deinit(impl.allocator);
        try initializeSession(&impl);
        defer c.nghttp2_session_del(impl.session);

        var capture = Capture{};
        var callbacks: ?*c.nghttp2_session_callbacks = null;
        try std.testing.expectEqual(@as(c_int, 0), c.nghttp2_session_callbacks_new(&callbacks));
        defer c.nghttp2_session_callbacks_del(callbacks);
        c.nghttp2_session_callbacks_set_on_begin_headers_callback(callbacks, Capture.onRequest);
        var peer_options: ?*c.nghttp2_option = null;
        try std.testing.expectEqual(@as(c_int, 0), c.nghttp2_option_new(&peer_options));
        defer c.nghttp2_option_del(peer_options);
        c.nghttp2_option_set_no_http_messaging(peer_options, 1);
        var peer: ?*c.nghttp2_session = null;
        try std.testing.expectEqual(@as(c_int, 0), c.nghttp2_session_server_new2(&peer, callbacks, &capture, peer_options));
        defer c.nghttp2_session_del(peer);
        const settings = [_]c.nghttp2_settings_entry{.{ .settings_id = c.NGHTTP2_SETTINGS_INITIAL_WINDOW_SIZE, .value = 0 }};
        try std.testing.expectEqual(@as(c_int, 0), c.nghttp2_submit_settings(peer, c.NGHTTP2_FLAG_NONE, &settings, settings.len));
        _ = try transferNghttp2Sessions(impl.session, peer);
        _ = try transferNghttp2Sessions(peer, impl.session);

        const client_stream = try ClientStreamState.init(&impl, "/test.Termination/BlockedSend", .{ .limits = .{
            .max_message_size = 16,
            .max_inbound_buffer_size = 21,
            .max_outbound_buffer_size = 21,
        } }, .{
            .context = &capture,
            .on_message = Capture.onMessage,
            .on_writable = Capture.onWritable,
            .on_terminal = Capture.onTerminal,
        });
        var handle = client_stream.handle();
        var handle_alive = true;
        defer if (handle_alive) {
            _ = impl.streams.remove(client_stream.stream_id);
            if (client_stream.loop_owned) releaseStreamLoopOwnership(client_stream);
            handle.deinit();
        };
        try impl.stream_states.put(impl.allocator, client_stream, {});
        try submitClientStream(&impl, client_stream);
        try handle.send("0123456789abcdef", .{});
        _ = try transferNghttp2Sessions(impl.session, peer);
        try std.testing.expectEqual(@as(usize, 1), capture.requests);
        try std.testing.expectEqual(@as(i32, 0), c.nghttp2_session_get_stream_remote_window_size(impl.session, client_stream.stream_id));
        try std.testing.expectEqual(@as(usize, 21), client_stream.outbound_buffered);
        try std.testing.expectError(error.WouldBlock, handle.send("x", .{}));
        client_stream.deadline_ns = 100;
        try deadlineHeapInsertOrUpdate(&impl, .{ .client_stream = client_stream }, 100);
        try expireDeadlines(&impl, 99);
        try std.testing.expect(!client_stream.deadline_expired);

        // These are selected orderings, not all permutations. In the first two,
        // a reset is queued but deliberately not flushed until GOAWAY arrives.
        switch (schedule) {
            .cancel_deadline_goaway => {
                handle.cancel();
                try processClientStreamCommands(client_stream);
                try expireDeadlines(&impl, 100);
            },
            .deadline_cancel_goaway => {
                try expireDeadlines(&impl, 100);
                handle.cancel();
                try processClientStreamCommands(client_stream);
            },
            .goaway_cancel_deadline, .accepted_goaway_cancel_deadline => {},
        }
        const accepted = schedule == .accepted_goaway_cancel_deadline;
        try std.testing.expectEqual(@as(c_int, 0), c.nghttp2_submit_goaway(
            peer,
            c.NGHTTP2_FLAG_NONE,
            if (accepted) client_stream.stream_id else 0,
            c.NGHTTP2_NO_ERROR,
            null,
            0,
        ));
        _ = try transferNghttp2Sessions(peer, impl.session);
        if (accepted) {
            try std.testing.expectEqual(@as(usize, 0), capture.terminals);
            try std.testing.expectEqual(@as(usize, 21), client_stream.outbound_buffered);
        }
        handle.cancel();
        try processClientStreamCommands(client_stream);
        try expireDeadlines(&impl, 100);
        _ = try transferNghttp2Sessions(impl.session, peer);
        _ = try transferNghttp2Sessions(peer, impl.session);

        const expected: status.Code = switch (schedule) {
            .cancel_deadline_goaway, .accepted_goaway_cancel_deadline => .cancelled,
            .deadline_cancel_goaway => .deadline_exceeded,
            .goaway_cancel_deadline => .unavailable,
        };
        try std.testing.expectEqual(expected, capture.code);
        try std.testing.expectEqual(@as(usize, 1), capture.terminals);
        try std.testing.expectEqual(@as(usize, 0), impl.streams.count());
        try std.testing.expectEqual(@as(usize, 0), impl.stream_states.count());
        try std.testing.expectEqual(@as(usize, 0), impl.deadline_heap.items.len);
        try std.testing.expect(impl.stream_wake_head == null and impl.stream_wake_tail == null);
        try std.testing.expectError(error.StreamClosed, handle.send("late", .{}));
        handle.deinit();
        handle_alive = false;
        // Drain late protocol work after application lifetime; it must not replay
        // the request or call the now-released stream's application callbacks.
        _ = try transferNghttp2Sessions(impl.session, peer);
        _ = try transferNghttp2Sessions(peer, impl.session);
        try std.testing.expectEqual(@as(usize, 1), capture.requests);
        try std.testing.expectEqual(@as(usize, 1), capture.terminals);
        try std.testing.expectEqual(@as(usize, 0), capture.other_callbacks);
        try std.testing.expectEqual(@as(usize, 0), serialized_allocator.stream_admission.snapshot().retained_streams);
        try std.testing.expectEqual(@as(usize, 0), serialized_allocator.stream_admission.snapshot().reserved_buffer_bytes);
    }
}

test "client session advertises the default and reconnect response header list size" {
    const Reader = struct {
        fn advertised(session: ?*c.nghttp2_session) !u32 {
            var data: [*c]const u8 = null;
            const preface_length = c.nghttp2_session_mem_send2(session, &data);
            try std.testing.expect(preface_length > 0);
            try std.testing.expectEqualStrings(
                "PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n",
                data[0..@intCast(preface_length)],
            );
            const settings_length = c.nghttp2_session_mem_send2(session, &data);
            try std.testing.expect(settings_length >= 9 + 12);
            const settings = data[0..@intCast(settings_length)];
            try std.testing.expectEqual(@as(u8, c.NGHTTP2_SETTINGS), settings[3]);
            try std.testing.expectEqual(@as(u8, 0), settings[9]);
            try std.testing.expectEqual(@as(u8, c.NGHTTP2_SETTINGS_INITIAL_WINDOW_SIZE), settings[10]);
            try std.testing.expectEqual(@as(u8, 0), settings[15]);
            try std.testing.expectEqual(@as(u8, c.NGHTTP2_SETTINGS_MAX_HEADER_LIST_SIZE), settings[16]);
            return (@as(u32, settings[17]) << 24) |
                (@as(u32, settings[18]) << 16) |
                (@as(u32, settings[19]) << 8) |
                settings[20];
        }
    };

    var host = [_:0]u8{'x'};
    var serialized_allocator: SerializedAllocator = undefined;
    var impl: Impl = undefined;
    initTestImpl(&impl, &serialized_allocator, host[0..1 :0]);
    try initializeSession(&impl);
    defer c.nghttp2_session_del(impl.session);
    try std.testing.expectEqual(@as(u32, 64 * 1024), try Reader.advertised(impl.session));

    c.nghttp2_session_del(impl.session);
    impl.session = null;
    impl.max_response_header_list_size = 123;
    try initializeSession(&impl);
    try std.testing.expectEqual(@as(u32, 123), try Reader.advertised(impl.session));

    c.nghttp2_session_del(impl.session);
    impl.session = null;
    try initializeSession(&impl);
    try std.testing.expectEqual(@as(u32, 123), try Reader.advertised(impl.session));

    defer impl.operations.deinit(impl.allocator);
    const operation = try Operation.init(&impl, "/test.Metadata/ReconnectedLimit", "", .{});
    defer operation.deinit();
    try submitOperation(&impl, operation);
    operation.resetHeaderBlock(.response);
    var native_frame: c.nghttp2_frame = undefined;
    native_frame.hd.stream_id = operation.stream_id;
    const oversized_value = &@as([91]u8, @splat('x'));
    try std.testing.expectEqual(
        @as(c_int, c.NGHTTP2_ERR_TEMPORAL_CALLBACK_FAILURE),
        onHeader(
            impl.session,
            &native_frame,
            "x".ptr,
            1,
            oversized_value.ptr,
            oversized_value.len,
            0,
            &impl,
        ),
    );
    try std.testing.expect(operation.response_headers_too_large);
    try std.testing.expectEqual(status.Code.resource_exhausted, operation.response_code);
    _ = impl.operations.remove(operation.stream_id);
}

test "target parsing" {
    const target = try parseTarget("127.0.0.1:50051");
    try std.testing.expectEqualStrings("127.0.0.1", target.host);
    try std.testing.expectEqual(@as(u16, 50051), target.port);
    try std.testing.expectError(error.InvalidTarget, parseTarget("localhost"));
    const ipv6 = try parseTarget("[::1]:50051");
    try std.testing.expectEqualStrings("::1", ipv6.host);
    try std.testing.expectEqual(@as(u16, 50051), ipv6.port);
    const full = try parseTarget("[2001:db8:1234:5678:90ab:cdef:1234:5678]:65535");
    try std.testing.expectEqualStrings("2001:db8:1234:5678:90ab:cdef:1234:5678", full.host);
    try std.testing.expectEqual(@as(u16, 65535), full.port);
    const named = try parseTarget("localhost:80");
    try std.testing.expectEqualStrings("localhost", named.host);
    try std.testing.expect(named.literal_address == null);
    for ([_][]const u8{ "api.example.com.:443", "_grpc._tcp.example.com:443", "xn--bcher-kva.example:443" }) |name| {
        try std.testing.expect((try parseTarget(name)).literal_address == null);
    }
    _ = try parseTarget("[::ffff:127.0.0.1]:80");
    const mapped = try parseTarget("[::ffff:7f00:1]:80");
    try std.testing.expectEqual((try parseTarget("[::ffff:127.0.0.1]:80")).literal_address.?, mapped.literal_address.?);
    _ = try parseTarget("[64:ff9b::192.0.2.1]:80");
    try std.testing.expectError(error.InvalidTarget, parseTarget("[1:2:3:4:5:6:7::8]:80"));
    try std.testing.expectError(error.InvalidTarget, parseTarget("[::1\x00suffix]:80"));
    for ([_][]const u8{
        "::1:50051",         "[::1]",          "[::1:50051",    "::1]:50051",
        "[localhost]:80",    "[127.0.0.1]:80", "[]:80",         "[:::]:80",
        "[fe80::1%eth0]:80", "[fe80::1%1]:80", "[::1]:0",       "[::1]:65536",
        "[::1]:",            "[::1]:abc",      "[::1]extra:80",
        // Legacy numeric forms getaddrinfo would accept, and malformed names.
        "127.1:80",
        "0x7f000001:80",     "1.2.3.4.5:80",   "999.1.1.1:80",  "example.123:80",
        "bad host:80",       "host..name:80",  ".:80",          "a\x00b:80",
        "-.:80",
    }) |invalid| {
        try std.testing.expectError(error.InvalidTarget, parseTarget(invalid));
    }
}

test "outbound metadata rejects invalid application values before queuing" {
    var host = [_:0]u8{'x'};
    var serialized_allocator: SerializedAllocator = undefined;
    var impl: Impl = undefined;
    initTestImpl(&impl, &serialized_allocator, host[0..1 :0]);

    try std.testing.expectError(error.InvalidMetadataValue, Operation.init(
        &impl,
        "/test.Echo/Unary",
        "request",
        .{ .metadata = &.{.{ .key = "x-control", .value = "bad\tvalue" }} },
    ));
    try std.testing.expectError(error.InvalidMetadataKey, Operation.init(
        &impl,
        "/test.Echo/Unary",
        "request",
        .{ .metadata = &.{.{ .key = "grpc-future", .value = "value" }} },
    ));

    var binary = try Operation.init(
        &impl,
        "/test.Echo/Unary",
        "request",
        .{ .metadata = &.{.{ .key = "trace-bin", .value = "\x00\xff" }} },
    );
    binary.deinit();
}

test "unary finalized payload ownership survives result copying and callback completion" {
    const Callback = struct {
        expected: []const u8,
        called: bool = false,

        fn complete(context: ?*anyopaque, result: call.AsyncResult) void {
            const self: *@This() = @ptrCast(@alignCast(context.?));
            std.testing.expect(result.status.isOk()) catch @panic("unexpected status");
            std.testing.expectEqual(self.expected.ptr, result.payload.ptr) catch @panic("payload was copied");
            std.testing.expectEqualStrings("response", result.payload) catch @panic("invalid payload");
            self.called = true;
        }
    };
    for ([_]Compression{ .identity, .gzip }) |compression| {
        var host = [_:0]u8{'x'};
        var serialized_allocator: SerializedAllocator = undefined;
        var impl: Impl = undefined;
        initTestImpl(&impl, &serialized_allocator, host[0..1 :0]);
        var result: call.Result = result: {
            const operation = try Operation.init(&impl, "/test.Echo/Unary", "", .{});
            defer operation.deinit();
            const encoded = try frame.encodeWithCompression(impl.allocator, "response", compression);
            defer impl.allocator.free(encoded);
            try operation.response_body.appendSlice(impl.allocator, encoded);
            operation.saw_response_headers = true;
            operation.http_status = 200;
            operation.content_type_grpc = true;
            operation.grpc_status = 0;
            operation.response_compression = compression;
            var callback: Callback = .{ .expected = operation.response_body.items[frame.header_size..] };
            if (compression == .identity) {
                // Keep the test's reference while finalize releases the callback owner.
                _ = operation.references.fetchAdd(1, .monotonic);
                operation.owner = .{ .callback = .{ .context = &callback, .on_complete = Callback.complete } };
            }
            operation.finalize(c.NGHTTP2_NO_ERROR);
            try std.testing.expect(operation.response_code == .ok);
            try std.testing.expectEqual(compression == .identity, operation.response_payload_borrowed);
            try std.testing.expectEqual(compression == .identity, callback.called);
            const copied = try operation.copyResult(std.testing.allocator);
            errdefer {
                var cleanup = copied;
                cleanup.deinit();
            }
            try std.testing.expect(copied.payload.ptr != operation.response_payload.?.ptr);
            break :result copied;
        };
        defer result.deinit();
        try std.testing.expectEqualStrings("response", result.payload);
    }
}

test "malformed binary response metadata marks only the operation invalid" {
    var host = [_:0]u8{'x'};
    var serialized_allocator: SerializedAllocator = undefined;
    var impl: Impl = undefined;
    initTestImpl(&impl, &serialized_allocator, host[0..1 :0]);

    const operation = try Operation.init(&impl, "/test.Echo/Unary", "request", .{});
    defer operation.deinit();
    try processResponseMetadata(operation, "grpc-future", "ignored");
    try processResponseMetadata(operation, "x-control", "bad\tvalue");
    try std.testing.expect(!operation.response_metadata_invalid);
    try std.testing.expectEqual(@as(usize, 0), operation.block_metadata.items().len);
    try processResponseMetadata(operation, "trace-bin", "qw,not base64!");
    try std.testing.expect(operation.response_metadata_invalid);
    try std.testing.expectEqual(@as(usize, 0), operation.block_metadata.items().len);
}

test "response headers with grpc-status are trailers-only metadata" {
    var host = [_:0]u8{'x'};
    var serialized_allocator: SerializedAllocator = undefined;
    var impl: Impl = undefined;
    initTestImpl(&impl, &serialized_allocator, host[0..1 :0]);
    const operation = try Operation.init(&impl, "/test.Echo/Unary", "", .{});
    defer operation.deinit();

    operation.resetHeaderBlock(.response);
    try operation.block_metadata.append("x-trailers-only", "present");
    operation.block_grpc_status = @backingInt(status.Code.not_found);
    try std.testing.expect(try operation.finishHeaderBlock(true));

    try std.testing.expectEqual(@as(usize, 0), operation.initial_metadata.items().len);
    try std.testing.expectEqualStrings("present", operation.trailing_metadata.getFirst("x-trailers-only").?);
    try std.testing.expectEqual(@as(?u32, @backingInt(status.Code.not_found)), operation.grpc_status);
}

test "channel connection refusal cleans up startup resources" {
    const address = try std.Io.net.IpAddress.parseIp4("127.0.0.1", 0);
    const socket = try transport.initTcp(address);
    var socket_open = true;
    defer if (socket_open) {
        _ = std.posix.system.close(transport.tcpFd(socket));
    };
    try socket.bind(address);

    var local_address: std.posix.sockaddr.in = undefined;
    var address_length: std.posix.socklen_t = @sizeOf(std.posix.sockaddr.in);
    if (std.posix.errno(std.posix.system.getsockname(
        transport.tcpFd(socket),
        @ptrCast(&local_address),
        &address_length,
    )) != .SUCCESS) return error.AddressQueryFailed;
    // Linux refuses connections to a port which is bound only, macOS ignores them
    // and the channel would wait. Only a free port is refused everywhere.
    _ = std.posix.system.close(transport.tcpFd(socket));
    socket_open = false;

    var target_buffer: [32]u8 = undefined;
    const target = try std.fmt.bufPrint(
        &target_buffer,
        "127.0.0.1:{d}",
        .{std.mem.bigToNative(u16, local_address.port)},
    );
    for (0..4) |_| {
        try std.testing.expectError(
            error.ConnectionFailed,
            Channel.init(std.testing.allocator, target, .{}),
        );
    }
}

test "binary request initial and trailing metadata round trip as raw duplicate values" {
    const server = @import("server.zig");
    const service = @import("service.zig");
    const binary_value = [_]u8{ 0xab, 0xab, 0xab };
    const second_value = [_]u8{0xab};

    const Handler = struct {
        request_matches: std.atomic.Value(bool) = .init(false),

        fn handle(
            self: *@This(),
            allocator: std.mem.Allocator,
            context: *service.ServerContext,
            request: []const u8,
        ) !service.UnaryResponse {
            const entries = context.request_metadata.items();
            self.request_matches.store(entries.len == 3 and
                std.mem.eql(u8, entries[0].key, "x-request") and
                std.mem.eql(u8, entries[0].value, "plain") and
                std.mem.eql(u8, entries[1].key, "x-request-bin") and
                std.mem.eql(u8, entries[1].value, &binary_value) and
                std.mem.eql(u8, entries[2].key, "x-request-bin") and
                std.mem.eql(u8, entries[2].value, &second_value), .release);

            try context.addInitialMetadata("x-initial", "plain");
            try context.addInitialMetadata("x-initial-bin", &binary_value);
            try context.addInitialMetadata("x-initial-bin", &second_value);
            try context.addTrailingMetadata("x-trailing", "plain");
            try context.addTrailingMetadata("x-trailing-bin", &binary_value);
            try context.addTrailingMetadata("x-trailing-bin", &second_value);
            return service.UnaryResponse.ok(allocator, request);
        }
    };

    var handler = Handler{};
    var test_server = try server.Server.init(std.testing.allocator, .{});
    defer test_server.deinit();
    try test_server.registerUnary(
        "/test.Metadata/Unary",
        service.UnaryHandler.bind(Handler, &handler, Handler.handle),
    );
    try test_server.start();

    var target_buffer: [32]u8 = undefined;
    const target = try std.fmt.bufPrint(&target_buffer, "127.0.0.1:{d}", .{try test_server.port()});
    var channel = try Channel.init(std.testing.allocator, target, .{});
    defer channel.deinit();

    var result = try channel.callUnary(
        std.testing.allocator,
        "/test.Metadata/Unary",
        "payload",
        .{ .metadata = &.{
            .{ .key = "x-request", .value = "plain" },
            .{ .key = "x-request-bin", .value = &binary_value },
            .{ .key = "x-request-bin", .value = &second_value },
        } },
    );
    defer result.deinit();

    try std.testing.expect(result.status.isOk());
    try std.testing.expect(handler.request_matches.load(.acquire));
    const initial = result.initial_metadata.items();
    try std.testing.expectEqual(@as(usize, 3), initial.len);
    try std.testing.expectEqualStrings("plain", initial[0].value);
    try std.testing.expectEqualSlices(u8, &binary_value, initial[1].value);
    try std.testing.expectEqualSlices(u8, &second_value, initial[2].value);
    try std.testing.expectEqualStrings(initial[1].key, initial[2].key);

    const trailing = result.trailing_metadata.items();
    try std.testing.expectEqual(@as(usize, 3), trailing.len);
    try std.testing.expectEqualStrings("plain", trailing[0].value);
    try std.testing.expectEqualSlices(u8, &binary_value, trailing[1].value);
    try std.testing.expectEqualSlices(u8, &second_value, trailing[2].value);
    try std.testing.expectEqualStrings(trailing[1].key, trailing[2].key);
}

test "malformed response metadata fails one call and preserves the channel" {
    const server = @import("server.zig");
    const service = @import("service.zig");

    const Handler = struct {
        calls: std.atomic.Value(usize) = .init(0),

        fn appendUnchecked(target: *metadata.Metadata, key: []const u8, value: []const u8) !void {
            const owned_key = try target.allocator.dupe(u8, key);
            errdefer target.allocator.free(owned_key);
            const owned_value = try target.allocator.dupe(u8, value);
            errdefer target.allocator.free(owned_value);
            try target.entries.append(target.allocator, .{ .key = owned_key, .value = owned_value });
        }

        fn handle(
            self: *@This(),
            allocator: std.mem.Allocator,
            context: *service.ServerContext,
            request: []const u8,
        ) !service.UnaryResponse {
            _ = self.calls.fetchAdd(1, .monotonic);
            if (std.mem.eql(u8, request, "bad-key")) {
                try appendUnchecked(&context.initial_metadata, "x!invalid", "value");
            } else if (std.mem.eql(u8, request, "bad-trailer")) {
                try appendUnchecked(&context.trailing_metadata, "x!invalid", "value");
            } else if (std.mem.eql(u8, request, "bad-ascii")) {
                try appendUnchecked(&context.initial_metadata, "x-control", "bad\tvalue");
            }
            return service.UnaryResponse.ok(allocator, request);
        }
    };

    var handler = Handler{};
    var test_server = try server.Server.init(std.testing.allocator, .{});
    defer test_server.deinit();
    try test_server.registerUnary(
        "/test.Metadata/InvalidResponse",
        service.UnaryHandler.bind(Handler, &handler, Handler.handle),
    );
    try test_server.start();

    var target_buffer: [32]u8 = undefined;
    const target = try std.fmt.bufPrint(&target_buffer, "127.0.0.1:{d}", .{try test_server.port()});
    var channel = try Channel.init(std.testing.allocator, target, .{});
    defer channel.deinit();

    const Worker = struct {
        channel: *Channel,
        request: []const u8,
        expected: status.Code,
        succeeded: bool = false,

        fn run(self: *@This()) void {
            var result = self.channel.callUnary(
                std.testing.allocator,
                "/test.Metadata/InvalidResponse",
                self.request,
                .{},
            ) catch return;
            defer result.deinit();
            self.succeeded = result.status.code == self.expected and
                (self.expected != .ok or std.mem.eql(u8, self.request, result.payload));
        }
    };
    var workers = [_]Worker{
        .{ .channel = &channel, .request = "bad-key", .expected = .internal },
        .{ .channel = &channel, .request = "concurrent", .expected = .ok },
    };
    var threads: [workers.len]std.Thread = undefined;
    for (&workers, &threads) |*worker, *thread| thread.* = try std.Thread.spawn(.{}, Worker.run, .{worker});
    for (&threads) |thread| thread.join();
    for (&workers) |worker| try std.testing.expect(worker.succeeded);

    var discarded = try channel.callUnary(std.testing.allocator, "/test.Metadata/InvalidResponse", "bad-ascii", .{});
    defer discarded.deinit();
    try std.testing.expect(discarded.status.isOk());
    try std.testing.expectEqualStrings("bad-ascii", discarded.payload);
    try std.testing.expect(discarded.initial_metadata.getFirst("x-control") == null);

    var bad_trailer = try channel.callUnary(std.testing.allocator, "/test.Metadata/InvalidResponse", "bad-trailer", .{});
    defer bad_trailer.deinit();
    try std.testing.expectEqual(status.Code.internal, bad_trailer.status.code);

    var reused = try channel.callUnary(std.testing.allocator, "/test.Metadata/InvalidResponse", "reused", .{});
    defer reused.deinit();
    try std.testing.expect(reused.status.isOk());
    try std.testing.expectEqualStrings("reused", reused.payload);
    try std.testing.expectEqual(@as(usize, 5), handler.calls.load(.acquire));
    try std.testing.expectEqual(@as(usize, 1), channel.impl.connect_count.load(.monotonic));
}

test "oversized response metadata is block atomic and preserves channel reuse" {
    const server = @import("server.zig");
    const service = @import("service.zig");
    const large_value = &@as([2048]u8, @splat('x'));

    const Handler = struct {
        calls: std.atomic.Value(usize) = .init(0),

        fn handle(
            self: *@This(),
            allocator: std.mem.Allocator,
            context: *service.ServerContext,
            request: []const u8,
        ) !service.UnaryResponse {
            _ = self.calls.fetchAdd(1, .monotonic);
            if (std.mem.eql(u8, request, "large-initial")) {
                try context.addInitialMetadata("x-large", large_value);
            } else if (std.mem.eql(u8, request, "large-trailers")) {
                try context.addInitialMetadata("x-accepted", "yes");
                try context.addTrailingMetadata("x-large", large_value);
            }
            return service.UnaryResponse.ok(allocator, request);
        }
    };
    const AsyncState = struct {
        done: std.atomic.Value(bool) = .init(false),
        valid: std.atomic.Value(bool) = .init(false),

        fn onComplete(context: ?*anyopaque, result: call.AsyncResult) void {
            const self: *@This() = @ptrCast(@alignCast(context.?));
            self.valid.store(
                result.status.code == .resource_exhausted and
                    std.mem.eql(u8, result.status.message, response_headers_too_large_message) and
                    result.payload.len == 0 and
                    result.initial_metadata.items().len == 0 and
                    result.trailing_metadata.items().len == 0,
                .release,
            );
            self.done.store(true, .release);
        }
    };

    var handler = Handler{};
    var test_server = try server.Server.init(std.testing.allocator, .{});
    defer test_server.deinit();
    try test_server.registerUnary(
        "/test.Metadata/ResponseLimit",
        service.UnaryHandler.bind(Handler, &handler, Handler.handle),
    );
    try test_server.start();

    var target_buffer: [32]u8 = undefined;
    const target = try std.fmt.bufPrint(&target_buffer, "127.0.0.1:{d}", .{try test_server.port()});
    var channel = try Channel.init(std.testing.allocator, target, .{
        .max_response_header_list_size = 1024,
    });
    defer channel.deinit();

    var initial = try channel.callUnary(
        std.testing.allocator,
        "/test.Metadata/ResponseLimit",
        "large-initial",
        .{},
    );
    defer initial.deinit();
    try std.testing.expectEqual(status.Code.resource_exhausted, initial.status.code);
    try std.testing.expectEqualStrings(response_headers_too_large_message, initial.status.message);
    try std.testing.expectEqual(@as(usize, 0), initial.payload.len);
    try std.testing.expectEqual(@as(usize, 0), initial.initial_metadata.items().len);
    try std.testing.expectEqual(@as(usize, 0), initial.trailing_metadata.items().len);

    var trailers = try channel.callUnary(
        std.testing.allocator,
        "/test.Metadata/ResponseLimit",
        "large-trailers",
        .{},
    );
    defer trailers.deinit();
    try std.testing.expectEqual(status.Code.resource_exhausted, trailers.status.code);
    try std.testing.expectEqual(@as(usize, 0), trailers.payload.len);
    try std.testing.expectEqualStrings("yes", trailers.initial_metadata.getFirst("x-accepted").?);
    try std.testing.expectEqual(@as(usize, 0), trailers.trailing_metadata.items().len);

    var async_state = AsyncState{};
    try channel.callUnaryAsync(
        "/test.Metadata/ResponseLimit",
        "large-initial",
        .{},
        .{ .context = &async_state, .on_complete = AsyncState.onComplete },
    );
    const async_deadline = nowNs() +| 5 * std.time.ns_per_s;
    while (!async_state.done.load(.acquire)) {
        if (nowNs() >= async_deadline) return error.AsyncTimeout;
        try std.Io.sleep(std.testing.io, .fromMilliseconds(1), .awake);
    }
    try std.testing.expect(async_state.valid.load(.acquire));

    var reused = try channel.callUnary(
        std.testing.allocator,
        "/test.Metadata/ResponseLimit",
        "reused",
        .{},
    );
    defer reused.deinit();
    try std.testing.expect(reused.status.isOk());
    try std.testing.expectEqualStrings("reused", reused.payload);
    try std.testing.expectEqual(@as(usize, 1), channel.impl.connect_count.load(.monotonic));
    try std.testing.expectEqual(@as(usize, 4), handler.calls.load(.acquire));
}

test "channel and server exchange gzip-compressed unary messages" {
    const server = @import("server.zig");
    const service = @import("service.zig");

    const Handler = struct {
        saw_gzip_request: std.atomic.Value(bool) = .init(false),

        fn handle(
            self: *@This(),
            allocator: std.mem.Allocator,
            context: *service.ServerContext,
            request: []const u8,
        ) !service.UnaryResponse {
            self.saw_gzip_request.store(context.request_compression == .gzip, .release);
            context.setResponseCompression(.gzip);
            return service.UnaryResponse.ok(allocator, request);
        }
    };

    var handler = Handler{};
    var test_server = try server.Server.init(std.testing.allocator, .{});
    defer test_server.deinit();
    try test_server.registerUnary(
        "/test.Compression/Unary",
        service.UnaryHandler.bind(Handler, &handler, Handler.handle),
    );
    try test_server.start();

    var target_buffer: [32]u8 = undefined;
    const target = try std.fmt.bufPrint(&target_buffer, "127.0.0.1:{d}", .{try test_server.port()});
    var channel = try Channel.init(std.testing.allocator, target, .{});
    defer channel.deinit();

    var result = try channel.callUnary(
        std.testing.allocator,
        "/test.Compression/Unary",
        "compressible compressible compressible",
        .{ .request_compression = .gzip },
    );
    defer result.deinit();
    try std.testing.expect(result.status.isOk());
    try std.testing.expect(handler.saw_gzip_request.load(.acquire));
    try std.testing.expectEqual(Compression.gzip, result.response_compression);
    try std.testing.expectEqualStrings("compressible compressible compressible", result.payload);

    var limited = try channel.callUnary(
        std.testing.allocator,
        "/test.Compression/Unary",
        "123456789",
        .{ .request_compression = .gzip, .max_response_size = 8 },
    );
    defer limited.deinit();
    try std.testing.expectEqual(status.Code.resource_exhausted, limited.status.code);
}

test "IPv6 literals bypass DNS and carry unary and bidirectional messages" {
    const server = @import("server.zig");
    const service = @import("service.zig");
    const Handler = struct {
        fn unary(_: *@This(), allocator: std.mem.Allocator, _: *service.ServerContext, request: []const u8) !service.UnaryResponse {
            return service.UnaryResponse.ok(allocator, request);
        }

        fn onStart(_: ?*anyopaque, _: stream.ServerStream, _: *service.ServerContext) !void {}

        fn onMessage(_: ?*anyopaque, server_stream: stream.ServerStream, _: *service.ServerContext, payload: []const u8, _: Compression) !stream.ReceiveAction {
            try server_stream.send(payload, .{});
            return .continue_receiving;
        }

        fn onRemoteEnd(_: ?*anyopaque, server_stream: stream.ServerStream, _: *service.ServerContext) !void {
            try server_stream.finish(.ok);
        }
    };
    const Ipv6ClientState = struct {
        messages: std.atomic.Value(usize) = .init(0),
        done: std.atomic.Value(bool) = .init(false),
        ok: std.atomic.Value(bool) = .init(false),

        fn onMessage(context: ?*anyopaque, _: stream.ClientStream, payload: []const u8, _: Compression) stream.ReceiveAction {
            const self: *@This() = @ptrCast(@alignCast(context.?));
            if (std.mem.eql(u8, payload, "ipv6")) _ = self.messages.fetchAdd(1, .monotonic);
            return .continue_receiving;
        }

        fn onTerminal(context: ?*anyopaque, _: stream.ClientStream, result: status.Status, _: *const metadata.Metadata) void {
            const self: *@This() = @ptrCast(@alignCast(context.?));
            self.ok.store(result.isOk(), .release);
            self.done.store(true, .release);
        }
    };
    for ([_][]const u8{ "::1", "::" }) |host| {
        var handler: Handler = .{};
        var test_server = try server.Server.init(std.testing.allocator, .{ .host = host, .reactor_count = 2 });
        defer test_server.deinit();
        try test_server.registerUnary("/test.Ipv6/Unary", service.UnaryHandler.bind(Handler, &handler, Handler.unary));
        try test_server.registerStream("/test.Ipv6/Bidi", .{
            .on_start = Handler.onStart,
            .on_message = Handler.onMessage,
            .on_remote_end = Handler.onRemoteEnd,
        });
        try test_server.start();
        var buffer: [32]u8 = undefined;
        const target = try std.fmt.bufPrint(&buffer, "[::1]:{d}", .{try test_server.port()});
        var channel = try Channel.init(std.testing.allocator, target, .{});
        defer channel.deinit();
        try std.testing.expect(channel.impl.literal_address.? == .ip6);
        try std.testing.expectEqualStrings("::1", channel.impl.host);
        try std.testing.expectEqualStrings(target, channel.impl.authority);
        var result = try channel.callUnary(std.testing.allocator, "/test.Ipv6/Unary", "ipv6", .{});
        defer result.deinit();
        try std.testing.expect(result.status.isOk());
        try std.testing.expectEqualStrings("ipv6", result.payload);

        var state: Ipv6ClientState = .{};
        var client_stream = try channel.openStream("/test.Ipv6/Bidi", .{}, .{
            .context = &state,
            .on_message = Ipv6ClientState.onMessage,
            .on_terminal = Ipv6ClientState.onTerminal,
        });
        defer client_stream.deinit();
        try client_stream.send("ipv6", .{});
        // Receive before half-close to verify independent full-duplex flow.
        const deadline = nowNs() +| 5 * std.time.ns_per_s;
        while (state.messages.load(.acquire) == 0) {
            if (nowNs() >= deadline) return error.StreamTimeout;
            try std.Io.sleep(std.testing.io, .fromMilliseconds(1), .awake);
        }
        try client_stream.send("ipv6", .{});
        try client_stream.closeSend();
        while (!state.done.load(.acquire)) {
            if (nowNs() >= deadline) return error.StreamTimeout;
            try std.Io.sleep(std.testing.io, .fromMilliseconds(1), .awake);
        }
        try std.testing.expect(state.ok.load(.acquire));
        try std.testing.expectEqual(@as(usize, 2), state.messages.load(.acquire));
    }
}

test "host name targets require an active runtime" {
    try std.testing.expectError(error.RuntimeRequired, Channel.init(std.testing.allocator, "localhost:50051", .{}));
    var runtime = try Runtime.init();
    var stale = runtime;
    runtime.deinit();
    try std.testing.expectError(error.RuntimeNotInitialized, Channel.init(std.testing.allocator, "localhost:50051", .{ .runtime = &stale }));
    // IP literals never need one.
    try std.testing.expectError(error.ConnectionFailed, Channel.init(std.testing.allocator, "127.0.0.1:1", .{}));
}

const HostNameFixture = struct {
    const server = @import("server.zig");
    const service = @import("service.zig");

    test_server: server.Server,
    handler: Handler = .{},

    const Handler = struct {
        fn unary(_: *@This(), allocator: std.mem.Allocator, _: *service.ServerContext, request: []const u8) !service.UnaryResponse {
            return service.UnaryResponse.ok(allocator, request);
        }
    };

    fn start(self: *HostNameFixture, host: []const u8) !void {
        self.* = .{ .test_server = try server.Server.init(std.testing.allocator, .{ .host = host }) };
        errdefer self.test_server.deinit();
        try self.test_server.registerUnary("/test.Names/Echo", service.UnaryHandler.bind(Handler, &self.handler, Handler.unary));
        try self.test_server.start();
    }

    fn echo(channel: *Channel) !void {
        var result = try channel.callUnary(std.testing.allocator, "/test.Names/Echo", "named", .{});
        defer result.deinit();
        try std.testing.expect(result.status.isOk());
        try std.testing.expectEqualStrings("named", result.payload);
    }

    // Answers for the overridden resolver; every lookup is counted.
    var lookups: std.atomic.Value(usize) = .init(0);
    var failures_left: std.atomic.Value(usize) = .init(0);
    var answer: [2]std.Io.net.IpAddress = undefined;
    var answer_len: usize = 0;
    var gate_entered: std.Io.Semaphore = .{};
    var gate_release: std.Io.Semaphore = .{};

    fn reset() void {
        lookups = .init(0);
        failures_left = .init(0);
        answer_len = 0;
        gate_entered = .{};
        gate_release = .{};
    }

    fn lookup(host: [:0]const u8, port: u16) resolver.Outcome {
        _ = lookups.fetchAdd(1, .acq_rel);
        if (std.mem.eql(u8, host, "gated.test")) {
            gate_entered.post(syncIo());
            gate_release.waitUncancelable(syncIo());
        }
        if (failures_left.load(.acquire) != 0) {
            _ = failures_left.fetchSub(1, .acq_rel);
            return .{ .failed = 1 };
        }
        var addresses: resolver.Addresses = .{};
        for (answer[0..answer_len]) |address| {
            var copy = address;
            copy.setPort(port);
            addresses.items[addresses.len] = copy;
            addresses.len += 1;
        }
        return .{ .addresses = addresses };
    }
};

test "channel resolves localhost with the system resolver" {
    var runtime = try Runtime.init();
    defer runtime.deinit();
    // localhost may answer ::1 first; the race then falls through to IPv4.
    var fixture: HostNameFixture = undefined;
    try fixture.start("127.0.0.1");
    defer fixture.test_server.deinit();
    var buffer: [32]u8 = undefined;
    const target = try std.fmt.bufPrint(&buffer, "localhost:{d}", .{try fixture.test_server.port()});
    var channel = try Channel.init(std.testing.allocator, target, .{ .runtime = &runtime });
    defer channel.deinit();
    try std.testing.expect(channel.impl.literal_address == null);
    try std.testing.expectEqualStrings("localhost", channel.impl.host);
    try HostNameFixture.echo(&channel);
}

test "resolved IPv4 and IPv6 candidates race and the reachable family wins" {
    var runtime = try Runtime.init();
    defer runtime.deinit();
    HostNameFixture.reset();
    resolver.lookup_override = HostNameFixture.lookup;
    defer resolver.lookup_override = null;
    for ([_][]const u8{ "::1", "127.0.0.1" }) |listen| {
        var fixture: HostNameFixture = undefined;
        try fixture.start(listen);
        defer fixture.test_server.deinit();
        // The unreachable family comes first, so the race must move past it.
        HostNameFixture.answer = if (listen[0] == ':')
            .{ try .parseIp4("127.0.0.1", 0), try .parseIp6("::1", 0) }
        else
            .{ try .parseIp6("::1", 0), try .parseIp4("127.0.0.1", 0) };
        HostNameFixture.answer_len = 2;
        var buffer: [48]u8 = undefined;
        const target = try std.fmt.bufPrint(&buffer, "dual.example.test:{d}", .{try fixture.test_server.port()});
        var channel = try Channel.init(std.testing.allocator, target, .{ .runtime = &runtime });
        defer channel.deinit();
        try std.testing.expect(channel.impl.test_observer.race_started.load(.acquire));
        try HostNameFixture.echo(&channel);
    }
}

test "name resolution failure fails startup without reconnect and retries with it" {
    var runtime = try Runtime.init();
    defer runtime.deinit();
    HostNameFixture.reset();
    resolver.lookup_override = HostNameFixture.lookup;
    defer resolver.lookup_override = null;
    var fixture: HostNameFixture = undefined;
    try fixture.start("127.0.0.1");
    defer fixture.test_server.deinit();
    HostNameFixture.answer = .{ try .parseIp4("127.0.0.1", 0), undefined };
    HostNameFixture.answer_len = 1;
    var buffer: [48]u8 = undefined;
    const target = try std.fmt.bufPrint(&buffer, "flaky.example.test:{d}", .{try fixture.test_server.port()});

    HostNameFixture.failures_left = .init(1);
    try std.testing.expectError(error.ConnectionFailed, Channel.init(std.testing.allocator, target, .{ .runtime = &runtime }));
    try std.testing.expectEqual(@as(usize, 1), HostNameFixture.lookups.load(.acquire));

    // Each reconnect round resolves again; the third lookup answers.
    HostNameFixture.lookups = .init(0);
    HostNameFixture.failures_left = .init(2);
    var channel = try Channel.init(std.testing.allocator, target, .{
        .runtime = &runtime,
        .reconnect = .{
            .allow_initial_offline = true,
            .initial_backoff_ns = std.time.ns_per_ms,
            .max_backoff_ns = 10 * std.time.ns_per_ms,
            .jitter_percent = 0,
        },
    });
    defer channel.deinit();
    var result = try channel.callUnary(std.testing.allocator, "/test.Names/Echo", "named", .{ .timeout_ns = 10 * std.time.ns_per_s });
    defer result.deinit();
    try std.testing.expect(result.status.isOk());
    try std.testing.expectEqual(@as(usize, 3), HostNameFixture.lookups.load(.acquire));
}

test "channel teardown abandons a pending lookup instead of waiting for it" {
    var runtime = try Runtime.init();
    HostNameFixture.reset();
    resolver.lookup_override = HostNameFixture.lookup;
    defer resolver.lookup_override = null;
    HostNameFixture.answer = .{ try .parseIp4("127.0.0.1", 0), undefined };
    HostNameFixture.answer_len = 1;
    var channel = try Channel.init(std.testing.allocator, "gated.test:1", .{
        .runtime = &runtime,
        .reconnect = .{ .allow_initial_offline = true },
    });
    HostNameFixture.gate_entered.waitUncancelable(syncIo());
    var result = try channel.callUnary(std.testing.allocator, "/test.Names/Echo", "x", .{ .timeout_ns = std.time.ns_per_ms });
    try std.testing.expectEqual(status.Code.deadline_exceeded, result.status.code);
    result.deinit();
    const started = nowNs();
    channel.deinit();
    try std.testing.expect(nowNs() - started < std.time.ns_per_s);
    // The lookup finishes after its channel is gone; Runtime.deinit joins the worker.
    HostNameFixture.gate_release.post(syncIo());
    runtime.deinit();
}

test "manual receive flow control preserves unary messages larger than the initial window" {
    var allocator_state = @import("test_allocator.zig").init();
    defer std.testing.expectEqual(@as(usize, 0), allocator_state.deinit()) catch @panic("test allocator leak");
    const allocator = allocator_state.allocator();
    const server = @import("server.zig");
    const service = @import("service.zig");
    const Handler = struct {
        fn handle(
            _: *@This(),
            response_allocator: std.mem.Allocator,
            _: *service.ServerContext,
            request: []const u8,
        ) !service.UnaryResponse {
            return service.UnaryResponse.ok(response_allocator, request);
        }
    };

    var handler = Handler{};
    var test_server = try server.Server.init(allocator, .{});
    defer test_server.deinit();
    try test_server.registerUnary(
        "/test.Flow/LargeUnary",
        service.UnaryHandler.bind(Handler, &handler, Handler.handle),
    );
    try test_server.start();

    var target_buffer: [32]u8 = undefined;
    const target = try std.fmt.bufPrint(&target_buffer, "127.0.0.1:{d}", .{try test_server.port()});
    var channel = try Channel.init(allocator, target, .{});
    defer channel.deinit();
    const payload = try allocator.alloc(u8, 128 * 1024);
    defer allocator.free(payload);
    for (payload, 0..) |*byte, index| byte.* = @truncate(index);

    var result = try channel.callUnary(
        allocator,
        "/test.Flow/LargeUnary",
        payload,
        .{ .max_response_size = payload.len },
    );
    defer result.deinit();
    try std.testing.expect(result.status.isOk());
    try std.testing.expectEqualSlices(u8, payload, result.payload);
}

test "channel replaces a connection after GOAWAY without replaying calls" {
    const server = @import("server.zig");
    const service = @import("service.zig");

    const Handler = struct {
        server: *server.Server,
        calls: std.atomic.Value(usize) = .init(0),

        fn handle(
            self: *@This(),
            allocator: std.mem.Allocator,
            _: *service.ServerContext,
            request: []const u8,
        ) !service.UnaryResponse {
            const calls = self.calls.fetchAdd(1, .acq_rel) + 1;
            if (calls == 1) {
                const connection = self.server.impl.connections.items[0];
                try connection.submitGoAway(1, c.NGHTTP2_NO_ERROR);
            }
            return service.UnaryResponse.ok(allocator, request);
        }
    };

    var test_server = try server.Server.init(std.testing.allocator, .{});
    defer test_server.deinit();
    var handler = Handler{ .server = &test_server };
    try test_server.registerUnary(
        "/test.GoAway/Unary",
        service.UnaryHandler.bind(Handler, &handler, Handler.handle),
    );
    try test_server.start();

    var target_buffer: [32]u8 = undefined;
    const target = try std.fmt.bufPrint(&target_buffer, "127.0.0.1:{d}", .{try test_server.port()});
    var channel = try Channel.init(std.testing.allocator, target, .{});
    defer channel.deinit();

    var first = try channel.callUnary(
        std.testing.allocator,
        "/test.GoAway/Unary",
        "first",
        .{ .timeout_ns = std.time.ns_per_hour },
    );
    defer first.deinit();
    try std.testing.expect(first.status.isOk());
    try std.testing.expectEqualStrings("first", first.payload);

    var second = try channel.callUnary(
        std.testing.allocator,
        "/test.GoAway/Unary",
        "second",
        .{ .timeout_ns = std.time.ns_per_hour },
    );
    defer second.deinit();
    try std.testing.expect(second.status.isOk());
    try std.testing.expectEqualStrings("second", second.payload);
    try std.testing.expectEqual(@as(usize, 2), channel.impl.connect_count.load(.monotonic));
    try std.testing.expectEqual(@as(usize, 2), handler.calls.load(.acquire));
    try std.testing.expectEqual(@as(usize, 0), channel.impl.deadline_heap.items.len);
    const stats = channel.operationalStats();
    try std.testing.expectEqual(@as(u64, 1), stats.active_connections);
    try std.testing.expectEqual(@as(u64, 1), stats.reconnect_attempts);
    try std.testing.expectEqual(@as(u64, 1), stats.reconnect_successes);
    try std.testing.expectEqual(@as(u64, 1), stats.reconnect_goaway);
    try std.testing.expectEqual(@as(u64, 0), stats.reconnect_transport_failure);
    try std.testing.expectEqual(@as(u64, 2), stats.terminal_ok);
}

test "server drain finishes an accepted RPC and rejects a replacement connection" {
    const server = @import("server.zig");
    const service = @import("service.zig");

    const Handler = struct {
        server: *server.Server,
        local_address_available: std.atomic.Value(bool) = .init(false),

        fn handle(
            self: *@This(),
            allocator: std.mem.Allocator,
            _: *service.ServerContext,
            request: []const u8,
        ) !service.UnaryResponse {
            self.server.shutdownGracefully(5 * std.time.ns_per_s);
            _ = try self.server.localAddress();
            self.local_address_available.store(true, .release);
            return service.UnaryResponse.ok(allocator, request);
        }
    };

    var test_server = try server.Server.init(std.testing.allocator, .{});
    defer test_server.deinit();
    var handler = Handler{ .server = &test_server };
    try test_server.registerUnary(
        "/test.Drain/Unary",
        service.UnaryHandler.bind(Handler, &handler, Handler.handle),
    );
    try test_server.start();

    var target_buffer: [32]u8 = undefined;
    const target = try std.fmt.bufPrint(&target_buffer, "127.0.0.1:{d}", .{try test_server.port()});
    var channel = try Channel.init(std.testing.allocator, target, .{});
    defer channel.deinit();

    var accepted = try channel.callUnary(std.testing.allocator, "/test.Drain/Unary", "accepted", .{});
    defer accepted.deinit();
    try std.testing.expect(accepted.status.isOk());
    try std.testing.expectEqualStrings("accepted", accepted.payload);
    try std.testing.expect(handler.local_address_available.load(.acquire));

    const reconnect_deadline = nowNs() +| 5 * std.time.ns_per_s;
    while (channel.impl.connection_generation.load(.monotonic) < 2 and nowNs() < reconnect_deadline) {
        try std.Io.sleep(std.testing.io, .fromMilliseconds(1), .awake);
    }
    try std.testing.expectEqual(@as(usize, 2), channel.impl.connection_generation.load(.monotonic));

    var rejected = try channel.callUnary(std.testing.allocator, "/test.Drain/Unary", "later", .{});
    defer rejected.deinit();
    try std.testing.expectEqual(status.Code.unavailable, rejected.status.code);
    test_server.wait();
}

test "server drain timeout closes a transport-active stream" {
    const server = @import("server.zig");
    const service = @import("service.zig");

    const Handler = struct {
        server: *server.Server,
        called: bool = false,

        fn handle(
            self: *@This(),
            allocator: std.mem.Allocator,
            _: *service.ServerContext,
            _: []const u8,
        ) !service.UnaryResponse {
            self.called = true;
            const payload = try allocator.alloc(u8, 8 * 1024 * 1024);
            defer allocator.free(payload);
            @memset(payload, 'x');
            self.server.shutdownGracefully(0);
            return service.UnaryResponse.ok(allocator, payload);
        }
    };

    var test_server = try server.Server.init(std.testing.allocator, .{});
    defer test_server.deinit();
    var handler = Handler{ .server = &test_server };
    try test_server.registerUnary(
        "/test.Drain/Timeout",
        service.UnaryHandler.bind(Handler, &handler, Handler.handle),
    );
    try test_server.start();

    var target_buffer: [32]u8 = undefined;
    const target = try std.fmt.bufPrint(&target_buffer, "127.0.0.1:{d}", .{try test_server.port()});
    var channel = try Channel.init(std.testing.allocator, target, .{});
    defer channel.deinit();

    var result = try channel.callUnary(
        std.testing.allocator,
        "/test.Drain/Timeout",
        "request",
        .{ .max_response_size = 16 * 1024 * 1024 },
    );
    defer result.deinit();
    test_server.wait();
    try std.testing.expect(handler.called);
    try std.testing.expectEqual(status.Code.unavailable, result.status.code);
}

test "immediate shutdown escalates an active graceful drain" {
    const server = @import("server.zig");
    const service = @import("service.zig");

    const Handler = struct {
        fn handle(_: *@This(), allocator: std.mem.Allocator, _: *service.ServerContext, request: []const u8) !service.UnaryResponse {
            return service.UnaryResponse.ok(allocator, request);
        }
    };

    var handler = Handler{};
    var test_server = try server.Server.init(std.testing.allocator, .{});
    defer test_server.deinit();
    try test_server.registerUnary(
        "/test.Drain/Escalate",
        service.UnaryHandler.bind(Handler, &handler, Handler.handle),
    );
    try test_server.start();

    var target_buffer: [32]u8 = undefined;
    const target = try std.fmt.bufPrint(&target_buffer, "127.0.0.1:{d}", .{try test_server.port()});
    var channel = try Channel.init(std.testing.allocator, target, .{});
    defer channel.deinit();

    test_server.shutdownGracefully(std.time.ns_per_hour);
    test_server.shutdown();
    test_server.shutdown();
    test_server.wait();

    var result = try channel.callUnary(std.testing.allocator, "/test.Drain/Escalate", "later", .{});
    defer result.deinit();
    try std.testing.expectEqual(status.Code.unavailable, result.status.code);
}

test "channel shutdown safely completes an active call before exclusive deinit" {
    const server = @import("server.zig");
    const service = @import("service.zig");

    const Handler = struct {
        entered: std.Io.Semaphore = .{},
        release: std.Io.Semaphore = .{},

        fn handle(
            self: *@This(),
            allocator: std.mem.Allocator,
            _: *service.ServerContext,
            request: []const u8,
        ) !service.UnaryResponse {
            self.entered.post(std.testing.io);
            self.release.waitUncancelable(std.testing.io);
            return service.UnaryResponse.ok(allocator, request);
        }
    };

    var handler = Handler{};
    var test_server = try server.Server.init(std.testing.allocator, .{});
    defer test_server.deinit();
    try test_server.registerUnary(
        "/test.Lifecycle/Unary",
        service.UnaryHandler.bind(Handler, &handler, Handler.handle),
    );
    try test_server.start();

    var target_buffer: [32]u8 = undefined;
    const target = try std.fmt.bufPrint(&target_buffer, "127.0.0.1:{d}", .{try test_server.port()});
    var channel = try Channel.init(std.testing.allocator, target, .{});
    defer channel.deinit();

    const Worker = struct {
        channel: *Channel,
        done: std.Io.Semaphore = .{},
        code: status.Code = .unknown,
        returned_result: bool = false,

        fn run(self: *@This()) void {
            var result = self.channel.callUnary(
                std.testing.allocator,
                "/test.Lifecycle/Unary",
                "request",
                .{ .timeout_ns = std.time.ns_per_hour },
            ) catch {
                self.done.post(std.testing.io);
                return;
            };
            defer result.deinit();
            self.code = result.status.code;
            self.returned_result = true;
            self.done.post(std.testing.io);
        }
    };

    var worker = Worker{ .channel = &channel };
    const thread = try std.Thread.spawn(.{}, Worker.run, .{&worker});
    handler.entered.waitUncancelable(std.testing.io);
    channel.shutdown();
    worker.done.waitUncancelable(std.testing.io);
    handler.release.post(std.testing.io);
    thread.join();

    try std.testing.expect(worker.returned_result);
    try std.testing.expectEqual(status.Code.unavailable, worker.code);
    try std.testing.expectEqual(@as(usize, 0), channel.impl.deadline_heap.items.len);
}

test "channel shutdown cancels an active blocked write" {
    var listen_address = try std.Io.net.IpAddress.parseIp4("127.0.0.1", 0);
    var listener = try listen_address.listen(std.testing.io, .{});
    defer listener.deinit(std.testing.io);

    var local_address: std.posix.sockaddr.in = undefined;
    var address_length: std.posix.socklen_t = @sizeOf(std.posix.sockaddr.in);
    if (std.posix.errno(std.posix.system.getsockname(
        listener.socket.handle,
        @ptrCast(&local_address),
        &address_length,
    )) != .SUCCESS) return error.AddressQueryFailed;

    var target_buffer: [32]u8 = undefined;
    const target = try std.fmt.bufPrint(
        &target_buffer,
        "127.0.0.1:{d}",
        .{std.mem.bigToNative(u16, local_address.port)},
    );
    var channel = try Channel.init(std.testing.allocator, target, .{});
    defer channel.deinit();

    var peer = try listener.accept(std.testing.io);
    var peer_open = true;
    defer if (peer_open) peer.close(std.testing.io);

    const send_buffer: c_int = 4096;
    try std.posix.setsockopt(
        transport.tcpFd(channel.impl.tcp),
        std.posix.SOL.SOCKET,
        std.posix.SO.SNDBUF,
        std.mem.asBytes(&send_buffer),
    );

    const flow_control_frames = [_]u8{
        // SETTINGS_INITIAL_WINDOW_SIZE = 16 MiB - 1.
        0x00, 0x00, 0x06, 0x04, 0x00, 0x00, 0x00, 0x00, 0x00,
        0x00, 0x04, 0x00, 0xff, 0xff, 0xff,
        // Increase the connection window by another 16 MiB - 1.
        0x00, 0x00, 0x04,
        0x08, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0xff, 0xff,
        0xff,
    };
    var peer_write_buffer: [64]u8 = undefined;
    var peer_writer = peer.writer(std.testing.io, &peer_write_buffer);
    try peer_writer.interface.writeAll(&flow_control_frames);
    try peer_writer.interface.flush();

    const payload = try std.testing.allocator.alloc(u8, 16 * 1024 * 1024);
    defer std.testing.allocator.free(payload);
    @memset(payload, 'x');

    const Worker = struct {
        channel: *Channel,
        payload: []const u8,
        done: std.atomic.Value(bool) = .init(false),
        code: status.Code = .unknown,
        returned_result: bool = false,

        fn run(self: *@This()) void {
            var result = self.channel.callUnary(
                std.testing.allocator,
                "/test.Lifecycle/BlockedWrite",
                self.payload,
                .{},
            ) catch {
                self.done.store(true, .release);
                return;
            };
            defer result.deinit();
            self.code = result.status.code;
            self.returned_result = true;
            self.done.store(true, .release);
        }
    };
    const Waiter = struct {
        channel: *Channel,
        done: std.atomic.Value(bool) = .init(false),

        fn run(self: *@This()) void {
            self.channel.wait();
            self.done.store(true, .release);
        }
    };

    var worker = Worker{ .channel = &channel, .payload = payload };
    const worker_thread = try std.Thread.spawn(.{}, Worker.run, .{&worker});

    const observe_deadline = nowNs() +| 5 * std.time.ns_per_s;
    while (!channel.impl.test_observer.write_observed.load(.acquire) and nowNs() < observe_deadline) {
        channel.impl.test_observer.write_requested.store(true, .release);
        channel.impl.async_handle.notify() catch break;
        std.Io.sleep(std.testing.io, .fromMilliseconds(1), .awake) catch break;
    }
    const write_observed = channel.impl.test_observer.write_observed.load(.acquire);
    if (!write_observed) {
        channel.shutdown();
        peer.close(std.testing.io);
        peer_open = false;
        worker_thread.join();
        channel.wait();
        try std.testing.expect(write_observed);
        return;
    }
    channel.impl.test_observer.write_observed_sem.waitUncancelable(std.testing.io);

    channel.shutdown();
    var waiter = Waiter{ .channel = &channel };
    const waiter_thread = std.Thread.spawn(.{}, Waiter.run, .{&waiter}) catch |err| {
        peer.close(std.testing.io);
        peer_open = false;
        worker_thread.join();
        channel.wait();
        return err;
    };
    const worker_finished = waitForTestFlag(&worker.done, 5 * std.time.ns_per_s);
    const waiter_finished = waitForTestFlag(&waiter.done, 5 * std.time.ns_per_s);
    if (!worker_finished or !waiter_finished) {
        peer.close(std.testing.io);
        peer_open = false;
    }
    worker_thread.join();
    waiter_thread.join();

    try std.testing.expect(worker_finished);
    try std.testing.expect(waiter_finished);
    try std.testing.expect(worker.returned_result);
    try std.testing.expectEqual(status.Code.unavailable, worker.code);
}

test "streaming termination ordering with paused receive disconnect shutdown and GOAWAY replacement" {
    const server = @import("server.zig");
    const service = @import("service.zig");
    const Schedule = enum { cancel_disconnect, disconnect_cancel, shutdown_cancel, cancel_shutdown, goaway_cancel_replacement };
    const Handler = struct {
        server: *server.Server,
        send_goaway: bool,
        terminal_reason: ?stream.ServerTerminalReason = null,
        probes: usize = 0,
        starts: usize = 0,
        messages: usize = 0,
        cancels: usize = 0,
        terminals: usize = 0,

        fn onStart(context: ?*anyopaque, _: stream.ServerStream, _: *service.ServerContext) !void {
            const self: *@This() = @ptrCast(@alignCast(context.?));
            self.starts += 1;
        }

        fn onMessage(context: ?*anyopaque, target: stream.ServerStream, _: *service.ServerContext, _: []const u8, _: Compression) !stream.ReceiveAction {
            const self: *@This() = @ptrCast(@alignCast(context.?));
            self.messages += 1;
            if (self.send_goaway) try self.server.impl.connections.items[0].submitGoAway(1, c.NGHTTP2_NO_ERROR);
            try target.send("first", .{});
            try target.send("queued", .{});
            return .continue_receiving;
        }

        fn onRemoteEnd(_: ?*anyopaque, _: stream.ServerStream, _: *service.ServerContext) !void {}

        fn onCancel(context: ?*anyopaque, _: stream.ServerStream, _: *service.ServerContext) void {
            const self: *@This() = @ptrCast(@alignCast(context.?));
            self.cancels += 1;
        }

        fn onTerminal(context: ?*anyopaque, _: stream.ServerCallId, reason: stream.ServerTerminalReason) void {
            const self: *@This() = @ptrCast(@alignCast(context.?));
            self.terminals += 1;
            self.terminal_reason = reason;
        }

        fn probe(self: *@This(), allocator: std.mem.Allocator, _: *service.ServerContext, request: []const u8) !service.UnaryResponse {
            self.probes += 1;
            return service.UnaryResponse.ok(allocator, request);
        }
    };
    const Capture = struct {
        paused: std.atomic.Value(bool) = .init(false),
        done: std.atomic.Value(bool) = .init(false),
        released: std.atomic.Value(bool) = .init(false),
        headers: usize = 0,
        messages: usize = 0,
        terminals: usize = 0,
        late_callbacks: usize = 0,
        unexpected_callbacks: usize = 0,
        code: status.Code = .unknown,

        fn observe(self: *@This()) void {
            if (self.done.load(.acquire) or self.released.load(.acquire)) self.late_callbacks += 1;
        }

        fn onHeaders(context: ?*anyopaque, _: stream.ClientStream, _: *const metadata.Metadata) void {
            const self: *@This() = @ptrCast(@alignCast(context.?));
            self.observe();
            self.headers += 1;
        }

        fn onMessage(context: ?*anyopaque, _: stream.ClientStream, _: []const u8, _: Compression) stream.ReceiveAction {
            const self: *@This() = @ptrCast(@alignCast(context.?));
            self.observe();
            self.messages += 1;
            // The loop cannot process any terminal event until this callback
            // returns pause. The test thread never reads loop-only queue fields.
            self.paused.store(true, .release);
            return .pause;
        }

        fn onUnexpected(context: ?*anyopaque, _: stream.ClientStream) void {
            const self: *@This() = @ptrCast(@alignCast(context.?));
            self.observe();
            self.unexpected_callbacks += 1;
        }

        fn onTerminal(context: ?*anyopaque, _: stream.ClientStream, result: status.Status, _: *const metadata.Metadata) void {
            const self: *@This() = @ptrCast(@alignCast(context.?));
            self.observe();
            self.terminals += 1;
            self.code = result.code;
            self.done.store(true, .release);
        }
    };
    const Waiter = struct {
        channel: *Channel,
        server: *server.Server,
        done: std.atomic.Value(bool) = .init(false),

        fn run(self: *@This()) void {
            self.channel.wait();
            self.server.wait();
            self.done.store(true, .release);
        }
    };

    for (std.enums.values(Schedule)) |schedule| {
        // Captures outlive both joined loops, including failure-path deinit.
        var capture = Capture{};
        var handler: Handler = undefined;
        var test_server = try server.Server.init(std.testing.allocator, .{});
        defer test_server.deinit();
        handler = .{ .server = &test_server, .send_goaway = schedule == .goaway_cancel_replacement };
        try test_server.registerUnary("/test.Termination/Probe", service.UnaryHandler.bind(Handler, &handler, Handler.probe));
        try test_server.registerStream("/test.Termination/PausedReceive", .{
            .context = &handler,
            .on_start = Handler.onStart,
            .on_message = Handler.onMessage,
            .on_remote_end = Handler.onRemoteEnd,
            .on_cancel = Handler.onCancel,
            .on_terminal = Handler.onTerminal,
        });
        try test_server.start();
        var target_buffer: [32]u8 = undefined;
        const target = try std.fmt.bufPrint(&target_buffer, "127.0.0.1:{d}", .{try test_server.port()});
        var channel = try Channel.init(std.testing.allocator, target, .{});
        defer channel.deinit();
        var client_stream = try channel.openStream("/test.Termination/PausedReceive", .{
            .timeout_ns = 10 * std.time.ns_per_s,
            .limits = .{ .max_message_size = 16, .max_inbound_buffer_size = 64 * 1024, .max_outbound_buffer_size = 21 },
        }, .{
            .context = &capture,
            .on_headers = Capture.onHeaders,
            .on_message = Capture.onMessage,
            .on_remote_end = Capture.onUnexpected,
            .on_writable = Capture.onUnexpected,
            .on_terminal = Capture.onTerminal,
        });
        var stream_alive = true;
        defer if (stream_alive) client_stream.deinit();
        try client_stream.send("request", .{});
        try std.testing.expect(waitForTestFlag(&capture.paused, 5 * std.time.ns_per_s));

        switch (schedule) {
            .cancel_disconnect => {
                client_stream.cancel();
                // Observe reset completion before disconnect, not a guessed sleep.
                try std.testing.expect(waitForTestFlag(&capture.done, 5 * std.time.ns_per_s));
                test_server.shutdown();
            },
            .disconnect_cancel => {
                test_server.shutdown();
                try std.testing.expect(waitForTestFlag(&capture.done, 5 * std.time.ns_per_s));
                client_stream.cancel();
            },
            .shutdown_cancel => {
                channel.shutdown();
                try std.testing.expect(waitForTestFlag(&capture.done, 5 * std.time.ns_per_s));
                client_stream.cancel();
            },
            .goaway_cancel_replacement => {
                try std.testing.expect(waitForTestFlag(&channel.impl.test_observer.goaway_received, 5 * std.time.ns_per_s));
                try std.testing.expect(!capture.done.load(.acquire));
                client_stream.cancel();
                try std.testing.expect(waitForTestFlag(&capture.done, 5 * std.time.ns_per_s));
                // Only this explicit new RPC may reach the replacement connection.
                var probe = try channel.callUnary(std.testing.allocator, "/test.Termination/Probe", "probe", .{ .timeout_ns = 5 * std.time.ns_per_s });
                defer probe.deinit();
                try std.testing.expect(probe.status.isOk());
                try std.testing.expectEqualStrings("probe", probe.payload);
                try std.testing.expectEqual(@as(usize, 2), channel.impl.connect_count.load(.acquire));
            },
            .cancel_shutdown => {
                // Cancellation is published before shutdown, but its queued reset
                // need not retire first. Either cancelled or unavailable is legal.
                client_stream.cancel();
                channel.shutdown();
            },
        }
        try std.testing.expect(waitForTestFlag(&capture.done, 5 * std.time.ns_per_s));
        try std.testing.expectError(error.StreamClosed, client_stream.resumeReceive());
        try std.testing.expectError(error.StreamClosed, client_stream.send("late", .{}));
        client_stream.deinit();
        stream_alive = false;
        capture.released.store(true, .release);
        channel.shutdown();
        test_server.shutdown();
        var waiter = Waiter{ .channel = &channel, .server = &test_server };
        const waiter_thread = try std.Thread.spawn(.{}, Waiter.run, .{&waiter});
        const finished = waitForTestFlag(&waiter.done, 5 * std.time.ns_per_s);
        // Always join; the test runner's timeout is the final guard for a broken
        // shutdown, as in the existing blocked-write/reconnect shutdown tests.
        waiter_thread.join();
        try std.testing.expect(finished);
        switch (schedule) {
            .cancel_disconnect, .goaway_cancel_replacement => try std.testing.expectEqual(status.Code.cancelled, capture.code),
            .disconnect_cancel, .shutdown_cancel => try std.testing.expectEqual(status.Code.unavailable, capture.code),
            .cancel_shutdown => try std.testing.expect(capture.code == .cancelled or capture.code == .unavailable),
        }
        try std.testing.expectEqual(@as(usize, 1), capture.headers);
        try std.testing.expectEqual(@as(usize, 1), capture.messages);
        try std.testing.expectEqual(@as(usize, 1), capture.terminals);
        try std.testing.expectEqual(@as(usize, 0), capture.late_callbacks);
        try std.testing.expectEqual(@as(usize, 0), capture.unexpected_callbacks);
        try std.testing.expectEqual(@as(usize, 1), handler.starts);
        try std.testing.expectEqual(@as(usize, 1), handler.messages);
        try std.testing.expectEqual(@as(usize, 1), handler.cancels);
        try std.testing.expectEqual(@as(usize, 1), handler.terminals);
        try std.testing.expect(handler.terminal_reason == .peer_cancelled or
            handler.terminal_reason == .server_shutdown or handler.terminal_reason == .transport_error);
        try std.testing.expectEqual(@as(usize, if (schedule == .goaway_cancel_replacement) 1 else 0), handler.probes);
        try std.testing.expectEqual(@as(usize, 0), channel.streamAdmissionStats().retained_streams);
        try std.testing.expectEqual(@as(usize, 0), channel.streamAdmissionStats().reserved_buffer_bytes);
        try std.testing.expectEqual(@as(usize, 0), channel.impl.stream_states.count());
        try std.testing.expectEqual(@as(usize, 0), channel.impl.streams.count());
        try std.testing.expectEqual(@as(usize, 0), channel.impl.deadline_heap.items.len);
        try std.testing.expect(channel.impl.stream_wake_head == null and channel.impl.stream_wake_tail == null);
        try std.testing.expectEqual(@as(usize, 0), channel.impl.writes.count());
        try std.testing.expectEqual(@as(usize, 0), test_server.impl.stream_commands.items.len);
        try std.testing.expectEqual(@as(usize, 0), test_server.impl.connections.items.len);
    }
}

test "channel shutdown drains an active reconnect completion" {
    const server = @import("server.zig");
    const service = @import("service.zig");

    const Handler = struct {
        server: *server.Server,

        fn handle(
            self: *@This(),
            allocator: std.mem.Allocator,
            _: *service.ServerContext,
            request: []const u8,
        ) !service.UnaryResponse {
            const connection = self.server.impl.connections.items[0];
            try connection.submitGoAway(1, c.NGHTTP2_NO_ERROR);
            return service.UnaryResponse.ok(allocator, request);
        }
    };
    const Waiter = struct {
        channel: *Channel,
        done: std.atomic.Value(bool) = .init(false),

        fn run(self: *@This()) void {
            self.channel.wait();
            self.done.store(true, .release);
        }
    };

    var test_server = try server.Server.init(std.testing.allocator, .{});
    defer test_server.deinit();
    var handler = Handler{ .server = &test_server };
    try test_server.registerUnary(
        "/test.Lifecycle/Reconnect",
        service.UnaryHandler.bind(Handler, &handler, Handler.handle),
    );
    try test_server.start();

    var target_buffer: [32]u8 = undefined;
    const target = try std.fmt.bufPrint(&target_buffer, "127.0.0.1:{d}", .{try test_server.port()});
    var channel = try Channel.init(std.testing.allocator, target, .{});
    defer channel.deinit();

    channel.impl.test_observer.connect_requested.store(true, .release);
    var connect_released = false;
    defer if (!connect_released) channel.impl.test_observer.connect_release.post(std.testing.io);
    var result = try channel.callUnary(
        std.testing.allocator,
        "/test.Lifecycle/Reconnect",
        "request",
        .{ .timeout_ns = std.time.ns_per_hour },
    );
    defer result.deinit();
    try std.testing.expect(result.status.isOk());

    const connect_observed = waitForTestFlag(
        &channel.impl.test_observer.connect_observed,
        5 * std.time.ns_per_s,
    );
    if (!connect_observed) {
        channel.shutdown();
        channel.impl.test_observer.connect_release.post(std.testing.io);
        connect_released = true;
        channel.wait();
        try std.testing.expect(connect_observed);
        return;
    }
    channel.impl.test_observer.connect_observed_sem.waitUncancelable(std.testing.io);

    channel.shutdown();
    channel.impl.test_observer.connect_release.post(std.testing.io);
    connect_released = true;
    var waiter = Waiter{ .channel = &channel };
    const waiter_thread = std.Thread.spawn(.{}, Waiter.run, .{&waiter}) catch |err| {
        channel.wait();
        return err;
    };
    const waiter_finished = waitForTestFlag(&waiter.done, 5 * std.time.ns_per_s);
    if (!waiter_finished) test_server.shutdown();
    waiter_thread.join();

    try std.testing.expect(waiter_finished);
    try std.testing.expect(channel.impl.test_observer.connect_cancel_confirmed.load(.acquire));
    try std.testing.expect(!channel.impl.connect_active);
    try std.testing.expect(!channel.impl.connect_cancel_submitted);
    try std.testing.expect(channel.impl.close_completed);
    try std.testing.expectEqual(@as(usize, 0), channel.impl.deadline_heap.items.len);
}

test "server context observes a wire deadline and overrides a late handler response" {
    const server = @import("server.zig");
    const service = @import("service.zig");

    const FakeClock = struct {
        now_ns: u64 = 100,

        fn now(context: ?*anyopaque) u64 {
            const self: *@This() = @ptrCast(@alignCast(context.?));
            return self.now_ns;
        }
    };
    const Handler = struct {
        clock: *FakeClock,
        saw_deadline: std.atomic.Value(bool) = .init(false),
        saw_no_deadline: std.atomic.Value(bool) = .init(false),
        calls: std.atomic.Value(usize) = .init(0),

        fn handle(
            self: *@This(),
            allocator: std.mem.Allocator,
            context: *service.ServerContext,
            request: []const u8,
        ) !service.UnaryResponse {
            _ = self.calls.fetchAdd(1, .monotonic);
            if (context.hasDeadline()) {
                self.saw_deadline.store(context.remainingTimeNs().? > 0 and !context.isDeadlineExceeded(), .release);
                self.clock.now_ns +|= 20 * std.time.ns_per_s;
            } else {
                self.saw_no_deadline.store(true, .release);
            }
            return service.UnaryResponse.ok(allocator, request);
        }
    };

    var fake_clock = FakeClock{};
    var handler = Handler{ .clock = &fake_clock };
    var test_server = try server.Server.init(std.testing.allocator, .{});
    defer test_server.deinit();
    test_server.impl.clock = .{ .context = &fake_clock, .now_fn = FakeClock.now };
    try test_server.registerUnary(
        "/test.Deadline/Unary",
        service.UnaryHandler.bind(Handler, &handler, Handler.handle),
    );
    try test_server.start();

    var target_buffer: [32]u8 = undefined;
    const target = try std.fmt.bufPrint(&target_buffer, "127.0.0.1:{d}", .{try test_server.port()});
    var channel = try Channel.init(std.testing.allocator, target, .{});
    defer channel.deinit();

    var expired = try channel.callUnary(
        std.testing.allocator,
        "/test.Deadline/Unary",
        "late",
        .{ .timeout_ns = 10 * std.time.ns_per_s },
    );
    defer expired.deinit();
    try std.testing.expectEqual(status.Code.deadline_exceeded, expired.status.code);
    try std.testing.expect(handler.saw_deadline.load(.acquire));

    var reused = try channel.callUnary(std.testing.allocator, "/test.Deadline/Unary", "reused", .{});
    defer reused.deinit();
    try std.testing.expect(reused.status.isOk());
    try std.testing.expectEqualStrings("reused", reused.payload);
    try std.testing.expect(handler.saw_no_deadline.load(.acquire));
    try std.testing.expectEqual(@as(usize, 2), handler.calls.load(.acquire));
    try std.testing.expectEqual(@as(usize, 1), channel.impl.connect_count.load(.monotonic));
}

test "channel deadline timer does not poll before a distant deadline" {
    const server = @import("server.zig");
    const service = @import("service.zig");

    const Handler = struct {
        entered: std.Io.Semaphore = .{},
        release: std.Io.Semaphore = .{},

        fn handle(
            self: *@This(),
            allocator: std.mem.Allocator,
            _: *service.ServerContext,
            request: []const u8,
        ) !service.UnaryResponse {
            self.entered.post(std.testing.io);
            self.release.waitUncancelable(std.testing.io);
            return service.UnaryResponse.ok(allocator, request);
        }
    };
    const Worker = struct {
        channel: *Channel,
        returned_result: bool = false,
        code: status.Code = .unknown,

        fn run(self: *@This()) void {
            var result = self.channel.callUnary(
                std.testing.allocator,
                "/test.Deadline/NoPolling",
                "request",
                .{ .timeout_ns = 2 * std.time.ns_per_s },
            ) catch return;
            defer result.deinit();
            self.returned_result = true;
            self.code = result.status.code;
        }
    };

    var handler = Handler{};
    var test_server = try server.Server.init(std.testing.allocator, .{});
    defer test_server.deinit();
    try test_server.registerUnary(
        "/test.Deadline/NoPolling",
        service.UnaryHandler.bind(Handler, &handler, Handler.handle),
    );
    try test_server.start();

    var target_buffer: [32]u8 = undefined;
    const target = try std.fmt.bufPrint(&target_buffer, "127.0.0.1:{d}", .{try test_server.port()});
    var channel = try Channel.init(std.testing.allocator, target, .{});
    defer channel.deinit();

    var worker = Worker{ .channel = &channel };
    const thread = try std.Thread.spawn(.{}, Worker.run, .{&worker});
    handler.entered.waitUncancelable(std.testing.io);
    const armed = waitForTestFlag(
        &channel.impl.test_observer.deadline_timer_armed,
        5 * std.time.ns_per_s,
    );
    const baseline = channel.impl.test_observer.deadline_timer_callbacks.load(.acquire);
    std.Io.sleep(std.testing.io, .fromMilliseconds(100), .awake) catch {};
    const observed = channel.impl.test_observer.deadline_timer_callbacks.load(.acquire);
    handler.release.post(std.testing.io);
    thread.join();

    try std.testing.expect(armed);
    try std.testing.expectEqual(@as(usize, 0), observed - baseline);
    try std.testing.expect(worker.returned_result);
    try std.testing.expectEqual(status.Code.ok, worker.code);
}

test "channel resets its timer when an earlier deadline is added" {
    const server = @import("server.zig");
    const service = @import("service.zig");

    const Handler = struct {
        entered: std.Io.Semaphore = .{},
        release: std.Io.Semaphore = .{},

        fn handle(
            self: *@This(),
            allocator: std.mem.Allocator,
            _: *service.ServerContext,
            request: []const u8,
        ) !service.UnaryResponse {
            if (std.mem.eql(u8, request, "first")) {
                self.entered.post(std.testing.io);
                self.release.waitUncancelable(std.testing.io);
            }
            return service.UnaryResponse.ok(allocator, request);
        }
    };
    const Worker = struct {
        channel: *Channel,
        request: []const u8,
        timeout_ns: u64,
        returned_result: bool = false,
        code: status.Code = .unknown,

        fn run(self: *@This()) void {
            var result = self.channel.callUnary(
                std.testing.allocator,
                "/test.Deadline/Earlier",
                self.request,
                .{ .timeout_ns = self.timeout_ns },
            ) catch return;
            defer result.deinit();
            self.returned_result = true;
            self.code = result.status.code;
        }
    };

    var handler = Handler{};
    var test_server = try server.Server.init(std.testing.allocator, .{});
    defer test_server.deinit();
    try test_server.registerUnary(
        "/test.Deadline/Earlier",
        service.UnaryHandler.bind(Handler, &handler, Handler.handle),
    );
    try test_server.start();

    var target_buffer: [32]u8 = undefined;
    const target = try std.fmt.bufPrint(&target_buffer, "127.0.0.1:{d}", .{try test_server.port()});
    var channel = try Channel.init(std.testing.allocator, target, .{});
    defer channel.deinit();

    var first = Worker{
        .channel = &channel,
        .request = "first",
        .timeout_ns = 10 * std.time.ns_per_s,
    };
    const first_thread = try std.Thread.spawn(.{}, Worker.run, .{&first});
    handler.entered.waitUncancelable(std.testing.io);
    const initially_armed = waitForTestFlag(
        &channel.impl.test_observer.deadline_timer_armed,
        5 * std.time.ns_per_s,
    );
    const first_target = channel.impl.test_observer.deadline_timer_target_ns.load(.acquire);
    if (!initially_armed or first_target == 0) {
        handler.release.post(std.testing.io);
        first_thread.join();
        try std.testing.expect(initially_armed and first_target != 0);
        return;
    }

    var second = Worker{
        .channel = &channel,
        .request = "second",
        .timeout_ns = 200 * std.time.ns_per_ms,
    };
    const second_thread = std.Thread.spawn(.{}, Worker.run, .{&second}) catch |err| {
        handler.release.post(std.testing.io);
        first_thread.join();
        return err;
    };
    const reset_observe_deadline = nowNs() +| 5 * std.time.ns_per_s;
    var reset_observed = false;
    while (nowNs() < reset_observe_deadline) {
        const current_target = channel.impl.test_observer.deadline_timer_target_ns.load(.acquire);
        if (current_target != 0 and current_target < first_target) {
            reset_observed = true;
            break;
        }
        std.Io.sleep(std.testing.io, .fromMilliseconds(1), .awake) catch break;
    }
    if (!reset_observed) {
        handler.release.post(std.testing.io);
        first_thread.join();
        second_thread.join();
        try std.testing.expect(reset_observed);
        return;
    }

    second_thread.join();
    handler.release.post(std.testing.io);
    first_thread.join();

    try std.testing.expect(second.returned_result);
    try std.testing.expectEqual(status.Code.deadline_exceeded, second.code);
    try std.testing.expect(first.returned_result);
    try std.testing.expectEqual(status.Code.ok, first.code);
}

test "completed deadline leaves at most one stale timer callback" {
    const server = @import("server.zig");
    const service = @import("service.zig");

    const Handler = struct {
        entered: std.Io.Semaphore = .{},
        release: std.Io.Semaphore = .{},

        fn handle(
            self: *@This(),
            allocator: std.mem.Allocator,
            _: *service.ServerContext,
            request: []const u8,
        ) !service.UnaryResponse {
            if (std.mem.eql(u8, request, "deadline")) {
                self.entered.post(std.testing.io);
                self.release.waitUncancelable(std.testing.io);
            }
            return service.UnaryResponse.ok(allocator, request);
        }
    };
    const Worker = struct {
        channel: *Channel,
        returned_result: bool = false,
        code: status.Code = .unknown,

        fn run(self: *@This()) void {
            var result = self.channel.callUnary(
                std.testing.allocator,
                "/test.Deadline/Stale",
                "deadline",
                .{ .timeout_ns = std.time.ns_per_s },
            ) catch return;
            defer result.deinit();
            self.returned_result = true;
            self.code = result.status.code;
        }
    };

    var handler = Handler{};
    var test_server = try server.Server.init(std.testing.allocator, .{});
    defer test_server.deinit();
    try test_server.registerUnary(
        "/test.Deadline/Stale",
        service.UnaryHandler.bind(Handler, &handler, Handler.handle),
    );
    try test_server.start();

    var target_buffer: [32]u8 = undefined;
    const target = try std.fmt.bufPrint(&target_buffer, "127.0.0.1:{d}", .{try test_server.port()});
    var channel = try Channel.init(std.testing.allocator, target, .{});
    defer channel.deinit();

    var worker = Worker{ .channel = &channel };
    const thread = try std.Thread.spawn(.{}, Worker.run, .{&worker});
    handler.entered.waitUncancelable(std.testing.io);
    const armed = waitForTestFlag(
        &channel.impl.test_observer.deadline_timer_armed,
        5 * std.time.ns_per_s,
    );
    handler.release.post(std.testing.io);
    thread.join();

    const baseline = channel.impl.test_observer.deadline_timer_callbacks.load(.acquire);
    const stale_wait_deadline = nowNs() +| 5 * std.time.ns_per_s;
    while (channel.impl.test_observer.deadline_timer_armed.load(.acquire) and
        nowNs() < stale_wait_deadline)
    {
        std.Io.sleep(std.testing.io, .fromMilliseconds(1), .awake) catch break;
    }
    const after_stale = channel.impl.test_observer.deadline_timer_callbacks.load(.acquire);
    std.Io.sleep(std.testing.io, .fromMilliseconds(100), .awake) catch {};
    const after_observation = channel.impl.test_observer.deadline_timer_callbacks.load(.acquire);

    var reused = try channel.callUnary(std.testing.allocator, "/test.Deadline/Stale", "reused", .{});
    defer reused.deinit();

    try std.testing.expect(armed);
    try std.testing.expect(worker.returned_result);
    try std.testing.expectEqual(status.Code.ok, worker.code);
    try std.testing.expect(!channel.impl.test_observer.deadline_timer_armed.load(.acquire));
    try std.testing.expect(after_stale - baseline <= 1);
    try std.testing.expectEqual(after_stale, after_observation);
    try std.testing.expect(reused.status.isOk());
    try std.testing.expectEqualStrings("reused", reused.payload);
    try std.testing.expectEqual(@as(usize, 1), channel.impl.connect_count.load(.monotonic));
}

test "channel serializes a non-thread-safe backing allocator" {
    const server = @import("server.zig");
    const service = @import("service.zig");

    const Probe = struct {
        backing: std.mem.Allocator,
        armed: std.atomic.Value(bool) = .init(false),
        active: std.atomic.Value(usize) = .init(0),
        max_active: std.atomic.Value(usize) = .init(0),
        alloc_count: std.atomic.Value(usize) = .init(0),
        first_alloc_blocked: std.atomic.Value(bool) = .init(false),
        first_alloc_entered: std.Io.Semaphore = .{},
        first_alloc_release: std.Io.Semaphore = .{},

        fn allocator(self: *@This()) std.mem.Allocator {
            return .{
                .ptr = self,
                .vtable = &.{
                    .alloc = alloc,
                    .resize = resize,
                    .remap = remap,
                    .free = free,
                },
            };
        }

        fn resetAndArm(self: *@This()) void {
            self.active.store(0, .release);
            self.max_active.store(0, .release);
            self.alloc_count.store(0, .release);
            self.first_alloc_blocked.store(false, .release);
            self.armed.store(true, .release);
        }

        fn enter(self: *@This(), is_alloc: bool) bool {
            if (!self.armed.load(.acquire)) return false;
            const active = self.active.fetchAdd(1, .acq_rel) + 1;
            _ = self.max_active.fetchMax(active, .acq_rel);
            if (is_alloc and self.alloc_count.fetchAdd(1, .acq_rel) == 0) {
                self.first_alloc_blocked.store(true, .release);
                self.first_alloc_entered.post(std.testing.io);
                self.first_alloc_release.waitUncancelable(std.testing.io);
            }
            return true;
        }

        fn leave(self: *@This()) void {
            _ = self.active.fetchSub(1, .acq_rel);
        }

        fn alloc(context: *anyopaque, len: usize, alignment: std.mem.Alignment, ret_addr: usize) ?[*]u8 {
            const self: *@This() = @ptrCast(@alignCast(context));
            const tracked = self.enter(true);
            defer if (tracked) self.leave();
            return self.backing.rawAlloc(len, alignment, ret_addr);
        }

        fn resize(
            context: *anyopaque,
            memory: []u8,
            alignment: std.mem.Alignment,
            new_len: usize,
            ret_addr: usize,
        ) bool {
            const self: *@This() = @ptrCast(@alignCast(context));
            const tracked = self.enter(false);
            defer if (tracked) self.leave();
            return self.backing.rawResize(memory, alignment, new_len, ret_addr);
        }

        fn remap(
            context: *anyopaque,
            memory: []u8,
            alignment: std.mem.Alignment,
            new_len: usize,
            ret_addr: usize,
        ) ?[*]u8 {
            const self: *@This() = @ptrCast(@alignCast(context));
            const tracked = self.enter(false);
            defer if (tracked) self.leave();
            return self.backing.rawRemap(memory, alignment, new_len, ret_addr);
        }

        fn free(context: *anyopaque, memory: []u8, alignment: std.mem.Alignment, ret_addr: usize) void {
            const self: *@This() = @ptrCast(@alignCast(context));
            const tracked = self.enter(false);
            defer if (tracked) self.leave();
            self.backing.rawFree(memory, alignment, ret_addr);
        }
    };
    const LockHook = struct {
        probe: *Probe,
        notified: std.atomic.Value(bool) = .init(false),
        second_before_lock: std.Io.Semaphore = .{},

        fn beforeLock(context: ?*anyopaque, operation: AllocatorOperation) void {
            const self: *@This() = @ptrCast(@alignCast(context.?));
            if (operation == .alloc and
                self.probe.first_alloc_blocked.load(.acquire) and
                !self.notified.swap(true, .acq_rel))
            {
                self.second_before_lock.post(std.testing.io);
            }
        }
    };
    const Handler = struct {
        fn handle(
            _: *@This(),
            allocator: std.mem.Allocator,
            _: *service.ServerContext,
            request: []const u8,
        ) !service.UnaryResponse {
            return service.UnaryResponse.ok(allocator, request);
        }
    };
    const Worker = struct {
        channel: *Channel,
        index: usize,
        succeeded: bool = false,
        result_allocator_ok: bool = false,

        fn run(self: *@This()) void {
            var result_allocator: std.heap.DebugAllocator(.{ .thread_safe = false }) = .init;
            defer self.result_allocator_ok = result_allocator.deinit() == .ok;
            var request_buffer: [16]u8 = undefined;
            const request = std.fmt.bufPrint(&request_buffer, "request-{d}", .{self.index}) catch return;
            var result = self.channel.callUnary(
                result_allocator.allocator(),
                "/test.Allocator/Unary",
                request,
                .{},
            ) catch return;
            defer result.deinit();
            self.succeeded = result.status.isOk() and std.mem.eql(u8, request, result.payload);
        }
    };

    var backing_allocator: std.heap.DebugAllocator(.{ .thread_safe = false }) = .init;
    var backing_allocator_active = true;
    defer if (backing_allocator_active) {
        std.testing.expectEqual(std.heap.Check.ok, backing_allocator.deinit()) catch @panic("backing allocator leak");
    };
    var probe = Probe{ .backing = backing_allocator.allocator() };

    var handler = Handler{};
    var test_server = try server.Server.init(std.testing.allocator, .{});
    defer test_server.deinit();
    try test_server.registerUnary(
        "/test.Allocator/Unary",
        service.UnaryHandler.bind(Handler, &handler, Handler.handle),
    );
    try test_server.start();

    var target_buffer: [32]u8 = undefined;
    const target = try std.fmt.bufPrint(&target_buffer, "127.0.0.1:{d}", .{try test_server.port()});
    var channel = try Channel.init(probe.allocator(), target, .{});
    var channel_active = true;
    defer if (channel_active) channel.deinit();

    var lock_hook = LockHook{ .probe = &probe };
    channel.impl.serialized_allocator.test_hook_context.store(&lock_hook, .release);
    channel.impl.serialized_allocator.test_before_lock.store(LockHook.beforeLock, .release);
    probe.resetAndArm();

    var workers: [8]Worker = undefined;
    var threads: [8]std.Thread = undefined;
    for (&workers, 0..) |*worker, index| worker.* = .{ .channel = &channel, .index = index };

    threads[0] = try std.Thread.spawn(.{}, Worker.run, .{&workers[0]});
    probe.first_alloc_entered.waitUncancelable(std.testing.io);
    for (threads[1..], workers[1..]) |*thread, *worker| {
        thread.* = try std.Thread.spawn(.{}, Worker.run, .{worker});
    }
    lock_hook.second_before_lock.waitUncancelable(std.testing.io);
    probe.first_alloc_release.post(std.testing.io);

    for (&threads) |*thread| thread.join();
    for (&workers) |worker| {
        try std.testing.expect(worker.succeeded);
        try std.testing.expect(worker.result_allocator_ok);
    }

    channel.deinit();
    channel_active = false;
    try std.testing.expect(lock_hook.notified.load(.acquire));
    try std.testing.expectEqual(@as(usize, 0), probe.active.load(.acquire));
    try std.testing.expectEqual(@as(usize, 1), probe.max_active.load(.acquire));
    try std.testing.expectEqual(std.heap.Check.ok, backing_allocator.deinit());
    backing_allocator_active = false;
}

test "channel performs reusable concurrent unary calls end to end" {
    const server = @import("server.zig");
    const service = @import("service.zig");

    const Handler = struct {
        calls: std.atomic.Value(usize) = .init(0),
        saw_request_metadata: std.atomic.Value(bool) = .init(false),

        fn handle(
            self: *@This(),
            allocator: std.mem.Allocator,
            context: *service.ServerContext,
            request: []const u8,
        ) !service.UnaryResponse {
            _ = self.calls.fetchAdd(1, .monotonic);
            if (context.request_metadata.getFirst("x-request-id")) |value| {
                self.saw_request_metadata.store(std.mem.eql(u8, value, "request-1"), .release);
            }
            try context.addInitialMetadata("x-initial", "present");
            try context.addTrailingMetadata("x-trailing", "present");
            if (std.mem.eql(u8, request, "fail")) {
                return service.UnaryResponse.fail(
                    allocator,
                    .init(.invalid_argument, "bad % value\n"),
                );
            }
            if (std.mem.eql(u8, request, "slow")) try std.Io.sleep(std.testing.io, .fromMilliseconds(50), .awake);
            return service.UnaryResponse.ok(allocator, request);
        }
    };

    var handler = Handler{};
    var test_server = try server.Server.init(std.testing.allocator, .{});
    defer test_server.deinit();
    try test_server.registerUnary(
        "/test.Echo/Unary",
        service.UnaryHandler.bind(Handler, &handler, Handler.handle),
    );
    try test_server.start();

    var target_buffer: [32]u8 = undefined;
    const target = try std.fmt.bufPrint(&target_buffer, "127.0.0.1:{d}", .{try test_server.port()});
    var channel = try Channel.init(std.testing.allocator, target, .{});
    defer channel.deinit();
    const Poller = struct {
        channel: *Channel,
        stop: std.atomic.Value(bool) = .init(false),
        samples: usize = 0,
        valid: bool = true,

        fn run(self: *@This()) void {
            var previous: OperationalStats = .{};
            while (!self.stop.load(.acquire)) {
                const stats = self.channel.operationalStats();
                self.valid = self.valid and stats.active_connections <= 1 and
                    stats.pending_unary_calls <= stats.active_unary_calls and
                    stats.pending_unary_calls <= stats.pending_unary_calls_high_water and
                    stats.socket_write_bytes <= stats.socket_write_bytes_high_water and
                    stats.socket_write_bytes_high_water >= previous.socket_write_bytes_high_water and
                    stats.terminal_ok >= previous.terminal_ok;
                previous = stats;
                self.samples += 1;
                std.Thread.yield() catch {};
            }
        }
    };
    var poller = Poller{ .channel = &channel };
    const polling_thread = try std.Thread.spawn(.{}, Poller.run, .{&poller});
    var polling_joined = false;
    defer if (!polling_joined) {
        poller.stop.store(true, .release);
        polling_thread.join();
    };

    var success = try channel.callUnary(
        std.testing.allocator,
        "/test.Echo/Unary",
        "hello",
        .{ .metadata = &.{.{ .key = "x-request-id", .value = "request-1" }} },
    );
    defer success.deinit();
    try std.testing.expect(success.status.isOk());
    try std.testing.expectEqualStrings("hello", success.payload);
    try std.testing.expectEqualStrings("present", success.initial_metadata.getFirst("x-initial").?);
    try std.testing.expectEqualStrings("present", success.trailing_metadata.getFirst("x-trailing").?);
    try std.testing.expect(handler.saw_request_metadata.load(.acquire));

    const binary_payload = [_]u8{ 0, 1, 0xff, 0, 42 };
    var binary = try channel.callUnary(std.testing.allocator, "/test.Echo/Unary", &binary_payload, .{});
    defer binary.deinit();
    try std.testing.expectEqualSlices(u8, &binary_payload, binary.payload);

    var application_error = try channel.callUnary(std.testing.allocator, "/test.Echo/Unary", "fail", .{});
    defer application_error.deinit();
    try std.testing.expectEqual(status.Code.invalid_argument, application_error.status.code);
    try std.testing.expectEqualStrings("bad % value\n", application_error.status.message);
    try std.testing.expectEqualStrings("present", application_error.trailing_metadata.getFirst("x-trailing").?);

    var missing_method = try channel.callUnary(std.testing.allocator, "/test.Echo/Missing", "request", .{});
    defer missing_method.deinit();
    try std.testing.expectEqual(status.Code.unimplemented, missing_method.status.code);

    var limited = try channel.callUnary(
        std.testing.allocator,
        "/test.Echo/Unary",
        "too large",
        .{ .max_response_size = 3 },
    );
    defer limited.deinit();
    try std.testing.expectEqual(status.Code.resource_exhausted, limited.status.code);

    var reused = try channel.callUnary(std.testing.allocator, "/test.Echo/Unary", "again", .{});
    defer reused.deinit();
    try std.testing.expectEqualStrings("again", reused.payload);
    try std.testing.expectEqual(@as(usize, 1), channel.impl.connect_count.load(.monotonic));

    const Worker = struct {
        channel: *Channel,
        index: usize,
        succeeded: bool = false,

        fn run(self: *@This()) void {
            var request_buffer: [16]u8 = undefined;
            const request = std.fmt.bufPrint(&request_buffer, "request-{d}", .{self.index}) catch return;
            var result = self.channel.callUnary(std.testing.allocator, "/test.Echo/Unary", request, .{}) catch return;
            defer result.deinit();
            self.succeeded = result.status.isOk() and std.mem.eql(u8, request, result.payload);
        }
    };
    var workers: [8]Worker = undefined;
    var threads: [8]std.Thread = undefined;
    for (&workers, &threads, 0..) |*worker, *thread, index| {
        worker.* = .{ .channel = &channel, .index = index };
        thread.* = try std.Thread.spawn(.{}, Worker.run, .{worker});
    }
    for (&threads) |*thread| thread.join();
    for (&workers) |worker| try std.testing.expect(worker.succeeded);
    try std.testing.expectEqual(@as(usize, 1), channel.impl.connect_count.load(.monotonic));

    var deadline = try channel.callUnary(
        std.testing.allocator,
        "/test.Echo/Unary",
        "slow",
        .{ .timeout_ns = 5 * std.time.ns_per_ms },
    );
    defer deadline.deinit();
    try std.testing.expectEqual(status.Code.deadline_exceeded, deadline.status.code);
    try std.testing.expectEqual(@as(usize, 0), channel.impl.deadline_heap.items.len);

    const before_shutdown = channel.operationalStats();
    try std.testing.expectEqual(@as(u64, 11), before_shutdown.terminal_ok);
    try std.testing.expectEqual(@as(u64, 3), before_shutdown.terminal_other);
    try std.testing.expectEqual(@as(u64, 1), before_shutdown.terminal_deadline_exceeded);
    try std.testing.expectEqual(@as(u64, 0), before_shutdown.active_unary_calls);
    try std.testing.expectEqual(@as(u64, 0), before_shutdown.reconnect_attempts);
    try std.testing.expectEqual(@as(u64, 0), before_shutdown.reconnect_successes);
    test_server.shutdown();
    test_server.wait();
    var unavailable = try channel.callUnary(std.testing.allocator, "/test.Echo/Unary", "after-close", .{});
    defer unavailable.deinit();
    try std.testing.expectEqual(status.Code.unavailable, unavailable.status.code);
    channel.shutdown();
    channel.wait();
    poller.stop.store(true, .release);
    polling_thread.join();
    polling_joined = true;
    try std.testing.expect(poller.samples > 0);
    try std.testing.expect(poller.valid);
    const stopped = channel.operationalStats();
    try std.testing.expectEqual(@as(u64, 0), stopped.active_connections);
    try std.testing.expectEqual(@as(u64, 0), stopped.active_unary_calls);
    try std.testing.expectEqual(@as(u64, 0), stopped.pending_unary_calls);
    try std.testing.expectEqual(@as(u64, 0), stopped.socket_write_bytes);
    try std.testing.expect(stopped.socket_write_bytes_high_water > 0);
}

test "event-driven unary calls complete exactly once and release operations" {
    const server = @import("server.zig");
    const service = @import("service.zig");

    const Handler = struct {
        blocked_entered: std.Io.Semaphore = .{},
        blocked_release: std.Io.Semaphore = .{},
        copied_metadata_seen: std.atomic.Value(bool) = .init(false),

        fn handle(
            self: *@This(),
            allocator: std.mem.Allocator,
            context: *service.ServerContext,
            request: []const u8,
        ) !service.UnaryResponse {
            try context.addInitialMetadata("x-initial", "present");
            try context.addTrailingMetadata("x-trailing", "present");
            if (context.request_metadata.getFirst("x-copy")) |value| {
                self.copied_metadata_seen.store(std.mem.eql(u8, value, "original"), .release);
            }
            if (std.mem.eql(u8, request, "status")) {
                return service.UnaryResponse.fail(allocator, .init(.invalid_argument, "bad request"));
            }
            if (std.mem.eql(u8, request, "slow")) {
                try std.Io.sleep(std.testing.io, .fromMilliseconds(50), .awake);
            } else if (std.mem.eql(u8, request, "blocked")) {
                self.blocked_entered.post(std.testing.io);
                self.blocked_release.waitUncancelable(std.testing.io);
            }
            return service.UnaryResponse.ok(allocator, request);
        }
    };

    const Completion = struct {
        expected_code: status.Code,
        expected_message: []const u8 = "",
        expected_payload: []const u8 = "",
        require_metadata: bool = false,
        caller_thread_id: std.Thread.Id,
        calls: std.atomic.Value(usize) = .init(0),
        done: std.atomic.Value(bool) = .init(false),
        valid: std.atomic.Value(bool) = .init(false),

        fn onComplete(context: ?*anyopaque, result: call.AsyncResult) void {
            const self: *@This() = @ptrCast(@alignCast(context.?));
            const first = self.calls.fetchAdd(1, .acq_rel) == 0;
            const metadata_valid = !self.require_metadata or
                (std.mem.eql(u8, result.initial_metadata.getFirst("x-initial") orelse "", "present") and
                    std.mem.eql(u8, result.trailing_metadata.getFirst("x-trailing") orelse "", "present"));
            self.valid.store(
                first and
                    std.Thread.getCurrentId() != self.caller_thread_id and
                    result.status.code == self.expected_code and
                    std.mem.eql(u8, result.status.message, self.expected_message) and
                    std.mem.eql(u8, result.payload, self.expected_payload) and
                    result.response_compression == .identity and
                    metadata_valid,
                .release,
            );
            self.done.store(true, .release);
        }
    };

    const ManyState = struct {
        remaining: std.atomic.Value(usize),
        valid: std.atomic.Value(bool) = .init(true),
        done: std.atomic.Value(bool) = .init(false),
    };
    const ManyCompletion = struct {
        shared: *ManyState,
        calls: std.atomic.Value(usize) = .init(0),

        fn onComplete(context: ?*anyopaque, result: call.AsyncResult) void {
            const self: *@This() = @ptrCast(@alignCast(context.?));
            if (self.calls.fetchAdd(1, .acq_rel) != 0 or
                !result.status.isOk() or
                !std.mem.eql(u8, result.payload, "many"))
            {
                self.shared.valid.store(false, .release);
            }
            if (self.shared.remaining.fetchSub(1, .acq_rel) == 1) {
                self.shared.done.store(true, .release);
            }
        }
    };

    const Reentrant = struct {
        channel: *Channel,
        calls: usize = 0,
        valid: bool = true,
        done: std.atomic.Value(bool) = .init(false),

        fn onComplete(context: ?*anyopaque, result: call.AsyncResult) void {
            const self: *@This() = @ptrCast(@alignCast(context.?));
            self.calls += 1;
            self.valid = self.valid and result.status.isOk() and
                std.mem.eql(u8, result.payload, "reentrant");
            if (self.calls == 4) {
                self.done.store(true, .release);
                return;
            }
            self.channel.callUnaryAsync(
                "/test.Async/Unary",
                "reentrant",
                .{},
                .{ .context = self, .on_complete = onComplete },
            ) catch {
                self.valid = false;
                self.done.store(true, .release);
            };
        }
    };

    var handler = Handler{};
    var test_server = try server.Server.init(std.testing.allocator, .{});
    defer test_server.deinit();
    try test_server.registerUnary(
        "/test.Async/Unary",
        service.UnaryHandler.bind(Handler, &handler, Handler.handle),
    );
    try test_server.start();

    var target_buffer: [32]u8 = undefined;
    const target = try std.fmt.bufPrint(&target_buffer, "127.0.0.1:{d}", .{try test_server.port()});
    var channel_allocator: std.heap.DebugAllocator(.{ .thread_safe = false }) = .init;
    var allocator_active = true;
    defer if (allocator_active) {
        std.testing.expectEqual(std.heap.Check.ok, channel_allocator.deinit()) catch
            @panic("async channel allocator leak");
    };
    var channel = try Channel.init(channel_allocator.allocator(), target, .{});
    var channel_active = true;
    defer if (channel_active) channel.deinit();
    const caller_thread_id = std.Thread.getCurrentId();

    var copied_path = "/test.Async/Unary".*;
    var copied_request = "copied".*;
    var copied_key = "x-copy".*;
    var copied_value = "original".*;
    var copied = Completion{
        .expected_code = .ok,
        .expected_payload = "copied",
        .require_metadata = true,
        .caller_thread_id = caller_thread_id,
    };
    try channel.callUnaryAsync(&copied_path, &copied_request, .{
        .metadata = &.{.{ .key = &copied_key, .value = &copied_value }},
    }, .{ .context = &copied, .on_complete = Completion.onComplete });
    @memset(&copied_path, 'x');
    @memset(&copied_request, 'x');
    @memset(&copied_key, 'x');
    @memset(&copied_value, 'x');
    try std.testing.expect(waitForTestFlag(&copied.done, 5 * std.time.ns_per_s));
    try std.testing.expect(copied.valid.load(.acquire));
    try std.testing.expectEqual(@as(usize, 1), copied.calls.load(.acquire));
    try std.testing.expect(handler.copied_metadata_seen.load(.acquire));

    var application_error = Completion{
        .expected_code = .invalid_argument,
        .expected_message = "bad request",
        .caller_thread_id = caller_thread_id,
    };
    try channel.callUnaryAsync(
        "/test.Async/Unary",
        "status",
        .{},
        .{ .context = &application_error, .on_complete = Completion.onComplete },
    );
    try std.testing.expect(waitForTestFlag(&application_error.done, 5 * std.time.ns_per_s));
    try std.testing.expect(application_error.valid.load(.acquire));
    try std.testing.expectEqual(@as(usize, 1), application_error.calls.load(.acquire));

    var pre_submit_deadline = Completion{
        .expected_code = .deadline_exceeded,
        .expected_message = "deadline exceeded",
        .caller_thread_id = caller_thread_id,
    };
    try channel.callUnaryAsync(
        "/test.Async/Unary",
        "never submitted",
        .{ .timeout_ns = 1 },
        .{ .context = &pre_submit_deadline, .on_complete = Completion.onComplete },
    );
    try std.testing.expect(waitForTestFlag(&pre_submit_deadline.done, 5 * std.time.ns_per_s));
    try std.testing.expect(pre_submit_deadline.valid.load(.acquire));
    try std.testing.expectEqual(@as(usize, 1), pre_submit_deadline.calls.load(.acquire));

    var active_deadline = Completion{
        .expected_code = .deadline_exceeded,
        .expected_message = "deadline exceeded",
        .caller_thread_id = caller_thread_id,
    };
    try channel.callUnaryAsync(
        "/test.Async/Unary",
        "slow",
        .{ .timeout_ns = 5 * std.time.ns_per_ms },
        .{ .context = &active_deadline, .on_complete = Completion.onComplete },
    );
    try std.testing.expect(waitForTestFlag(&active_deadline.done, 5 * std.time.ns_per_s));
    try std.testing.expect(active_deadline.valid.load(.acquire));
    try std.testing.expectEqual(@as(usize, 1), active_deadline.calls.load(.acquire));

    const concurrent_count = 128;
    var many_state = ManyState{ .remaining = .init(concurrent_count) };
    var many: [concurrent_count]ManyCompletion = undefined;
    for (&many) |*completion| {
        completion.* = .{ .shared = &many_state };
        try channel.callUnaryAsync(
            "/test.Async/Unary",
            "many",
            .{},
            .{ .context = completion, .on_complete = ManyCompletion.onComplete },
        );
    }
    try std.testing.expect(waitForTestFlag(&many_state.done, 5 * std.time.ns_per_s));
    try std.testing.expect(many_state.valid.load(.acquire));
    for (&many) |*completion| {
        try std.testing.expectEqual(@as(usize, 1), completion.calls.load(.acquire));
    }

    var reentrant = Reentrant{ .channel = &channel };
    try channel.callUnaryAsync(
        "/test.Async/Unary",
        "reentrant",
        .{},
        .{ .context = &reentrant, .on_complete = Reentrant.onComplete },
    );
    try std.testing.expect(waitForTestFlag(&reentrant.done, 5 * std.time.ns_per_s));
    try std.testing.expect(reentrant.valid);
    try std.testing.expectEqual(@as(usize, 4), reentrant.calls);

    var shutdown_completion = Completion{
        .expected_code = .unavailable,
        .expected_message = "channel closed",
        .caller_thread_id = caller_thread_id,
    };
    try channel.callUnaryAsync(
        "/test.Async/Unary",
        "blocked",
        .{},
        .{ .context = &shutdown_completion, .on_complete = Completion.onComplete },
    );
    handler.blocked_entered.waitUncancelable(std.testing.io);
    channel.shutdown();
    try std.testing.expectError(error.ChannelUnavailable, channel.callUnaryAsync(
        "/test.Async/Unary",
        "rejected",
        .{},
        .{ .context = &shutdown_completion, .on_complete = Completion.onComplete },
    ));
    channel.wait();
    try std.testing.expect(shutdown_completion.done.load(.acquire));
    try std.testing.expect(shutdown_completion.valid.load(.acquire));
    try std.testing.expectEqual(@as(usize, 1), shutdown_completion.calls.load(.acquire));
    handler.blocked_release.post(std.testing.io);

    channel.deinit();
    channel_active = false;
    try std.testing.expectEqual(std.heap.Check.ok, channel_allocator.deinit());
    allocator_active = false;
}

test "TLS unary verifies IPv4 and IPv6 IP SANs and rejects a missing IPv6 SAN" {
    if (!build_options.tls) return error.SkipZigTest;
    const server = @import("server.zig");
    const service = @import("service.zig");
    const private_key = @embedFile("testdata/localhost-key.pem");

    const Handler = struct {
        fn handle(
            _: *@This(),
            allocator: std.mem.Allocator,
            _: *service.ServerContext,
            request: []const u8,
        ) !service.UnaryResponse {
            return service.UnaryResponse.ok(allocator, request);
        }
    };

    for (0..3) |scenario| {
        const certificate = if (scenario == 1)
            @embedFile("testdata/ipv6-cert.pem")
        else
            @embedFile("testdata/localhost-cert.pem");
        var handler = Handler{};
        var test_server = try server.Server.init(std.testing.allocator, .{
            .host = if (scenario == 0) "127.0.0.1" else "::1",
            .tls = .{
                .certificate_chain_pem = certificate,
                .private_key_pem = private_key,
            },
        });
        defer test_server.deinit();
        try test_server.registerUnary(
            "/test.Tls/Unary",
            service.UnaryHandler.bind(Handler, &handler, Handler.handle),
        );
        try test_server.start();

        var target_buffer: [32]u8 = undefined;
        const target = try std.fmt.bufPrint(&target_buffer, "{s}:{d}", .{
            if (scenario == 0) "127.0.0.1" else "[::1]",
            try test_server.port(),
        });
        if (scenario == 2) {
            try std.testing.expectError(error.ConnectionFailed, Channel.init(std.testing.allocator, target, .{
                .tls = .{ .ca_certificates_pem = certificate },
            }));
            continue;
        }
        var channel = try Channel.init(std.testing.allocator, target, .{
            .tls = .{ .ca_certificates_pem = certificate },
        });
        defer channel.deinit();
        try std.testing.expectEqualStrings(target, channel.impl.authority);
        if (scenario == 1) try std.testing.expectEqualStrings("::1", channel.impl.host);

        var result = try channel.callUnary(std.testing.allocator, "/test.Tls/Unary", "secure", .{});
        defer result.deinit();
        try std.testing.expect(result.status.isOk());
        try std.testing.expectEqualStrings("secure", result.payload);
    }
}

test "channel and server exchange a unary call over TLS" {
    if (!build_options.tls) return error.SkipZigTest;
    for ([_]usize{ 4096, 64 * 1024 }) |high| try testTlsUnaryBatches(high);
}

fn testTlsUnaryBatches(high: usize) !void {
    const server = @import("server.zig");
    const service = @import("service.zig");
    const certificate = @embedFile("testdata/localhost-cert.pem");
    const private_key = @embedFile("testdata/localhost-key.pem");

    const Handler = struct {
        fn handle(
            _: *@This(),
            allocator: std.mem.Allocator,
            context: *service.ServerContext,
            request: []const u8,
        ) !service.UnaryResponse {
            context.setResponseCompression(context.request_compression);
            return service.UnaryResponse.ok(allocator, request);
        }
    };

    var transport_allocator = @import("test_allocator.zig").init();
    defer std.testing.expectEqual(@as(usize, 0), transport_allocator.deinit()) catch @panic("test allocator leak");
    var handler = Handler{};
    var test_server = try server.Server.init(transport_allocator.allocator(), .{
        .write_high_watermark_bytes = high,
        .write_low_watermark_bytes = high / 2,
        .tls = .{
            .certificate_chain_pem = certificate,
            .private_key_pem = private_key,
        },
    });
    defer test_server.deinit();
    try test_server.registerUnary(
        "/test.Tls/Unary",
        service.UnaryHandler.bind(Handler, &handler, Handler.handle),
    );
    try test_server.start();

    var target_buffer: [32]u8 = undefined;
    const target = try std.fmt.bufPrint(&target_buffer, "127.0.0.1:{d}", .{try test_server.port()});
    var channel = try Channel.init(transport_allocator.allocator(), target, .{
        .write_high_watermark_bytes = high,
        .write_low_watermark_bytes = high / 2,
        .tls = .{ .server_name = "localhost", .ca_certificates_pem = certificate },
    });
    defer channel.deinit();

    var result = try channel.callUnary(std.testing.allocator, "/test.Tls/Unary", "secure", .{});
    defer result.deinit();
    try std.testing.expect(result.status.isOk());
    try std.testing.expectEqualStrings("secure", result.payload);

    // Cross the TLS batch and write budget repeatedly, then flush a tiny tail.
    const payload = try std.testing.allocator.alloc(u8, 1024 * 1024);
    defer std.testing.allocator.free(payload);
    for (payload, 0..) |*byte, index| byte.* = @truncate(index ^ (index >> 8));
    for ([_]usize{ payload.len, 0, 1, 16 * 1024 - 9, 16 * 1024, 16 * 1024 + 9, payload.len, 7 }) |size| {
        var response = try channel.callUnary(std.testing.allocator, "/test.Tls/Unary", payload[0..size], .{
            .timeout_ns = 5 * std.time.ns_per_s,
        });
        defer response.deinit();
        try std.testing.expect(response.status.isOk());
        try std.testing.expectEqualSlices(u8, payload[0..size], response.payload);
    }

    const Completion = struct {
        channel: *Channel,
        payload: []const u8,
        compression: Compression,
        calls: usize = 0,
        valid: bool = true,
        done: std.atomic.Value(bool) = .init(false),

        fn onComplete(context: ?*anyopaque, response: call.AsyncResult) void {
            const self: *@This() = @ptrCast(@alignCast(context.?));
            self.calls += 1;
            self.valid = self.valid and response.status.isOk() and
                response.response_compression == self.compression and
                std.mem.eql(u8, self.payload, response.payload);
            if (self.calls < 3 and self.valid) {
                self.channel.callUnaryAsync("/test.Tls/Unary", self.payload, .{
                    .timeout_ns = 5 * std.time.ns_per_s,
                    .request_compression = self.compression,
                }, .{ .context = self, .on_complete = onComplete }) catch {
                    self.valid = false;
                    self.done.store(true, .release);
                };
                return;
            }
            self.done.store(true, .release);
        }
    };
    var completions: [32]Completion = undefined;
    // Keep callback storage alive through teardown, including assertion failures.
    defer {
        channel.shutdown();
        channel.wait();
    }
    for (&completions, 0..) |*completion, index| {
        const sizes = [_]usize{ 0, 1, 1024, 16 * 1024 + 1, 64 * 1024 };
        completion.* = .{
            .channel = &channel,
            .payload = payload[0..sizes[index % sizes.len]],
            .compression = if (index % 2 == 0) .gzip else .identity,
        };
    }
    for (&completions) |*completion| {
        try channel.callUnaryAsync("/test.Tls/Unary", completion.payload, .{
            .timeout_ns = 5 * std.time.ns_per_s,
            .request_compression = completion.compression,
        }, .{ .context = completion, .on_complete = Completion.onComplete });
    }
    for (&completions) |*completion| {
        try std.testing.expect(waitForTestFlag(&completion.done, 5 * std.time.ns_per_s));
        try std.testing.expect(completion.valid);
        try std.testing.expectEqual(@as(usize, 3), completion.calls);
    }
}

test "channel and server exchange a unary call over mutual TLS" {
    if (!build_options.tls) return error.SkipZigTest;
    const server = @import("server.zig");
    const service = @import("service.zig");
    const certificate = @embedFile("testdata/localhost-cert.pem");
    const private_key = @embedFile("testdata/localhost-key.pem");

    const Handler = struct {
        fn handle(
            _: *@This(),
            allocator: std.mem.Allocator,
            _: *service.ServerContext,
            request: []const u8,
        ) !service.UnaryResponse {
            return service.UnaryResponse.ok(allocator, request);
        }
    };

    var handler = Handler{};
    var test_server = try server.Server.init(std.testing.allocator, .{
        .tls = .{
            .certificate_chain_pem = certificate,
            .private_key_pem = private_key,
            .client_ca_certificates_pem = @embedFile("testdata/mtls/ca.pem"),
        },
    });
    defer test_server.deinit();
    try test_server.registerUnary(
        "/test.Tls/Unary",
        service.UnaryHandler.bind(Handler, &handler, Handler.handle),
    );
    try test_server.start();

    var target_buffer: [32]u8 = undefined;
    const target = try std.fmt.bufPrint(&target_buffer, "127.0.0.1:{d}", .{try test_server.port()});
    var channel = try Channel.init(std.testing.allocator, target, .{
        .tls = .{ .server_name = "localhost", .ca_certificates_pem = certificate, .identity = .{
            .certificate_chain_pem = @embedFile("testdata/mtls/client.pem"),
            .private_key_pem = @embedFile("testdata/mtls/client-key.pem"),
        } },
    });
    defer channel.deinit();

    var result = try channel.callUnary(std.testing.allocator, "/test.Tls/Unary", "secure", .{});
    defer result.deinit();
    try std.testing.expect(result.status.isOk());
    try std.testing.expectEqualStrings("secure", result.payload);
}

test "IPv6 literal channel verifies the server certificate against TlsOptions.server_name" {
    if (!build_options.tls) return error.SkipZigTest;
    const server = @import("server.zig");
    const service = @import("service.zig");
    const certificate = @embedFile("testdata/localhost-cert.pem");
    const private_key = @embedFile("testdata/localhost-key.pem");

    const Handler = struct {
        fn handle(
            _: *@This(),
            allocator: std.mem.Allocator,
            _: *service.ServerContext,
            request: []const u8,
        ) !service.UnaryResponse {
            return service.UnaryResponse.ok(allocator, request);
        }
    };

    var handler = Handler{};
    var test_server = try server.Server.init(std.testing.allocator, .{
        .host = "::1",
        .tls = .{
            .certificate_chain_pem = certificate,
            .private_key_pem = private_key,
            .client_ca_certificates_pem = @embedFile("testdata/mtls/ca.pem"),
        },
    });
    defer test_server.deinit();
    try test_server.registerUnary(
        "/test.Tls/Unary",
        service.UnaryHandler.bind(Handler, &handler, Handler.handle),
    );
    try test_server.start();

    var target_buffer: [32]u8 = undefined;
    const target = try std.fmt.bufPrint(&target_buffer, "[::1]:{d}", .{try test_server.port()});
    const identity: TlsIdentity = .{
        .certificate_chain_pem = @embedFile("testdata/mtls/client.pem"),
        .private_key_pem = @embedFile("testdata/mtls/client-key.pem"),
    };

    // The literal target needs no runtime: DNS is not involved.
    var channel = try Channel.init(std.testing.allocator, target, .{ .tls = .{
        .ca_certificates_pem = certificate,
        .identity = identity,
        .server_name = "localhost",
    } });
    defer channel.deinit();
    try std.testing.expectEqualStrings("localhost", channel.impl.tls_server_name.?);
    var result = try channel.callUnary(std.testing.allocator, "/test.Tls/Unary", "ipv6 tls", .{});
    defer result.deinit();
    try std.testing.expect(result.status.isOk());
    try std.testing.expectEqualStrings("ipv6 tls", result.payload);

    // The certificate names neither this host nor ::1.
    try std.testing.expectError(error.ConnectionFailed, Channel.init(std.testing.allocator, target, .{ .tls = .{
        .ca_certificates_pem = certificate,
        .identity = identity,
        .server_name = "backend.example.com",
    } }));
}

test "host name target is the TLS server name, sent without a trailing dot" {
    if (!build_options.tls) return error.SkipZigTest;
    const server = @import("server.zig");
    const service = @import("service.zig");
    const certificate = @embedFile("testdata/localhost-cert.pem");
    const Handler = struct {
        fn handle(_: *@This(), allocator: std.mem.Allocator, _: *service.ServerContext, request: []const u8) !service.UnaryResponse {
            return service.UnaryResponse.ok(allocator, request);
        }
    };
    var runtime = try Runtime.init();
    defer runtime.deinit();
    HostNameFixture.reset();
    resolver.lookup_override = HostNameFixture.lookup;
    defer resolver.lookup_override = null;
    HostNameFixture.answer = .{ try .parseIp4("127.0.0.1", 0), undefined };
    HostNameFixture.answer_len = 1;

    var handler = Handler{};
    var test_server = try server.Server.init(std.testing.allocator, .{ .tls = .{
        .certificate_chain_pem = certificate,
        .private_key_pem = @embedFile("testdata/localhost-key.pem"),
    } });
    defer test_server.deinit();
    try test_server.registerUnary("/test.Tls/Unary", service.UnaryHandler.bind(Handler, &handler, Handler.handle));
    try test_server.start();

    // The certificate names DNS:localhost and IP:127.0.0.1, never the resolved address alone.
    for ([_][]const u8{ "localhost", "localhost." }) |name| {
        var target_buffer: [48]u8 = undefined;
        const target = try std.fmt.bufPrint(&target_buffer, "{s}:{d}", .{ name, try test_server.port() });
        var channel = try Channel.init(std.testing.allocator, target, .{
            .runtime = &runtime,
            .tls = .{ .ca_certificates_pem = certificate },
        });
        defer channel.deinit();
        var result = try channel.callUnary(std.testing.allocator, "/test.Tls/Unary", "named tls", .{});
        defer result.deinit();
        try std.testing.expect(result.status.isOk());
        try std.testing.expectEqualStrings("named tls", result.payload);
    }

    var target_buffer: [48]u8 = undefined;
    const other = try std.fmt.bufPrint(&target_buffer, "backend.example.test:{d}", .{try test_server.port()});
    try std.testing.expectError(error.ConnectionFailed, Channel.init(std.testing.allocator, other, .{
        .runtime = &runtime,
        .tls = .{ .ca_certificates_pem = certificate },
    }));
}

test "TLS server name must be a DNS host name" {
    for ([_][]const u8{ "localhost", "backend.cubyte.space", "a-b.example.com", "x" }) |valid| {
        try validateServerName(valid);
    }
    for ([_][]const u8{
        "",             "::1",          "127.0.0.1", "2a03:c23:b8cf::1702", "[::1]",
        "example.com.", ".example.com", "a..b",      "-a.example.com",      "a-.example.com",
        "a b",          "a_b.example",  "a\x00b",
    }) |invalid| {
        try std.testing.expectError(error.InvalidServerName, validateServerName(invalid));
    }
    if (!build_options.tls) return;
    try std.testing.expectError(error.InvalidServerName, Channel.init(std.testing.allocator, "127.0.0.1:1", .{
        .tls = .{ .ca_certificates_pem = "", .server_name = "127.0.0.1" },
    }));
}

test "TLS channel replaces a server-idle connection for a later RPC" {
    if (!build_options.tls) return error.SkipZigTest;
    const server = @import("server.zig");
    const service = @import("service.zig");
    const certificate = @embedFile("testdata/localhost-cert.pem");
    const private_key = @embedFile("testdata/localhost-key.pem");

    const Diagnostics = struct {
        mutex: std.Io.Mutex = .init,
        started_ns: u64,
        buffer: [16 * 1024]u8 = undefined,
        len: usize = 0,
        dropped: usize = 0,

        fn log(context: ?*anyopaque, level: u32, log_message: event_logger.BytesView) callconv(.c) void {
            const self: *@This() = @ptrCast(@alignCast(context.?));
            self.mutex.lockUncancelable(syncIo());
            defer self.mutex.unlock(syncIo());
            const line = std.fmt.bufPrint(self.buffer[self.len..], "+{d}us level={d} {s}\n", .{
                (nowNs() -| self.started_ns) / std.time.ns_per_us,
                level,
                if (log_message.data) |data| data[0..log_message.size] else "",
            }) catch {
                self.dropped += 1;
                return;
            };
            self.len += line.len;
        }

        fn dump(self: *@This(), err: anyerror) void {
            self.mutex.lockUncancelable(syncIo());
            defer self.mutex.unlock(syncIo());
            std.debug.print("TLS idle replacement failed: {s} (idle=1000ms replacement_wait=5000ms high=16 low=8 dropped={d})\n{s}", .{
                @errorName(err), self.dropped, self.buffer[0..self.len],
            });
        }
    };
    var diagnostics: Diagnostics = .{ .started_ns = nowNs() };
    // Registered before transport teardown so callbacks cannot outlive the capture.
    errdefer diagnostics.dump(error.TestFailed);
    const logger: event_logger.Logger = .{ .context = &diagnostics, .callback = Diagnostics.log };
    logger.write(.debug, "test: initializing server", .{});

    const Handler = struct {
        fn handle(
            _: *@This(),
            allocator: std.mem.Allocator,
            _: *service.ServerContext,
            request: []const u8,
        ) !service.UnaryResponse {
            return service.UnaryResponse.ok(allocator, request);
        }
    };

    var handler = Handler{};
    var test_server = try server.Server.init(std.testing.allocator, .{
        .logger = logger,
        .connection_idle_timeout_ns = std.time.ns_per_s,
        .write_high_watermark_bytes = 16,
        .write_low_watermark_bytes = 8,
        .tls = .{
            .certificate_chain_pem = certificate,
            .private_key_pem = private_key,
        },
    });
    defer test_server.deinit();
    try test_server.registerUnary(
        "/test.Tls/Unary",
        service.UnaryHandler.bind(Handler, &handler, Handler.handle),
    );
    try test_server.start();

    var target_buffer: [32]u8 = undefined;
    const target = try std.fmt.bufPrint(&target_buffer, "127.0.0.1:{d}", .{try test_server.port()});
    logger.write(.debug, "test: initializing channel", .{});
    var channel = try Channel.init(std.testing.allocator, target, .{
        .logger = logger,
        .tls = .{ .server_name = "localhost", .ca_certificates_pem = certificate },
    });
    defer channel.deinit();

    const first_generation = channel.impl.connection_generation.load(.monotonic);
    logger.write(.debug, "test: first RPC start generation={d}", .{first_generation});
    var first = try channel.callUnary(std.testing.allocator, "/test.Tls/Unary", "first", .{});
    defer first.deinit();
    logger.write(.debug, "test: first RPC status={s} message={s} generation={d}", .{
        @tagName(first.status.code), first.status.message, channel.impl.connection_generation.load(.monotonic),
    });
    try std.testing.expect(first.status.isOk());
    // A fixed sleep can span several idle replacements and race the next close.
    // Generation advances before the TLS handshake, so also wait for admission.
    const replacement_deadline = nowNs() +| 5 * std.time.ns_per_s;
    while (true) {
        channel.impl.mutex.lockUncancelable(syncIo());
        const replacement_ready = channel.impl.connection_generation.load(.monotonic) > first_generation and
            channel.impl.accepting_streams;
        channel.impl.mutex.unlock(syncIo());
        if (replacement_ready) break;
        try std.testing.expect(nowNs() < replacement_deadline);
        try std.Io.sleep(std.testing.io, .fromMilliseconds(1), .awake);
    }
    logger.write(.debug, "test: second RPC start generation={d}", .{channel.impl.connection_generation.load(.monotonic)});
    var second = try channel.callUnary(std.testing.allocator, "/test.Tls/Unary", "second", .{});
    defer second.deinit();
    logger.write(.debug, "test: second RPC status={s} message={s} payload_len={d} generation={d}", .{
        @tagName(second.status.code), second.status.message, second.payload.len, channel.impl.connection_generation.load(.monotonic),
    });
    try std.testing.expect(second.status.isOk());
    try std.testing.expectEqualStrings("second", second.payload);
}

test "TLS channel initialization times out against a silent peer" {
    if (!build_options.tls) return error.SkipZigTest;
    const certificate = @embedFile("testdata/localhost-cert.pem");
    var listen_address = try std.Io.net.IpAddress.parseIp4("127.0.0.1", 0);
    var listener = try listen_address.listen(std.testing.io, .{});
    defer listener.deinit(std.testing.io);

    var local_address: std.posix.sockaddr.in = undefined;
    var address_length: std.posix.socklen_t = @sizeOf(std.posix.sockaddr.in);
    if (std.posix.errno(std.posix.system.getsockname(
        listener.socket.handle,
        @ptrCast(&local_address),
        &address_length,
    )) != .SUCCESS) return error.AddressQueryFailed;

    var target_buffer: [32]u8 = undefined;
    const target = try std.fmt.bufPrint(
        &target_buffer,
        "127.0.0.1:{d}",
        .{std.mem.bigToNative(u16, local_address.port)},
    );
    try std.testing.expectError(error.ConnectionFailed, Channel.init(std.testing.allocator, target, .{
        .tls = .{
            .ca_certificates_pem = certificate,
            .handshake_timeout_ns = 10 * std.time.ns_per_ms,
        },
    }));
}

test "channel and server exchange a bidirectional stream over TLS" {
    if (!build_options.tls) return error.SkipZigTest;
    const server = @import("server.zig");
    const service = @import("service.zig");
    const certificate = @embedFile("testdata/localhost-cert.pem");
    const private_key = @embedFile("testdata/localhost-key.pem");

    const ServerHandler = struct {
        fn onStart(_: ?*anyopaque, _: stream.ServerStream, _: *service.ServerContext) !void {}

        fn onMessage(
            _: ?*anyopaque,
            server_stream: stream.ServerStream,
            _: *service.ServerContext,
            payload: []const u8,
            _: Compression,
        ) !stream.ReceiveAction {
            try server_stream.send(payload, .{});
            return .continue_receiving;
        }

        fn onRemoteEnd(
            _: ?*anyopaque,
            server_stream: stream.ServerStream,
            _: *service.ServerContext,
        ) !void {
            try server_stream.finish(.ok);
        }
    };
    const ClientState = struct {
        messages: std.atomic.Value(usize) = .init(0),
        done: std.atomic.Value(bool) = .init(false),
        succeeded: std.atomic.Value(bool) = .init(false),

        fn onMessage(
            context: ?*anyopaque,
            _: stream.ClientStream,
            payload: []const u8,
            _: Compression,
        ) stream.ReceiveAction {
            const self: *@This() = @ptrCast(@alignCast(context.?));
            if (std.mem.eql(u8, payload, "one") or std.mem.eql(u8, payload, "two")) {
                _ = self.messages.fetchAdd(1, .monotonic);
            }
            return .continue_receiving;
        }

        fn onTerminal(
            context: ?*anyopaque,
            _: stream.ClientStream,
            final_status: status.Status,
            _: *const metadata.Metadata,
        ) void {
            const self: *@This() = @ptrCast(@alignCast(context.?));
            self.succeeded.store(final_status.isOk(), .release);
            self.done.store(true, .release);
        }
    };

    var test_server = try server.Server.init(std.testing.allocator, .{
        .tls = .{
            .certificate_chain_pem = certificate,
            .private_key_pem = private_key,
        },
    });
    defer test_server.deinit();
    try test_server.registerStream("/test.Tls/Bidi", .{
        .on_start = ServerHandler.onStart,
        .on_message = ServerHandler.onMessage,
        .on_remote_end = ServerHandler.onRemoteEnd,
    });
    try test_server.start();

    var target_buffer: [32]u8 = undefined;
    const target = try std.fmt.bufPrint(&target_buffer, "127.0.0.1:{d}", .{try test_server.port()});
    var channel = try Channel.init(std.testing.allocator, target, .{
        .tls = .{ .server_name = "localhost", .ca_certificates_pem = certificate },
    });
    defer channel.deinit();

    var state: ClientState = .{};
    var client_stream = try channel.openStream("/test.Tls/Bidi", .{}, .{
        .context = &state,
        .on_message = ClientState.onMessage,
        .on_terminal = ClientState.onTerminal,
    });
    defer client_stream.deinit();
    try client_stream.send("one", .{});
    try client_stream.send("two", .{});
    try client_stream.closeSend();

    const deadline_ns = nowNs() +| 5 * std.time.ns_per_s;
    while (!state.done.load(.acquire)) {
        if (nowNs() >= deadline_ns) return error.StreamTimeout;
        try std.Io.sleep(std.testing.io, .fromMilliseconds(1), .awake);
    }
    try std.testing.expect(state.succeeded.load(.acquire));
    try std.testing.expectEqual(@as(usize, 2), state.messages.load(.acquire));
}

test "unary preserves peer status with malformed grpc-message escapes" {
    var host = [_:0]u8{'x'};
    var serialized_allocator: SerializedAllocator = undefined;
    var impl: Impl = undefined;
    initTestImpl(&impl, &serialized_allocator, host[0..1 :0]);

    const operation = try Operation.init(&impl, "/test.Echo/Unary", "", .{});
    defer operation.deinit();
    operation.saw_response_headers = true;
    operation.http_status = 200;
    operation.content_type_grpc = true;
    operation.grpc_status = @backingInt(status.Code.not_found);
    operation.grpc_message = try impl.allocator.dupe(u8, "missing%20item%ZZ%");
    operation.finalize(c.NGHTTP2_NO_ERROR);
    try std.testing.expect(operation.done);
    try std.testing.expectEqual(status.Code.not_found, operation.response_code);
    try std.testing.expectEqualStrings("missing item%ZZ%", operation.response_message);
}

test "streaming preserves peer status with malformed grpc-message escapes" {
    const TerminalState = struct {
        called: bool = false,
        valid: bool = false,

        fn onTerminal(
            context: ?*anyopaque,
            _: stream.ClientStream,
            final_status: status.Status,
            _: *const metadata.Metadata,
        ) void {
            const self: *@This() = @ptrCast(@alignCast(context.?));
            self.called = true;
            self.valid = final_status.code == .not_found and
                std.mem.eql(u8, final_status.message, "missing item%ZZ%");
        }
    };
    var host = [_:0]u8{'x'};
    var serialized_allocator: SerializedAllocator = undefined;
    var impl: Impl = undefined;
    initTestImpl(&impl, &serialized_allocator, host[0..1 :0]);
    var terminal: TerminalState = .{};
    const client_stream = try ClientStreamState.init(&impl, "/test.Stream/Duplex", .{}, .{
        .context = &terminal,
        .on_message = StreamTestCallbacks.onMessage,
        .on_terminal = TerminalState.onTerminal,
    });
    client_stream.loop_owned = false;
    var handle = client_stream.handle();
    defer handle.deinit();
    client_stream.saw_response_headers = true;
    client_stream.http_status = 200;
    client_stream.content_type_grpc = true;
    client_stream.grpc_status = @backingInt(status.Code.not_found);
    client_stream.grpc_message = try client_stream.allocator.dupe(u8, "missing%20item%ZZ%");
    finalizeClientStream(client_stream);
    try std.testing.expect(terminal.called);
    try std.testing.expect(terminal.valid);
}

test "response status parsing rejects noncanonical decimal values for unary and streaming" {
    var host = [_:0]u8{'x'};
    var serialized_allocator: SerializedAllocator = undefined;
    var impl: Impl = undefined;
    initTestImpl(&impl, &serialized_allocator, host[0..1 :0]);
    defer impl.operations.deinit(impl.allocator);
    defer impl.streams.deinit(impl.allocator);

    const operation = try Operation.init(&impl, "/test.Echo/Unary", "", .{});
    defer operation.deinit();
    try impl.operations.put(impl.allocator, 1, operation);
    var received: usize = 0;
    const client_stream = try ClientStreamState.init(&impl, "/test.Stream/Duplex", .{}, .{
        .context = &received,
        .on_message = StreamTestCallbacks.onMessage,
        .on_terminal = StreamTestCallbacks.onTerminal,
    });
    client_stream.loop_owned = false;
    var handle = client_stream.handle();
    defer handle.deinit();
    try impl.streams.put(impl.allocator, 3, client_stream);

    const cases = [_]struct { value: []const u8, code: status.Code }{
        .{ .value = "0", .code = .ok },
        .{ .value = "5", .code = .not_found },
        .{ .value = "16", .code = .unauthenticated },
        .{ .value = "17", .code = .unknown },
        .{ .value = "4294967295", .code = .unknown },
        .{ .value = "4294967296", .code = .unknown },
        .{ .value = "", .code = .unknown },
        .{ .value = "+0", .code = .unknown },
        .{ .value = "-0", .code = .unknown },
        .{ .value = "0_0", .code = .unknown },
        .{ .value = "00", .code = .unknown },
        .{ .value = "01", .code = .unknown },
        .{ .value = " 0", .code = .unknown },
        .{ .value = "0 ", .code = .unknown },
        .{ .value = "0x0", .code = .unknown },
        .{ .value = "0,0", .code = .unknown },
    };
    for (cases) |case| {
        for ([_]i32{ 1, 3 }) |stream_id| {
            var native_frame: c.nghttp2_frame = undefined;
            native_frame.hd.stream_id = stream_id;
            try std.testing.expectEqual(@as(c_int, 0), onHeader(
                null,
                &native_frame,
                "grpc-status".ptr,
                "grpc-status".len,
                case.value.ptr,
                case.value.len,
                0,
                &impl,
            ));
            const parsed = if (stream_id == 1)
                operation.block_grpc_status.?
            else
                client_stream.block_grpc_status.?;
            try std.testing.expectEqual(case.code, status.Code.fromInt(parsed));
        }
    }
}

test "client stream rejects full or half-closed sends before allocating" {
    var host = [_:0]u8{'x'};
    var serialized_allocator: SerializedAllocator = undefined;
    var impl: Impl = undefined;
    initTestImpl(&impl, &serialized_allocator, host[0..1 :0]);
    var received: usize = 0;
    const client_stream = try ClientStreamState.init(&impl, "/test.Stream/Duplex", .{
        .send_compression = .gzip,
        .limits = .{ .max_message_size = 16, .max_inbound_buffer_size = 21, .max_outbound_buffer_size = 21 },
    }, .{
        .context = &received,
        .on_message = StreamTestCallbacks.onMessage,
        .on_terminal = StreamTestCallbacks.onTerminal,
    });
    client_stream.loop_owned = false;
    var handle = client_stream.handle();
    defer handle.deinit();
    try handle.send("payload", .{});
    var failing = std.testing.FailingAllocator.init(std.testing.allocator, .{ .fail_index = 0 });
    serialized_allocator.backing = failing.allocator();
    defer serialized_allocator.backing = std.testing.allocator;
    try std.testing.expectError(error.WouldBlock, handle.send("12345678", .{}));
    try std.testing.expect(client_stream.backpressure_requested);
    try std.testing.expectEqual(@as(usize, 12), client_stream.outbound_buffered);
    try std.testing.expectEqual(@as(usize, 1), client_stream.outbound.items.len);
    try handle.closeSend();
    try std.testing.expectError(error.SendClosed, handle.send("late", .{}));
    try std.testing.expectError(error.SendClosed, handle.send("late", .{ .compression = .gzip }));
    try std.testing.expect(!failing.has_induced_failure);
}

test "client stream admission uses compressed wire size for gzip" {
    var host = [_:0]u8{'x'};
    var serialized_allocator: SerializedAllocator = undefined;
    var impl: Impl = undefined;
    initTestImpl(&impl, &serialized_allocator, host[0..1 :0]);
    var received: usize = 0;
    const client_stream = try ClientStreamState.init(&impl, "/test.Stream/Duplex", .{
        .send_compression = .gzip,
        .limits = .{ .max_message_size = 1024, .max_inbound_buffer_size = 1029, .max_outbound_buffer_size = 1029 },
    }, .{
        .context = &received,
        .on_message = StreamTestCallbacks.onMessage,
        .on_terminal = StreamTestCallbacks.onTerminal,
    });
    client_stream.loop_owned = false;
    var handle = client_stream.handle();
    defer handle.deinit();
    try handle.send(&@as([960]u8, @splat('x')), .{});
    try std.testing.expectError(error.WouldBlock, handle.send(&@as([1024]u8, @splat('a')), .{}));
    try handle.send(&@as([1024]u8, @splat('a')), .{ .compression = .gzip });
    try std.testing.expectEqual(@as(usize, 2), client_stream.outbound.items.len);
    try std.testing.expect(client_stream.outbound_buffered <= 1029);
}

test "completed unary results release admission before result destruction and outlive channel" {
    const server = @import("server.zig");
    const service = @import("service.zig");
    const path = "/test.Retained/Unary";
    const payload = "retained response";
    const request_bytes = path.len + frame.header_size + payload.len;
    const Handler = struct {
        fn handle(
            _: *@This(),
            allocator: std.mem.Allocator,
            context: *service.ServerContext,
            request: []const u8,
        ) !service.UnaryResponse {
            try context.addInitialMetadata("x-initial", "retained");
            try context.addTrailingMetadata("x-trailing", "retained");
            return service.UnaryResponse.init(allocator, .init(.ok, "retained status"), request);
        }
    };
    const Completion = struct {
        channel: *Channel,
        calls: std.atomic.Value(usize) = .init(0),
        done: std.atomic.Value(bool) = .init(false),
        valid: bool = false,

        fn onComplete(context: ?*anyopaque, result: call.AsyncResult) void {
            const self: *@This() = @ptrCast(@alignCast(context.?));
            _ = self.calls.fetchAdd(1, .monotonic);
            const stats = self.channel.unaryAdmissionStats();
            // The async operation still owns its reservation throughout this callback.
            self.valid = result.status.isOk() and
                std.mem.eql(u8, result.payload, payload) and
                stats.retained_calls == 1 and stats.retained_request_bytes == request_bytes;
            self.done.store(true, .release);
        }
    };

    var handler = Handler{};
    var test_server = try server.Server.init(std.testing.allocator, .{});
    defer test_server.deinit();
    try test_server.registerUnary(path, service.UnaryHandler.bind(Handler, &handler, Handler.handle));
    try test_server.start();

    var target_buffer: [32]u8 = undefined;
    const target = try std.fmt.bufPrint(&target_buffer, "127.0.0.1:{d}", .{try test_server.port()});
    var channel = try Channel.init(std.testing.allocator, target, .{
        .unary_admission = .{ .max_calls = 1, .max_request_bytes = request_bytes },
    });
    var channel_active = true;
    defer if (channel_active) channel.deinit();

    var first = try channel.callUnary(std.testing.allocator, path, payload, .{ .timeout_ns = 5 * std.time.ns_per_s });
    defer first.deinit();
    try std.testing.expectEqual(@as(usize, 0), channel.unaryAdmissionStats().retained_calls);
    try std.testing.expectEqual(@as(usize, 0), channel.unaryAdmissionStats().retained_request_bytes);
    // A second full-budget operation must fit while the first result remains owned.
    var second = try channel.callUnary(std.testing.allocator, path, payload, .{ .timeout_ns = 5 * std.time.ns_per_s });
    defer second.deinit();
    try std.testing.expectEqual(@as(usize, 0), channel.unaryAdmissionStats().retained_calls);
    try std.testing.expectEqual(@as(usize, 0), channel.unaryAdmissionStats().retained_request_bytes);

    var completion = Completion{ .channel = &channel };
    try channel.callUnaryAsync(path, payload, .{ .timeout_ns = 5 * std.time.ns_per_s }, .{
        .context = &completion,
        .on_complete = Completion.onComplete,
    });
    try std.testing.expect(waitForTestFlag(&completion.done, 5 * std.time.ns_per_s));
    channel.shutdown();
    channel.wait();
    // Joining the loop proves callback return and operation destruction, not just notification.
    try std.testing.expect(completion.valid);
    try std.testing.expectEqual(@as(usize, 0), channel.unaryAdmissionStats().retained_calls);
    try std.testing.expectEqual(@as(usize, 0), channel.unaryAdmissionStats().retained_request_bytes);
    try std.testing.expectEqual(@as(u64, 0), channel.unaryAdmissionStats().rejected_calls);
    channel.deinit();
    channel_active = false;

    for ([_]*const call.Result{ &first, &second }) |result| {
        try std.testing.expect(result.status.isOk());
        try std.testing.expectEqualStrings("retained status", result.status.message);
        try std.testing.expectEqualStrings(payload, result.payload);
        try std.testing.expectEqualStrings("retained", result.initial_metadata.getFirst("x-initial").?);
        try std.testing.expectEqualStrings("retained", result.trailing_metadata.getFirst("x-trailing").?);
    }
    try std.testing.expectEqual(@as(usize, 1), completion.calls.load(.acquire));
}

test "successful terminal client streams retain admission until release and outlive channel" {
    const server = @import("server.zig");
    const service = @import("service.zig");
    const path = "/test.Retained/Stream";
    const limits: stream.BufferLimits = .{
        .max_message_size = 1024,
        .max_inbound_buffer_size = 64 * 1024,
        .max_outbound_buffer_size = 2 * 1024,
    };
    const reserved_bytes = limits.max_inbound_buffer_size + limits.max_outbound_buffer_size;
    const ServerHandler = struct {
        fn onStart(_: ?*anyopaque, _: stream.ServerStream, _: *service.ServerContext) !void {}

        fn onMessage(
            _: ?*anyopaque,
            server_stream: stream.ServerStream,
            _: *service.ServerContext,
            payload: []const u8,
            _: Compression,
        ) !stream.ReceiveAction {
            try server_stream.send(payload, .{});
            return .continue_receiving;
        }

        fn onRemoteEnd(_: ?*anyopaque, server_stream: stream.ServerStream, _: *service.ServerContext) !void {
            try server_stream.finish(.ok);
        }
    };
    const ClientState = struct {
        messages: std.atomic.Value(usize) = .init(0),
        terminals: std.atomic.Value(usize) = .init(0),
        done: std.atomic.Value(bool) = .init(false),
        valid: bool = true,

        fn onMessage(context: ?*anyopaque, _: stream.ClientStream, payload: []const u8, _: Compression) stream.ReceiveAction {
            const self: *@This() = @ptrCast(@alignCast(context.?));
            _ = self.messages.fetchAdd(1, .monotonic);
            self.valid = self.valid and !self.done.load(.acquire) and std.mem.eql(u8, payload, "retained");
            return .continue_receiving;
        }

        fn onTerminal(context: ?*anyopaque, _: stream.ClientStream, final_status: status.Status, _: *const metadata.Metadata) void {
            const self: *@This() = @ptrCast(@alignCast(context.?));
            _ = self.terminals.fetchAdd(1, .monotonic);
            self.valid = self.valid and final_status.isOk();
            self.done.store(true, .release);
        }

        fn waitForRetirement(client_stream: stream.ClientStream) !void {
            const state: *ClientStreamState = @ptrCast(@alignCast(client_stream.context));
            const deadline = nowNs() +| 5 * std.time.ns_per_s;
            while (true) {
                // The application still owns the state; inspect loop retirement under its mutex.
                state.mutex.lockUncancelable(syncIo());
                const retired = !state.loop_owned and state.impl == null;
                state.mutex.unlock(syncIo());
                if (retired) return;
                if (nowNs() >= deadline) return error.StreamRetirementTimeout;
                try std.Io.sleep(std.testing.io, .fromMilliseconds(1), .awake);
            }
        }
    };

    var test_server = try server.Server.init(std.testing.allocator, .{});
    defer test_server.deinit();
    try test_server.registerStream(path, .{
        .on_start = ServerHandler.onStart,
        .on_message = ServerHandler.onMessage,
        .on_remote_end = ServerHandler.onRemoteEnd,
    });
    try test_server.start();

    var target_buffer: [32]u8 = undefined;
    const target = try std.fmt.bufPrint(&target_buffer, "127.0.0.1:{d}", .{try test_server.port()});
    var channel = try Channel.init(std.testing.allocator, target, .{
        .stream_admission = .{ .max_streams = 1, .max_buffer_bytes = reserved_bytes },
    });
    var channel_active = true;
    defer if (channel_active) channel.deinit();
    const owner = channel.impl.serialized_allocator;
    // As in the existing teardown test, retain only the allocator/budget observer, not Channel.
    owner.retain();
    defer owner.release();
    var states = [_]ClientState{ .{}, .{} };
    var rejected_state = ClientState{};
    const options: stream.Options = .{ .limits = limits, .timeout_ns = 5 * std.time.ns_per_s };
    for (&states, 0..) |*state, index| {
        var client_stream = try channel.openStream(path, options, .{
            .context = state,
            .on_message = ClientState.onMessage,
            .on_terminal = ClientState.onTerminal,
        });
        var stream_active = true;
        defer if (stream_active) client_stream.deinit();
        try client_stream.send("retained", .{});
        try client_stream.closeSend();
        try std.testing.expect(waitForTestFlag(&state.done, 5 * std.time.ns_per_s));
        try ClientState.waitForRetirement(client_stream);
        try std.testing.expect(state.valid);
        try std.testing.expectEqual(@as(usize, 1), channel.streamAdmissionStats().retained_streams);
        try std.testing.expectEqual(reserved_bytes, channel.streamAdmissionStats().reserved_buffer_bytes);
        if (channel.openStream(path, options, .{
            .context = &rejected_state,
            .on_message = ClientState.onMessage,
            .on_terminal = ClientState.onTerminal,
        })) |unexpected_stream| {
            var owned_stream = unexpected_stream;
            owned_stream.deinit();
            return error.TestExpectedError;
        } else |err| {
            try std.testing.expectError(error.StreamAdmissionRejected, @as(anyerror!void, err));
        }
        try std.testing.expectEqual(@as(u64, @intCast(index + 1)), channel.streamAdmissionStats().rejected_streams);

        if (index == 1) {
            channel.deinit();
            channel_active = false;
            try std.testing.expectEqual(@as(usize, 1), owner.stream_admission.snapshot().retained_streams);
            try std.testing.expectEqual(reserved_bytes, owner.stream_admission.snapshot().reserved_buffer_bytes);
        }
        try std.testing.expectError(error.StreamClosed, client_stream.send("late", .{}));
        try std.testing.expectError(error.StreamClosed, client_stream.closeSend());
        try std.testing.expectError(error.StreamClosed, client_stream.resumeReceive());
        client_stream.cancel();
        client_stream.deinit();
        stream_active = false;
        try std.testing.expectEqual(@as(usize, 0), owner.stream_admission.snapshot().retained_streams);
        try std.testing.expectEqual(@as(usize, 0), owner.stream_admission.snapshot().reserved_buffer_bytes);
        // The next iteration reopens at the exact count/capacity limit after release.
    }
    // Channel's joined loop can no longer invoke callbacks, including on a released handle.
    for (&states) |*state| {
        try std.testing.expectEqual(@as(usize, 1), state.messages.load(.acquire));
        try std.testing.expectEqual(@as(usize, 1), state.terminals.load(.acquire));
    }
    try std.testing.expectEqual(@as(usize, 0), rejected_state.messages.load(.acquire));
    try std.testing.expectEqual(@as(usize, 0), rejected_state.terminals.load(.acquire));
}

const AdmissionFailureCallbacks = struct {
    completions: usize = 0,
    messages: usize = 0,
    terminals: usize = 0,
    other_callbacks: usize = 0,
    terminal_code: status.Code = .unknown,
    completion_code: status.Code = .unknown,

    fn complete(context: ?*anyopaque, result: call.AsyncResult) void {
        const self: *@This() = @ptrCast(@alignCast(context.?));
        self.completions += 1;
        self.completion_code = result.status.code;
    }

    fn onMessage(context: ?*anyopaque, _: stream.ClientStream, _: []const u8, _: Compression) stream.ReceiveAction {
        const self: *@This() = @ptrCast(@alignCast(context.?));
        self.messages += 1;
        return .continue_receiving;
    }

    fn terminal(context: ?*anyopaque, _: stream.ClientStream, result: status.Status, _: *const metadata.Metadata) void {
        const self: *@This() = @ptrCast(@alignCast(context.?));
        self.terminals += 1;
        self.terminal_code = result.code;
    }

    fn onHeaders(context: ?*anyopaque, handle: stream.ClientStream, _: *const metadata.Metadata) void {
        onOther(context, handle);
    }

    fn onOther(context: ?*anyopaque, _: stream.ClientStream) void {
        const self: *@This() = @ptrCast(@alignCast(context.?));
        self.other_callbacks += 1;
    }

    fn streamCallbacks(self: *@This()) stream.ClientCallbacks {
        return .{
            .context = self,
            .on_headers = onHeaders,
            .on_message = onMessage,
            .on_remote_end = onOther,
            .on_writable = onOther,
            .on_terminal = terminal,
        };
    }
};

test "unary enqueue notify failure preserves pending work and restores admission" {
    var host = [_:0]u8{'x'};
    var owner: SerializedAllocator = undefined;
    var impl: Impl = undefined;
    initTestImpl(&impl, &owner, host[0..1 :0]);
    defer impl.pending.deinit(impl.allocator);
    impl.async_handle = try transport.initWatcher(xev.Async);
    defer impl.async_handle.deinit();
    impl.state = .running;
    var channel: Channel = .{ .impl = &impl };
    var accepted: AdmissionFailureCallbacks = .{};
    var rejected: AdmissionFailureCallbacks = .{};
    const callbacks: call.Callbacks = .{ .context = &accepted, .on_complete = AdmissionFailureCallbacks.complete };
    try channel.callUnaryAsync("/test.Notify/Unary", "kept", .{}, callbacks);
    const kept = impl.pending.items[0];
    const reserved = channel.unaryAdmissionStats();
    impl.test_observer.fail_admission_notify.store(true, .monotonic);
    try std.testing.expectError(error.ChannelUnavailable, channel.callUnaryAsync("/test.Notify/Unary", "rejected", .{}, .{
        .context = &rejected,
        .on_complete = AdmissionFailureCallbacks.complete,
    }));
    try std.testing.expect(!impl.test_observer.fail_admission_notify.load(.monotonic));
    try std.testing.expectEqualDeep(reserved, channel.unaryAdmissionStats());
    try std.testing.expectEqual(@as(usize, 1), impl.pending.items.len);
    try std.testing.expect(impl.pending.items[0] == kept);
    try std.testing.expectEqual(@as(usize, 0), rejected.completions);
    try std.testing.expectEqual(@as(usize, 0), impl.operations.count());
    try std.testing.expectEqual(@as(usize, 0), impl.deadline_heap.items.len);
    try std.testing.expect(impl.waiting_operation_head == null and impl.waiting_operation_tail == null);
    // A real notify succeeds after the one-shot fault, without replacing the channel.
    try channel.callUnaryAsync("/test.Notify/Unary", "recovered", .{}, callbacks);
    while (impl.pending.pop()) |operation| {
        operation.setStaticOutcome(.unavailable, "fixture completion");
        operation.finish();
    }
    try std.testing.expectEqual(@as(usize, 2), accepted.completions);
    try std.testing.expectEqual(@as(usize, 0), rejected.completions);
    try std.testing.expectEqual(@as(usize, 0), channel.unaryAdmissionStats().retained_calls);
    try std.testing.expectEqual(@as(usize, 0), channel.unaryAdmissionStats().retained_request_bytes);
}

test "stream open notify failure restores wake registry and handle reservations" {
    var host = [_:0]u8{'x'};
    var owner: SerializedAllocator = undefined;
    var impl: Impl = undefined;
    initTestImpl(&impl, &owner, host[0..1 :0]);
    defer impl.stream_states.deinit(impl.allocator);
    impl.async_handle = try transport.initWatcher(xev.Async);
    defer impl.async_handle.deinit();
    impl.state = .running;
    impl.accepting_streams = true;
    var channel: Channel = .{ .impl = &impl };
    var callbacks: AdmissionFailureCallbacks = .{};
    var kept_handle = try channel.openStream("/test.Notify/Duplex", .{}, callbacks.streamCallbacks());
    const kept: *ClientStreamState = @ptrCast(@alignCast(kept_handle.context));
    const reserved = channel.streamAdmissionStats();
    const references = owner.references.load(.monotonic);
    // As after onAsync consumes a notification, existing wakes can still be queued.
    impl.stream_wake_notify_pending = false;
    impl.test_observer.fail_admission_notify.store(true, .monotonic);
    try std.testing.expectError(error.ChannelUnavailable, channel.openStream("/test.Notify/Duplex", .{
        .timeout_ns = std.time.ns_per_s,
    }, callbacks.streamCallbacks()));
    try std.testing.expect(!impl.test_observer.fail_admission_notify.load(.monotonic));
    try std.testing.expect(!impl.stream_wake_notify_pending);
    try std.testing.expect(impl.stream_wake_head == kept and impl.stream_wake_tail == kept);
    try std.testing.expect(kept.wake_queued and kept.wake_next == null and kept.loop_owned);
    try std.testing.expectEqual(@as(usize, 1), impl.stream_states.count());
    try std.testing.expect(impl.stream_states.contains(kept));
    try std.testing.expectEqual(@as(usize, 0), impl.streams.count());
    try std.testing.expectEqual(@as(usize, 0), impl.deadline_heap.items.len);
    try std.testing.expectEqualDeep(reserved, channel.streamAdmissionStats());
    try std.testing.expectEqual(references, owner.references.load(.monotonic));
    var recovered = try channel.openStream("/test.Notify/Duplex", .{}, callbacks.streamCallbacks());
    try std.testing.expect(impl.stream_wake_notify_pending);
    releaseStreamLoopOwnership(@ptrCast(@alignCast(recovered.context)));
    recovered.deinit();
    releaseStreamLoopOwnership(kept);
    kept_handle.deinit();
    try std.testing.expectEqual(@as(usize, 0), callbacks.other_callbacks);
    try std.testing.expectEqual(@as(usize, 0), callbacks.messages);
    try std.testing.expectEqual(@as(usize, 0), callbacks.terminals);
    try std.testing.expectEqual(@as(usize, 0), impl.stream_states.count());
    try std.testing.expect(impl.stream_wake_head == null and impl.stream_wake_tail == null);
    try std.testing.expectEqual(@as(usize, 0), channel.streamAdmissionStats().retained_streams);
    try std.testing.expectEqual(@as(usize, 0), channel.streamAdmissionStats().reserved_buffer_bytes);
    try std.testing.expectEqual(@as(usize, 1), owner.references.load(.monotonic));
}

// Exhaust valid native request IDs without corrupting session state or injecting a
// Zig allocator failure. The next submit_request2 must reject inside nghttp2.
fn exhaustTestRequestIds(impl: *Impl) !void {
    try std.testing.expectEqual(@as(c_int, 0), c.nghttp2_session_set_next_stream_id(impl.session, std.math.maxInt(i32)));
    const headers = [_]c.nghttp2_nv{
        nativeHeader(":method", "POST"),
        nativeHeader(":scheme", "http"),
        nativeHeader(":path", "/test.Exhaust/Ids"),
        nativeHeader(":authority", "localhost"),
    };
    try std.testing.expectEqual(@as(i32, std.math.maxInt(i32)), c.nghttp2_submit_request2(impl.session, null, &headers, headers.len, null, null));
    try std.testing.expect(c.nghttp2_session_get_next_stream_id(impl.session) > std.math.maxInt(i32));
}

test "native request submission failure cleans accepted unary and stream ownership and recovers" {
    for ([_]bool{ false, true }) |streaming| {
        var host = [_:0]u8{'x'};
        var owner: SerializedAllocator = undefined;
        var impl: Impl = undefined;
        initTestImpl(&impl, &owner, host[0..1 :0]);
        defer impl.pending.deinit(impl.allocator);
        defer impl.operations.deinit(impl.allocator);
        defer impl.stream_states.deinit(impl.allocator);
        defer impl.streams.deinit(impl.allocator);
        defer impl.deadline_heap.deinit(impl.allocator);
        impl.loop = try transport.initLoop();
        defer impl.loop.deinit();
        impl.async_handle = try transport.initWatcher(xev.Async);
        defer impl.async_handle.deinit();
        impl.state = .running;
        impl.connection_state = .active;
        impl.accepting_streams = true;
        // Pump queues synchronously without socket flushes or real timer scheduling.
        impl.stopping_on_loop = true;
        try initializeSession(&impl);
        defer if (impl.session) |session| c.nghttp2_session_del(session);
        try exhaustTestRequestIds(&impl);
        var channel: Channel = .{ .impl = &impl };
        var callbacks: AdmissionFailureCallbacks = .{};
        for ([_]bool{ true, false }) |fail_submission| {
            var handle: ?stream.ClientStream = null;
            if (streaming) {
                handle = try channel.openStream("/test.Submit/Duplex", .{ .timeout_ns = std.math.maxInt(u64) }, callbacks.streamCallbacks());
            } else {
                try channel.callUnaryAsync("/test.Submit/Unary", "payload", .{ .timeout_ns = std.math.maxInt(u64) }, .{
                    .context = &callbacks,
                    .on_complete = AdmissionFailureCallbacks.complete,
                });
            }
            defer if (handle) |*owned| owned.deinit();
            const reserved = channel.streamAdmissionStats();
            processPending(&impl);
            processStreamWakes(&impl);
            if (fail_submission) {
                try std.testing.expectEqual(@as(usize, 0), impl.operations.count());
                try std.testing.expectEqual(@as(usize, 0), impl.streams.count());
                if (handle) |owned| {
                    const state: *ClientStreamState = @ptrCast(@alignCast(owned.context));
                    try std.testing.expectEqual(@as(i32, -1), state.stream_id);
                    try std.testing.expect(state.terminal and !state.loop_owned and state.impl == null);
                    try std.testing.expect(state.deadline_heap_index == null);
                }
            } else {
                // A fresh native session admits the same request after exhaustion.
                try std.testing.expectEqual(@as(usize, if (streaming) 0 else 1), impl.operations.count());
                try std.testing.expectEqual(@as(usize, if (streaming) 1 else 0), impl.streams.count());
                impl.stopping_on_loop = false;
                beginStop(&impl, "fixture completion");
            }
            const expected: usize = if (fail_submission) 1 else 2;
            try std.testing.expectEqual(if (streaming) 0 else expected, callbacks.completions);
            try std.testing.expectEqual(if (streaming) expected else 0, callbacks.terminals);
            try std.testing.expectEqual(status.Code.unavailable, if (streaming) callbacks.terminal_code else callbacks.completion_code);
            try std.testing.expectEqual(@as(usize, 0), callbacks.other_callbacks);
            try std.testing.expectEqual(@as(usize, 0), callbacks.messages);
            try std.testing.expectEqual(@as(usize, 0), impl.pending.items.len);
            try std.testing.expect(impl.waiting_operation_head == null and impl.waiting_operation_tail == null);
            try std.testing.expectEqual(@as(usize, 0), impl.operations.count());
            try std.testing.expectEqual(@as(usize, 0), impl.streams.count());
            try std.testing.expectEqual(@as(usize, 0), impl.stream_states.count());
            try std.testing.expectEqual(@as(usize, 0), impl.deadline_heap.items.len);
            try std.testing.expect(impl.stream_wake_head == null and impl.stream_wake_tail == null);
            try std.testing.expectEqual(@as(usize, 0), channel.unaryAdmissionStats().retained_calls);
            try std.testing.expectEqual(@as(usize, 0), channel.unaryAdmissionStats().retained_request_bytes);
            try std.testing.expectEqualDeep(reserved, channel.streamAdmissionStats());
            if (handle) |*owned| {
                try std.testing.expectError(error.StreamClosed, owned.send("late", .{}));
                owned.deinit();
                handle = null;
            }
            try std.testing.expectEqual(@as(usize, 0), channel.streamAdmissionStats().retained_streams);
            try std.testing.expectEqual(@as(usize, 0), channel.streamAdmissionStats().reserved_buffer_bytes);
            try std.testing.expectEqual(@as(usize, 1), owner.references.load(.monotonic));
            try std.testing.expectEqual(if (streaming) 0 else expected, callbacks.completions);
            try std.testing.expectEqual(if (streaming) expected else 0, callbacks.terminals);
            if (fail_submission) {
                c.nghttp2_session_del(impl.session);
                impl.session = null;
                try initializeSession(&impl);
            }
        }
    }
}

test "cancellation reset failure stops once and deadline timer fallback drains ownership" {
    const Cause = enum { unary_deadline_timer, stream_deadline_timer, unary_deadline_schedule, stream_deadline_schedule, cancel, release };
    for (std.enums.values(Cause)) |cause| {
        var host = [_:0]u8{'x'};
        var owner: SerializedAllocator = undefined;
        var impl: Impl = undefined;
        initTestImpl(&impl, &owner, host[0..1 :0]);
        defer impl.pending.deinit(impl.allocator);
        defer impl.operations.deinit(impl.allocator);
        defer impl.stream_states.deinit(impl.allocator);
        defer impl.streams.deinit(impl.allocator);
        defer impl.deadline_heap.deinit(impl.allocator);
        impl.loop = try transport.initLoop();
        defer impl.loop.deinit();
        impl.async_handle = try transport.initWatcher(xev.Async);
        defer impl.async_handle.deinit();
        impl.state = .running;
        impl.connection_state = .active;
        impl.accepting_streams = true;
        impl.stopping_on_loop = true;
        try initializeSession(&impl);
        defer if (impl.session) |session| c.nghttp2_session_del(session);
        var channel: Channel = .{ .impl = &impl };
        var callbacks: AdmissionFailureCallbacks = .{};
        try channel.callUnaryAsync("/test.Reset/Unary", "payload", .{}, .{
            .context = &callbacks,
            .on_complete = AdmissionFailureCallbacks.complete,
        });
        const operation = impl.pending.items[0];
        var handle = try channel.openStream("/test.Reset/Duplex", .{}, callbacks.streamCallbacks());
        var handle_owned = true;
        defer if (handle_owned) handle.deinit();
        const state: *ClientStreamState = @ptrCast(@alignCast(handle.context));
        const reserved = channel.streamAdmissionStats();
        processPending(&impl);
        processStreamWakes(&impl);
        try std.testing.expect(operation.stream_id > 0 and state.stream_id > 0);
        // Serialize HEADERS before injecting NOMEM: resetting a merely queued
        // request can cancel it allocation-free, unlike an active native stream.
        while (true) {
            var data: [*c]const u8 = null;
            const length = c.nghttp2_session_mem_send2(impl.session, &data);
            try std.testing.expect(length >= 0);
            if (length == 0) break;
        }
        try std.testing.expectEqual(@as(?*anyopaque, @ptrCast(operation)), c.nghttp2_session_get_stream_user_data(impl.session, operation.stream_id));
        try std.testing.expectEqual(@as(?*anyopaque, @ptrCast(state)), c.nghttp2_session_get_stream_user_data(impl.session, state.stream_id));
        try std.testing.expectEqual(@as(usize, 0), callbacks.completions + callbacks.terminals);
        impl.stopping_on_loop = false;
        impl.test_observer.fail_cancellation_reset.store(true, .monotonic);
        const unary_deadline = cause == .unary_deadline_timer or cause == .unary_deadline_schedule;
        const stream_deadline = cause == .stream_deadline_timer or cause == .stream_deadline_schedule;
        switch (cause) {
            .unary_deadline_timer, .stream_deadline_timer, .unary_deadline_schedule, .stream_deadline_schedule => {
                if (unary_deadline) {
                    operation.deadline_ns = 0;
                    try deadlineHeapInsertOrUpdate(&impl, .{ .operation = operation }, 0);
                } else {
                    state.deadline_ns = 0;
                    try deadlineHeapInsertOrUpdate(&impl, .{ .client_stream = state }, 0);
                }
                // Exercise both production DeadlineCancellationFailed handlers,
                // not merely expireDeadlines' error return or test-written cleanup.
                if (cause == .unary_deadline_timer or cause == .stream_deadline_timer) {
                    try std.testing.expectEqual(xev.CallbackAction.disarm, onDeadlineTimer(&impl, &impl.loop, &impl.deadline_completion, {}));
                } else {
                    scheduleDeadlineTimer(&impl);
                }
            },
            .cancel, .release => {
                if (cause == .release) {
                    handle.deinit();
                    handle_owned = false;
                } else {
                    handle.cancel();
                }
                processStreamWakes(&impl);
            },
        }
        try std.testing.expect(!impl.test_observer.fail_cancellation_reset.load(.monotonic));
        try std.testing.expect(impl.stopping_on_loop and impl.session == null and !impl.accepting_streams);
        try std.testing.expectEqual(State.stopping, impl.state);
        try std.testing.expectEqual(@as(usize, 1), callbacks.completions);
        try std.testing.expectEqual(if (unary_deadline) status.Code.deadline_exceeded else status.Code.unavailable, callbacks.completion_code);
        try std.testing.expectEqual(@as(usize, if (cause == .release) 0 else 1), callbacks.terminals);
        // Connection-wide fallback is UNAVAILABLE for streams, even if forced status was set.
        if (handle_owned) {
            try std.testing.expectEqual(status.Code.unavailable, callbacks.terminal_code);
            try std.testing.expect(state.terminal and state.transport_closed and !state.loop_owned and state.impl == null);
            try std.testing.expect(!state.rst_submitted and state.deadline_heap_index == null);
            if (stream_deadline) {
                try std.testing.expect(state.deadline_expired);
                try std.testing.expectEqual(status.Code.deadline_exceeded, state.forced_status.?.code);
            }
            try std.testing.expectEqualDeep(reserved, channel.streamAdmissionStats());
            try std.testing.expectError(error.StreamClosed, handle.send("late", .{}));
            handle.deinit();
            handle_owned = false;
        }
        try std.testing.expectEqual(@as(usize, 0), callbacks.other_callbacks);
        try std.testing.expectEqual(@as(usize, 0), callbacks.messages);
        try std.testing.expectEqual(@as(usize, 0), impl.pending.items.len);
        try std.testing.expect(impl.waiting_operation_head == null and impl.waiting_operation_tail == null);
        try std.testing.expectEqual(@as(usize, 0), impl.operations.count());
        try std.testing.expectEqual(@as(usize, 0), impl.streams.count());
        try std.testing.expectEqual(@as(usize, 0), impl.stream_states.count());
        try std.testing.expectEqual(@as(usize, 0), impl.deadline_heap.items.len);
        try std.testing.expect(impl.stream_wake_head == null and impl.stream_wake_tail == null);
        try std.testing.expectEqual(@as(usize, 0), channel.unaryAdmissionStats().retained_calls);
        try std.testing.expectEqual(@as(usize, 0), channel.unaryAdmissionStats().retained_request_bytes);
        try std.testing.expectEqual(@as(usize, 0), channel.streamAdmissionStats().retained_streams);
        try std.testing.expectEqual(@as(usize, 0), channel.streamAdmissionStats().reserved_buffer_bytes);
        try std.testing.expectEqual(@as(usize, 1), owner.references.load(.monotonic));
        beginStop(&impl, "duplicate stop");
        try std.testing.expectEqual(@as(usize, 1), callbacks.completions);
        try std.testing.expectEqual(@as(usize, if (cause == .release) 0 else 1), callbacks.terminals);
    }
}

fn testUnaryEnqueueAllocationFailures(allocator: std.mem.Allocator) !void {
    var host = [_:0]u8{'x'};
    var serialized_allocator: SerializedAllocator = undefined;
    var impl: Impl = undefined;
    initTestImpl(&impl, &serialized_allocator, host[0..1 :0]);
    serialized_allocator.backing = allocator;
    defer impl.pending.deinit(impl.allocator);
    impl.state = .running;
    // Use the existing receive-dispatch enqueue path; no event loop or notify fault is simulated.
    const previous = receiving_http2_impl;
    receiving_http2_impl = &impl;
    defer receiving_http2_impl = previous;
    var channel: Channel = .{ .impl = &impl };
    var callbacks: AdmissionFailureCallbacks = .{};
    channel.callUnaryAsync("/test.Rollback/Unary", "payload", .{}, .{
        .context = &callbacks,
        .on_complete = AdmissionFailureCallbacks.complete,
    }) catch |err| {
        try std.testing.expectEqual(@as(usize, 0), callbacks.completions);
        try std.testing.expectEqual(@as(usize, 0), impl.pending.items.len);
        try std.testing.expectEqual(@as(usize, 0), channel.unaryAdmissionStats().retained_calls);
        try std.testing.expectEqual(@as(usize, 0), channel.unaryAdmissionStats().retained_request_bytes);
        try std.testing.expectEqual(@as(u64, 0), channel.unaryAdmissionStats().rejected_calls);
        return err;
    };
    try std.testing.expectEqual(@as(usize, 1), impl.pending.items.len);
    const operation = impl.pending.pop().?;
    operation.setStaticOutcome(.unavailable, "fixture completion");
    operation.finish();
    try std.testing.expectEqual(@as(usize, 1), callbacks.completions);
    try std.testing.expectEqual(@as(usize, 0), channel.unaryAdmissionStats().retained_calls);
    try std.testing.expectEqual(@as(usize, 0), channel.unaryAdmissionStats().retained_request_bytes);
}

test "unary public enqueue rolls back every allocation failure without a rejected callback" {
    try std.testing.checkAllAllocationFailures(std.testing.allocator, testUnaryEnqueueAllocationFailures, .{});
}

fn testStreamOpenAllocationFailures(allocator: std.mem.Allocator) !void {
    var host = [_:0]u8{'x'};
    var serialized_allocator: SerializedAllocator = undefined;
    var impl: Impl = undefined;
    initTestImpl(&impl, &serialized_allocator, host[0..1 :0]);
    serialized_allocator.backing = allocator;
    defer impl.stream_states.deinit(impl.allocator);
    impl.state = .running;
    impl.accepting_streams = true;
    // A pending notification lets the public open reach registry insertion without a live loop.
    impl.stream_wake_notify_pending = true;
    var channel: Channel = .{ .impl = &impl };
    var callbacks: AdmissionFailureCallbacks = .{};
    var handle = channel.openStream("/test.Rollback/Duplex", .{}, callbacks.streamCallbacks()) catch |err| {
        try std.testing.expectEqual(@as(usize, 0), callbacks.messages);
        try std.testing.expectEqual(@as(usize, 0), callbacks.terminals);
        try std.testing.expectEqual(@as(usize, 0), impl.stream_states.count());
        try std.testing.expect(impl.stream_wake_head == null and impl.stream_wake_tail == null);
        try std.testing.expectEqual(@as(usize, 0), channel.streamAdmissionStats().retained_streams);
        try std.testing.expectEqual(@as(usize, 0), channel.streamAdmissionStats().reserved_buffer_bytes);
        try std.testing.expectEqual(@as(u64, 0), channel.streamAdmissionStats().rejected_streams);
        try std.testing.expectEqual(@as(usize, 1), serialized_allocator.references.load(.monotonic));
        return err;
    };
    const client_stream: *ClientStreamState = @ptrCast(@alignCast(handle.context));
    try std.testing.expectEqual(@as(usize, 1), impl.stream_states.count());
    try std.testing.expect(impl.stream_wake_head == client_stream and impl.stream_wake_tail == client_stream);
    releaseStreamLoopOwnership(client_stream);
    handle.deinit();
    try std.testing.expectEqual(@as(usize, 0), callbacks.messages);
    try std.testing.expectEqual(@as(usize, 0), callbacks.terminals);
    try std.testing.expectEqual(@as(usize, 0), channel.streamAdmissionStats().retained_streams);
    try std.testing.expectEqual(@as(usize, 0), channel.streamAdmissionStats().reserved_buffer_bytes);
    try std.testing.expectEqual(@as(usize, 1), serialized_allocator.references.load(.monotonic));
}

test "stream public open rolls back every allocation failure through registry insertion" {
    try std.testing.checkAllAllocationFailures(std.testing.allocator, testStreamOpenAllocationFailures, .{});
}

fn testUnaryResultCopyAdmissionFailure(allocator: std.mem.Allocator) !void {
    var host = [_:0]u8{'x'};
    var serialized_allocator: SerializedAllocator = undefined;
    var impl: Impl = undefined;
    initTestImpl(&impl, &serialized_allocator, host[0..1 :0]);
    var channel: Channel = .{ .impl = &impl };
    // Unavailable blocking calls still copy an owned result. Fail only its allocator.
    var result = channel.callUnary(allocator, "/test.Rollback/Unary", "payload", .{}) catch |err| {
        try std.testing.expectEqual(@as(usize, 0), channel.unaryAdmissionStats().retained_calls);
        try std.testing.expectEqual(@as(usize, 0), channel.unaryAdmissionStats().retained_request_bytes);
        return err;
    };
    defer result.deinit();
    try std.testing.expectEqual(status.Code.unavailable, result.status.code);
    try std.testing.expectEqual(@as(usize, 0), channel.unaryAdmissionStats().retained_calls);
    try std.testing.expectEqual(@as(usize, 0), channel.unaryAdmissionStats().retained_request_bytes);
}

test "unary result copy allocation failure releases the request reservation" {
    try std.testing.checkAllAllocationFailures(std.testing.allocator, testUnaryResultCopyAdmissionFailure, .{});
}

test "accepted unary submission allocation failure completes once and releases admission" {
    for ([_]bool{ false, true }) |with_deadline| {
        var host = [_:0]u8{'x'};
        var serialized_allocator: SerializedAllocator = undefined;
        var impl: Impl = undefined;
        initTestImpl(&impl, &serialized_allocator, host[0..1 :0]);
        defer impl.pending.deinit(impl.allocator);
        defer impl.operations.deinit(impl.allocator);
        defer impl.deadline_heap.deinit(impl.allocator);
        impl.state = .running;
        impl.connection_state = .active;
        // Only process the pending queue, without flushing a session or arming a timer.
        impl.stopping_on_loop = true;
        const previous = receiving_http2_impl;
        receiving_http2_impl = &impl;
        defer receiving_http2_impl = previous;
        var channel: Channel = .{ .impl = &impl };
        var callbacks: AdmissionFailureCallbacks = .{};
        try channel.callUnaryAsync("/test.Rollback/Unary", "payload", .{
            .timeout_ns = if (with_deadline) std.time.ns_per_s else null,
        }, .{ .context = &callbacks, .on_complete = AdmissionFailureCallbacks.complete });
        try std.testing.expectEqual(@as(usize, 1), channel.unaryAdmissionStats().retained_calls);
        try std.testing.expectEqual(@as(usize, "/test.Rollback/Unary".len + frame.header_size + "payload".len), channel.unaryAdmissionStats().retained_request_bytes);
        var failing = std.testing.FailingAllocator.init(std.testing.allocator, .{ .fail_index = 0 });
        serialized_allocator.backing = failing.allocator();
        processPending(&impl);
        serialized_allocator.backing = std.testing.allocator;
        try std.testing.expect(failing.has_induced_failure);
        try std.testing.expectEqual(@as(usize, 1), callbacks.completions);
        try std.testing.expectEqual(@as(usize, 0), impl.pending.items.len);
        try std.testing.expect(impl.waiting_operation_head == null and impl.waiting_operation_tail == null);
        try std.testing.expectEqual(@as(usize, 0), impl.operations.count());
        try std.testing.expectEqual(@as(usize, 0), impl.deadline_heap.items.len);
        try std.testing.expectEqual(@as(usize, 0), channel.unaryAdmissionStats().retained_calls);
        try std.testing.expectEqual(@as(usize, 0), channel.unaryAdmissionStats().retained_request_bytes);
        try std.testing.expectEqual(@as(u64, 0), channel.unaryAdmissionStats().rejected_calls);
    }
}

test "accepted stream submission allocation failure retires loop ownership but preserves handle reservation" {
    for ([_]bool{ false, true }) |with_deadline| {
        var host = [_:0]u8{'x'};
        var serialized_allocator: SerializedAllocator = undefined;
        var impl: Impl = undefined;
        initTestImpl(&impl, &serialized_allocator, host[0..1 :0]);
        defer impl.stream_states.deinit(impl.allocator);
        defer impl.streams.deinit(impl.allocator);
        defer impl.deadline_heap.deinit(impl.allocator);
        impl.state = .running;
        impl.connection_state = .active;
        impl.accepting_streams = true;
        impl.stream_wake_notify_pending = true;
        var channel: Channel = .{ .impl = &impl };
        var callbacks: AdmissionFailureCallbacks = .{};
        var handle = try channel.openStream("/test.Rollback/Duplex", .{
            .timeout_ns = if (with_deadline) std.time.ns_per_s else null,
        }, callbacks.streamCallbacks());
        var handle_owned = true;
        defer if (handle_owned) handle.deinit();
        const reserved = channel.streamAdmissionStats();
        const client_stream: *ClientStreamState = @ptrCast(@alignCast(handle.context));
        // The first allocation is deadline-heap growth or the HTTP/2 stream registry.
        // Neither failure reaches nghttp2 or needs a socket/event loop.
        var failing = std.testing.FailingAllocator.init(std.testing.allocator, .{ .fail_index = 0 });
        serialized_allocator.backing = failing.allocator();
        processStreamWakes(&impl);
        serialized_allocator.backing = std.testing.allocator;
        try std.testing.expect(failing.has_induced_failure);
        try std.testing.expectEqual(@as(usize, 1), callbacks.terminals);
        try std.testing.expectEqual(status.Code.unavailable, callbacks.terminal_code);
        try std.testing.expectEqual(@as(usize, 0), callbacks.messages);
        try std.testing.expect(client_stream.terminal and !client_stream.loop_owned);
        try std.testing.expectEqual(@as(i32, -1), client_stream.stream_id);
        try std.testing.expectEqual(@as(usize, 0), impl.stream_states.count());
        try std.testing.expectEqual(@as(usize, 0), impl.streams.count());
        try std.testing.expectEqual(@as(usize, 0), impl.deadline_heap.items.len);
        try std.testing.expect(impl.stream_wake_head == null and impl.stream_wake_tail == null);
        try std.testing.expectEqualDeep(reserved, channel.streamAdmissionStats());
        // Explicit destruction below checks the final release without duplicating lifetime tests.
        handle.deinit();
        handle_owned = false;
        try std.testing.expectEqual(@as(usize, 0), channel.streamAdmissionStats().retained_streams);
        try std.testing.expectEqual(@as(usize, 0), channel.streamAdmissionStats().reserved_buffer_bytes);
        try std.testing.expectEqual(@as(usize, 1), serialized_allocator.references.load(.monotonic));
    }
}

test "client stream send allocation failures preserve queued frames and admission" {
    for (0..2) |fail_index| {
        var host = [_:0]u8{'x'};
        var serialized_allocator: SerializedAllocator = undefined;
        var impl: Impl = undefined;
        initTestImpl(&impl, &serialized_allocator, host[0..1 :0]);
        var callbacks: AdmissionFailureCallbacks = .{};
        const client_stream = try ClientStreamState.init(&impl, "/test.Rollback/Duplex", .{}, callbacks.streamCallbacks());
        client_stream.loop_owned = false;
        var handle = client_stream.handle();
        var handle_owned = true;
        defer if (handle_owned) handle.deinit();
        try handle.send("queued", .{});
        // Fill the existing descriptor capacity so the next send must grow the queue.
        while (client_stream.outbound.items.len < client_stream.outbound.capacity) try handle.send("queued", .{});
        const count = client_stream.outbound.items.len;
        const buffered = client_stream.outbound_buffered;
        const reserved = serialized_allocator.stream_admission.snapshot();
        var failing = std.testing.FailingAllocator.init(std.testing.allocator, .{
            .fail_index = fail_index,
            .resize_fail_index = 0,
        });
        serialized_allocator.backing = failing.allocator();
        const sent = handle.send("new", .{});
        serialized_allocator.backing = std.testing.allocator;
        try std.testing.expectError(error.OutOfMemory, sent);
        try std.testing.expect(failing.has_induced_failure);
        try std.testing.expectEqual(failing.allocated_bytes, failing.freed_bytes);
        try std.testing.expectEqual(count, client_stream.outbound.items.len);
        try std.testing.expectEqual(buffered, client_stream.outbound_buffered);
        try std.testing.expectEqual(@as(usize, 0), client_stream.outbound_head);
        for (client_stream.outbound.items) |item| {
            try std.testing.expectEqual(@as(usize, 0), item.offset);
            try std.testing.expectEqualStrings("queued", item.frame_bytes[frame.header_size..]);
        }
        try std.testing.expectEqualDeep(reserved, serialized_allocator.stream_admission.snapshot());
        try std.testing.expectEqual(@as(usize, 0), callbacks.terminals);
        try handle.send("recovered", .{});
        try std.testing.expectEqual(count + 1, client_stream.outbound.items.len);
        try std.testing.expectEqual(buffered + frame.header_size + "recovered".len, client_stream.outbound_buffered);
        handle.deinit();
        handle_owned = false;
        try std.testing.expectEqual(@as(usize, 0), serialized_allocator.stream_admission.snapshot().retained_streams);
        try std.testing.expectEqual(@as(usize, 0), serialized_allocator.stream_admission.snapshot().reserved_buffer_bytes);
        try std.testing.expectEqual(@as(usize, 1), serialized_allocator.references.load(.monotonic));
    }
}

test "unary admission enforces exact count and byte boundaries and recovers" {
    var admission: UnaryAdmission = .{ .limits = .{ .max_calls = 2, .max_request_bytes = 10 } };
    try admission.reserve(6);
    try admission.reserve(4);
    try std.testing.expectError(error.UnaryAdmissionRejected, admission.reserve(0));
    admission.release(4);
    try std.testing.expectError(error.UnaryAdmissionRejected, admission.reserve(5));
    try admission.reserve(4);
    admission.release(4);
    admission.release(6);
    const stats = admission.snapshot();
    try std.testing.expectEqual(@as(usize, 0), stats.retained_calls);
    try std.testing.expectEqual(@as(usize, 0), stats.retained_request_bytes);
    try std.testing.expectEqual(@as(u64, 2), stats.rejected_calls);
}

fn testUnaryAdmissionAllocationFailures(allocator: std.mem.Allocator) !void {
    var host = [_:0]u8{'x'};
    var serialized_allocator: SerializedAllocator = undefined;
    var impl: Impl = undefined;
    initTestImpl(&impl, &serialized_allocator, host[0..1 :0]);
    serialized_allocator.backing = allocator;
    const operation = Operation.init(&impl, "/test.Echo/Unary", "payload", .{
        .metadata = &.{.{ .key = "x-key", .value = "value" }},
        .request_compression = .gzip,
    }) catch |err| {
        try std.testing.expectEqual(@as(usize, 0), impl.unary_admission.snapshot().retained_calls);
        try std.testing.expectEqual(@as(usize, 0), impl.unary_admission.snapshot().retained_request_bytes);
        return err;
    };
    const stats = impl.unary_admission.snapshot();
    try std.testing.expectEqual(@as(usize, 1), stats.retained_calls);
    try std.testing.expectEqual(@as(usize, "/test.Echo/Unary".len + 5 + "payload".len + "x-key".len + "value".len), stats.retained_request_bytes);
    operation.deinit();
    try std.testing.expectEqual(@as(usize, 0), impl.unary_admission.snapshot().retained_calls);
    try std.testing.expectEqual(@as(usize, 0), impl.unary_admission.snapshot().retained_request_bytes);
}

test "unary admission rolls back every allocation failure" {
    try std.testing.checkAllAllocationFailures(std.testing.allocator, testUnaryAdmissionAllocationFailures, .{});
}

test "unary admission rejects before allocating and never calls a rejected async callback" {
    const Callback = struct {
        fn complete(context: ?*anyopaque, _: call.AsyncResult) void {
            const called: *bool = @ptrCast(@alignCast(context.?));
            called.* = true;
        }
    };
    var host = [_:0]u8{'x'};
    var serialized_allocator: SerializedAllocator = undefined;
    var impl: Impl = undefined;
    initTestImpl(&impl, &serialized_allocator, host[0..1 :0]);
    impl.unary_admission.limits.max_request_bytes = 1;
    var failing = std.testing.FailingAllocator.init(std.testing.allocator, .{ .fail_index = 0 });
    serialized_allocator.backing = failing.allocator();
    var channel: Channel = .{ .impl = &impl };
    var called = false;
    try std.testing.expectError(error.UnaryAdmissionRejected, channel.callUnaryAsync(
        "/test.Echo/Unary",
        "payload",
        .{},
        .{ .context = &called, .on_complete = Callback.complete },
    ));
    try std.testing.expectError(error.UnaryAdmissionRejected, channel.callUnary(
        std.testing.allocator,
        "/test.Echo/Unary",
        "payload",
        .{},
    ));
    try std.testing.expect(!called);
    try std.testing.expect(!failing.has_induced_failure);
    try std.testing.expectEqual(@as(u64, 2), channel.unaryAdmissionStats().rejected_calls);
    try std.testing.expectEqual(@as(usize, 0), channel.unaryAdmissionStats().retained_calls);
}

test "channel rejects zero unary admission limits" {
    for ([_]UnaryAdmissionOptions{
        .{ .max_calls = 0 },
        .{ .max_request_bytes = 0 },
    }) |limits| {
        try std.testing.expectError(error.InvalidUnaryAdmissionLimits, Channel.init(
            std.testing.allocator,
            "invalid",
            .{ .unary_admission = limits },
        ));
    }
}

test "unary admission remains bounded with concurrent callers" {
    const Worker = struct {
        fn run(admission: *UnaryAdmission) void {
            for (0..1000) |_| {
                admission.reserve(5) catch continue;
                admission.release(5);
            }
        }
    };
    var admission: UnaryAdmission = .{ .limits = .{ .max_calls = 2, .max_request_bytes = 10 } };
    var threads: [4]std.Thread = undefined;
    var started: usize = 0;
    defer for (threads[0..started]) |thread| thread.join();
    for (&threads) |*thread| {
        thread.* = try std.Thread.spawn(.{}, Worker.run, .{&admission});
        started += 1;
    }
    for (threads) |thread| thread.join();
    started = 0;
    try std.testing.expectEqual(@as(usize, 0), admission.snapshot().retained_calls);
    try std.testing.expectEqual(@as(usize, 0), admission.snapshot().retained_request_bytes);
}

test "unary admission releases reservations on validation and enqueue rejection" {
    const Callback = struct {
        fn complete(_: ?*anyopaque, _: call.AsyncResult) void {
            @panic("rejected call must not invoke its callback");
        }
    };
    var host = [_:0]u8{'x'};
    var serialized_allocator: SerializedAllocator = undefined;
    var impl: Impl = undefined;
    initTestImpl(&impl, &serialized_allocator, host[0..1 :0]);
    var channel: Channel = .{ .impl = &impl };
    try std.testing.expectError(error.InvalidMetadataKey, channel.callUnaryAsync(
        "/test.Echo/Unary",
        "payload",
        .{ .metadata = &.{.{ .key = "grpc-invalid", .value = "value" }} },
        .{ .on_complete = Callback.complete },
    ));
    try std.testing.expectError(error.ChannelUnavailable, channel.callUnaryAsync(
        "/test.Echo/Unary",
        "payload",
        .{},
        .{ .on_complete = Callback.complete },
    ));
    try std.testing.expectEqualDeep(OperationalStats{}, channel.operationalStats());
    const stats = channel.unaryAdmissionStats();
    try std.testing.expectEqual(@as(usize, 0), stats.retained_calls);
    try std.testing.expectEqual(@as(usize, 0), stats.retained_request_bytes);
    try std.testing.expectEqual(@as(u64, 0), stats.rejected_calls);
}

test "stream admission enforces count and capacity reservations" {
    var budget: StreamAdmission = .{ .limits = .{ .max_streams = 2, .max_buffer_bytes = 10 } };
    try budget.reserve(6);
    try budget.reserve(4);
    try std.testing.expectError(error.StreamAdmissionRejected, budget.reserve(0));
    budget.release(4);
    try std.testing.expectError(error.StreamAdmissionRejected, budget.reserve(5));
    try budget.reserve(4);
    budget.release(4);
    budget.release(6);
    const snapshot = budget.snapshot();
    try std.testing.expectEqual(@as(usize, 0), snapshot.retained_streams);
    try std.testing.expectEqual(@as(usize, 0), snapshot.reserved_buffer_bytes);
    try std.testing.expectEqual(@as(u64, 2), snapshot.rejected_streams);
}

fn testStreamAdmissionAllocationFailures(allocator: std.mem.Allocator) !void {
    var host = [_:0]u8{'x'};
    var serialized_allocator: SerializedAllocator = undefined;
    var impl: Impl = undefined;
    initTestImpl(&impl, &serialized_allocator, host[0..1 :0]);
    serialized_allocator.backing = allocator;
    var received: usize = 0;
    const client_stream = ClientStreamState.init(&impl, "/test.Stream/Duplex", .{
        .metadata = &.{.{ .key = "x-key", .value = "value" }},
    }, .{
        .context = &received,
        .on_message = StreamTestCallbacks.onMessage,
        .on_terminal = StreamTestCallbacks.onTerminal,
    }) catch |err| {
        try std.testing.expectEqual(@as(usize, 0), serialized_allocator.stream_admission.snapshot().retained_streams);
        try std.testing.expectEqual(@as(usize, 0), serialized_allocator.stream_admission.snapshot().reserved_buffer_bytes);
        try std.testing.expectEqual(@as(usize, 1), serialized_allocator.references.load(.monotonic));
        return err;
    };
    try std.testing.expectEqual(@as(usize, 16 * 1024 * 1024), serialized_allocator.stream_admission.snapshot().reserved_buffer_bytes);
    client_stream.destroyUnqueued();
    try std.testing.expectEqual(@as(usize, 0), serialized_allocator.stream_admission.snapshot().retained_streams);
    try std.testing.expectEqual(@as(usize, 0), serialized_allocator.stream_admission.snapshot().reserved_buffer_bytes);
}

test "stream admission rolls back every allocation failure" {
    try std.testing.checkAllAllocationFailures(std.testing.allocator, testStreamAdmissionAllocationFailures, .{});
}

test "stream admission rejects before allocation and releases failed opens" {
    var host = [_:0]u8{'x'};
    var serialized_allocator: SerializedAllocator = undefined;
    var impl: Impl = undefined;
    initTestImpl(&impl, &serialized_allocator, host[0..1 :0]);
    serialized_allocator.stream_admission.limits.max_buffer_bytes = 1;
    var failing = std.testing.FailingAllocator.init(std.testing.allocator, .{ .fail_index = 0 });
    serialized_allocator.backing = failing.allocator();
    var channel: Channel = .{ .impl = &impl };
    var observed: AdmissionFailureCallbacks = .{};
    const callbacks = observed.streamCallbacks();
    try std.testing.expectError(error.StreamAdmissionRejected, channel.openStream("/test.Stream/Duplex", .{}, callbacks));
    try std.testing.expectError(error.InvalidInboundBufferSize, channel.openStream("/test.Stream/Duplex", .{
        .limits = .{ .max_message_size = 1, .max_inbound_buffer_size = 6 },
    }, callbacks));
    try std.testing.expect(!failing.has_induced_failure);
    try std.testing.expectEqual(@as(usize, 0), observed.messages);
    try std.testing.expectEqual(@as(usize, 0), observed.terminals);
    try std.testing.expectEqual(@as(usize, 0), channel.streamAdmissionStats().retained_streams);
    try std.testing.expectEqual(@as(usize, 0), channel.streamAdmissionStats().reserved_buffer_bytes);
    try std.testing.expectEqual(@as(u64, 1), channel.streamAdmissionStats().rejected_streams);
    serialized_allocator.backing = std.testing.allocator;
    serialized_allocator.stream_admission.limits = .{};
    try std.testing.expectError(error.InvalidMetadataKey, channel.openStream("/test.Stream/Duplex", .{
        .metadata = &.{.{ .key = "grpc-invalid", .value = "value" }},
    }, callbacks));
    try std.testing.expectEqual(@as(usize, 0), channel.streamAdmissionStats().retained_streams);
    try std.testing.expectEqual(@as(usize, 0), channel.streamAdmissionStats().reserved_buffer_bytes);
    try std.testing.expectError(error.ChannelUnavailable, channel.openStream("/test.Stream/Duplex", .{}, callbacks));
    try std.testing.expectEqual(@as(usize, 0), channel.streamAdmissionStats().retained_streams);
    try std.testing.expectEqual(@as(usize, 0), channel.streamAdmissionStats().reserved_buffer_bytes);
    try std.testing.expectError(error.InvalidStreamAdmissionLimits, channel.openStream("/test.Stream/Duplex", .{
        .limits = .{ .max_outbound_buffer_size = std.math.maxInt(usize) },
    }, callbacks));
    try std.testing.expectEqual(@as(usize, 0), observed.messages);
    try std.testing.expectEqual(@as(usize, 0), observed.terminals);
    try std.testing.expectEqual(@as(usize, 0), channel.streamAdmissionStats().retained_streams);
    try std.testing.expectEqual(@as(usize, 0), channel.streamAdmissionStats().reserved_buffer_bytes);
    try std.testing.expectEqual(@as(u64, 1), channel.streamAdmissionStats().rejected_streams);
    try std.testing.expectEqual(@as(usize, 1), serialized_allocator.references.load(.monotonic));
}

test "channel rejects zero stream admission limits" {
    for ([_]StreamAdmissionOptions{ .{ .max_streams = 0 }, .{ .max_buffer_bytes = 0 } }) |limits| {
        try std.testing.expectError(error.InvalidStreamAdmissionLimits, Channel.init(
            std.testing.allocator,
            "invalid",
            .{ .stream_admission = limits },
        ));
    }
}

test "stream admission is safe with concurrent reservations" {
    const Worker = struct {
        fn run(budget: *StreamAdmission) void {
            for (0..1000) |_| {
                budget.reserve(5) catch continue;
                budget.release(5);
            }
        }
    };
    var budget: StreamAdmission = .{ .limits = .{ .max_streams = 2, .max_buffer_bytes = 10 } };
    var threads: [4]std.Thread = undefined;
    var started: usize = 0;
    defer for (threads[0..started]) |thread| thread.join();
    for (&threads) |*thread| {
        thread.* = try std.Thread.spawn(.{}, Worker.run, .{&budget});
        started += 1;
    }
    for (threads) |thread| thread.join();
    started = 0;
    try std.testing.expectEqual(@as(usize, 0), budget.snapshot().retained_streams);
    try std.testing.expectEqual(@as(usize, 0), budget.snapshot().reserved_buffer_bytes);
}

test "operational snapshots distinguish pending active retained and buffered ownership" {
    var host = [_:0]u8{'x'};
    var owner: SerializedAllocator = undefined;
    var impl: Impl = undefined;
    initTestImpl(&impl, &owner, host[0..1 :0]);
    defer impl.pending.deinit(impl.allocator);
    defer impl.stream_states.deinit(impl.allocator);
    var channel: Channel = .{ .impl = &impl };
    try std.testing.expectEqualDeep(OperationalStats{}, channel.operationalStats());
    impl.state = .running;
    impl.accepting_streams = true;
    // Drive the existing queues synchronously, without a second transport harness.
    impl.stream_wake_notify_pending = true;
    receiving_http2_impl = &impl;
    defer receiving_http2_impl = null;
    const operation = try Operation.init(&impl, "/test.Stats/Unary", "request", .{});
    defer operation.deinit();
    try std.testing.expect(try impl.enqueue(operation));
    var stats = channel.operationalStats();
    try std.testing.expectEqual(@as(u64, 1), stats.active_unary_calls);
    try std.testing.expectEqual(@as(u64, 1), stats.pending_unary_calls);
    try std.testing.expectEqual(@as(usize, 1), stats.unary_admission.retained_calls);
    try std.testing.expect(impl.pending.pop().? == operation);
    operation.endOperationalPending();
    operation.setStaticOutcome(.ok, "");
    operation.finish();
    stats = channel.operationalStats();
    try std.testing.expectEqual(@as(u64, 0), stats.active_unary_calls);
    try std.testing.expectEqual(@as(u64, 0), stats.pending_unary_calls);
    try std.testing.expectEqual(@as(u64, 1), stats.pending_unary_calls_high_water);
    try std.testing.expectEqual(@as(u64, 1), stats.terminal_ok);
    try std.testing.expectEqual(@as(usize, 1), stats.unary_admission.retained_calls);

    var handle = try channel.openStream("/test.Stats/Stream", .{}, .{
        .on_message = StreamTestCallbacks.onMessage,
        .on_terminal = StreamTestCallbacks.onTerminal,
    });
    const client_stream: *ClientStreamState = @ptrCast(@alignCast(handle.context));
    try handle.send("out", .{});
    try queueInboundMessage(client_stream, .{
        .payload = try impl.allocator.dupe(u8, "in"),
        .consumed_bytes = 7,
        .compressed = false,
    });
    stats = channel.operationalStats();
    try std.testing.expectEqual(@as(u64, 1), stats.active_streams);
    try std.testing.expectEqual(@as(u64, 8), stats.stream_outbound_bytes);
    try std.testing.expectEqual(@as(u64, 7), stats.stream_inbound_bytes);
    handle.cancel();
    terminalizeStream(client_stream, .init(.cancelled, "cancelled"));
    terminalizeStream(client_stream, .init(.unknown, "duplicate ignored"));
    releaseStreamLoopOwnership(client_stream);
    impl.markStopped();
    channel.wait();
    stats = channel.operationalStats();
    try std.testing.expectEqual(@as(u64, 0), stats.active_streams);
    try std.testing.expectEqual(@as(u64, 1), stats.terminal_cancelled);
    try std.testing.expectEqual(@as(u64, 0), stats.terminal_other);
    try std.testing.expectEqual(@as(usize, 1), stats.stream_admission.retained_streams);
    try std.testing.expectEqual(@as(u64, 8), stats.stream_outbound_bytes);
    try std.testing.expectEqual(@as(u64, 7), stats.stream_inbound_bytes);
    try std.testing.expectError(error.StreamClosed, handle.send("late", .{}));
    handle.deinit();
    stats = channel.operationalStats();
    try std.testing.expectEqual(@as(usize, 0), stats.stream_admission.retained_streams);
    try std.testing.expectEqual(@as(u64, 0), stats.stream_outbound_bytes);
    try std.testing.expectEqual(@as(u64, 0), stats.stream_inbound_bytes);
    try std.testing.expectEqual(@as(u64, 8), stats.stream_outbound_bytes_high_water);
    try std.testing.expectEqual(@as(u64, 7), stats.stream_inbound_bytes_high_water);
}

test "operational counters saturate and high water survives exact gauge release" {
    var accounting: OperationalAccounting = .{};
    const maximum = std.math.maxInt(u64);
    inline for (.{ "terminal_ok", "terminal_cancelled", "terminal_deadline_exceeded", "terminal_other", "reconnect_attempts", "reconnect_successes", "reconnect_goaway", "reconnect_transport_failure" }) |field| {
        @field(accounting.stats, field) = maximum - 1;
        accounting.increment(field);
        accounting.increment(field);
        try std.testing.expectEqual(maximum, @field(accounting.snapshot(), field));
    }
    inline for (.{ status.Code.ok, status.Code.cancelled, status.Code.deadline_exceeded, status.Code.unavailable }) |code| {
        accounting.add("active_streams", 1);
        accounting.terminal("active_streams", code);
    }
    try std.testing.expectEqual(maximum, accounting.snapshot().terminal_ok);
    try std.testing.expectEqual(maximum, accounting.snapshot().terminal_cancelled);
    try std.testing.expectEqual(maximum, accounting.snapshot().terminal_deadline_exceeded);
    try std.testing.expectEqual(maximum, accounting.snapshot().terminal_other);
    inline for (.{ "pending_unary_calls", "stream_inbound_bytes", "stream_outbound_bytes" }) |field| {
        accounting.add(field, std.math.maxInt(usize));
        accounting.subtract(field, std.math.maxInt(usize));
        accounting.add(field, 1);
        accounting.subtract(field, 1);
        try std.testing.expectEqual(@as(u64, 0), @field(accounting.snapshot(), field));
        try std.testing.expectEqual(@as(u64, std.math.maxInt(usize)), @field(accounting.snapshot(), field ++ "_high_water"));
    }
    accounting.setSocketBytes(std.math.maxInt(usize));
    accounting.setSocketBytes(0);
    try std.testing.expectEqual(@as(u64, 0), accounting.snapshot().socket_write_bytes);
    try std.testing.expectEqual(@as(u64, std.math.maxInt(usize)), accounting.snapshot().socket_write_bytes_high_water);
}

test "operational reconnect classification survives transport generation rollover" {
    var host = [_:0]u8{'x'};
    var owner: SerializedAllocator = undefined;
    var impl: Impl = undefined;
    initTestImpl(&impl, &owner, host[0..1 :0]);
    impl.connection_generation.store(std.math.maxInt(usize) - 1, .monotonic);
    const generations = [_]usize{ std.math.maxInt(usize), 0, 1, 2 };
    for (generations, 0..) |generation, subsequent_attempts| {
        // Exercise the accounting seams used at TCP submission and activation,
        // independently of the transport's intentionally wrapping I/O generation.
        _ = impl.connection_generation.fetchAdd(1, .monotonic);
        impl.recordTcpConnectAttempt();
        impl.recordConnectionActivation();
        const stats = owner.operational.snapshot();
        try std.testing.expectEqual(generation, impl.connection_generation.load(.monotonic));
        try std.testing.expectEqual(@as(u64, @intCast(subsequent_attempts)), stats.reconnect_attempts);
        try std.testing.expectEqual(@as(u64, @intCast(subsequent_attempts)), stats.reconnect_successes);
    }
}

test "handshake write failure recovers only with reconnect enabled" {
    for ([_]bool{ true, false }) |reconnect| {
        var host = [_:0]u8{'x'};
        var owner: SerializedAllocator = undefined;
        var impl: Impl = undefined;
        initTestImpl(&impl, &owner, host[0..1 :0]);
        if (reconnect) impl.reconnect_options = .{ .allow_initial_offline = true };
        impl.loop = try transport.initLoop();
        defer impl.loop.deinit();
        impl.connection_state = .handshaking;
        defer impl.writes.deinit(impl.allocator);
        defer drainWriteRequestPool(&impl);
        const bytes = try impl.allocator.dupe(u8, "handshake");
        const write = try acquireWriteRequest(&impl, bytes);
        try impl.writes.put(impl.allocator, write, {});
        impl.queued_write_bytes = bytes.len;
        _ = onWrite(write, &impl.loop, undefined, undefined, .{ .slice = bytes }, error.Canceled);
        try std.testing.expectEqual(.closing, impl.connection_state);
        try std.testing.expectEqual(reconnect, impl.reconnect_after_close);
        try std.testing.expectEqual(!reconnect, impl.stopping_on_loop);
    }
}

test "operational recovery counts post-activation TLS receive failure once" {
    var host = [_:0]u8{'x'};
    var owner: SerializedAllocator = undefined;
    var impl: Impl = undefined;
    initTestImpl(&impl, &owner, host[0..1 :0]);
    impl.reconnect_options = .{ .allow_initial_offline = true };
    impl.reconnect_backoff_ns = std.time.ns_per_s;

    // No usable transport yet: an initial handshake failure is excluded.
    impl.connection_state = .handshaking;
    handleTransportFailure(&impl, "TLS handshake failed");
    try std.testing.expectEqual(@as(u64, 0), owner.operational.snapshot().reconnect_transport_failure);

    // A queued call can already have a stream ID when the first TLS read fails.
    const operation = try Operation.init(&impl, "/test.Echo/Unary", "", .{});
    defer operation.deinit();
    defer impl.operations.deinit(impl.allocator);
    operation.stream_id = 1;
    try impl.operations.put(impl.allocator, operation.stream_id, operation);
    impl.connection_state = .active;
    impl.recordConnectionActivation();
    handleTransportFailure(&impl, "TLS handshake failed");
    try std.testing.expect(operation.done);
    try std.testing.expectEqual(status.Code.unavailable, operation.response_code);
    try std.testing.expectEqual(@as(usize, 0), impl.operations.count());
    try std.testing.expectEqual(@as(u64, 1), owner.operational.snapshot().reconnect_transport_failure);
    try std.testing.expectEqual(@as(u64, 0), owner.operational.snapshot().active_connections);
    handleTransportFailure(&impl, "duplicate transport failure");
    try std.testing.expectEqual(@as(u64, 1), owner.operational.snapshot().reconnect_transport_failure);

    // Ordinary recovery uses the same consumed gauge, with no duplicate count
    // if the failed-attempt path is reached afterwards.
    impl.connection_state = .active;
    impl.recordConnectionActivation();
    handleTransportFailure(&impl, "connection failed");
    handleTransportFailure(&impl, "duplicate failure");
    try std.testing.expectEqual(@as(u64, 2), owner.operational.snapshot().reconnect_transport_failure);
    try std.testing.expectEqual(@as(u64, 0), owner.operational.snapshot().active_connections);
}

test "unary and streaming nghttp2 peer validation covers malformed responses and RST codes" {
    const PeerData = struct {
        bytes: []const u8,
        offset: usize = 0,
        submit_trailer: bool = false,

        fn read(
            session: ?*c.nghttp2_session,
            stream_id: i32,
            buf: [*c]u8,
            len: usize,
            data_flags: ?*u32,
            source: ?*c.nghttp2_data_source,
            _: ?*anyopaque,
        ) callconv(.c) c.nghttp2_ssize {
            const self: *@This() = @ptrCast(@alignCast(source.?.*.ptr.?));
            const n = @min(len, self.bytes.len - self.offset);
            if (n != 0) @memcpy(buf[0..n], self.bytes[self.offset..][0..n]);
            self.offset += n;
            if (self.offset == self.bytes.len) {
                if (self.submit_trailer) {
                    data_flags.?.* |= c.NGHTTP2_DATA_FLAG_EOF | c.NGHTTP2_DATA_FLAG_NO_END_STREAM;
                    const tr = [_]c.nghttp2_nv{nativeHeader("grpc-status", "0")};
                    _ = c.nghttp2_submit_trailer(session, stream_id, &tr, tr.len);
                } else {
                    data_flags.?.* |= c.NGHTTP2_DATA_FLAG_EOF;
                }
            }
            return @intCast(n);
        }
    };
    const StreamCapture = struct {
        terminals: usize = 0,
        code: status.Code = .unknown,
        expected_message: ?[]const u8 = null,
        message_matches: bool = false,

        fn onMessage(_: ?*anyopaque, _: stream.ClientStream, _: []const u8, _: Compression) stream.ReceiveAction {
            return .continue_receiving;
        }
        fn onTerminal(context: ?*anyopaque, _: stream.ClientStream, result: status.Status, _: *const metadata.Metadata) void {
            const self: *@This() = @ptrCast(@alignCast(context.?));
            self.terminals += 1;
            self.code = result.code;
            if (self.expected_message) |expected| self.message_matches = std.mem.eql(u8, expected, result.message);
        }
    };

    var host = [_:0]u8{'x'};
    var serialized_allocator: SerializedAllocator = undefined;
    var impl: Impl = undefined;
    initTestImpl(&impl, &serialized_allocator, host[0..1 :0]);
    impl.async_handle = try transport.initWatcher(xev.Async);
    defer impl.async_handle.deinit();
    impl.connection_state = .active;
    impl.stream_wake_notify_pending = true;
    defer impl.operations.deinit(impl.allocator);
    defer impl.streams.deinit(impl.allocator);
    defer impl.stream_states.deinit(impl.allocator);
    defer impl.deadline_heap.deinit(impl.allocator);
    try initializeSession(&impl);
    defer c.nghttp2_session_del(impl.session);

    var callbacks: ?*c.nghttp2_session_callbacks = null;
    try std.testing.expectEqual(@as(c_int, 0), c.nghttp2_session_callbacks_new(&callbacks));
    defer c.nghttp2_session_callbacks_del(callbacks);
    var peer_options: ?*c.nghttp2_option = null;
    try std.testing.expectEqual(@as(c_int, 0), c.nghttp2_option_new(&peer_options));
    defer c.nghttp2_option_del(peer_options);
    c.nghttp2_option_set_no_http_messaging(peer_options, 1);
    var peer: ?*c.nghttp2_session = null;
    try std.testing.expectEqual(@as(c_int, 0), c.nghttp2_session_server_new2(&peer, callbacks, null, peer_options));
    defer c.nghttp2_session_del(peer);
    try std.testing.expectEqual(@as(c_int, 0), c.nghttp2_submit_settings(peer, c.NGHTTP2_FLAG_NONE, null, 0));
    try transferClientPrefaceWithUnboundedPeerSetting(impl.session, peer);

    // 1. Unary RST_STREAM error mapping and response validation failures.
    {
        for ([_]struct { rst: u32, code: status.Code }{
            .{ .rst = c.NGHTTP2_CANCEL, .code = .cancelled },
            .{ .rst = c.NGHTTP2_ENHANCE_YOUR_CALM, .code = .resource_exhausted },
            .{ .rst = c.NGHTTP2_INTERNAL_ERROR, .code = .unavailable },
        }) |case| {
            const op = try Operation.init(&impl, "/test.M/U", "", .{});
            defer op.deinit();
            try submitOperation(&impl, op);
            _ = try transferNghttp2Sessions(impl.session, peer);
            try std.testing.expectEqual(@as(c_int, 0), c.nghttp2_submit_rst_stream(peer, c.NGHTTP2_FLAG_NONE, op.stream_id, case.rst));
            _ = try transferNghttp2Sessions(peer, impl.session);
            try std.testing.expect(op.done);
            try std.testing.expectEqual(case.code, op.response_code);
        }

        // Stream closed cleanly without response headers -> missing response headers.
        {
            const op = try Operation.init(&impl, "/test.M/U", "", .{});
            defer op.deinit();
            try submitOperation(&impl, op);
            _ = try transferNghttp2Sessions(impl.session, peer);
            _ = onStreamClose(impl.session, op.stream_id, c.NGHTTP2_NO_ERROR, &impl);
            try std.testing.expect(op.done);
            try std.testing.expectEqual(status.Code.unknown, op.response_code);
            try std.testing.expectEqualStrings("missing response headers", op.response_message);
        }

        // Stream closed cleanly after empty response headers -> missing HTTP status.
        {
            const op = try Operation.init(&impl, "/test.M/U", "", .{});
            defer op.deinit();
            try submitOperation(&impl, op);
            _ = try transferNghttp2Sessions(impl.session, peer);
            var hdr_frame: c.nghttp2_frame = std.mem.zeroes(c.nghttp2_frame);
            hdr_frame.hd.type = c.NGHTTP2_HEADERS;
            hdr_frame.hd.stream_id = op.stream_id;
            hdr_frame.headers.cat = c.NGHTTP2_HCAT_RESPONSE;
            _ = onBeginHeaders(impl.session, &hdr_frame, &impl);
            _ = onStreamClose(impl.session, op.stream_id, c.NGHTTP2_NO_ERROR, &impl);
            try std.testing.expect(op.done);
            try std.testing.expectEqual(status.Code.unknown, op.response_code);
            try std.testing.expectEqualStrings("missing HTTP status", op.response_message);
        }

        const UnaryCase = struct {
            headers: []const c.nghttp2_nv,
            end_stream: u8 = c.NGHTTP2_FLAG_END_STREAM,
            data: ?[]const u8 = null,
            max_resp: usize = call.default_max_message_size,
            code: status.Code,
            message: ?[]const u8 = null,
        };
        const big_data = @as([1200]u8, @splat('r'));
        const unary_cases = [_]UnaryCase{
            .{ .headers = &.{nativeHeader(":status", "400")}, .code = .internal },
            .{ .headers = &.{nativeHeader(":status", "401")}, .code = .unauthenticated },
            .{ .headers = &.{nativeHeader(":status", "403")}, .code = .permission_denied },
            .{ .headers = &.{nativeHeader(":status", "404")}, .code = .unimplemented },
            .{ .headers = &.{nativeHeader(":status", "429")}, .code = .unavailable },
            .{ .headers = &.{nativeHeader(":status", "502")}, .code = .unavailable },
            .{ .headers = &.{nativeHeader(":status", "500")}, .code = .unknown },
            .{ .headers = &.{ nativeHeader(":status", "200"), nativeHeader("content-type", "text/plain"), nativeHeader("grpc-status", "0") }, .code = .unknown, .message = "invalid gRPC content-type" },
            .{ .headers = &.{ nativeHeader(":status", "200"), nativeHeader("content-type", "application/grpc") }, .code = .unknown, .message = "missing grpc-status" },
            .{ .headers = &.{ nativeHeader(":status", "200"), nativeHeader("content-type", "application/grpc"), nativeHeader("grpc-encoding", "br"), nativeHeader("grpc-status", "0") }, .code = .unimplemented },
            .{ .headers = &.{ nativeHeader(":status", "200"), nativeHeader("content-type", "application/grpc"), nativeHeader("x-bad-bin", "!!!"), nativeHeader("grpc-status", "0") }, .code = .internal },
            .{ .headers = &.{ nativeHeader(":status", "200"), nativeHeader("content-type", "application/grpc"), nativeHeader("grpc-status", "0") }, .end_stream = c.NGHTTP2_FLAG_NONE, .code = .internal },
            .{ .headers = &.{ nativeHeader(":status", "200"), nativeHeader("content-type", "application/grpc") }, .end_stream = c.NGHTTP2_FLAG_NONE, .data = &big_data, .max_resp = 32, .code = .resource_exhausted },
        };
        for (unary_cases) |case| {
            const op = try Operation.init(&impl, "/test.M/U", "", .{ .max_response_size = case.max_resp });
            defer op.deinit();
            try submitOperation(&impl, op);
            _ = try transferNghttp2Sessions(impl.session, peer);
            try std.testing.expectEqual(@as(c_int, 0), c.nghttp2_submit_headers(peer, case.end_stream, op.stream_id, null, case.headers.ptr, case.headers.len, null));
            var pd = PeerData{ .bytes = case.data orelse "", .submit_trailer = true };
            if (case.data != null) {
                var prov = c.nghttp2_data_provider2{ .source = .{ .ptr = &pd }, .read_callback = PeerData.read };
                try std.testing.expectEqual(@as(c_int, 0), c.nghttp2_submit_data2(peer, c.NGHTTP2_FLAG_NONE, op.stream_id, &prov));
            }
            _ = try transferNghttp2Sessions(peer, impl.session);
            _ = try transferNghttp2Sessions(impl.session, peer);
            try std.testing.expect(op.done);
            try std.testing.expectEqual(case.code, op.response_code);
            if (case.message) |expected| try std.testing.expectEqualStrings(expected, op.response_message);
        }
    }

    // 2. ClientStream response validation, onDataChunk errors, and ResponseHeadersTooLarge.
    {
        const gzip_big = try frame.encodeWithCompression(std.testing.allocator, &@as([64]u8, @splat('g')), .gzip);
        defer std.testing.allocator.free(gzip_big);
        const bad_gzip_frame = "\x01\x00\x00\x00\x08not-gzip";
        const over_inbound = @as([200]u8, @splat('q'));

        const StreamCase = struct {
            headers: ?[]const c.nghttp2_nv,
            empty_headers: bool = false,
            end_stream: u8 = c.NGHTTP2_FLAG_END_STREAM,
            data: ?[]const u8 = null,
            max_hdr: u32 = 64 * 1024,
            code: status.Code,
            message: ?[]const u8 = null,
        };
        const large_hdr = @as([512]u8, @splat('x'));
        const stream_cases = [_]StreamCase{
            .{ .headers = null, .code = .unknown, .message = "missing response headers" },
            .{ .headers = null, .empty_headers = true, .code = .unknown, .message = "missing HTTP status" },
            .{ .headers = &.{nativeHeader(":status", "503")}, .code = .unavailable },
            .{ .headers = &.{ nativeHeader(":status", "200"), nativeHeader("content-type", "text/plain"), nativeHeader("grpc-status", "0") }, .code = .unknown, .message = "invalid gRPC content-type" },
            .{ .headers = &.{ nativeHeader(":status", "200"), nativeHeader("content-type", "application/grpc") }, .code = .unknown, .message = "missing grpc-status" },
            .{ .headers = &.{ nativeHeader(":status", "200"), nativeHeader("content-type", "application/grpc"), nativeHeader("grpc-encoding", "br"), nativeHeader("grpc-status", "0") }, .code = .unimplemented },
            .{ .headers = &.{ nativeHeader(":status", "200"), nativeHeader("content-type", "application/grpc"), nativeHeader("x-bad-bin", "!!!"), nativeHeader("grpc-status", "0") }, .code = .internal },
            .{ .headers = &.{ nativeHeader(":status", "200"), nativeHeader("content-type", "application/grpc"), nativeHeader("grpc-status", "0") }, .end_stream = c.NGHTTP2_FLAG_NONE, .code = .internal },
            .{ .headers = &.{ nativeHeader(":status", "200"), nativeHeader("content-type", "application/grpc"), nativeHeader("x-big", &large_hdr), nativeHeader("grpc-status", "0") }, .max_hdr = 300, .code = .resource_exhausted },
            .{ .headers = &.{ nativeHeader(":status", "200"), nativeHeader("content-type", "application/grpc") }, .end_stream = c.NGHTTP2_FLAG_NONE, .data = &over_inbound, .code = .resource_exhausted },
            .{ .headers = &.{ nativeHeader(":status", "200"), nativeHeader("content-type", "application/grpc"), nativeHeader("grpc-encoding", "gzip") }, .end_stream = c.NGHTTP2_FLAG_NONE, .data = gzip_big, .code = .resource_exhausted },
            .{ .headers = &.{ nativeHeader(":status", "200"), nativeHeader("content-type", "application/grpc"), nativeHeader("grpc-encoding", "gzip") }, .end_stream = c.NGHTTP2_FLAG_NONE, .data = bad_gzip_frame, .code = .internal },
        };
        for (stream_cases) |case| {
            impl.max_response_header_list_size = case.max_hdr;
            var cap = StreamCapture{ .expected_message = case.message };
            const cs = try ClientStreamState.init(&impl, "/test.M/S", .{ .limits = .{
                .max_message_size = 32,
                .max_inbound_buffer_size = 64,
                .max_outbound_buffer_size = 128,
            } }, .{
                .context = &cap,
                .on_message = StreamCapture.onMessage,
                .on_terminal = StreamCapture.onTerminal,
            });
            var handle = cs.handle();
            defer {
                _ = impl.streams.remove(cs.stream_id);
                if (cs.loop_owned) releaseStreamLoopOwnership(cs);
                handle.deinit();
            }
            try impl.stream_states.put(impl.allocator, cs, {});
            try submitClientStream(&impl, cs);
            try handle.closeSend();
            try processClientStreamCommands(cs);
            _ = try transferNghttp2Sessions(impl.session, peer);

            if (case.headers) |hdrs| {
                try std.testing.expectEqual(@as(c_int, 0), c.nghttp2_submit_headers(peer, case.end_stream, cs.stream_id, null, hdrs.ptr, hdrs.len, null));
                var pd = PeerData{ .bytes = case.data orelse "" };
                if (case.data != null) {
                    var prov = c.nghttp2_data_provider2{ .source = .{ .ptr = &pd }, .read_callback = PeerData.read };
                    try std.testing.expectEqual(@as(c_int, 0), c.nghttp2_submit_data2(peer, c.NGHTTP2_FLAG_NONE, cs.stream_id, &prov));
                }
                _ = try transferNghttp2Sessions(peer, impl.session);
                _ = try transferNghttp2Sessions(impl.session, peer);
            } else {
                if (case.empty_headers) {
                    var hdr_frame: c.nghttp2_frame = std.mem.zeroes(c.nghttp2_frame);
                    hdr_frame.hd.type = c.NGHTTP2_HEADERS;
                    hdr_frame.hd.stream_id = cs.stream_id;
                    hdr_frame.headers.cat = c.NGHTTP2_HCAT_RESPONSE;
                    _ = onBeginHeaders(impl.session, &hdr_frame, &impl);
                }
                _ = onStreamClose(impl.session, cs.stream_id, c.NGHTTP2_NO_ERROR, &impl);
            }
            try std.testing.expectEqual(@as(usize, 1), cap.terminals);
            try std.testing.expectEqual(case.code, cap.code);
            if (case.message != null) try std.testing.expect(cap.message_matches);
        }

        // 3. terminalizeStreamsForGoAway cleans pending (stream_id < 0) streams too.
        var cap = StreamCapture{};
        const pending_cs = try ClientStreamState.init(&impl, "/test.M/Pending", .{}, .{
            .context = &cap,
            .on_message = StreamCapture.onMessage,
            .on_terminal = StreamCapture.onTerminal,
        });
        var pending_handle = pending_cs.handle();
        defer pending_handle.deinit();
        try impl.stream_states.put(impl.allocator, pending_cs, {});
        try std.testing.expect(terminalizeStreamsForGoAway(&impl, 1));
        try std.testing.expectEqual(@as(usize, 1), cap.terminals);
        try std.testing.expectEqual(status.Code.unavailable, cap.code);
    }
}

test "client stream end-to-end resumeReceive, backpressure on_writable, and request metadata" {
    const server = @import("server.zig");
    const service = @import("service.zig");

    const SrvState = struct {
        call: ?stream.ServerCall = null,
        started: std.atomic.Value(bool) = .init(false),
        saw_meta: std.atomic.Value(bool) = .init(false),
        received: usize = 0,

        fn onStartPause(ud: ?*anyopaque, s: stream.ServerStream, ctx: *service.ServerContext) !void {
            const self: *@This() = @ptrCast(@alignCast(ud.?));
            self.saw_meta.store(std.mem.eql(u8, ctx.request_metadata.getFirst("x-cli") orelse "", "yes"), .release);
            var c_handle = try s.retain();
            defer c_handle.deinit();
            try c_handle.send("m1", .{});
            try c_handle.send("m2", .{});
            try c_handle.send("m3", .{});
            try c_handle.finish(.ok, &.{});
        }
        fn onStartBp(ud: ?*anyopaque, s: stream.ServerStream, _: *service.ServerContext) !void {
            const self: *@This() = @ptrCast(@alignCast(ud.?));
            self.call = try s.retain();
            self.started.store(true, .release);
        }
        fn onMsg(_: ?*anyopaque, _: stream.ServerStream, _: *service.ServerContext, _: []const u8, _: Compression) !stream.ReceiveAction {
            return .continue_receiving;
        }
        fn onMsgBp(ud: ?*anyopaque, s: stream.ServerStream, _: *service.ServerContext, _: []const u8, _: Compression) !stream.ReceiveAction {
            const self: *@This() = @ptrCast(@alignCast(ud.?));
            self.received += 1;
            if (self.received != 1) return .continue_receiving;
            try s.send("paused", .{});
            return .pause;
        }
        fn onEnd(_: ?*anyopaque, _: stream.ServerStream, _: *service.ServerContext) !void {}
        fn onEndBp(ud: ?*anyopaque, s: stream.ServerStream, _: *service.ServerContext) !void {
            const self: *@This() = @ptrCast(@alignCast(ud.?));
            try std.testing.expectEqual(@as(usize, 3), self.received);
            try s.finish(.ok);
        }
    };

    const timeout_ns = 2 * std.time.ns_per_s;
    const chunk = @as([32]u8, @splat('w'));
    var srv = try server.Server.init(std.testing.allocator, .{ .initial_stream_window_size = chunk.len + frame.header_size });
    defer srv.deinit();
    var pause_srv: SrvState = .{};
    var bp_srv: SrvState = .{};
    defer {
        // Join on_start even if the test times out before it publishes the call.
        srv.shutdown();
        srv.wait();
        if (bp_srv.call) |*retained| retained.deinit();
    }

    try srv.registerStream("/test.S/Pause", .{
        .context = &pause_srv,
        .on_start = SrvState.onStartPause,
        .on_message = SrvState.onMsg,
        .on_remote_end = SrvState.onEnd,
    });
    try srv.registerStream("/test.S/Bp", .{
        .context = &bp_srv,
        .on_start = SrvState.onStartBp,
        .on_message = SrvState.onMsgBp,
        .on_remote_end = SrvState.onEndBp,
    });
    try srv.start();

    var target_buf: [32]u8 = undefined;
    const target = try std.fmt.bufPrint(&target_buf, "127.0.0.1:{d}", .{try srv.port()});
    var ch = try Channel.init(std.testing.allocator, target, .{});
    defer ch.deinit();

    const CliCap = struct {
        msgs: std.atomic.Value(usize) = .init(0),
        first_received: std.atomic.Value(bool) = .init(false),
        writable: std.atomic.Value(bool) = .init(false),
        done: std.atomic.Value(bool) = .init(false),
        code: status.Code = .unknown,
        pause_first: bool = false,

        fn onMsg(ud: ?*anyopaque, _: stream.ClientStream, _: []const u8, _: Compression) stream.ReceiveAction {
            const self: *@This() = @ptrCast(@alignCast(ud.?));
            const prev = self.msgs.fetchAdd(1, .acq_rel);
            if (prev == 0) self.first_received.store(true, .release);
            return if (self.pause_first and prev == 0) .pause else .continue_receiving;
        }
        fn onWritable(ud: ?*anyopaque, _: stream.ClientStream) void {
            const self: *@This() = @ptrCast(@alignCast(ud.?));
            self.writable.store(true, .release);
        }
        fn onTerm(ud: ?*anyopaque, _: stream.ClientStream, s: status.Status, _: *const metadata.Metadata) void {
            const self: *@This() = @ptrCast(@alignCast(ud.?));
            self.code = s.code;
            self.done.store(true, .release);
        }
    };

    // 1. Paused receive + resumeReceive + request_metadata.
    {
        var cap = CliCap{ .pause_first = true };
        var cs = try ch.openStream("/test.S/Pause", .{
            .metadata = &.{.{ .key = "x-cli", .value = "yes" }},
        }, .{
            .context = &cap,
            .on_message = CliCap.onMsg,
            .on_terminal = CliCap.onTerm,
        });
        defer cs.deinit();
        try cs.closeSend();
        try std.testing.expect(waitForTestFlag(&cap.first_received, timeout_ns));
        try std.testing.expectEqual(@as(usize, 1), cap.msgs.load(.acquire));
        try cs.resumeReceive();
        try std.testing.expect(waitForTestFlag(&cap.done, timeout_ns));
        try std.testing.expectEqual(@as(usize, 3), cap.msgs.load(.acquire));
        try std.testing.expectEqual(status.Code.ok, cap.code);
        try std.testing.expect(pause_srv.saw_meta.load(.acquire));
    }

    // 2. Outbound backpressure WouldBlock -> peer resumeReceive -> on_writable.
    {
        var cap = CliCap{};
        var cs = try ch.openStream("/test.S/Bp", .{
            .limits = .{
                .max_message_size = chunk.len,
                .max_outbound_buffer_size = chunk.len + frame.header_size,
            },
        }, .{
            .context = &cap,
            .on_message = CliCap.onMsg,
            .on_writable = CliCap.onWritable,
            .on_terminal = CliCap.onTerm,
        });
        defer cs.deinit();

        try std.testing.expect(waitForTestFlag(&bp_srv.started, timeout_ns));
        // The first frame consumes the peer's entire window. Wait for its reply
        // so the next frame cannot leave the send buffer until the peer resumes.
        try cs.send(&chunk, .{});
        try std.testing.expect(waitForTestFlag(&cap.first_received, timeout_ns));
        try cs.send(&chunk, .{});
        try std.testing.expectError(error.WouldBlock, cs.send(&chunk, .{}));
        try std.testing.expect(!cap.writable.load(.acquire));
        try bp_srv.call.?.resumeReceive();
        try std.testing.expect(waitForTestFlag(&cap.writable, timeout_ns));
        try cs.send(&chunk, .{});
        try cs.closeSend();
        try std.testing.expect(waitForTestFlag(&cap.done, timeout_ns));
        try std.testing.expectEqual(status.Code.ok, cap.code);
    }
}

test "pre-submission unary/stream wakes, stop cleanup, and connection failure reconnect" {
    const Cancellation = @import("cancellation.zig").Cancellation;
    const StreamCap = struct {
        codes: [4]status.Code = @splat(.ok),
        count: usize = 0,
        fn onMsg(_: ?*anyopaque, _: stream.ClientStream, _: []const u8, _: Compression) stream.ReceiveAction {
            return .continue_receiving;
        }
        fn onTerm(ud: ?*anyopaque, _: stream.ClientStream, s: status.Status, _: *const metadata.Metadata) void {
            const self: *@This() = @ptrCast(@alignCast(ud.?));
            self.codes[self.count] = s.code;
            self.count += 1;
        }
    };

    var host = [_:0]u8{'x'};
    var owner: SerializedAllocator = undefined;
    var impl: Impl = undefined;
    initTestImpl(&impl, &owner, host[0..1 :0]);
    impl.loop = try transport.initLoop();
    defer impl.loop.deinit();
    impl.async_handle = try transport.initWatcher(xev.Async);
    defer impl.async_handle.deinit();
    impl.deadline_timer = try transport.initWatcher(xev.Timer);
    defer impl.deadline_timer.deinit();
    impl.reconnect_options = .{ .allow_initial_offline = true };
    impl.reconnect_backoff_ns = std.time.ns_per_s;
    impl.stream_wake_notify_pending = true;
    defer {
        if (impl.session) |s| c.nghttp2_session_del(s);
        impl.operations.deinit(impl.allocator);
        impl.streams.deinit(impl.allocator);
        impl.stream_states.deinit(impl.allocator);
        impl.deadline_heap.deinit(impl.allocator);
        impl.pending.deinit(impl.allocator);
    }

    // 1. processPending with pre-cancelled waiting operation.
    impl.connection_state = .active;
    try initializeSession(&impl);
    while (true) {
        var bytes: [*c]const u8 = null;
        const len = c.nghttp2_session_mem_send2(impl.session, &bytes);
        try std.testing.expect(len >= 0);
        if (len == 0) break;
    }
    var cancel_obj = try Cancellation.init(std.testing.allocator);
    defer cancel_obj.deinit();
    const op_cancel = try Operation.init(&impl, "/test.M/Cancel", "", .{ .cancellation = &cancel_obj });
    defer op_cancel.deinit();
    cancel_obj.cancel();
    appendWaitingOperation(&impl, op_cancel);
    processPending(&impl);
    try std.testing.expect(op_cancel.done);
    try std.testing.expectEqual(status.Code.cancelled, op_cancel.response_code);

    // 2. processStreamWakes with pre-cancelled, expired deadline, and inactive connection.
    var cap = StreamCap{};
    const cs1 = try ClientStreamState.init(&impl, "/test.M/S1", .{}, .{ .context = &cap, .on_message = StreamCap.onMsg, .on_terminal = StreamCap.onTerm });
    var h1 = cs1.handle();
    defer h1.deinit();
    cs1.cancel_requested = true;
    try impl.stream_states.put(impl.allocator, cs1, {});
    wakeClientStreamLocked(cs1);

    const cs2 = try ClientStreamState.init(&impl, "/test.M/S2", .{ .timeout_ns = 1 }, .{ .context = &cap, .on_message = StreamCap.onMsg, .on_terminal = StreamCap.onTerm });
    var h2 = cs2.handle();
    defer h2.deinit();
    cs2.deadline_ns = 1;
    try impl.stream_states.put(impl.allocator, cs2, {});
    wakeClientStreamLocked(cs2);

    processStreamWakes(&impl);

    impl.connection_state = .backing_off;
    const cs3 = try ClientStreamState.init(&impl, "/test.M/S3", .{}, .{ .context = &cap, .on_message = StreamCap.onMsg, .on_terminal = StreamCap.onTerm });
    var h3 = cs3.handle();
    defer h3.deinit();
    try impl.stream_states.put(impl.allocator, cs3, {});
    wakeClientStreamLocked(cs3);
    processStreamWakes(&impl);

    try std.testing.expectEqual(@as(usize, 3), cap.count);
    try std.testing.expectEqual(status.Code.cancelled, cap.codes[0]);
    try std.testing.expectEqual(status.Code.deadline_exceeded, cap.codes[1]);
    try std.testing.expectEqual(status.Code.unavailable, cap.codes[2]);

    // 3. A failed connection attempt schedules a reconnect.
    impl.connection_state = .connecting;
    scheduleReconnect(&impl, "connection failed");
    try std.testing.expectEqual(ConnectionState.backing_off, impl.connection_state);

    // 4. beginStop cleans waiting operations and pending stream_states.
    const op_stop = try Operation.init(&impl, "/test.M/Stop", "", .{});
    defer op_stop.deinit();
    appendWaitingOperation(&impl, op_stop);
    const cs4 = try ClientStreamState.init(&impl, "/test.M/S4", .{}, .{ .context = &cap, .on_message = StreamCap.onMsg, .on_terminal = StreamCap.onTerm });
    var h4 = cs4.handle();
    defer h4.deinit();
    try impl.stream_states.put(impl.allocator, cs4, {});

    beginStop(&impl, "stop test");
    try impl.loop.run(.until_done);
    try std.testing.expect(op_stop.done);
    try std.testing.expectEqual(status.Code.unavailable, op_stop.response_code);
    try std.testing.expectEqual(@as(usize, 4), cap.count);
    try std.testing.expectEqual(status.Code.unavailable, cap.codes[3]);
}
