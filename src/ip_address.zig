const std = @import("std");
const net = std.Io.net;

/// Numeric literals only, without zone IDs. std's IPv6 parser rejects valid forms such as
/// `::ffff:7f00:1` and `64:ff9b::192.0.2.1`, hence the parser below.
pub fn parse(host: []const u8, port: u16) !net.IpAddress {
    if (std.mem.indexOfScalar(u8, host, ':') == null)
        return net.IpAddress.parseIp4(host, port);
    return .{ .ip6 = .{ .bytes = try parseIp6(host), .port = port } };
}

/// The RFC 4291 text forms: eight groups, one `::` in place of at least one zero group, and
/// an IPv4 address in place of the last two groups.
fn parseIp6(host: []const u8) error{InvalidAddress}![16]u8 {
    const gap = std.mem.indexOf(u8, host, "::") orelse {
        var bytes: [16]u8 = undefined;
        if (try parseGroups(host, &bytes, true) != bytes.len) return error.InvalidAddress;
        return bytes;
    };
    var head: [16]u8 = undefined;
    var tail: [16]u8 = undefined;
    const head_len = try parseGroups(host[0..gap], &head, false);
    const tail_len = try parseGroups(host[gap + 2 ..], &tail, true);
    if (head_len + tail_len > 14) return error.InvalidAddress;
    var bytes: [16]u8 = @splat(0);
    @memcpy(bytes[0..head_len], head[0..head_len]);
    @memcpy(bytes[16 - tail_len ..], tail[0..tail_len]);
    return bytes;
}

/// Returns the number of bytes written; empty text has no groups.
fn parseGroups(text: []const u8, out: *[16]u8, allow_ip4: bool) error{InvalidAddress}!usize {
    if (text.len == 0) return 0;
    var len: usize = 0;
    var groups = std.mem.splitScalar(u8, text, ':');
    while (groups.next()) |group| {
        if (std.mem.indexOfScalar(u8, group, '.') != null) {
            if (!allow_ip4 or groups.peek() != null or len + 4 > out.len) return error.InvalidAddress;
            const ip4 = net.Ip4Address.parse(group, 0) catch return error.InvalidAddress;
            out[len..][0..4].* = ip4.bytes;
            return len + 4;
        }
        if (group.len == 0 or group.len > 4 or len + 2 > out.len) return error.InvalidAddress;
        // parseInt would also take a sign and underscores.
        for (group) |char| if (!std.ascii.isHex(char)) return error.InvalidAddress;
        std.mem.writeInt(u16, out[len..][0..2], std.fmt.parseInt(u16, group, 16) catch unreachable, .big);
        len += 2;
    }
    return len;
}

test "numeric address literals" {
    const cases = [_]struct { []const u8, [16]u8 }{
        .{ "::", @splat(0) },
        .{ "::1", @as([15]u8, @splat(0)) ++ .{1} },
        .{ "1::", .{ 0, 1 } ++ @as([14]u8, @splat(0)) },
        .{ "0000:0000:0000:0000:0000:0000:0000:0001", @as([15]u8, @splat(0)) ++ .{1} },
        .{ "2001:DB8::a:1", .{ 0x20, 0x01, 0x0d, 0xb8 } ++ @as([8]u8, @splat(0)) ++ .{ 0, 0xa, 0, 1 } },
        .{ "1:2:3:4:5:6:7::", .{ 0, 1, 0, 2, 0, 3, 0, 4, 0, 5, 0, 6, 0, 7, 0, 0 } },
        .{ "1:2:3:4:5:6:7:8", .{ 0, 1, 0, 2, 0, 3, 0, 4, 0, 5, 0, 6, 0, 7, 0, 8 } },
        .{ "1:2:3:4:5:6:192.0.2.1", .{ 0, 1, 0, 2, 0, 3, 0, 4, 0, 5, 0, 6, 192, 0, 2, 1 } },
        .{ "::ffff:127.0.0.1", @as([10]u8, @splat(0)) ++ .{ 0xff, 0xff, 127, 0, 0, 1 } },
        .{ "::ffff:7f00:1", @as([10]u8, @splat(0)) ++ .{ 0xff, 0xff, 127, 0, 0, 1 } },
        .{ "64:ff9b::192.0.2.1", .{ 0, 0x64, 0xff, 0x9b } ++ @as([8]u8, @splat(0)) ++ .{ 192, 0, 2, 1 } },
    };
    for (cases) |case| {
        const address = try parse(case[0], 443);
        try std.testing.expectEqual(case[1], address.ip6.bytes);
        try std.testing.expectEqual(@as(u16, 443), address.ip6.port);
    }
    try std.testing.expectEqual([4]u8{ 127, 0, 0, 1 }, (try parse("127.0.0.1", 1)).ip4.bytes);
    for ([_][]const u8{
        ":",                 ":::",              "1::2::3",           ":1",
        "1:",                ":1::",             "1::2:",             "1:2:3:4:5:6:7",
        "1:2:3:4:5:6:7:8:9", "1:2:3:4:5:6:7::8", "::1:2:3:4:5:6:7:8", "12345::",
        "g::",               "+1::",             "1_0::",             "fe80::1%1",
        "fe80::1%eth0",      "[::1]",            "::1\x00",           "::1.2.3",
        "::1.2.3.256",       "1.2.3.4::",        "::1.2.3.4:5",       "1:2:3:4:5:6:7:1.2.3.4",
        " ::1",
    }) |invalid| {
        try std.testing.expectError(error.InvalidAddress, parse(invalid, 0));
    }
    for ([_][]const u8{ "", "localhost", "1.2.3", "1.2.3.4.5" }) |invalid| {
        try std.testing.expect(std.meta.isError(parse(invalid, 0)));
    }
}
