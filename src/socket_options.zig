const std = @import("std");
const builtin = @import("builtin");

const is_windows = builtin.os.tag == .windows;

/// Winsock values and setsockopt: Zig 0.17 std no longer provides them, and
/// std.posix.setsockopt is unavailable on Windows.
const winsock = struct {
    const IPPROTO_TCP: i32 = 6;
    const IPPROTO_IPV6: i32 = 41;
    const TCP_NODELAY: i32 = 1;
    const IPV6_V6ONLY: i32 = 27;
    const SOCKET_ERROR: i32 = -1;

    extern "ws2_32" fn setsockopt(
        s: std.os.windows.HANDLE,
        level: i32,
        optname: i32,
        optval: [*]const u8,
        optlen: i32,
    ) callconv(.winapi) i32;
};

fn setWindowsOption(fd: std.posix.fd_t, level: i32, name: i32, enabled: c_int) !void {
    const bytes = std.mem.asBytes(&enabled);
    if (winsock.setsockopt(fd, level, name, bytes.ptr, @intCast(bytes.len)) == winsock.SOCKET_ERROR)
        return error.SetSocketOptionFailed;
}

pub fn enableIpv6Only(fd: std.posix.fd_t) !void {
    const enabled: c_int = 1;
    if (is_windows) return setWindowsOption(fd, winsock.IPPROTO_IPV6, winsock.IPV6_V6ONLY, enabled);
    try std.posix.setsockopt(fd, std.posix.IPPROTO.IPV6, std.posix.IPV6.V6ONLY, std.mem.asBytes(&enabled));
}

pub fn enableTcpNoDelay(fd: std.posix.fd_t) !void {
    const enabled: c_int = 1;
    if (is_windows) return setWindowsOption(fd, winsock.IPPROTO_TCP, winsock.TCP_NODELAY, enabled);
    try std.posix.setsockopt(
        fd,
        std.posix.IPPROTO.TCP,
        std.posix.TCP.NODELAY,
        std.mem.asBytes(&enabled),
    );
}

/// Windows has no SO_REUSEPORT, so multi-reactor servers are unsupported there.
pub fn enableReusePort(fd: std.posix.fd_t) !void {
    if (is_windows) return error.ReusePortUnsupported;
    const enabled: c_int = 1;
    try std.posix.setsockopt(
        fd,
        std.posix.SOL.SOCKET,
        std.posix.SO.REUSEPORT,
        std.mem.asBytes(&enabled),
    );
}

test "enable TCP_NODELAY" {
    const address = try std.Io.net.IpAddress.parseIp4("127.0.0.1", 0);
    var listener = try address.listen(std.testing.io, .{});
    defer listener.deinit(std.testing.io);

    try enableTcpNoDelay(listener.socket.handle);
    var enabled: c_int = 0;
    var length: std.posix.socklen_t = @sizeOf(c_int);
    const rc = std.posix.system.getsockopt(
        listener.socket.handle,
        std.posix.IPPROTO.TCP,
        std.posix.TCP.NODELAY,
        @ptrCast(&enabled),
        &length,
    );
    try std.testing.expectEqual(std.posix.E.SUCCESS, std.posix.errno(rc));
    try std.testing.expectEqual(@as(c_int, 1), enabled);
}

test "enable SO_REUSEPORT" {
    const address = try std.Io.net.IpAddress.parseIp4("127.0.0.1", 0);
    var listener = try address.listen(std.testing.io, .{});
    defer listener.deinit(std.testing.io);

    try enableReusePort(listener.socket.handle);
    var enabled: c_int = 0;
    var length: std.posix.socklen_t = @sizeOf(c_int);
    const rc = std.posix.system.getsockopt(
        listener.socket.handle,
        std.posix.SOL.SOCKET,
        std.posix.SO.REUSEPORT,
        @ptrCast(&enabled),
        &length,
    );
    try std.testing.expectEqual(std.posix.E.SUCCESS, std.posix.errno(rc));
    try std.testing.expectEqual(@as(c_int, 1), enabled);
}
