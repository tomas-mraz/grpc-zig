const std = @import("std");
const builtin = @import("builtin");

const is_windows = builtin.os.tag == .windows;
const is_darwin = builtin.os.tag.isDarwin();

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

/// std.posix.setsockopt takes EINVAL for a programming error, but macOS returns it
/// for every option of a connection the peer has already closed.
fn setPosixOption(fd: std.posix.fd_t, level: i32, name: u32, enabled: c_int) !void {
    const bytes = std.mem.asBytes(&enabled);
    const rc = std.posix.system.setsockopt(fd, level, name, bytes.ptr, @intCast(bytes.len));
    if (std.posix.errno(rc) != .SUCCESS) return error.SetSocketOptionFailed;
}

pub fn enableIpv6Only(fd: std.posix.fd_t) !void {
    const enabled: c_int = 1;
    if (is_windows) return setWindowsOption(fd, winsock.IPPROTO_IPV6, winsock.IPV6_V6ONLY, enabled);
    try setPosixOption(fd, std.posix.IPPROTO.IPV6, std.posix.IPV6.V6ONLY, enabled);
}

pub fn enableTcpNoDelay(fd: std.posix.fd_t) !void {
    const enabled: c_int = 1;
    if (is_windows) return setWindowsOption(fd, winsock.IPPROTO_TCP, winsock.TCP_NODELAY, enabled);
    try setPosixOption(fd, std.posix.IPPROTO.TCP, std.posix.TCP.NODELAY, enabled);
}

/// A write to a connection closed by the peer raises SIGPIPE, which ends the
/// process by default. Linux avoids it per write (MSG_NOSIGNAL), macOS has only
/// this option of the socket. Nothing to do elsewhere.
pub fn disableSigpipe(fd: std.posix.fd_t) !void {
    if (comptime !is_darwin) return;
    try setPosixOption(fd, std.posix.SOL.SOCKET, std.posix.SO.NOSIGPIPE, 1);
}

/// Windows has no SO_REUSEPORT, so multi-reactor servers are unsupported there.
pub fn enableReusePort(fd: std.posix.fd_t) !void {
    if (is_windows) return error.ReusePortUnsupported;
    const enabled: c_int = 1;
    try setPosixOption(fd, std.posix.SOL.SOCKET, std.posix.SO.REUSEPORT, enabled);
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
    // Darwin returns the bit of the option instead of 1.
    try std.testing.expect(enabled != 0);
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
    // Darwin returns the bit of the option instead of 1.
    try std.testing.expect(enabled != 0);
}

test "disable SIGPIPE" {
    if (comptime !is_darwin) return error.SkipZigTest;
    const address = try std.Io.net.IpAddress.parseIp4("127.0.0.1", 0);
    var listener = try address.listen(std.testing.io, .{});
    defer listener.deinit(std.testing.io);

    try disableSigpipe(listener.socket.handle);
    var enabled: c_int = 0;
    var length: std.posix.socklen_t = @sizeOf(c_int);
    const rc = std.posix.system.getsockopt(
        listener.socket.handle,
        std.posix.SOL.SOCKET,
        std.posix.SO.NOSIGPIPE,
        @ptrCast(&enabled),
        &length,
    );
    try std.testing.expectEqual(std.posix.E.SUCCESS, std.posix.errno(rc));
    try std.testing.expect(enabled != 0);
}
