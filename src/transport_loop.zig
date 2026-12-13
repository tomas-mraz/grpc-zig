const std = @import("std");
const lib = @import("xev");

// Keep the transport's selection independent of applications using grpc.xev.Dynamic.
// Only Linux has a choice; with a single candidate (Windows: IOCP, Android: epoll, apps
// may not use io_uring) this is libxev's static API and there is nothing to select.
pub const api = lib.ScopedXev(lib.Backend.candidates(), @This());
const dynamic = api.dynamic;
var selected: std.atomic.Value(bool) = .init(false);
var selection_mutex: std.Io.Mutex = .init;

fn selectBackend() void {
    if (comptime !dynamic) return;
    if (selected.load(.acquire)) return;
    const io = std.Io.Threaded.global_single_threaded.io();
    selection_mutex.lockUncancelable(io);
    defer selection_mutex.unlock(io);
    if (selected.load(.monotonic)) return;
    api.backend = switch (@import("grpc_lite_options").io_uring) {
        .auto => if (lib.backend == .io_uring and ringAvailable()) .io_uring else .epoll,
        .true => .io_uring,
        .false => .epoll,
    };
    selected.store(true, .release);
}

fn ringAvailable() bool {
    var ring = std.os.linux.IoUring.init(256, 0) catch return false;
    defer ring.deinit();
    const linux = std.os.linux;
    var probe = std.mem.zeroes(linux.io_uring_probe);
    if (linux.errno(linux.io_uring_register(ring.fd, .REGISTER_PROBE, &probe, probe.ops.len)) != .SUCCESS) return false;
    for ([_]linux.IORING_OP{ .ACCEPT, .CONNECT, .CLOSE, .POLL_ADD, .SEND, .RECV, .ASYNC_CANCEL, .TIMEOUT, .TIMEOUT_REMOVE }) |op| {
        if (!probe.is_supported(op)) return false;
    }
    // Seccomp can allow setup and registration while denying enter.
    const entered = linux.io_uring_enter(ring.fd, 0, 0, 0, null);
    return linux.errno(entered) == .SUCCESS;
}

pub fn initLoop() !api.Loop {
    selectBackend();
    return api.Loop.init(.{});
}

pub fn initWatcher(comptime T: type) !T {
    selectBackend();
    return T.init();
}

pub fn initTcp(address: std.Io.net.IpAddress) !api.TCP {
    selectBackend();
    return api.TCP.init(address);
}

/// The static API has the descriptor as a field, the dynamic one as a method.
pub fn tcpFd(tcp: api.TCP) std.posix.fd_t {
    return if (comptime dynamic) tcp.fd() else tcp.fd;
}

pub fn asyncFd(handle: *api.Async) *std.posix.fd_t {
    if (comptime !dynamic) return &handle.fd;
    switch (api.backend) {
        inline else => |tag| return &@field(handle.backend, @tagName(tag)).fd,
    }
}

pub fn cancel(
    loop: *api.Loop,
    target: *api.Completion,
    completion: *api.Completion,
    comptime T: type,
    data: *T,
    comptime cb: fn (?*T, *api.Loop, *api.Completion, api.CancelError!void) api.CallbackAction,
) void {
    if (comptime !dynamic) return loop.cancel(target, completion, T, data, cb);
    switch (api.backend) {
        inline else => |tag| {
            const native = comptime api.superset(tag).Api();
            completion.ensureTag(tag);
            target.ensureTag(tag);
            @field(loop.backend, @tagName(tag)).cancel(&@field(target.value, @tagName(tag)), &@field(completion.value, @tagName(tag)), T, data, struct {
                fn done(ud: ?*T, l: *native.Loop, c: *native.Completion, r: native.CancelError!void) api.CallbackAction {
                    const lu: *api.Loop.Union = @fieldParentPtr(@tagName(tag), l);
                    const cu: *api.Completion.Union = @fieldParentPtr(@tagName(tag), c);
                    return cb(ud, @fieldParentPtr("backend", lu), @fieldParentPtr("value", cu), r);
                }
            }.done);
        },
    }
}

// Keep queued completions addressable for cancellation across partial writes.
const Shared = lib.stream.Shared(api);
pub const WriteQueue = Shared.WriteQueue;
pub const WriteRequest = Shared.WriteRequest;

pub fn queueWrite(
    tcp: api.TCP,
    loop: *api.Loop,
    queue: *WriteQueue,
    req: *WriteRequest,
    bytes: []const u8,
    comptime T: type,
    data: *T,
    comptime cb: fn (?*T, *api.Loop, *api.Completion, api.TCP, api.WriteBuffer, api.WriteError!usize) api.CallbackAction,
) void {
    const Handler = struct {
        fn write(q: *WriteQueue, l: *api.Loop, socket: api.TCP, remaining: []const u8) void {
            socket.write(l, &q.head.?.completion, .{ .slice = remaining }, WriteQueue, q, done);
        }

        fn done(q_: ?*WriteQueue, l: *api.Loop, c: *api.Completion, socket: api.TCP, part: api.WriteBuffer, result: api.WriteError!usize) api.CallbackAction {
            const q = q_.?;
            if (result) |n| {
                if (n < part.slice.len) {
                    write(q, l, socket, part.slice[n..]);
                    return .disarm;
                }
            } else |_| {}
            const finished = q.pop().?;
            const full = finished.full_write_buffer;
            const action = cb(@ptrCast(@alignCast(finished.userdata)), l, c, socket, full, if (result) |_| full.slice.len else |err| err);
            std.debug.assert(action == .disarm);
            if (q.head) |next| write(q, l, socket, next.full_write_buffer.slice);
            return .disarm;
        }
    };
    req.* = .{ .full_write_buffer = .{ .slice = bytes }, .userdata = data };
    queue.push(req);
    if (queue.head == req) Handler.write(queue, loop, tcp, bytes);
}
