//! Host name resolution with the system resolver (`getaddrinfo`) on worker threads.
//!
//! `getaddrinfo` follows the platform's configuration: NSS and /etc/hosts with glibc,
//! netd and Private DNS on Android, the system resolver on macOS and Windows. It
//! cannot be cancelled, so lookups run on a small pool of joinable worker threads
//! owned by the process-wide Runtime. A request owner never waits for a running
//! lookup: releasing a request only detaches it, its worker discards the answer and
//! `shutdown` (called by Runtime.deinit) joins the workers.
const std = @import("std");
const builtin = @import("builtin");
const IpAddress = std.Io.net.IpAddress;

/// A DNS name has at most 253 characters, plus an optional trailing dot.
pub const max_host_len = 254;
/// Answers beyond this are dropped; the connect race tries them in order.
pub const max_addresses = 32;
/// Concurrent lookups. Further requests wait in FIFO order.
pub const max_workers = 4;

pub const Addresses = struct {
    items: [max_addresses]IpAddress = undefined,
    len: usize = 0,

    pub fn slice(self: *const Addresses) []const IpAddress {
        return self.items[0..self.len];
    }

    /// Keeps the resolver's order and drops duplicates and surplus answers.
    fn append(self: *Addresses, address: IpAddress) void {
        for (self.slice()) |*existing| if (existing.eql(&address)) return;
        if (self.len == max_addresses) return;
        self.items[self.len] = address;
        self.len += 1;
    }
};

pub const Outcome = union(enum) {
    addresses: Addresses,
    /// `getaddrinfo`'s error code (EAI_* or a Winsock error) for diagnostics;
    /// `no_usable_address` when it answered without IPv4 or IPv6 TCP addresses.
    failed: i32,

    pub const no_usable_address: i32 = 0;
};

/// Runs on a worker thread while the pool lock is held: it must be short, must not
/// block and must not call back into this module.
pub const Notify = *const fn (context: ?*anyopaque) void;

pub const Request = struct {
    host_buffer: [max_host_len:0]u8 = undefined,
    host_len: usize,
    port: u16,
    context: ?*anyopaque,
    notify: Notify,
    // Guarded by `pool.mutex`.
    state: enum { queued, running, done } = .queued,
    released: bool = false,
    outcome: Outcome = .{ .failed = Outcome.no_usable_address },
    next: ?*Request = null,

    fn host(self: *const Request) [:0]const u8 {
        return self.host_buffer[0..self.host_len :0];
    }

    /// The outcome after `notify`, or `null` while the lookup is pending.
    pub fn poll(self: *Request) ?Outcome {
        pool.mutex.lockUncancelable(syncIo());
        defer pool.mutex.unlock(syncIo());
        return if (self.state == .done) self.outcome else null;
    }

    /// Gives up the request; it must not be used afterwards. Once this returns,
    /// `notify` is never called for it again. A running lookup finishes on its
    /// worker, which then frees the request.
    pub fn release(self: *Request) void {
        pool.mutex.lockUncancelable(syncIo());
        defer pool.mutex.unlock(syncIo());
        std.debug.assert(!self.released);
        self.released = true;
        switch (self.state) {
            .queued => {
                pool.unlink(self);
                destroy(self);
            },
            .running => {},
            .done => destroy(self),
        }
    }
};

/// Queues a lookup of `host` and returns its request. `notify` is called with
/// `context` from a worker thread once the outcome is available, unless the request
/// was released first. The owner must release the request.
pub fn submit(host: []const u8, port: u16, context: ?*anyopaque, notify: Notify) !*Request {
    if (host.len == 0 or host.len > max_host_len) return error.InvalidHostName;
    if (std.mem.indexOfScalar(u8, host, 0) != null) return error.InvalidHostName;
    const request = try allocator.create(Request);
    errdefer allocator.destroy(request);
    request.* = .{ .host_len = host.len, .port = port, .context = context, .notify = notify };
    @memcpy(request.host_buffer[0..host.len], host);
    request.host_buffer[host.len] = 0;

    pool.mutex.lockUncancelable(syncIo());
    defer pool.mutex.unlock(syncIo());
    if (pool.stopping) return error.ResolverStopped;
    if (pool.queued >= pool.idle and pool.worker_count < max_workers) {
        pool.spawnWorker() catch |err| if (pool.worker_count == 0) return err;
    }
    pool.enqueue(request);
    pool.condition.signal(syncIo());
    return request;
}

/// Joins the workers. Called by Runtime.deinit after every Channel was deinitialized;
/// requests still queued then are failed and notified. The pool can start again.
pub fn shutdown() void {
    pool.mutex.lockUncancelable(syncIo());
    pool.stopping = true;
    pool.condition.broadcast(syncIo());
    const workers = pool.workers;
    const worker_count = pool.worker_count;
    pool.mutex.unlock(syncIo());
    for (workers[0..worker_count]) |worker| worker.join();

    pool.mutex.lockUncancelable(syncIo());
    defer pool.mutex.unlock(syncIo());
    while (pool.head) |request| {
        pool.unlink(request);
        request.state = .done;
        request.notify(request.context);
    }
    pool.worker_count = 0;
    pool.stopping = false;
    if (builtin.os.tag == .windows and pool.winsock_started) {
        _ = windows.WSACleanup();
        pool.winsock_started = false;
    }
}

const allocator = std.heap.c_allocator;

fn destroy(request: *Request) void {
    allocator.destroy(request);
}

fn syncIo() std.Io {
    return std.Io.Threaded.global_single_threaded.io();
}

const Pool = struct {
    mutex: std.Io.Mutex = .init,
    condition: std.Io.Condition = .init,
    head: ?*Request = null,
    tail: ?*Request = null,
    queued: usize = 0,
    idle: usize = 0,
    workers: [max_workers]std.Thread = undefined,
    worker_count: usize = 0,
    stopping: bool = false,
    winsock_started: bool = false,

    fn enqueue(self: *Pool, request: *Request) void {
        request.next = null;
        if (self.tail) |tail| tail.next = request else self.head = request;
        self.tail = request;
        self.queued += 1;
    }

    fn pop(self: *Pool) ?*Request {
        const request = self.head orelse return null;
        self.unlink(request);
        return request;
    }

    fn unlink(self: *Pool, request: *Request) void {
        var previous: ?*Request = null;
        var cursor = self.head;
        while (cursor) |current| : ({
            previous = current;
            cursor = current.next;
        }) {
            if (current != request) continue;
            if (previous) |before| before.next = current.next else self.head = current.next;
            if (self.tail == current) self.tail = previous;
            current.next = null;
            self.queued -= 1;
            return;
        }
        unreachable; // Only queued requests are linked.
    }

    fn spawnWorker(self: *Pool) !void {
        if (builtin.os.tag == .windows and !self.winsock_started) {
            var data: windows.WSADATA = undefined;
            if (windows.WSAStartup(0x0202, &data) != 0) return error.SystemResources;
            self.winsock_started = true;
        }
        self.workers[self.worker_count] = try std.Thread.spawn(.{}, work, .{self});
        self.worker_count += 1;
    }

    fn work(self: *Pool) void {
        self.mutex.lockUncancelable(syncIo());
        defer self.mutex.unlock(syncIo());
        while (true) {
            while (self.head == null and !self.stopping) {
                self.idle += 1;
                self.condition.waitUncancelable(syncIo(), &self.mutex);
                self.idle -= 1;
            }
            if (self.stopping) return;
            const request = self.pop().?;
            request.state = .running;
            self.mutex.unlock(syncIo());
            const outcome = lookup(request.host(), request.port);
            self.mutex.lockUncancelable(syncIo());
            request.outcome = outcome;
            request.state = .done;
            if (request.released) destroy(request) else request.notify(request.context);
        }
    }
};

var pool: Pool = .{};

pub const LookupFn = *const fn (host: [:0]const u8, port: u16) Outcome;

/// Tests replace the system resolver to control answers and timing.
pub var lookup_override: if (builtin.is_test) ?LookupFn else void = if (builtin.is_test) null else {};

fn lookup(host: [:0]const u8, port: u16) Outcome {
    if (comptime builtin.is_test) {
        if (lookup_override) |override| return override(host, port);
    }
    return systemLookup(host, port);
}

fn systemLookup(host: [:0]const u8, port: u16) Outcome {
    var addresses: Addresses = .{};
    if (builtin.os.tag == .windows) {
        const hints: windows.ADDRINFOA = .{
            .flags = windows.AI_ADDRCONFIG,
            .family = windows.AF_UNSPEC,
            .socktype = windows.SOCK_STREAM,
            .protocol = windows.IPPROTO_TCP,
        };
        var result: ?*windows.ADDRINFOA = null;
        const code = windows.getaddrinfo(host.ptr, null, &hints, &result);
        if (code != 0) return .{ .failed = code };
        defer if (result) |list| windows.freeaddrinfo(list);
        var cursor = result;
        while (cursor) |info| : (cursor = info.next) collect(&addresses, info.addr, port);
    } else {
        // ADDRCONFIG skips families the host has no address for, as Happy Eyeballs
        // would only waste an attempt on them.
        const hints: std.c.addrinfo = .{
            .flags = .{ .ADDRCONFIG = true },
            .family = std.posix.AF.UNSPEC,
            .socktype = std.posix.SOCK.STREAM,
            .protocol = std.posix.IPPROTO.TCP,
            .canonname = null,
            .addr = null,
            .addrlen = 0,
            .next = null,
        };
        var result: ?*std.c.addrinfo = null;
        const code = std.c.getaddrinfo(host.ptr, null, &hints, &result);
        if (@backingInt(code) != 0) return .{ .failed = @backingInt(code) };
        defer if (result) |list| std.c.freeaddrinfo(list);
        var cursor = result;
        while (cursor) |info| : (cursor = info.next) collect(&addresses, info.addr, port);
    }
    if (addresses.len == 0) return .{ .failed = Outcome.no_usable_address };
    return .{ .addresses = addresses };
}

fn collect(addresses: *Addresses, sockaddr: ?*std.posix.sockaddr, port: u16) void {
    const any = sockaddr orelse return;
    if (any.family != std.posix.AF.INET and any.family != std.posix.AF.INET6) return;
    var address = std.Io.Threaded.addressFromPosix(@ptrCast(@alignCast(any)));
    address.setPort(port);
    addresses.append(address);
}

/// The Zig standard library declares no resolver functions for Windows.
const windows = struct {
    const AF_UNSPEC: i32 = 0;
    const SOCK_STREAM: i32 = 1;
    const IPPROTO_TCP: i32 = 6;
    const AI_ADDRCONFIG: i32 = 0x0400;

    const ADDRINFOA = extern struct {
        flags: i32 = 0,
        family: i32 = 0,
        socktype: i32 = 0,
        protocol: i32 = 0,
        addrlen: usize = 0,
        canonname: ?[*:0]u8 = null,
        addr: ?*std.posix.sockaddr = null,
        next: ?*ADDRINFOA = null,
    };

    /// Only passed through; large enough for the 64-bit layout.
    const WSADATA = extern struct { bytes: [512]u8 align(8) };

    extern "ws2_32" fn getaddrinfo(node: [*:0]const u8, service: ?[*:0]const u8, hints: *const ADDRINFOA, result: *?*ADDRINFOA) callconv(.winapi) i32;
    extern "ws2_32" fn freeaddrinfo(info: *ADDRINFOA) callconv(.winapi) void;
    extern "ws2_32" fn WSAStartup(version: u16, data: *WSADATA) callconv(.winapi) i32;
    extern "ws2_32" fn WSACleanup() callconv(.winapi) i32;
};

const testing = std.testing;

const TestNotify = struct {
    count: std.atomic.Value(usize) = .init(0),
    done: std.Io.Semaphore = .{},

    fn notify(context: ?*anyopaque) void {
        const self: *TestNotify = @ptrCast(@alignCast(context.?));
        _ = self.count.fetchAdd(1, .acq_rel);
        self.done.post(syncIo());
    }

    fn wait(self: *TestNotify) void {
        self.done.waitUncancelable(syncIo());
    }
};

/// Blocks every lookup until the test releases it.
const Gate = struct {
    var entered: std.Io.Semaphore = .{};
    var release: std.Io.Semaphore = .{};
    var answer: Outcome = .{ .failed = 0 };

    fn lookup(_: [:0]const u8, _: u16) Outcome {
        entered.post(syncIo());
        release.waitUncancelable(syncIo());
        return answer;
    }

    fn install(outcome: Outcome) void {
        entered = .{};
        release = .{};
        answer = outcome;
        lookup_override = Gate.lookup;
    }
};

test "system resolver answers localhost with loopback addresses" {
    var notify: TestNotify = .{};
    const request = try submit("localhost", 50051, &notify, TestNotify.notify);
    notify.wait();
    const outcome = request.poll().?;
    request.release();
    shutdown();
    // ADDRCONFIG may drop a family; any answer must be loopback with our port.
    switch (outcome) {
        .addresses => |addresses| {
            try testing.expect(addresses.len >= 1);
            for (addresses.slice()) |address| {
                try testing.expectEqual(@as(u16, 50051), address.getPort());
                switch (address) {
                    .ip4 => |ip4| try testing.expectEqual(@as(u8, 127), ip4.bytes[0]),
                    .ip6 => |ip6| try testing.expectEqualSlices(u8, &std.Io.net.Ip6Address.loopback(0).bytes, &ip6.bytes),
                }
            }
        },
        .failed => |code| {
            std.debug.print("localhost lookup failed with code {d}\n", .{code});
            return error.LocalhostUnresolved;
        },
    }
}

test "resolver keeps answer order, drops duplicates and sets the port" {
    var addresses: Addresses = .{};
    addresses.append(try .parseIp6("::1", 1));
    addresses.append(try .parseIp4("127.0.0.1", 1));
    addresses.append(try .parseIp6("::1", 1));
    try testing.expectEqual(@as(usize, 2), addresses.len);
    try testing.expect(addresses.items[0] == .ip6);
    for (0..max_addresses + 4) |index| addresses.append(try .parseIp4("10.0.0.1", @intCast(index + 2)));
    try testing.expectEqual(@as(usize, max_addresses), addresses.len);
}

test "resolver rejects host names it cannot pass to getaddrinfo" {
    var notify: TestNotify = .{};
    try testing.expectError(error.InvalidHostName, submit("", 1, &notify, TestNotify.notify));
    try testing.expectError(error.InvalidHostName, submit("a\x00b", 1, &notify, TestNotify.notify));
    const too_long: [max_host_len + 1]u8 = @splat('a');
    try testing.expectError(error.InvalidHostName, submit(&too_long, 1, &notify, TestNotify.notify));
}

test "released requests are never notified, running lookups finish on their worker" {
    var expected: Addresses = .{};
    expected.append(try .parseIp4("192.0.2.1", 7));
    Gate.install(.{ .addresses = expected });
    defer lookup_override = null;

    var notify: TestNotify = .{};
    const abandoned = try submit("abandoned.test", 7, &notify, TestNotify.notify);
    Gate.entered.waitUncancelable(syncIo());
    abandoned.release();
    Gate.release.post(syncIo());

    const delivered = try submit("delivered.test", 7, &notify, TestNotify.notify);
    Gate.entered.waitUncancelable(syncIo());
    Gate.release.post(syncIo());
    notify.wait();
    const outcome = delivered.poll().?;
    try testing.expectEqual(@as(u16, 7), outcome.addresses.items[0].getPort());
    delivered.release();
    shutdown();
    try testing.expectEqual(@as(usize, 1), notify.count.load(.acquire));
}

test "lookups run concurrently up to the worker limit and queued requests can be released" {
    Gate.install(.{ .failed = 1 });
    defer lookup_override = null;
    var notify: TestNotify = .{};
    var requests: [max_workers + 1]*Request = undefined;
    for (requests[0..max_workers]) |*request| request.* = try submit("slow.test", 1, &notify, TestNotify.notify);
    for (0..max_workers) |_| Gate.entered.waitUncancelable(syncIo());
    try testing.expectEqual(@as(usize, max_workers), pool.worker_count);
    // Every worker is busy, so both wait in the queue.
    requests[max_workers] = try submit("waiting.test", 1, &notify, TestNotify.notify);
    const abandoned = try submit("abandoned.test", 1, &notify, TestNotify.notify);
    try testing.expect(requests[max_workers].poll() == null);
    abandoned.release();
    try testing.expectEqual(@as(usize, 1), pool.queued);
    for (0..max_workers + 1) |_| Gate.release.post(syncIo());
    for (0..max_workers + 1) |_| notify.wait();
    for (requests) |request| {
        try testing.expectEqual(@as(i32, 1), request.poll().?.failed);
        request.release();
    }
    shutdown();
    try testing.expectEqual(@as(usize, max_workers + 1), notify.count.load(.acquire));
}

test "shutdown fails requests still queued for live owners" {
    Gate.install(.{ .failed = 1 });
    defer lookup_override = null;
    var notify: TestNotify = .{};
    var running: [max_workers]*Request = undefined;
    for (&running) |*request| request.* = try submit("slow.test", 1, &notify, TestNotify.notify);
    for (0..max_workers) |_| Gate.entered.waitUncancelable(syncIo());
    const waiting = try submit("waiting.test", 1, &notify, TestNotify.notify);
    for (running) |request| request.release();
    // Stop before the workers finish, so none of them takes the waiting request.
    pool.mutex.lockUncancelable(syncIo());
    pool.stopping = true;
    pool.mutex.unlock(syncIo());
    for (0..max_workers) |_| Gate.release.post(syncIo());
    shutdown();
    try testing.expectEqual(Outcome.no_usable_address, waiting.poll().?.failed);
    waiting.release();
    try testing.expectEqual(@as(usize, 1), notify.count.load(.acquire));
    // The pool starts again after shutdown.
    Gate.install(.{ .failed = 2 });
    var restart_notify: TestNotify = .{};
    const restarted = try submit("restarted.test", 1, &restart_notify, TestNotify.notify);
    Gate.release.post(syncIo());
    restart_notify.wait();
    try testing.expectEqual(@as(i32, 2), restarted.poll().?.failed);
    restarted.release();
    shutdown();
}
