//! Process-wide runtime. Channels with host name targets require it: it owns the
//! worker threads that resolve names with the system resolver (getaddrinfo).
const std = @import("std");
const resolver = @import("resolver.zig");

const Token = struct {};
var token: Token = .{};
var next_generation: std.atomic.Value(usize) = .init(1);
var active_generation: std.atomic.Value(usize) = .init(0);

pub const Runtime = struct {
    token: *Token,
    generation: usize,

    /// Only one Runtime may be active at a time. Resolver threads start on the
    /// first host name lookup.
    pub fn init() !Runtime {
        const generation = next_generation.fetchAdd(1, .monotonic);
        if (generation == 0) return error.RuntimeGenerationExhausted;
        if (active_generation.cmpxchgStrong(0, generation, .acq_rel, .acquire) != null) {
            return error.RuntimeAlreadyInitialized;
        }
        return .{ .token = &token, .generation = generation };
    }

    /// All channels using this runtime must be deinitialized first. Waits for
    /// lookups still running on resolver threads, whose answers are discarded.
    pub fn deinit(self: *Runtime) void {
        if (!self.isInitialized()) return;
        resolver.shutdown();
        if (active_generation.cmpxchgStrong(self.generation, 0, .acq_rel, .acquire) != null) return;
        self.* = undefined;
    }

    pub fn isInitialized(self: *const Runtime) bool {
        return self.token == &token and active_generation.load(.acquire) == self.generation;
    }
};

test "runtime has deterministic lifecycle" {
    var runtime = try Runtime.init();
    runtime.deinit();
}

test "stale runtime copies cannot deinitialize a newer generation" {
    var first = try Runtime.init();
    var stale = first;
    first.deinit();

    var second = try Runtime.init();
    stale.deinit();
    try std.testing.expect(second.isInitialized());
    second.deinit();
}
