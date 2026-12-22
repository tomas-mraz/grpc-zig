---
title: Task-based RPCs (std.Io / zio)
description: Write sequential-style async unary clients, streaming clients, and cancelable server handlers on std.Io / zio.
---

# Task-based RPCs (`std.Io` / `zio`)

If you prefer not to write event callbacks and backpressure state machines, `grpc_lite_async` and `grpc_lite_protobuf_async` let you write asynchronous RPCs sequentially inside `std.Io` coroutines or tasks. Waiting on network I/O suspends only the current task so the executor can schedule other work, while the underlying transport runs on its own `libxev` threads and enforces the same resource limits.

## 1. Minimal example: sequential async unary call

The adapter does not hard-bind to a single async runtime; the first validated runtime is **zio** (pinned commit `c5716c4698a7a25be4390812804638e9fb37cdd0`, Zig 0.17.0). Other `std.Io` implementations must support cross-thread futex wakeups and the same cancellation/lifetime contract. First add `zio`:

```sh
zig fetch --save=zio https://codeload.github.com/lalinsky/zio/tar.gz/c5716c4698a7a25be4390812804638e9fb37cdd0
```

Import `grpc_lite_async` and `zio` in `build.zig` (for typed Protobuf adapters, switch `.protobuf = false` to `.protobuf = true` and also import `grpc_lite_protobuf_async`):

```zig
const grpc = b.dependency("grpc_lite", .{
    .target = target,
    .optimize = optimize,
    .protobuf = false,
});
const zio = b.dependency("zio", .{ .target = target, .optimize = optimize });
exe.root_module.addImport("grpc_lite_async", grpc.module("grpc_lite_async"));
exe.root_module.addImport("zio", zio.module("zio"));
```

Create a task client and issue a unary call (written almost identically to a blocking call, except waiting yields the task instead of blocking the executor thread):

```zig
const std = @import("std");
const zio = @import("zio");
const rpc = @import("grpc_lite_async");

pub fn main(init: std.process.Init) !void {
    const runtime = try zio.Runtime.init(init.gpa, .{ .executors = .exact(1) });
    defer runtime.deinit();
    const io = runtime.io();

    var client = try rpc.Client.init(init.gpa, io, "127.0.0.1:50051", .{});
    defer client.deinit();

    var result = try client.callUnary(init.gpa, "/demo.EchoService/Echo", "\x0a\x05hello", .{
        .timeout_ns = 2 * std.time.ns_per_s,
    });
    defer result.deinit();
    if (!result.status.isOk()) return error.RpcFailed;
    // result independently owns its raw Protobuf bytes, status message, and metadata.
}
```

### Using generated types

With `.protobuf = true` and `grpc_lite_protobuf_async`, wrap `&client` with typed `ServiceClient`:

```zig
const pb_async = @import("grpc_lite_protobuf_async");
var typed = pb_async.ServiceClient(EchoApi).init(&client);
var result = try typed.callUnary(allocator, "Echo", .{ .message = "hello" }, .{});
defer result.deinit();

if (result.raw.status.isOk()) {
    const response = result.response.?;
    // response.message remains valid until result.deinit().
    _ = response;
}
```

- `ServiceClient` borrows `&client`, returns a standard `TypedResult` (`response == null` when non-OK), and rejects streaming method names at compile time.
- IP literal targets need no `grpc.Runtime`; host name targets require one (see [Unary calls & Channel](channels-and-unary.md#runtime-and-channel)).
- Existing raw `Channel` callers can also use `Channel.callUnaryIo(allocator, io, ...)` or `Channel.initIo(allocator, io, ...)` directly without migrating the entire client handle.

## 2. Concurrent calls, cancellation, and offline reconnect

Launch concurrent calls with `io.concurrent` and wait or cancel via `Future.await` / `Future.cancel`. When spawning arbitrary tasks into `std.Io.Group` (which requires `std.Io.Cancelable!void`), each task should handle application errors and free its own result.

- **Task cancellation:** Canceling a task yields Zig `error.Canceled`, distinct from an RPC deadline returning a result object with status `deadline_exceeded`. Accepted RPCs are canceled on the transport loop, after which the task waits uncancelably for local transport cleanup without affecting concurrent calls or replaying RPCs.
- **Cancel vs. completion race:** Normal completion can win the race before cancellation takes effect. If `Future.cancel` returns a completed result, consume or `deinit()` it (subsequent await/cancel does not transfer ownership twice).
- **Offline reconnect (`allow_initial_offline`):** Setting `.reconnect = .{ .allow_initial_offline = true }` allows client initialization while the server is still unreachable. Pending unary calls suspend with their original deadline (always set `timeout_ns`), calls committed onto a broken connection fail without replay, and `GOAWAY` swaps in a replacement connection cleanly. Without an active connection, `openStream` returns `error.ChannelUnavailable`.
- **Shutdown and cleanup:** `client.shutdown()` stops accepting new calls and drains in-flight work permanently (later reconnects do not undo it). Join all calling tasks before `client.deinit()`; `deinit` requires exclusive access and waits uncancelably via the stored `io`.

## 3. Sequential streaming calls

`Client.openStream` (and typed `pb_async.ServiceClient.openStream`) drives client, server, and bidirectional streams using simple send/receive loops:

```zig
var typed = pb_async.ServiceClient(StreamingEchoApi).init(&client);
var stream = try typed.openStream(stream_allocator, "Chat", .{});
defer stream.deinit();

try stream.send(allocator, .{ .message = "hello" }, .{});
try stream.closeSend();

while (try stream.receive(allocator)) |value| {
    var message = value;
    defer message.deinit();
    // message.value is the generated response struct; its arena is owned by message.
}
var result = try stream.finish(allocator);
defer result.deinit();
```

Raw `client.openStream` works identically, except `receive()` returns `error.RpcFailed` when the peer ends with a non-OK status (after already-buffered messages are drained); call `finish()` afterward to inspect the detailed status and trailing metadata.

| Operation | Behavior & notes |
| --- | --- |
| `send(...)` | Suspends when outbound capacity is full; success means queued, not delivered to the peer. |
| `closeSend()` | Half-closes the send direction after queued messages flush while keeping receives open. |
| `receive(allocator)` | Returns an owning `StreamMessage` (empty payloads are valid messages, not EOF); returns `null` at normal EOF. |
| `finish(allocator)` | Waits for terminal status and returns an owning `StreamResult` with initial and trailing metadata. Always drain `receive()` before waiting for `finish()`, otherwise unread backpressure can block terminal delivery. |
| `cancel()` | Requests bidirectional stream abort, typically ending with `cancelled`. |
| `deinit()` | Cancels pending work, waits uncancelably for terminal completion, suppresses further callbacks, and frees the stream (exclusive access). |

For full-duplex flows, run separate writer and reader tasks: each stream permits at most **one writer and one reader** concurrently (overlapping calls return `error.ConcurrentSend` / `error.ConcurrentReceive`). Canceling any `send`, `receive`, or `finish` wait cancels the entire stream without affecting sibling RPCs.

## 4. Task-based servers (unary and streaming handlers)

`grpc_lite_async.Server` and `pb_async.ServiceServer` run each inbound RPC on a structured cancelable task so handlers can call `io.sleep` or ordinary `Io` operations:

### Typed unary handlers

```zig
fn echoTyped(
    _: *App,
    arena: std.mem.Allocator,
    io: std.Io,
    ctx: *grpc.ServerContext,
    request: demo.EchoRequest,
) !demo.EchoReply {
    try io.sleep(.fromMilliseconds(1), .awake);
    try ctx.addTrailingMetadata("x-handler", "task");
    // Allocate reply fields from the per-call arena; no manual free needed.
    return .{ .message = try arena.dupe(u8, request.message) };
}

var service = pb_async.ServiceServer(EchoApi).init(&server);
try service.registerUnary("Echo", &app, echoTyped, .{ .map_error = mapError });
```

### Streaming server handlers

```zig
fn echo(_: ?*anyopaque, call: *rpc.ServerCall) !void {
    while (try call.receive(std.heap.page_allocator)) |value| {
        var request = value;
        defer request.deinit();
        try call.io().sleep(.fromMilliseconds(10), .awake);
        try call.send(request.payload, .{});
    }
    try call.finish(.ok, &.{});
}

// Allocator must be thread-safe; runtime must outlive the server.
var server = try rpc.Server.init(allocator, io, .{
    .transport = .{ .port = 50051 },
    .max_calls = 128,
});
defer server.deinit();
try server.registerStream("/example.Echo/Chat", .{ .invoke_fn = echo });
try server.start();
```

| `ServerCall` operation | Behavior & notes |
| --- | --- |
| `io()` | Runtime assigned to this call (supports cancellation propagation on `Io` waits). |
| `context()` | Read-only copy of request metadata and deadline valid until handler return. |
| `receive(allocator)` | Returns an owning raw message, or `null` after client half-close; on OOM the buffered slot stays intact for retry. |
| `sendInitialMetadata(entries, compression)` | Sends initial metadata and response compression preference explicitly before replies. |
| `send(bytes, options)` | Copies and queues a reply, suspending on outbound backpressure. Sends empty metadata + `identity` automatically if initial metadata was not sent yet. |
| `finish(status, trailers)` | Queues terminal status behind pending replies without waiting for wire delivery. |
| `abort()` | Allocation-free local termination via `RST_STREAM(INTERNAL_ERROR)`. |

- **Concurrency & error mapping:** At most one reader and one writer task per call (`ConcurrentSend` / `ConcurrentReceive` on overlap); handlers must join spawned subtasks in `defer` before returning and never retain borrowed `ServerCall` pointers. Returning without `finish()` produces `internal`; unhandled OOM maps to `resource_exhausted`; cancellation errors map to `cancelled`; other errors map to `internal` (typed unary supports `.map_error`).
- **Cancellation, teardown & `max_calls`:** Peer reset, deadline expiry, or server shutdown cancels and joins handlers, interrupting cancelable `Io` waits. `ServerOptions.max_calls` defaults to `1024` across all reactors (including exiting handlers); excess requests fail with `resource_exhausted`, and retained calls are readable via `activeCalls()`. `wait()` blocks uncancelably until transport and handlers drain, and `deinit()` shuts down and frees everything—destroy the server before tearing down its allocator, runtime, or service contexts.

### Buffering, allocation, and ownership

- **Keep Zig's default debug I/O:** **Transport allocators must never suspend tasks.** `SafeAllocator` captures stack traces during allocation and free (including under transport locks); overriding `std_options_debug_io` with `zio.debug_io` can suspend a task holding a debug-info lock while another task holds a transport lock and waits on that same lock, stalling the executor. RPC and application I/O still use the supplied `io`.
- **Application-side decoded slot:** Stream adapters hold **at most one decoded message slot** beyond transport buffers (up to `max_message_size` payload bytes plus copied metadata) and pause raw delivery once populated until consumed. This slot is excluded from transport admission and queued-byte counters.
- **Ownership & allocator rules:** Returned `StreamMessage` values are owned by the caller and may outlive the stream and `Client`. `stream_allocator` passed to `openStream` is shared sequentially per stream between transport callbacks and the calling task—use a thread-safe allocator when shared across streams or with `Client`. The `allocator` passed to `receive` / `finish` runs only on the caller task and can be task-local and non-thread-safe, provided it is distinct from the transport allocator. If result allocation fails, the buffered slot stays intact for retry; callback-side OOM cancels the RPC.
- **Teardown & wakeups:** `Client.shutdown` / `deinit` wakes pending waiters. Stream handles may outlive `Client`, but must be destroyed before the underlying allocators and I/O runtime (after joining all tasks touching that stream).

## 5. Runnable examples

From a grpc-lite checkout, run any of the `zio` examples below (`-Dzio=true` only enables `zio` tests and examples inside this repository; downstream consumers importing `grpc_lite_async` do not pass that option):

- [`examples/zio_typed.zig`](../../examples/zio_typed.zig) — Single-executor typed server and client covering unary error mapping, all three streaming modes, and `gzip` compression: `mise run example-zio-typed`
- [`examples/zio_unary_client.zig`](../../examples/zio_unary_client.zig) — Concurrent unary calls and task cancellation: `zig build run-zio-unary -Dzio=true`
- [`examples/zio_stream_client.zig`](../../examples/zio_stream_client.zig) — Standalone bidirectional streaming client: `zig build run-zio-stream -Dzio=true`
- Single-executor async server: `zig build run-zio-server -Dzio=true`

Maintainer verification and `grpc-go` task interop suites: `mise run test-async`, `mise run test-consumer-async`, `mise run interop-async`, `mise run interop-async-tls` (see the [official interop matrix](../../tests/official/README.md#task-handler-interoperability)).

### Standalone typed project setup

To run [`examples/zio_typed.zig`](../../examples/zio_typed.zig) as a standalone application, run `zig init`, fetch the pinned `zio` dependency above, add `grpc_lite` to `build.zig.zon` (for a local checkout, `.grpc_lite = .{ .path = "../grpc-lite" }`), copy `examples/zio_typed.zig` to `src/main.zig` and `proto/echo.proto` to `proto/echo.proto` (including `"proto"` in `.paths`), and use this `build.zig` (keeping generated files under `.zig-cache`):

```zig
const std = @import("std");
const grpc_build = @import("grpc_lite");

pub fn build(b: *std.Build) void {
    const target = b.standardTargetOptions(.{});
    const optimize = b.standardOptimizeOption(.{});
    const grpc = b.dependency("grpc_lite", .{
        .target = target,
        .optimize = optimize,
        .protobuf = true,
    });
    const zio = b.dependency("zio", .{ .target = target, .optimize = optimize });
    const generated = grpc_build.createProtocStep(grpc, target, optimize, .{
        .source_files = &.{b.path("proto/echo.proto")},
        .include_directories = &.{b.path("proto")},
        .destination_directory = b.path(".zig-cache/echo-proto"),
    }) orelse return;
    const proto = b.createModule(.{
        .root_source_file = b.path(".zig-cache/echo-proto/demo.pb.zig"),
        .target = target,
        .optimize = optimize,
        .imports = &.{.{
            .name = "protobuf",
            .module = grpc.module("grpc_lite_protobuf_runtime"),
        }},
    });
    const exe = b.addExecutable(.{
        .name = "typed-task-echo",
        .root_module = b.createModule(.{
            .root_source_file = b.path("src/main.zig"),
            .target = target,
            .optimize = optimize,
            .imports = &.{
                .{ .name = "grpc_lite", .module = grpc.module("grpc_lite") },
                .{ .name = "grpc_lite_async", .module = grpc.module("grpc_lite_async") },
                .{ .name = "grpc_lite_protobuf_async", .module = grpc.module("grpc_lite_protobuf_async") },
                .{ .name = "demo_proto", .module = proto },
                .{ .name = "zio", .module = zio.module("zio") },
            },
        }),
    });
    exe.step.dependOn(generated.step);
    b.installArtifact(exe);
    const run = b.addRunArtifact(exe);
    b.step("run", "Run typed task RPCs").dependOn(&run.step);
}
```

## Next steps

- Review multi-reactor scheduling and server limits in [Servers](servers.md).
- Configure [Metadata, status & compression](metadata-and-status.md) or [TLS & mTLS](tls.md).
- Plan capacity budgets and observability in [Resource limits](../operations/resource-limits.md) and [Metrics & tuning](../operations/tuning-and-snapshots.md).
