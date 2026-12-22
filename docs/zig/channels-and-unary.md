---
title: Unary calls & Channel
description: Connect to a server with Channel, invoke blocking or async unary calls, and configure deadlines, cancellation, and reconnects.
---

# Unary calls & Channel

Unary (single request, single response) is the most common RPC pattern: the client sends one request message and the server returns one response. `Channel` owns the durable HTTP/2 connection to a target and schedules all unary and streaming calls on the client side.

## 1. Making a blocking unary call

Typical applications use a typed `ServiceClient` (see [`examples/echo_client.zig`](../../examples/echo_client.zig)):

```zig
const std = @import("std");
const demo = @import("demo_proto");
const grpc = @import("grpc_lite");
const grpc_pb = @import("grpc_lite_protobuf");

const EchoApi = demo.EchoService(void, error{});

var channel = try grpc.Channel.init(allocator, "127.0.0.1:50051", .{});
defer channel.deinit();

var client = grpc_pb.ServiceClient(EchoApi).init(&channel);
var result = try client.callUnary(
    allocator,
    "Echo",
    demo.EchoRequest{ .message = "hello" },
    .{ .timeout_ns = 5 * std.time.ns_per_s },
);
defer result.deinit();

if (!result.raw.status.isOk()) return error.RpcFailed;
std.debug.print("response: {s}\n", .{result.response.?.message});
```

Without Protobuf code generation (`.protobuf = false`), call `channel.callUnary` directly with the full method path and raw wire bytes:

```zig
var result = try channel.callUnary(
    allocator,
    "/demo.EchoService/Echo",
    protobuf_wire_bytes,
    .{ .timeout_ns = 5 * std.time.ns_per_s },
);
defer result.deinit();
```

- Non-OK statuses from the peer are returned inside the result object (`result.raw.status` or `result.status`); Zig errors indicate local validation failures, out-of-memory, admission rejection, or local cancellation.
- Each `CallResult` owns its payload, status message, and response metadata via the result allocator passed to `callUnary`; always pair with `defer result.deinit()`.
- When multiple threads share a result allocator, the caller must synchronize access; if the result allocator is non-thread-safe, do not share that same instance with the allocator underlying `Channel` while `Channel` is active.

## 2. Setting deadlines and explicit cancellation

Set a per-call deadline via `CallOptions.timeout_ns`. To abort an in-flight call explicitly, pass a single-use `grpc.Cancellation` (supported by both typed and raw `callUnary` / `callUnaryAsync`):

```zig
var cancellation = try grpc.Cancellation.init(allocator);
defer cancellation.deinit();

try channel.callUnaryAsync("/demo.EchoService/Echo", protobuf_wire_bytes, .{
    .timeout_ns = 5 * std.time.ns_per_s,
    .cancellation = &cancellation,
}, callbacks);

cancellation.cancel(); // Thread-safe and idempotent; callable from another thread.
```

- `cancel()` requests abortion without blocking until completion; `deinit()` only releases handle ownership and does not cancel.
- A `Cancellation` object cannot be reused across calls.
- For cross-thread allocator lifetime and race arbitration rules between cancellation, deadlines, and responses, see the [Zig unary cancellation contract](../compatibility.md#zig-unary-cancellation-contract).

## 3. Event-driven async calls (`callUnaryAsync`)

When you do not want to block the calling thread, use `callUnaryAsync` to receive a completion callback (or use [Task-based RPCs (`std.Io` / `zio`)](task-based.md) for sequential async syntax):

```zig
try channel.callUnaryAsync(
    "/demo.EchoService/Echo",
    protobuf_wire_bytes,
    .{ .timeout_ns = 5 * std.time.ns_per_s },
    .{ .context = &state, .on_complete = State.onComplete },
);
```

- Request bytes are copied before `callUnaryAsync` returns, so the caller does not need to keep the input slice alive.
- On a successful enqueue, `on_complete` is guaranteed to fire **exactly once**; on validation, allocation, channel-state, or notification failure, `callUnaryAsync` returns a Zig error immediately without invoking the callback.
- `on_complete` executes on the transport event loop thread—**never block or call `Channel.deinit` inside it**. Payloads, status, and metadata are borrowed views valid only until the callback returns.
- `Channel.deinit` waits for all accepted async callbacks to finish before freeing the channel.

## Runtime and Channel

A host name target (such as `api.example.com:50051`) is resolved with the system resolver (`getaddrinfo`) on worker threads owned by `Runtime`, so it follows the platform's configuration: NSS and `/etc/hosts` with glibc, netd and Private DNS on Android, the system resolver on macOS and Windows. The channel then connects with Happy Eyeballs: IPv6 and IPv4 candidates alternate, a new TCP attempt starts every 250 ms and the first established connection wins. Every connection round, including each reconnect, resolves the name again. Create the `Runtime` before such channels and deinitialize it after all of them:

```zig
const grpc = @import("grpc_lite");

var runtime = try grpc.Runtime.init();
defer runtime.deinit();

var channel = try grpc.Channel.init(allocator, "api.example.com:50051", .{
    .runtime = &runtime,
    .reconnect = .{ .allow_initial_offline = true },
});
defer channel.deinit();
```

IPv4 and bracketed IPv6 literals (such as `[::1]:50051`) do not require a `Runtime`. Without one, a host name target fails with `error.RuntimeRequired`. `getaddrinfo` cannot be cancelled: `Channel.deinit` abandons a running lookup instead of waiting for it, and `Runtime.deinit` waits for lookups that are still running (bounded by the system resolver's timeouts).

### Reconnect backoff and concurrent teardown

- **Reconnect backoff:** Follows standard gRPC backoff defaults—1 s initial delay, 1.6× exponential multiplier, 120 s cap, and 20% jitter, resetting once a connection succeeds. Reconnecting **never replays** RPCs that may already have reached the server.
- **Concurrent calls and shutdown:** `Channel.callUnary` supports concurrent calls across threads. You may call `Channel.shutdown` while calls are active to reject new submissions, but must join all calling threads before `Channel.deinit`. `Channel` serializes access to the allocator passed to `Channel.init`.

## Advanced: admission caps and response header limits

- **Unary admission limits:** Each `Channel` caps retained unary calls and logical request bytes by default (`max_calls = 4096`, `max_request_bytes = 64 MiB`). Exceeding either budget fails immediately with `error.UnaryAdmissionRejected` without firing callbacks; inspect current usage with `channel.unaryAdmissionStats()`.
- **Response header list cap:** `max_response_header_list_size` defaults to `65536` (must be non-zero). HTTP/2 advertises this per header list while grpc-lite enforces it cumulatively across all initial headers and trailers of an RPC (`name.len + value.len + 32` per decoded field). Oversized header blocks are dropped and fail only that RPC with `RESOURCE_EXHAUSTED` while keeping the underlying connection alive.

See [Resource limits](../operations/resource-limits.md) for detailed accounting and ownership boundaries.

## Next steps

- Need multi-message request or response flows? Continue to [Streaming calls](streaming.md).
- Prefer sequential async code on `std.Io` / `zio` tasks? See [Task-based RPCs (`std.Io` / `zio`)](task-based.md).
- Configuring multi-reactor servers? Read [Servers](servers.md).
