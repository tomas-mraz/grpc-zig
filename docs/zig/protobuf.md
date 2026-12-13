---
title: Protobuf & code generation
description: Define .proto services, generate Zig code in build.zig, and use typed server and client adapters.
---

# Protobuf & code generation

grpc-lite integrates `zig-protobuf` to compile `.proto` schemas into type-safe Zig message structs and service interfaces at build time, paired with `ServiceRegistration` (server) and `ServiceClient` (client). If your project uses another serialization format or handles raw wire bytes directly, code generation can be turned off completely.

## 1. Generating `.proto` code in `build.zig`

Pass `.protobuf = true` when fetching the dependency and register a build-time codegen step via `grpc_build.createProtocStep`:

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

    // Add proto, grpc_lite, and grpc_lite_protobuf to your executable imports,
    // then make compilation depend on code generation:
    exe.step.dependOn(generated.step);
}
```

- **Toolchain:** Set `.protobuf = true` to enable typed support in a consumer. By default, the build fetches pinned `protoc` 36.2. Use `zig build -fsys=protoc` to use `protoc` from `PATH` without downloading it. The host compiler must support the features used by your schemas. Both modes build the Zig plugin and write generated files under `.zig-cache`.
- **Output grouped by `package`:** `package demo;` emits `demo.pb.zig`; schemas without a package declaration use the `.proto` file stem.
- **`orelse return`:** Supports Zig's lazy dependency resolution while build-time tools are not yet fetched.
- **Async typed module:** When pairing with [Task-based RPCs (`std.Io` / `zio`)](task-based.md), also import `grpc.module("grpc_lite_protobuf_async")`.
- `createProtocStep` wraps the underlying `protobuf_codegen` step; see [Getting started](getting-started.md) for a full runnable `build.zig`.

## 2. Generated server interface

Register your state and handler methods onto `grpc.Server` using `grpc_pb.ServiceRegistration(ServiceApi)`:

```zig
const demo = @import("demo_proto");
const grpc = @import("grpc_lite");
const grpc_pb = @import("grpc_lite_protobuf");

const EchoApi = demo.EchoService(EchoState, EchoError);

var registration = grpc_pb.ServiceRegistration(EchoApi).init(
    allocator,
    &state,
    .{ .Echo = EchoState.echo },
    .{
        .map_error = mapError,
        .context_hook = configureContext,
    },
);
defer registration.deinit();

try registration.register(&server);
```

- `ServiceRegistration` derives the `/demo.EchoService/Echo` route automatically, decodes incoming `EchoRequest` payloads, invokes the handler, and encodes the returned `EchoReply`.
- Optional `.map_error` converts Zig error values into custom `grpc.Status` codes/messages, and `.context_hook` inspects request metadata or adds initial/trailing metadata (see [Metadata, status & compression](metadata-and-status.md)).
- Keep `registration` and `state` pinned at stable addresses until `server.deinit()` completes.

## 3. Generated client interface

`grpc_pb.ServiceClient(ServiceApi)` supports both unary and full-duplex streaming RPCs.

### Typed unary calls

```zig
const EchoApi = demo.EchoService(void, error{});
var client = grpc_pb.ServiceClient(EchoApi).init(&channel);
var result = try client.callUnary(allocator, "Echo", .{ .message = "hello" }, .{
    .timeout_ns = 5 * std.time.ns_per_s,
});
defer result.deinit();

if (!result.raw.status.isOk()) return error.RpcFailed;
const reply = result.response.?;
```

### Typed event-driven streaming

The complete example below walks through registering callbacks, opening the stream, driving sends and half-close, and waiting for `onTerminal`:

```zig
const Receiver = struct {
    io: std.Io,
    done: std.Io.Event = .unset,

    fn onMessage(
        context: ?*anyopaque,
        _: grpc_pb.ClientStreamView(demo.EchoRequest),
        reply: *const demo.EchoReply,
        _: grpc.Compression,
    ) !grpc.StreamReceiveAction {
        _ = context;
        // reply is a borrowed view valid only until this callback returns.
        std.debug.print("recv: {s}\n", .{reply.message});
        return .continue_receiving; // Return .pause to exert inbound backpressure.
    }

    fn onTerminal(
        context: ?*anyopaque,
        _: grpc_pb.ClientStreamView(demo.EchoRequest),
        status: grpc.Status,
        _: *const grpc.Metadata,
        local_err: ?anyerror,
    ) void {
        const self: *@This() = @ptrCast(@alignCast(context.?));
        if (local_err) |err| std.debug.print("local error: {s}\n", .{@errorName(err)});
        std.debug.print("status: {t}\n", .{status.code});
        self.done.set(self.io);
    }
};

const StreamingApi = demo.StreamingEchoService(void, error{});
var receiver = Receiver{ .io = io };
var client = grpc_pb.ServiceClient(StreamingApi).init(&channel);

// 1. Open the stream with event callbacks (add .on_writable to retry after WouldBlock).
var call = try client.openStream(callback_allocator, "Chat", .{}, .{
    .context = &receiver,
    .on_message = Receiver.onMessage,
    .on_terminal = Receiver.onTerminal,
});
defer call.deinit();

// 2. Drive outbound sends and half-close, then wait for onTerminal to signal completion.
try call.send(send_allocator, demo.EchoRequest{ .message = "hello" }, .{});
try call.closeSend();
receiver.done.waitUncancelable(io);
```

- Typed stream wrappers (`ServiceClient` and `StreamRegistration`) preserve native transport semantics without implicit unbounded queues; if you prefer sequential send/receive loops over callbacks, use [Task-based RPCs (`std.Io` / `zio`)](task-based.md).
- Decoded messages delivered to callbacks are **borrowed views** valid only until the callback returns; `send` uses temporary encoding storage and preserves `WouldBlock`, `on_writable`, pause/resume receive, cancellation, and per-message compression (see [Streaming calls](streaming.md)).
- Keep registrations, context pointers, and allocators pinned at stable addresses until `Server` and all active streams finish shutting down.

## 4. Without Protobuf (raw wire bytes)

If your application manages serialized Protobuf bytes or another wire format (such as FlatBuffers or custom binary frames) directly:

- Leave `.protobuf = false` in `build.zig` and import only `grpc_lite`—neither `zig-protobuf` nor `protoc` is fetched or built.
- Use `Channel.callUnary`, `Channel.callUnaryAsync`, `Channel.openStream`, and `Server.registerUnary` / `Server.registerStream` to exchange `[]const u8` payloads directly.

## Next steps

- Move to [Unary calls & Channel](channels-and-unary.md) for unary calls, deadlines, cancellation, and reconnect behavior.
- See [Streaming calls](streaming.md) for multi-message client, server, and bidirectional streams.
- Check [Task-based RPCs (`std.Io` / `zio`)](task-based.md) for sequential async RPCs on `std.Io` tasks.
