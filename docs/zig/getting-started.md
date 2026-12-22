---
title: Getting started
description: Add grpc-lite to a Zig project, generate protobuf code, and run your first client and server example.
---

# Getting started with Zig

This guide adds grpc-lite to a Zig project and runs an interactive loopback Echo server and client in a single process.

> **Key differences from official gRPC:**
> - Consumed directly through the Zig package manager; building automatically invokes CMake and Ninja to compile native C dependencies.
> - Does not maintain an implicit global connection pool or automatic background retry policy; allocators and retry logic stay under application control.
> - Protobuf support is optional: pass `.protobuf = false` to send and receive raw wire bytes with your own codec.

## Prerequisites

- **Zig 0.17.0** on Linux x86_64 or ARM64.
- **CMake**, **Ninja**, and a POSIX shell on `PATH`.
- Network access on the first build to fetch dependencies, including `zig-protobuf`. Pass `-fsys=protoc` to `zig build` to use an installed `protoc` instead of fetching the pinned compiler.
- The transport automatically falls back to epoll when `io_uring` is unavailable. To force epoll, set `.io_uring = false` in the `b.dependency("grpc_lite", ...)` options below.

## 1. Add the grpc-lite dependency

Create a new project and fetch the pinned `grpc_lite` dependency:

```sh
mkdir echo-app
cd echo-app
zig init
zig fetch --save=grpc_lite https://github.com/fanyang89/grpc-lite/archive/d64dc5e653c2a57bd34ee9a34a7b6ae7487b32fd.tar.gz
```

`zig fetch` writes the dependency URL and content hash into `build.zig.zon`; commit `build.zig.zon` with your repository. For an existing project, run the `zig fetch` command from the project root.

If Zig's HTTP client hits `HttpConnectionClosing`, download the archive with `curl` first and let Zig compute the hash:

```sh
curl -fL https://github.com/fanyang89/grpc-lite/archive/d64dc5e653c2a57bd34ee9a34a7b6ae7487b32fd.tar.gz -o grpc-lite.tar.gz
zig fetch --save=grpc_lite ./grpc-lite.tar.gz
```

To keep `build.zig.zon` portable across environments, replace the local path back with the HTTPS URL above while keeping the generated `.hash` field intact.

## 2. Define the service schema

Create `proto/echo.proto`:

```proto
syntax = "proto3";
package demo;

message EchoRequest { string message = 1; }
message EchoReply { string message = 1; }

service EchoService {
  rpc Echo(EchoRequest) returns (EchoReply);
}
```

## 3. Configure `build.zig`

Replace `build.zig` with the following complete configuration (it runs `protoc` during build to generate Zig sources from `.proto` and links all required modules):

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
    const exe = b.addExecutable(.{
        .name = "echo-app",
        .root_module = b.createModule(.{
            .root_source_file = b.path("src/main.zig"),
            .target = target,
            .optimize = optimize,
            .imports = &.{
                .{ .name = "grpc_lite", .module = grpc.module("grpc_lite") },
                .{ .name = "grpc_lite_protobuf", .module = grpc.module("grpc_lite_protobuf") },
                .{ .name = "demo_proto", .module = proto },
            },
        }),
    });
    exe.step.dependOn(generated.step);
    b.installArtifact(exe);
    const run = b.addRunArtifact(exe);
    b.step("run", "Run the typed Echo example").dependOn(&run.step);
}
```

Generated Zig files are grouped by `package` under `.zig-cache` (for example, `package demo` emits `demo.pb.zig`) and regenerated on each build; `orelse return` lets Zig finish lazy dependency fetching cleanly.

Enabling `.protobuf = true` wires up three modules (for raw-byte applications using custom serialization, set `.protobuf = false` and import only `grpc_lite`):

| Module | Purpose |
| --- | --- |
| `grpc_lite` | `Channel`, `Server`, status codes, and transport lifecycle |
| `grpc_lite_protobuf` | Typed service registration and client adapters |
| `grpc_lite_protobuf_runtime` | Shared runtime imported as `protobuf` by generated files |

## 4. Write the server and client and run

Replace `src/main.zig` with the following complete program (starts a loopback server on an ephemeral port and issues a unary call):

```zig
const std = @import("std");
const grpc = @import("grpc_lite");
const grpc_pb = @import("grpc_lite_protobuf");
const demo = @import("demo_proto");

const AppError = error{OutOfMemory};
const State = struct {
    allocator: std.mem.Allocator,

    fn echo(self: *State, request: demo.EchoRequest) AppError!demo.EchoReply {
        return .{ .message = try self.allocator.dupe(u8, request.message) };
    }
};
const EchoApi = demo.EchoService(State, AppError);

pub fn main() !void {
    const allocator = std.heap.page_allocator;
    var state = State{ .allocator = allocator };
    var registration = grpc_pb.ServiceRegistration(EchoApi).init(
        allocator,
        &state,
        .{ .Echo = State.echo },
        .{},
    );
    defer registration.deinit();

    var server = try grpc.Server.init(allocator, .{});
    defer server.deinit();
    try registration.register(&server);
    try server.start();

    var address: [32]u8 = undefined;
    const target = try std.fmt.bufPrint(&address, "127.0.0.1:{d}", .{try server.port()});
    var channel = try grpc.Channel.init(allocator, target, .{});
    defer channel.deinit();

    var client = grpc_pb.ServiceClient(EchoApi).init(&channel);
    var result = try client.callUnary(
        allocator,
        "Echo",
        demo.EchoRequest{ .message = "hello" },
        .{},
    );
    defer result.deinit();
    if (!result.raw.status.isOk()) return error.RpcFailed;
    std.debug.print("Echo: {s}\n", .{result.response.?.message});
}
```

Build and run:

```sh
zig build
zig build run
```

Expected output: `Echo: hello`. Across separate processes, pass the server's address to the client; a host name target needs a `grpc.Runtime` (see [Unary calls & Channel](channels-and-unary.md#runtime-and-channel)).

## 5. Three conventions to keep in mind

- **Borrowed requests, freeable replies:** During handler execution, request fields are borrowed views valid only for that call; reply fields must be freeable with the registration allocator so the adapter can free them after encoding.
- **Reverse-order teardown:** Keep `state` and `registration` at fixed, valid addresses until `Server` finishes destroying. The `defer` ordering above ensures `result`, `Channel`, and `Server` are destroyed before `registration`.
- **Never block callback threads:** Native server handlers run on transport callback threads and must not block. If you need suspendable async handlers, use [Task-based RPCs (`std.Io` / `zio`)](task-based.md).

## Next steps

- Read [Protobuf & code generation](protobuf.md) for `.proto` output conventions, error mapping, and streaming bindings.
- Continue to [Unary calls & Channel](channels-and-unary.md) for deadlines, cancellation, and reconnects.
- Check [Streaming calls](streaming.md) for event-driven streams or [Task-based RPCs (`std.Io` / `zio`)](task-based.md) for sequential async code.
