---
title: C++ API
description: Call unary and streaming RPCs with the synchronous grpcpp facade, attach bounded executors, or use the low-level RAII C++ API.
---

# C++ API

grpc-lite layers two C++17 interfaces over the C ABI: most applications use the familiar synchronous `grpcpp` facade, while workloads needing non-blocking streaming callbacks or operational metrics use the low-level RAII C++ API. Neither raw interface requires Protobuf or Abseil.

| Layer | Headers | Best for |
| --- | --- | --- |
| **Synchronous `grpcpp` facade** | `<grpcpp/grpcpp.h>` + generated `*.grpc.pb.h` | Porting existing synchronous `grpc::*` code and writing blocking unary/streaming RPCs |
| **Low-level RAII C++ API** | `<grpc_lite/grpc_lite.hpp>` | Non-blocking event callbacks, hostname `Runtime` management, and operational/admission metrics |

## 1. Synchronous `grpcpp` facade (unary and streaming)

Issue synchronous calls and attach metadata directly on generated stubs (see [`examples/cpp/metadata_and_large.cc`](../../examples/cpp/metadata_and_large.cc)):

```cpp
#include "echo.grpc.pb.h"
#include <grpcpp/grpcpp.h>

auto channel = grpc::CreateChannel("127.0.0.1:50051", grpc::InsecureChannelCredentials());
auto stub = demo::EchoService::NewStub(channel);

demo::EchoRequest request;
request.set_message("hello");
demo::EchoReply response;
grpc::ClientContext context;
context.AddMetadata("x-consumer", "cpp-client");

const grpc::Status status = stub->Echo(&context, request, &response);
if (!status.ok()) {
  // Handle non-OK status via status.error_code() and status.error_message().
}
```

`<grpcpp/grpcpp.h>` provides source-compatible coverage for common synchronous operations:

- `grpc::Status`, canonical status codes, `grpc::ClientContext`, and `grpc::ServerContext`
- `Channel` and `grpc::ChannelArguments` (`max_unary_calls`, `max_unary_request_bytes`, `max_streams`, `max_stream_buffer_bytes`, and `max_response_header_list_size`)
- Synchronous unary, client streaming, server streaming, and bidirectional client stub methods
- Generated nested `Service` base classes paired with bounded-backpressure `grpc::ServerReader<T>`, `grpc::ServerWriter<T>`, and `grpc::ServerReaderWriter<W, R>`

> **Compatibility boundary:** This facade offers **source compatibility** for a curated synchronous subset only—**not** binary ABI compatibility, and excluding `CompletionQueue`, callback/reactor APIs, generic services, interceptors, and `grpc-core` internals.

Two behavioral details to note: `grpc::CreateChannel` accepts IPv4 and bracketed IPv6 literals; a host name target fails with `FAILED_PRECONDITION` there. For host names, use `grpc_lite::Runtime` with `grpc_lite::Channel::CreateManaged`. Stream admission rejections (`GRPC_LITE_ERROR_WOULD_BLOCK`) map to `RESOURCE_EXHAUSTED` in the facade.

## 2. Synchronous servers and executor ownership

grpc-lite does not spawn worker threads for application handlers. If server handlers perform blocking operations (such as database I/O or blocking `ServerReader` / `ServerWriter` calls), subclass the generated `Service` and bind an application-owned executor via `CreateEventService(executor, options)`:

```cpp
auto adapter = service.CreateEventService(executor, options);
if (!adapter->Register(server).ok()) return 1;
```

- **Lifetime order:** Create a separate adapter per `Server`; keep `service`, `executor`, and `adapter` alive until `Server` stops and every dispatched task finishes before destroying `service`.
- **Non-blocking `Submit`:** `grpc_lite::ServerExecutor` is application-owned and its `Submit` must **return immediately without blocking** (rejecting when queued work is full); handlers block only on executor worker threads. Rejected work ends with `RESOURCE_EXHAUSTED`.
- **Pre-dispatch gating & `EventService`:** `SynchronousServiceOptions::admission` accepts a non-blocking reactor hook to inspect metadata and gate requests before queuing onto the executor. Subclassing `EventService` directly for client or bidirectional streams delivers handles on reactor threads—hand the handle off to your worker threads before calling blocking `Read` helpers.

## 3. Low-level RAII C++ API

`<grpc_lite/cpp/...>` provides move-only RAII wrappers: `grpc_lite::Runtime`, `Channel`, `ClientStream`, `Server`, `Metadata`, `Status`, `ChannelOperationalStats`, and `ServerOperationalStats`.

- **When to use it:** Choose this layer when you want full event-driven stream control without manual C handle cleanup, or when reading `GetUnaryAdmissionStats`, `GetStreamAdmissionStats`, and `GetOperationalStats` (`grpc::Channel` and `grpc::Server` do not expose these getters).
- **Consistent defaults:** `grpc_lite::ChannelOptions` and `grpc_lite::ServerOptions` mirror all fields and default budgets from the C ABI.
- **Callback ownership:** Payloads, status, and metadata passed into low-level C++ callbacks are **owning copies** (unlike borrowed views in Zig and C), whereas `ServerStream` remains borrowed.

## 4. No-Zig bounded executor example

[`examples/cpp_bounded_executor`](../../examples/cpp_bounded_executor/main.cc) builds without Protobuf or Zig to demonstrate a bounded C++ executor: one worker thread, at most 1 in-flight request, zero wait queue, immediate `try_lock` rejection with `RESOURCE_EXHAUSTED` (application-layer backpressure independent of transport budgets), and `ServerCall::Abort()` on write failure.

Pair a source checkout with the matching transpiled-C bundle:

```bash
cmake -S grpc-lite/examples/cpp_bounded_executor -B build-bounded -G Ninja \
  -DGRPC_LITE_SOURCE_DIR="$PWD/grpc-lite" \
  -DGRPC_LITE_TRANSPILED_C_DIR="$PWD/grpc-lite-transpiled-c-0.8.0-linux-x86_64" \
  -DGRPC_LITE_ENABLE_PROTOBUF=OFF \
  -DCMAKE_DISABLE_FIND_PACKAGE_Protobuf=ON
cmake --build build-bounded --target grpc_lite_bounded_executor
ctest --test-dir build-bounded --output-on-failure
```

Select `linux-x86_64` or `linux-arm64` to match the host. Bundles support **cleartext only**, and offline builds require staging the `nghttp2` archive separately (see [Offline CMake builds](codegen-and-build.md#offline-cmake-builds)). **Production note:** transport drain timeouts do not join application worker threads; ensure downstream tasks finish within bounded time or cancellation and release all retained `ServerCall` handles before `Server` teardown.

## Next steps

- Check pure C integration and `struct_size` / ABI rules in [C ABI & pure C](c-abi.md).
- Inspect C++ budget and metrics queries in [Metrics & tuning](../operations/tuning-and-snapshots.md).
- Review installed C++ headers in [Upgrading](../operations/upgrading.md).
