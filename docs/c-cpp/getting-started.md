---
title: Getting started
description: Integrate grpc-lite into a CMake project and run your first typed C++ server and client.
---

# Getting started with C & C++

This guide integrates grpc-lite into a CMake project, generates typed C++ service bindings from `.proto`, and runs your first loopback server and client.

> **Key differences from official gRPC:**
> - The C and C++ APIs currently support **cleartext transport only** (native Zig TLS support is not exposed here) on Linux x86_64 or ARM64 systems. Previously published bundles require `io_uring`; builds from the current source fall back to epoll automatically.
> - No Zig installation required: pair a release tag source archive with the matching architecture's transpiled-C release bundle to build directly with CMake and Clang.
> - grpc-lite **does not install** substitute `absl/*` headers; existing official C++ service definitions must be regenerated with `protoc-gen-grpc_lite_cpp`.

## Choose your API layer

All C and C++ layers share the same lightweight transport core:

| Application need | Header | CMake target |
| --- | --- | --- |
| Typed C++ service (most common, sync `grpcpp` style) | Generated `echo.grpc.pb.h` | `grpc_lite::grpcpp_protobuf` |
| Raw-byte C++ (RAII handles + callbacks, no Protobuf) | `<grpc_lite/grpc_lite.hpp>` | `grpc_lite::grpcpp` |
| Pure C raw bytes (opaque handles + stable ABI) | `<grpc_lite/grpc_lite.h>` | `grpc_lite::c` |

The walkthrough below uses **typed C++** (see [C ABI & pure C](c-abi.md) for a standalone C example).

## 1. Obtain dependencies and artifacts

### Option A: CMake source build (no Zig required)

Requires **CMake 3.20+**, **Ninja**, and **Clang** C/C++ compilers.

Pick a release tag (for example `0.7.0`) from [GitHub Releases](https://github.com/fanyang89/grpc-lite/releases) and download **all three matching files**: the source archive, the transpiled-C asset bundle for your architecture, and its `.sha256` checksum (source tag and bundle version must match; the transpiled-C tarball alone is not a complete source tree). Set `VERSION` (without leading `v`) and `ARCH` (`x86_64` or `arm64`):

```sh
VERSION=... # Selected release version
ARCH=x86_64
BASE="https://github.com/fanyang89/grpc-lite"
BUNDLE="grpc-lite-transpiled-c-${VERSION}-linux-${ARCH}"
mkdir -p third_party
curl -fL "$BASE/archive/refs/tags/v${VERSION}.tar.gz" -o third_party/grpc-lite-source.tar.gz
curl -fL "$BASE/releases/download/v${VERSION}/${BUNDLE}.tar.gz" -o "third_party/${BUNDLE}.tar.gz"
curl -fL "$BASE/releases/download/v${VERSION}/${BUNDLE}.tar.gz.sha256" -o "third_party/${BUNDLE}.tar.gz.sha256"
(cd third_party && sha256sum --check "${BUNDLE}.tar.gz.sha256")
mkdir -p third_party/grpc-lite
tar -xzf third_party/grpc-lite-source.tar.gz --strip-components=1 -C third_party/grpc-lite
tar -xzf "third_party/${BUNDLE}.tar.gz" -C third_party
```

CMake fetches and builds pinned `nghttp2` sources during configure (see [Offline CMake builds](codegen-and-build.md#offline-cmake-builds) for air-gapped environments).

### Option B: Installed prefix

If grpc-lite is already installed (for example via `zig build -Doptimize=ReleaseSafe --prefix /path/to/prefix`), pass `-DCMAKE_PREFIX_PATH=/path/to/prefix` to CMake.

## 2. Define the schema and configure `CMakeLists.txt`

Install the official Protobuf C++ runtime and a matching `protoc` via your system package manager (grpc-lite provides the service codegen plugin only, not Protobuf itself).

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

Create `CMakeLists.txt` (for an installed prefix, replace `find_package(Protobuf ...)`, `GRPC_LITE_ENABLE_PROTOBUF`, and `add_subdirectory` with `find_package(grpc_lite CONFIG REQUIRED COMPONENTS protobuf)`):

```cmake
cmake_minimum_required(VERSION 3.20)
project(echo_app LANGUAGES C CXX)
set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)

find_package(Protobuf REQUIRED)
set(GRPC_LITE_ENABLE_PROTOBUF ON CACHE BOOL "Enable typed C++")
add_subdirectory(third_party/grpc-lite)

set(generated "${CMAKE_CURRENT_BINARY_DIR}/generated")
set(schema "${CMAKE_CURRENT_SOURCE_DIR}/proto/echo.proto")
add_custom_command(
  OUTPUT "${generated}/echo.pb.cc" "${generated}/echo.pb.h"
         "${generated}/echo.grpc.pb.cc" "${generated}/echo.grpc.pb.h"
  COMMAND "${CMAKE_COMMAND}" -E make_directory "${generated}"
  COMMAND "$<TARGET_FILE:protobuf::protoc>"
    "--proto_path=${CMAKE_CURRENT_SOURCE_DIR}/proto"
    "--cpp_out=${generated}"
    "--plugin=protoc-gen-grpc_lite_cpp=$<TARGET_FILE:grpc_lite::protoc-gen-grpc_lite_cpp>"
    "--grpc_lite_cpp_out=${generated}" "${schema}"
  DEPENDS "${schema}" protobuf::protoc grpc_lite::protoc-gen-grpc_lite_cpp
  VERBATIM)

add_library(echo_proto STATIC
  "${generated}/echo.pb.cc" "${generated}/echo.pb.h"
  "${generated}/echo.grpc.pb.cc" "${generated}/echo.grpc.pb.h")
target_include_directories(echo_proto PUBLIC "${generated}")
target_link_libraries(echo_proto PUBLIC grpc_lite::grpcpp_protobuf)

add_executable(echo_app main.cc)
target_link_libraries(echo_app PRIVATE echo_proto)
```

> **Compiler note:** Use Clang as shown above. In historical validation, the v0.5.0 x86_64 bundle passed with Clang 22.1.8 and Protobuf 3.19.6, whereas GCC 16.2.1 on the same host stalled in the service plugin during startup. Always use a fresh build directory when switching compilers.

## 3. Write the server and client and run

Write `main.cc` (starts a loopback server and sends one unary call via the synchronous `grpc::*` facade; note `EventService` handlers run on transport threads and must not block):

```cpp
#include "echo.grpc.pb.h"
#include <grpcpp/grpcpp.h>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <iostream>
#include <string>
#include <utility>

class EchoService final : public demo::EchoService::EventService {
 public:
  std::atomic<bool> finish_failed{false};
  void Echo(const grpc_lite::ServerContext&, demo::EchoRequest request,
            grpc_lite::UnaryCall<demo::EchoReply> call) noexcept override {
    demo::EchoReply response;
    response.set_message(request.message());
    if (!call.Finish(std::move(response)).ok()) finish_failed.store(true);
  }
};

int main() {
  EchoService service;
  grpc_lite::Server server;
  if (!grpc_lite::Server::Create({}, &server).ok()) return 1;
  if (!service.Register(server).ok() || !server.Start().ok()) return 1;
  std::uint32_t port = 0;
  if (!server.Port(&port).ok()) return 1;

  grpc::ChannelArguments args;
  args.SetAllowInitialOffline(false);
  auto channel = grpc::CreateCustomChannel(
      "127.0.0.1:" + std::to_string(port), grpc::InsecureChannelCredentials(), args);
  auto stub = demo::EchoService::NewStub(channel);

  demo::EchoRequest request;
  request.set_message("hello");
  demo::EchoReply response;
  grpc::ClientContext context;
  context.set_deadline(std::chrono::system_clock::now() + std::chrono::seconds(5));

  const grpc::Status status = stub->Echo(&context, request, &response);
  server.Shutdown();
  server.Wait();
  if (!status.ok()) {
    std::cerr << status.error_message() << '\n';
    return 1;
  }
  if (service.finish_failed.load()) return 1;
  std::cout << "Echo: " << response.message() << '\n';
}
```

Configure, build, and run:

```sh
cmake -S . -B build -G Ninja \
  -DCMAKE_C_COMPILER=clang -DCMAKE_CXX_COMPILER=clang++ \
  -DGRPC_LITE_TRANSPILED_C_DIR="$PWD/third_party/$BUNDLE"
cmake --build build
./build/echo_app
```

Expected output: `Echo: hello`. Keep `service` alive until `server` has stopped. If server handlers perform blocking operations, subclass the generated `Service` class paired with a bounded application-managed executor instead (see [C++ API](cpp-api.md)).

## Next steps

- Read [Codegen & CMake builds](codegen-and-build.md) for codegen options, offline CMake builds, and sanitizers.
- Continue to [C++ API](cpp-api.md) for synchronous unary/streaming APIs, executor integration, and low-level RAII handles.
- See [C ABI & pure C](c-abi.md) for pure C usage and ABI compatibility rules.
