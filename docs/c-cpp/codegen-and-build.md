---
title: Codegen & CMake builds
description: Generate C++ service bindings, configure transpiled-C and offline CMake builds, and apply Abseil and sanitizer rules.
---

# Codegen & CMake builds

This page explains how to generate C++ service bindings with `protoc-gen-grpc_lite_cpp`, pair transpiled-C release bundles for online or offline CMake builds, and apply Abseil and ASan/UBSan settings.

## 1. Generating typed C++ service code

`protoc-gen-grpc_lite_cpp` emits synchronous service bindings alongside standard `protoc` C++ message files (`*.pb.h` / `*.pb.cc`) covering unary, client streaming, server streaming, and bidirectional streaming. Each service defines both the non-blocking `EventService` base and the virtual `grpcpp`-shaped nested `Service`. Official `grpc_cpp_plugin` outputs (`*.grpc.pb.cc`) do not link against grpc-lite and must be regenerated with this plugin.

```bash
protoc -I proto \
  --cpp_out=generated \
  --plugin=protoc-gen-grpc_lite_cpp=zig-out/bin/protoc-gen-grpc_lite_cpp \
  --grpc_lite_cpp_out=generated \
  proto/echo.proto
```

Keep generated `*.pb.*` and `*.grpc.pb.*` in your build directory; never commit hand-edited outputs or mix in official gRPC stubs.

### Choosing CMake link targets

Request the `protobuf` component from an installed prefix:

```cmake
find_package(grpc_lite 0.4 CONFIG REQUIRED COMPONENTS protobuf)
target_link_libraries(echo_proto PUBLIC grpc_lite::grpcpp_protobuf)
```

- `grpc_lite::grpcpp_protobuf` finds your application's official Protobuf package and links `protobuf::libprotobuf` transitively while keeping `grpc_lite::c` and `grpc_lite::grpcpp` free of Protobuf.
- When Protobuf exports `protobuf::libprotobuf-lite`, `grpc_lite::grpcpp_protobuf_lite` is also defined for lite-runtime codegen. Ensure `protoc` matches the linked runtime version.
- See [`examples/cpp`](../../examples/cpp) for a complete typed C++ build:
  ```bash
  cmake -S examples/cpp -B build-cpp -G Ninja \
    -DCMAKE_PREFIX_PATH="$PWD/zig-out"
  cmake --build build-cpp
  ```

## 2. CMake source builds and transpiled-C bundles

GitHub's auto-generated source archives omit generated C sources by design. To build with CMake without Zig, pair a release tag source checkout with the same version's `grpc-lite-transpiled-c-<version>-linux-<arch>.tar.gz` bundle (`linux-x86_64` or `linux-arm64`; CMake rejects architecture mismatches):

```bash
sha256sum --check grpc-lite-transpiled-c-0.8.0-linux-x86_64.tar.gz.sha256
tar -xzf grpc-lite-transpiled-c-0.8.0-linux-x86_64.tar.gz
cmake -S grpc-lite -B build \
  -DGRPC_LITE_TRANSPILED_C_DIR="$PWD/grpc-lite-transpiled-c-0.8.0-linux-x86_64"
```

- **Bundle boundaries:** Each transpiled-C archive contains only its manifest, two generated C translation units, and the matching `zig.h`, and supports **cleartext transport on Linux x86_64 and ARM64 only** (CMake rejects `GRPC_LITE_ENABLE_TLS=ON`). `sha256sum --check` verifies file integrity only, not publisher identity.
- **Target differences:** After setting `GRPC_LITE_TRANSPILED_C_DIR` and calling `add_subdirectory(...)`, link `grpc_lite::c`, `grpc_lite::grpcpp`, or (with `GRPC_LITE_ENABLE_PROTOBUF=ON`) `grpc_lite::grpcpp_protobuf`. Note that in source builds both `grpc_lite::c` and `grpc_lite::c_static` resolve to the static archive, whereas in installed prefixes `grpc_lite::c` points to the versioned shared library and `grpc_lite::c_static` points to the static archive.

### Offline CMake builds

Transpiled-C bundles do not vendor `nghttp2`. For air-gapped builds, stage its tarball locally with a SHA-256 hash and set `GRPC_LITE_NO_NETWORK=ON`:

```bash
cmake -S grpc-lite -B build \
  -DGRPC_LITE_TRANSPILED_C_DIR="$PWD/grpc-lite-transpiled-c-0.8.0-linux-x86_64" \
  -DGRPC_LITE_NO_NETWORK=ON \
  -DGRPC_LITE_NGHTTP2_URL="file://$PWD/deps/nghttp2.tar.gz" \
  -DGRPC_LITE_NGHTTP2_URL_HASH=SHA256=...
```

When `GRPC_LITE_NO_NETWORK` is off, `nghttp2` may use a nested source tree and defaults to a pinned archive.

## 3. Abseil policy

grpc-lite exposes **no** Abseil symbols in its `grpcpp`-shaped API and **never installs** substitute `absl/*` headers. Any Abseil used internally by Protobuf stays a transitive dependency of your Protobuf package; if application code includes `<absl/...>` directly, supply Abseil in the application or migrate those call sites separately.

## 4. Sanitizers in downstream builds

Because Zig's C backend reconstructs imported C types (including opaque pointers and `nghttp2` callbacks), Clang's UBSan `function` check cannot match reconstructed signatures to the original C declarations:

- Compile the C runtime and its C dependencies with `-fsanitize=address,undefined -fno-sanitize=function` (application C++ targets may keep full `-fsanitize=address,undefined` without that exclusion) and pass sanitizer flags when linking.
- Zig thread startup installs an alternate signal stack. Run ASan binaries with `ASAN_OPTIONS=detect_leaks=1:halt_on_error=1:use_sigaltstack=0` so ASan does not unmap that stack on pthread exit (bounds and leak detection stay active), and add `UBSAN_OPTIONS=halt_on_error=1`. These flags establish a verified test configuration rather than complete function-pointer sanitizer coverage.

## Next steps

- Learn synchronous unary/streaming calls, executor binding, and the low-level RAII C++ API in [C++ API](cpp-api.md).
- Inspect public headers and upgrade checklists in [Upgrading](../operations/upgrading.md).
- Plan capacity budgets for C++ servers in [Resource limits](../operations/resource-limits.md).
