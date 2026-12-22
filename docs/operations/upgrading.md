---
title: Upgrading
description: Supported Zig, C, and C++ public surface inventory, compatibility guarantees, ABI rules, and upgrade checklist.
---

# Upgrading

grpc-lite is currently pre-1.0 (`0.x`). This page defines the supported Zig, C, and C++ public interfaces, compatibility commitments, and steps for upgrading safely.

## Compatibility boundaries

| Surface | Guarantee |
| --- | --- |
| Zig package modules & build helpers | Source API targeting the pinned Zig toolchain (`0.17.0`). Upgrades require recompiling consumers; no Zig binary ABI stability is promised. |
| `<grpc_lite/grpc_lite.h>` | grpc-lite's own versioned C ABI. Release-baseline tests guard "old headers + newer shared library" compatibility on supported native Linux platforms. |
| `<grpc_lite/cpp/...>` and curated `<grpcpp/...>` | C++17 source API only. Recompile all callers and regenerate service bindings on upgrades; no C++ object layout or `grpcpp` binary ABI stability is promised. |
| gRPC protocol | Verified for the curated interop subset only; does not imply source or binary compatibility with `grpc-core`. |

> **Pre-1.0 note:** Prior to `1.0`, Zig and C++ source APIs may still introduce breaking changes. Regression suites guard against accidental breakage rather than promising universal `0.x` source compatibility. The C ABI follows independent major/minor/SONAME versioning separate from the product release version (see [C ABI & pure C](../c-cpp/c-abi.md)).

## Supported surface inventory

### Zig

Always import `grpc_lite` (never import `src/` via relative file paths). The root exports below and their documented operations form the supported transport source API:

| Group | Exported symbols |
| --- | --- |
| Runtime & connection | `version`, `Runtime`, `Channel`, `ChannelOptions`, `ReconnectOptions`, `ClientTlsOptions`, `ClientTlsIdentity` |
| Unary calls | `CallOptions`, `Cancellation`, `CallResult`, `AsyncCallResult`, `UnaryCallCallbacks`, `UnaryHandler`, `UnaryResponse` |
| Budgets & operational metrics | `UnaryAdmissionOptions`, `UnaryAdmissionStats`, `StreamAdmissionOptions`, `StreamAdmissionStats`, `ChannelOperationalStats`, `ServerOperationalStats` |
| Server | `Server`, `ServerOptions`, `ServerTlsOptions`, `ServerLocalAddress`, `ServerContext` |
| Streaming calls | `StreamBufferLimits`, `StreamOptions`, `StreamSendOptions`, `StreamReceiveAction`, `ClientStream`, `ClientStreamCallbacks`, `ServerStream`, `ServerStreamHandler`, `ServerCall`, `ServerCallId`, `ServerTerminalReason`, `ServerInitialMetadataMode` |
| Shared value types | `Metadata`, `MetadataEntry`, `Status`, `StatusCode`, `Compression`, `Logger`, `LogLevel` |

- **Namespaces:** The root module also exports `call`, `channel`, `compression`, `frame`, `log`, `message`, `metadata`, `server`, `service`, `status`, `stream`, and `xev`. Prefer the root aliases above; `log` and `xev` expose pinned dependency APIs without independent version guarantees. `grpc.internal`, framing/message helpers, private Zig files, C bindings, reactor internals, and allocator internals are unsupported.
- **Task adapters (`grpc_lite_async` / `grpc_lite_protobuf_async`):** `grpc_lite_async` exports `Client`, `Stream`, `StreamMessage`, `StreamResult`, `Server`, `ServerOptions`, `ServerCall`, `ServerHandler`, and `UnaryHandler` (native `Channel.initIo`, `Channel.callUnaryIo`, and `Server.initIo` also provide task-friendly waits). With `.protobuf = true`, `grpc_lite_protobuf_async` exports `ServiceClient`, `TypedResult`, `ClientStream(Request, Response)`, `StreamMessage(Response)`, `StreamResult`, `ServiceServer`, `ServerCall(Request, Response)`, and `UnaryServerOptions`. See [Task-based RPCs](../zig/task-based.md).
- **Typed Protobuf (`grpc_lite_protobuf` / `grpc_lite_protobuf_runtime`):** Enabled via `.protobuf = true`; exports `ServiceClient`, `ServiceRegistration`, `StreamRegistration`, `TypedResult`, `ClientStream`, `ClientStreamView`, `ClientStreamCallbacks`, `ServerStream`, `ServerStreamHandler`, `MethodKind`, `methodPath`, `methodKind`, `RequestType`, `ResponseType`, and `runtime`. Build helpers export `createProtocStep` and `protobuf_codegen` (pair with `orelse return` for lazy dependency fetches).
- **Profiling & `tcmalloc` (`grpc_lite_gperftools`):** Enabled via `.gperftools = true` / `.tcmalloc = true`; see [tcmalloc & profiling](profiling.md).

### Installed C & C++ headers

- **C (`grpc_lite/grpc_lite.h`):** Opaque handles, value structs, callbacks, `*_INIT` macros, ABI/feature inspection, and declared functions.
- **Low-level C++ (`grpc_lite/grpc_lite.hpp` and `grpc_lite/cpp/{channel,client_stream,metadata,runtime,server,status,sync_service,typed_service}.hpp`):** Move-only owning wrappers, metadata/status values, operational metrics, raw callbacks, typed calls/registration, and application-owned executors and admission hooks (excluding `internal` namespaces and private members).
- **Curated `grpcpp` facade:** `grpcpp/grpcpp.h`, `channel.h`, `channel_arguments.h`, `client_context.h`, `create_channel.h`, `server_context.h`, `security/credentials.h`, and `support/{status,status_code_enum,stub_options,sync_stream}.h`. Supports status codes, contexts/metadata, cleartext channels/args, and synchronous unary plus all three streaming modes (`StubInterface`, `Stub`, `EventService`, and nested `Service`). Only methods actually declared in these headers exist.
- **Exclusions:** `grpcpp/impl/*` exists solely for generated code (not an application API). Official gRPC generated glue, `grpc-core` ABI, `CompletionQueue`, callback/reactor APIs, generic services, interceptors, load balancing, xDS, auth/cloud credentials, substitute Abseil headers, and C/C++ TLS are excluded. See [AGENTS.md](../../AGENTS.md) for authoritative scope decisions.

## Upgrade checklist

1. **Record your baseline:** Note current and target commits/versions, Zig toolchain version, target arch, feature flags, C/C++ compiler, and Protobuf compiler/runtime versions, and review release notes.
2. **Align the toolchain:** Run `mise install` and `mise run bootstrap` in source checkouts (`mise.toml` and `build.zig.zon` currently pin **Zig 0.17.0**), targeting Linux x86_64 or ARM64. New source builds fall back to epoll automatically if `io_uring` is unavailable.
3. **Zig projects:** Re-fetch `grpc_lite` URL/hash with `zig fetch`, rebuild from public imports (raw consumers keep `.protobuf = false`), and enable typed, profiling, or TLS modules explicitly as needed.
4. **C++17 projects:** Recompile against the new installation prefix, regenerate `*.pb.*` with matching `protoc --cpp_out`, and regenerate `*.grpc.pb.*` with updated `protoc-gen-grpc_lite_cpp --grpc_lite_cpp_out`. Never link stale official `grpcpp` stubs.
5. **No-Zig CMake builds:** Pair the **matching release version** of the source tarball and architecture-specific transpiled-C bundle, verify `.sha256`, and stage the `nghttp2` archive with its SHA-256 hash for air-gapped builds (cleartext only).
6. **Migrate behavior changes & test:** Apply any applicable migrations below and test under representative load and drain/teardown paths (maintainers must pass `mise run check` before pushing).

### Recent API changes & migrations

| Change | Migration action |
| --- | --- |
| Standalone sync stream header | `<grpcpp/support/sync_stream.h>` is self-contained as a first `#include`; header-ordering workarounds are no longer needed. |
| Event-driven streaming & owning `ServerCall` | Keep callbacks non-blocking; half-close with `closeSend` / `CloseSend` / `WritesDone` and cancel explicitly to stop both directions; retain/clone `ServerCall` for cross-thread work instead of caching borrowed `ServerStream` or contexts. |
| Async unary & Zig cancellation | Adopt `UnaryCallCallbacks` / `AsyncCallResult` (one callback on accepted calls; zero callbacks on immediate error; copy borrowed slices before return). Pass single-use `Cancellation` via `CallOptions` (`cancel()` requests abort; `deinit()` frees ownership only) per the [Zig unary cancellation contract](../compatibility.md#zig-unary-cancellation-contract). |
| Bounded server caps & unary admission (C ABI 1.7) | Initialize C options with `*_INIT` macros and keep `struct_size` (older prefixes inherit bounded defaults). Handle `RESOURCE_EXHAUSTED` from C/C++ unary admission rejections. |
| Streaming admission (C ABI 1.8) | Budget by retained streams plus `inbound + outbound` buffer caps. Handle Zig `StreamAdmissionRejected`, raw C/C++ `WOULD_BLOCK` / `WouldBlock`, or `grpcpp` `RESOURCE_EXHAUSTED`. Terminal handles retain reservation until destroyed. |
| Operational metrics (C ABI 1.9) | Use Zig root aliases or raw C/C++ getters (omitted on `grpc::`). Initialize C output structs; returned values need no cleanup and do not bound process heap/RSS. Join readers before destroying or moving owners. |

### General upgrade reminders

- Free blocking unary results using their result allocator or C `*_destroy` functions.
- Zig and C callback views are borrowed for callback scope only; low-level C++ callbacks deliver owning copies of payloads, status, and metadata (`ServerStream` stays borrowed).
- Destroy owning client streams outside callbacks.
- Stop and join application worker threads and release all retained `ServerCall` handles before destroying `Server`.
- Keep `Runtime` alive longer than every dependent handle; it is required for host name targets and its `deinit` waits for running lookups.

## Verifying an upgrade

Rebuild against matched headers and runtime libraries, regenerate typed C++ stubs, and validate every RPC cardinality alongside cancellation, deadlines, overload rejection, and shutdown/drain paths under representative traffic. Package smoke tests and C ABI baseline checks cover curated regression cases rather than every compiler/platform matrix or C++ binary compatibility.

## Next steps

- Re-read [Compatibility & scope](../compatibility.md) and [Resource limits](resource-limits.md).
- Jump into [Zig quickstart](../zig/getting-started.md) or [C & C++ quickstart](../c-cpp/getting-started.md).
