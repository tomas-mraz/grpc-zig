---
title: Compatibility & scope
description: Supported platforms, protocol coverage, integration boundaries, and Zig unary cancellation semantics.
---

# Compatibility & scope

grpc-lite targets a curated gRPC subset that interoperates with official peers rather than reimplementing every upstream feature. This page documents supported platforms and capabilities, explicit exclusions, and the Zig unary cancellation contract.

## Platforms & networking

grpc-lite supports **Linux x86_64 and ARM64**. The transport probes `io_uring` on first use. If the kernel lacks the required operations or a sandbox blocks access, the same binary uses epoll. The selection is shared by all channels and servers in the process. Omit `-Dio_uring` or pass `-Dio_uring=auto` for this behavior. `-Dio_uring=false` always uses epoll without probing; `-Dio_uring=true` requires io_uring and does not fall back. Previously published C bundles retain their original requirements.

- **Targets:** Clients connect to IPv4 literals, bracketed IPv6 literals (for example `[::1]:50051`) and host names. Host names require a `Runtime` and are resolved with the system `getaddrinfo` on every platform (NSS and `/etc/hosts` with glibc, netd and Private DNS on Android); the IPv6 and IPv4 answers are raced with Happy Eyeballs. Legacy numeric forms such as `127.1` fail with `error.InvalidTarget`.
- **Server listeners:** Servers accept unbracketed IPv6 literals (such as `::1`) with `IPV6_V6ONLY=1` (IPv6 listeners do not accept IPv4 connections).

### Cross-compiled targets

These targets build from Linux; they are not tested in this repository.

- **Windows x86_64 and ARM64** (`*-windows-gnu`): mbedTLS and the libxev IOCP backend. The fast clock uses the monotonic clock (libcpucycles is not built) and multi-reactor servers are unavailable (no `SO_REUSEPORT`).
- **Android** (`aarch64-linux-android`): mbedTLS and the libxev epoll backend (apps may not use `io_uring`). Zig ships no Bionic, so the consumer passes its NDK libc paths file with `-Dlibc=<file>` (its `sys_include_dir` must be the architecture directory, e.g. `usr/include/aarch64-linux-android`) and sets the same file on its own compile step. The C dependencies are built with `-fPIC`, so they link into shared libraries such as an Android app.

## Capability matrix

| Capability | Support status | Notes |
| --- | --- | --- |
| Unary, client streaming, server streaming, bidirectional streaming | Supported | Raw Zig, typed Zig, `std.Io` task APIs, and curated synchronous C++ API |
| Metadata, deadlines, `gzip` / `identity`, graceful drain | Supported | Preserves percent-encoded UTF-8 status messages; accepts padded, unpadded, and comma-joined `-bin` values |
| Explicit cancellation | Supported (Zig & streaming) | Raw and typed Zig unary calls use `Cancellation`; streams use `cancel()`; the raw C unary API has no cancellation parameter |
| TLS 1.2+ with mandatory ALPN `h2` | Native Zig only | Optional system OpenSSL (3.5+ / 4.x) or pinned mbedTLS (`3.6.6`); explicit PEM roots required |
| mTLS | Native Zig only | Client PEM identity and server-required client verification with explicit trusted CAs |
| Transpiled-C release bundles | Linux x86_64 / ARM64 cleartext | No-Zig consumers; cleartext transport only |
| Reconnect & `GOAWAY` replacement | Supported | New connections **never** replay committed RPCs |

### Explicitly unsupported features

Applications must decide retry behavior explicitly according to their own RPC semantics. The following are out of scope:

- Automatic retry policies, hedging, and cacheable unary `GET` requests
- Service config, client-side load balancing, and xDS / ORCA / ALTS / cloud credentials
- Server reflection and gRPC health services
- Interceptors and middleware layers
- IPv6 zone IDs and dual-family single-socket listeners
- Dynamic TLS credential rotation and per-RPC peer identity authorization

### C & C++ compatibility boundaries

- The C ABI is **grpc-lite's own versioned ABI**, not `grpc-core`'s ABI.
- The `grpcpp`-shaped C++ facade provides **source compatibility** for a curated synchronous subset only; it does not promise binary ABI compatibility, official generated glue, `CompletionQueue`, or callback / reactor APIs.
- Typed C++ services depend on the application's official Protobuf runtime and bindings regenerated with `protoc-gen-grpc_lite_cpp`.
- No substitute `absl/*` headers are installed.

## Interoperability verification

Interoperability is tested against official **grpc-go** peers and public HTTP/2 framing tools covering `empty_unary`, `large_unary`, `special_status_message`, `unimplemented_method`, `unimplemented_service`, compressed unary calls, all streaming cardinalities, `rpc_soak`, `channel_soak`, and TLS ALPN, minimum-version, and bad-cipher-suite cases. Passing these profiles demonstrates wire compatibility for the curated subset, not support for all upstream gRPC features.

## Zig unary cancellation contract

Pass a single-use `grpc.Cancellation` via `CallOptions.cancellation` to `Channel.callUnary` or `Channel.callUnaryAsync` (typed Zig unary adapters forward the same option). Calls without it keep default behavior.

```zig
var cancellation = try grpc.Cancellation.init(allocator);
defer cancellation.deinit();
try channel.callUnaryAsync("/example.Echo/Unary", request, .{
    .cancellation = &cancellation,
}, callbacks);
cancellation.cancel(); // Safe from another thread.
```

Lifecycle and race rules:

- `cancel()` is idempotent and non-blocking. Canceling before submission prevents sending the request; canceling an in-flight call resets its HTTP/2 stream.
- Cancellation does not wait for queued socket writes to flush. Even after the application receives `cancelled`, the transport retains the request and its budget reservation until the HTTP/2 stream exits completely.
- The transport event loop arbitrates cancellation, deadlines, and responses uniformly: **first terminal transition wins**. Accepted async calls still guarantee exactly one `on_complete` callback; calling `cancel()` after completion (or even after `Channel` teardown) is safe.
- Cancellation does not roll back server-side business effects or forcibly interrupt synchronous handlers already running.
- Copying or reusing a `Cancellation` across calls is prohibited (reuse returns `CancellationAlreadyUsed`); even a failed admission may already consume the handle.
- `deinit()` releases handle ownership without issuing cancellation; accepted calls retain their internal state.
- Never access a `Cancellation` concurrently with its own `deinit()`. Its allocator must support cross-thread frees and stay valid until stream exit (with `Channel` teardown as the safe boundary). Callback context and result borrowing rules remain unchanged.

## Next steps

- Review [Upgrading](operations/upgrading.md) for ABI/API stability boundaries and exported inventories.
- Inspect the [official interoperability matrix](../tests/official/README.md) on GitHub.
- Continue to the [Zig quickstart](zig/getting-started.md) or [C & C++ quickstart](c-cpp/getting-started.md).
