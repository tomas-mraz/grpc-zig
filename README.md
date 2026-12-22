# grpc-lite

[![CI](https://github.com/fanyang89/grpc-lite/actions/workflows/ci.yml/badge.svg)](https://github.com/fanyang89/grpc-lite/actions/workflows/ci.yml)
[![codecov](https://codecov.io/gh/fanyang89/grpc-lite/graph/badge.svg)](https://codecov.io/gh/fanyang89/grpc-lite)
[![Release](https://img.shields.io/github/v/release/fanyang89/grpc-lite)](https://github.com/fanyang89/grpc-lite/releases)
[![Zig](https://img.shields.io/badge/Zig-stable-f7a41d?logo=zig&logoColor=white)](https://ziglang.org/)
[![License](https://img.shields.io/github/license/fanyang89/grpc-lite)](LICENSE)

## Fork

This is a fork of [fanyang89/grpc-lite](https://github.com/fanyang89/grpc-lite), based on
upstream commit `d7065e0`. Changes from upstream:

- **DNS:** system `getaddrinfo` on `Runtime` threads instead of c-ares, with Happy Eyeballs.
- **macOS:** kqueue backend fixes and a macOS arm64 CI workflow.
- **Windows:** cross-compiles with mbedTLS and IOCP; not tested yet.
- **Android:** cross-compiles with mbedTLS, epoll and `-Dlibc=<NDK libc file>`; not tested yet.
- **IPv6:** strict RFC 4291 literal parser.
- **No Bazel:** upstream's Bazel build is not taken.
- **CI:** documentation deploy runs only upstream.

A lightweight, streaming-first gRPC runtime for Zig with stable C and focused C++ APIs.

grpc-lite delegates HTTP/2 framing, HPACK, stream state, and flow control to nghttp2;
libxev owns sockets and event loops. The transport keeps protobuf optional and exposes raw
wire bytes, explicit allocators, deterministic teardown, and bounded backpressure.

## Highlights

| Transport | Runtime | Integration |
| --- | --- | --- |
| Unary and full-duplex streaming | Persistent multiplexed channels | Raw Zig and stable C APIs |
| Cleartext HTTP/2 and optional native Zig TLS | IP literal or host name targets (system resolver) | Typed zig-protobuf adapters |
| Deadlines and cancellation | GOAWAY replacement and reconnect | Focused grpcpp-shaped C++ facade |
| ASCII and binary metadata | Graceful server drain | CMake builds from release-generated C without Zig |
| Per-message identity or gzip | Multi-reactor Linux servers | Generated C++ service glue |

## Quick Start

### Zig

Follow the [Zig quickstart](docs/zig/getting-started.md) to add grpc-lite with
`zig fetch --save`, configure your application's `build.zig`, define a `.proto`,
and build a typed client/server with `zig build`.

For sequential-looking asynchronous RPCs, see the [task-based RPCs guide](docs/zig/task-based.md).
Run the self-contained typed unary/streaming example from a checkout:

```sh
mise run example-zio-typed
```

For applications that already handle protobuf wire bytes, import the raw module:

```zig
const grpc_lite = b.dependency("grpc_lite", .{
    .target = target,
    .optimize = optimize,
    .protobuf = false,
});
exe.root_module.addImport("grpc_lite", grpc_lite.module("grpc_lite"));
```

The raw module does not import zig-protobuf. Package consumers default to protobuf support
being disabled; setting `.protobuf = false` explicitly guarantees that zig-protobuf and
its host code-generation dependencies are not resolved. Set `.protobuf = true` only for
the separate typed adapter and code-generation modules.

```zig
const grpc = @import("grpc_lite");

var channel = try grpc.Channel.init(allocator, "127.0.0.1:50051", .{});
defer channel.deinit();

var result = try channel.callUnary(
    allocator,
    "/demo.EchoService/Echo",
    protobuf_wire_bytes,
    .{},
);
defer result.deinit();
```

### C and C++

Git checkouts and GitHub's automatic “Source code” archives intentionally omit generated
C. To build with CMake without Zig, download the same-version
`grpc-lite-transpiled-c-0.8.0-linux-x86_64.tar.gz` release asset and its checksum, verify
and extract it, then configure the source tree with
`-DGRPC_LITE_TRANSPILED_C_DIR=<extracted-root>`.

Use the `linux-arm64` asset instead on Linux ARM64.

The generated-only asset supports insecure Linux x86_64 and ARM64 and contains no third-party
dependencies. TLS is out of scope for this transpiled-C release bundle until separately
selected; the CMake source build rejects `GRPC_LITE_ENABLE_TLS=ON`. This bundle decision
does not affect optional TLS in the native Zig build. A fully offline configure must also
provide a hashed local `file://` archive for nghttp2 and set
`GRPC_LITE_NO_NETWORK=ON`. `sha256sum --check` detects corruption, but a checksum hosted
beside an asset is not by itself publisher authentication.

Typed generated C++ services keep the official Protobuf runtime as an explicit external
dependency; the raw transport and grpcpp-shaped facade do not require Protobuf or
Abseil. See [the C and C++ quickstart](docs/c-cpp/getting-started.md) for extraction, offline CMake,
and code-generation details. The native Zig build supports Linux x86_64 and arm64, with
TLS available through an optional native build with system OpenSSL (3.5+/4.x) or pinned mbedTLS.

## Compatibility

The `grpc-lite-streaming-insecure-v2` profile covers raw unary, client-streaming,
server-streaming, and bidirectional streaming. It is continuously tested against
official grpc-go peers and public HTTP/2 framing suites on x86_64 and arm64.

| Capability | Status |
| --- | --- |
| Raw unary and all streaming cardinalities | Supported |
| Typed zig-protobuf unary and streaming | Supported |
| Metadata, deadlines, gzip, GOAWAY, drain | Supported |
| Native Zig TLS 1.2+, ALPN `h2`, explicit PEM credentials | Optional |
| Transpiled-C release bundle TLS | Out of scope |
| grpcpp-shaped synchronous common API | Selected subset |
| Official Protobuf C++ runtime | Optional external typed-code dependency |
| General Abseil compatibility | Out of scope |
| Native Zig mTLS client identities and required server-side client verification | Optional |
| Native Zig IPv4 and IPv6 literal-address transport | Supported; loopback TLS and C/C++ transport tests |
| Host name targets (system `getaddrinfo`), Happy Eyeballs | Supported; requires a `Runtime` |
| IPv6 zone IDs, dual-family Server listeners | Out of scope |
| Retries, reflection, xDS | Out of scope |

For IPv6, use a bracketed Channel target such as `[::1]:50051` and an unbracketed
Server `host` such as `::1` or `::`. IPv6 listeners explicitly use `IPV6_V6ONLY=1`.
Host name targets such as `api.example.com:50051` need a `Runtime`; they are resolved with
the system resolver and the IPv6 and IPv4 answers are raced (Happy Eyeballs). When an IP
literal target's server certificate names a host, set `TlsOptions.server_name`.
Automated IPv6 loopback coverage includes
native TLS IP/DNS SAN verification and rejection, C/C++ consumers, cleartext bundle
consumers, and bidirectional grpc-go interop (unary, streaming, large messages and
cancellation). Bundle consumer CI runs on native Linux x86_64 and ARM64; a local
`mise run check` validates only the host architecture. Cross-interface routing and
non-loopback deployments need environment-specific validation. Release bundles
remain cleartext-only.

See [the official interoperability profile](tests/official/README.md) for current cases
and results. grpc-lite does not provide grpc-core ABI compatibility or the full grpcpp
CompletionQueue, callback/reactor, generic service, or policy stack.

## Documentation

Read the [documentation site](https://fanyang89.github.io/grpc-lite/).

- [Zig guide](docs/zig/getting-started.md): quickstart, channels, streaming, servers, TLS, and protobuf
- [Task-based Zig RPCs](docs/zig/task-based.md): unary/streaming clients and server handlers with std.Io and zio
- [C and C++ guide](docs/c-cpp/getting-started.md): stable ABI, source builds, grpcpp facade, and codegen
- [Public API & upgrading](docs/operations/upgrading.md): supported surfaces, compatibility boundaries, and consumer fixtures
- [Snapshots & capacity tuning](docs/operations/tuning-and-snapshots.md): resource budgets and overload diagnosis
- [Compatibility & scope](docs/compatibility.md): supported platforms and gRPC features

The [public surface inventory](docs/operations/upgrading.md#supported-surface-inventory) defines
supported Zig exports and installed C/C++ headers. Implementation namespaces and
lower-level Zig modules are not application compatibility surfaces.

## Development

```bash
mise install
mise run bootstrap
mise run check
```

See the [development guide](development/README.md) for contributor workflows and validation tasks.

Release maintainers: follow the [pre-tag version consistency procedure](development/releasing.md#pre-tag-version-consistency).

## License

[MIT](LICENSE)
