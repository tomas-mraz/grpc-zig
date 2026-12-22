# grpc-lite Developer Guide

## Toolchain

- Latest stable Zig release through mise
- CMake and Ninja for upstream C dependencies
- mise for tool versions and project tasks

Run `mise install` followed by `mise run bootstrap` before the first build.

Before every push, run `mise run check` and require it to pass.

## Commands

```bash
mise run build
mise run test
mise run test-release-safe
mise run test-tsan
mise run test-ubsan
mise run test-consumer
mise run test-consumer-async
mise run test-consumer-cpp
mise run prepare-gperftools
mise run build-gperftools
mise run test-gperftools
mise run fmt
mise run ci-lint
mise run check
mise run interop
mise run interop-official
mise run interop-async
mise run interop-tls
mise run interop-async-tls
mise run interop-http2
mise run interop-http2-edge
mise run bench
mise run bench-all
mise run bench-client
mise run bench-server
mise run gen-proto
mise run gen-grpcpp
mise run example-zio-typed
```

## Architecture

- `src/root.zig` is the public module entry point.
- `src/protobuf_adapter.zig` is the optional typed zig-protobuf integration.
- Public APIs use explicit allocators and deterministic `deinit` methods.
- `nghttp2` owns HTTP/2 framing, HPACK, stream state, and flow control.
- `libxev` owns socket and event-loop integration.
- gRPC payloads remain raw protobuf wire bytes.
- Generated protobuf sources live under `.zig-cache` and are not committed.
- The native Zig transport supports raw unary and full-duplex streaming over cleartext or TLS IPv4 and IPv6, with loopback IP SAN and `TlsOptions.server_name` verification tests.
- The insecure Linux x86_64 and ARM64 transpiled-C release bundle supports cleartext transport only.
- Clients take IPv4 or IPv6 literal targets or host names. Host names need a `Runtime` and are
  resolved with the system `getaddrinfo` on Runtime-owned worker threads (c-ares was removed);
  Happy Eyeballs races the resolved IPv6 and IPv4 candidates.
- Windows (`*-windows-gnu`, mbedTLS, libxev IOCP) and Android (`-Dlibc=<NDK libc file>`, mbedTLS, libxev epoll) cross-compile from Linux but are not run or tested yet.

Keep C types private to transport modules. Keep protobuf out of `src/root.zig` so the
raw transport remains independently usable. The optional C++ compatibility layer must
remain outside the raw transport and depend only on its public API or a stable C ABI.

## Scope Decisions

The compatibility target is `grpc-lite-streaming-insecure-v2`. This table is
authoritative: change it before implementing a feature with a different decision.

| Capability | Decision | Notes |
| --- | --- | --- |
| Raw unary RPC | Required | Client and server |
| Typed unary RPC | Required | Follows the raw unary transport |
| Raw client streaming | Required | Explicit client half-close |
| Raw server streaming | Required | Bounded response backpressure |
| Raw bidirectional streaming | Required | Independent full-duplex message flow |
| Typed streaming | Selected | Event-driven zig-protobuf adapters cover all streaming cardinalities |
| Official insecure unary and streaming interop profile | Required | Test against official grpc-go peers |
| Large messages and HTTP/2 flow control | Required | Include padding and max-stream tests |
| ASCII and binary metadata | Required | Emit padded base64; accept padded, unpadded, and comma-joined `-bin` values |
| Status codes and Unicode status messages | Required | Preserve percent-encoded UTF-8 bytes |
| Deadlines | Required | Explicit public cancellation supports raw Zig unary and streaming calls; task-based unary calls also propagate std.Io cancellation |
| Task-friendly Zig unary clients | Selected | Optional raw and typed std.Io adapters; zio is the first validated runtime; connection and teardown waits suspend through the supplied Io |
| Task-friendly Zig streaming clients | Selected | Raw and typed std.Io send/receive waits, independent reader/writer tasks, half-close and cancellation; one bounded application-side receive slot per stream in addition to transport capacities |
| Task-friendly Zig server handlers | Selected | Optional raw and typed unary/streaming handlers on std.Io tasks; bounded retained calls and one inbound message slot per call; terminal events cancel and join handler tasks before server teardown |
| Per-message compression | Selected | Only `identity` and `gzip` |
| GOAWAY connection replacement | Selected | New calls use a new connection; no RPC retry |
| Graceful server drain | Selected | Stop admission, send GOAWAY, wait with timeout |
| Client unary admission | Selected | Per-Channel retained unary count and logical request-byte caps; Zig and C/C++ configuration and snapshots; streaming admission is specified separately |
| Client streaming admission | Selected | Per-Channel retained stream count and sum of configured inbound/outbound buffer capacities; reservations survive Channel teardown until stream destruction; Zig and C/C++ configuration and snapshots |
| Server resource limits | Selected | Aggregate connection cap, per-connection stream cap, absolute cleartext preface timeout, and idle timeout only while no inbound RPC streams are active |
| Native Zig TLS and ALPN | Selected | Optional system OpenSSL (3.5+/4.x) or pinned mbedTLS; TLS 1.2+, mandatory `h2`, explicit PEM credentials |
| Transpiled-C release bundles | Selected | Target-specific insecure Linux x86_64 and ARM64 packages; native CI packaging and no-Zig consumers |
| Transpiled-C release bundle TLS | Out of scope | The insecure Linux x86_64 and ARM64 bundles remain cleartext-only until TLS is separately selected |
| mTLS | Selected | Native Zig TLS only: optional client PEM identity and server-required client verification with explicit trusted CAs; no identity authorization or dynamic rotation |
| DNS | Selected | System `getaddrinfo` on at most four joinable Runtime worker threads on every platform; Channel teardown abandons a running lookup and `Runtime.deinit` joins it; each connection round resolves again; Happy Eyeballs (250 ms stagger) across IPv6 and IPv4 candidates; c-ares was removed in this fork |
| IPv6 | Selected | Literal-address and resolved clients; IPv6 listeners use IPV6_V6ONLY=1. Loopback TLS, C/C++, bundle and grpc-go interop tests; cross-interface validation remains environment-specific. Zone IDs and dual-family Server listeners remain out of scope |
| Reflection and health services | Out of scope | Not part of the lite profile |
| Interceptors and middleware | Out of scope | Keep the core API small |
| Connection recovery and backoff | Selected | Channels reconnect without replaying RPCs |
| Retry policies | Out of scope | Applications retry explicitly |
| Service config and load balancing | Out of scope | No policy layer |
| xDS, ORCA, ALTS, and cloud credentials | Out of scope | Not required for lite deployments |
| Cacheable unary GET | Out of scope | Depends on proxy cache semantics |
| grpcpp-shaped synchronous C++ API | Selected | Regenerated unary and all streaming cardinalities; source-compatible common sync API with no ABI compatibility |
| Official Protobuf C++ runtime integration | Selected | Optional external dependency for typed C++ code; keep it out of the raw transport |
| General Abseil API compatibility | Out of scope | Do not install substitute `absl/*` headers; direct application use remains an application dependency |
| Full grpcpp compatibility | Out of scope | No official generated glue, CompletionQueue, callback/reactor, generic services, or grpc-core ABI |

## Raw Streaming Direction

Raw streaming APIs are planned as all-event-driven while implementation is ongoing:

- Application callbacks run on transport loop threads and must not block.
- Half-close ends only the local send direction. Explicit cancellation terminates both
  directions. Raw Zig unary calls support an optional single-use cancellation object.
- `ServerStream` is callback-borrowed; retained cross-thread server work uses an owning
  `ServerCall` and releases it before Server teardown.
- Public objects use explicit allocators, clear ownership, and deterministic `deinit`.
- Bounded queues and HTTP/2 flow control provide backpressure for each direction.
- Compression is selected per message, with only `identity` and `gzip` supported.

## Official Interop Profile

The v2 target requires `empty_unary`, `large_unary`,
`special_status_message`, `unimplemented_method`, `unimplemented_service`,
`client_compressed_unary`, `server_compressed_unary`, `client_streaming`,
`server_streaming`, `ping_pong`, and `empty_stream`. Also run `rpc_soak`, `channel_soak`,
the public HTTP/2 framing suite, and the negative HTTP/2 client cases.

The official framing harness requires the TLS application-protocol, minimum-version, and
bad-cipher-suite cases in addition to the insecure framing profile. Cases requiring auth,
service config, ORCA, or xDS are skipped
with the scope-table reason. grpc-core `bad_client` tests use private C APIs and are not
part of this profile; use the public HTTP/2 interop tools instead.

## Style

Use `zig fmt`. Prefer small modules, explicit ownership, and no detached threads.
