---
title: Introduction
description: A lightweight, streaming-first gRPC runtime for Zig, C, and C++.
---

# Introduction

**grpc-lite** is a lightweight, streaming-first gRPC runtime for Zig, C, and C++. It is wire-compatible with standard HTTP/2 gRPC peers while keeping memory ownership and bounded backpressure explicit.

Unlike full-stack gRPC runtimes, grpc-lite omits service config, xDS, interceptors, and implicit background schedulers to keep resource overhead predictable. Memory allocators, concurrency budgets, and retry policies stay under application control.

The transport core is built on **nghttp2** (HTTP/2 framing, HPACK, stream state, and flow control) and **libxev** (sockets and event loops). For server workloads, grpc-lite also includes `nanozlog`-backed async global logging, lock-free operational metrics, concurrency resource caps, a low-overhead hardware cycle clock (`fast_clock`), and optional `tcmalloc` / `gperftools` profiling and sampling so a single dependency covers core production runtime needs.

## Core differences from full gRPC

If you are coming from `grpc-go`, `grpc-core`, or `grpcpp`, here is how the runtime models compare:

| Dimension | grpc-lite | Full gRPC (`grpc-core` / `grpc-go`) |
| --- | --- | --- |
| Transport core | Minimal Zig + nghttp2 + libxev core | Full-featured core with full policy and plugin layers |
| Streaming & flow control | Supports unary, client streaming, server streaming, and bidirectional streaming with explicit bounded queues and two-way backpressure | Supports all four cardinalities with internal runtime buffering and HTTP/2 flow control |
| Ownership & memory | Explicit allocators, deterministic `deinit`, and bounded quota caps | Runtime manages internal buffer pools and lifecycles |
| Protobuf dependency | Optional (disable codegen to send raw Protobuf wire bytes directly) | Tightly coupled in most language stacks |
| Feature scope | Curated interoperable subset; excludes retries, xDS, reflection, and health services | Covers the complete gRPC specification |

## Recommended reading order

The documentation moves from build integration and code generation to RPC patterns and production tuning. Pick the path for your language:

### Zig users

1. [Getting started](zig/getting-started.md) — Add the dependency, configure `build.zig`, and run your first local loopback example.
2. [Protobuf & code generation](zig/protobuf.md) — Write `.proto` files, generate Zig types and service bindings at build time (or disable Protobuf for raw bytes).
3. **Making calls:** Start with [Unary calls & Channel](zig/channels-and-unary.md) to connect with `Channel` and send requests, move to [Streaming calls](zig/streaming.md) for multi-message flows, or use [Task-based RPCs (`std.Io` / `zio`)](zig/task-based.md) if you prefer sequential code over callbacks.
4. **Advanced configuration:** [Servers](zig/servers.md), [Metadata, status & compression](zig/metadata-and-status.md), and [TLS & mTLS](zig/tls.md).

### C & C++ users

1. [Getting started](c-cpp/getting-started.md) — Set up CMake with a no-Zig transpiled-C bundle or an installed prefix and run your first typed C++ example.
2. [Codegen & CMake builds](c-cpp/codegen-and-build.md) — Generate service bindings with `protoc-gen-grpc_lite_cpp`, configure offline builds, Abseil policy, and sanitizers.
3. [C++ API](c-cpp/cpp-api.md) — Use the synchronous `grpcpp` facade (unary, streaming, and application executors) or the low-level RAII C++ API.
4. [C ABI & pure C](c-cpp/c-abi.md) — Call raw-byte RPCs from C, inspect versioned ABI compatibility rules, and manage durable channels.

### Operations & production

- [Resource limits](operations/resource-limits.md) — Configure client concurrency budgets, stream buffer capacities, and server connection limits.
- [Metrics & tuning](operations/tuning-and-snapshots.md) — Read operational metrics and lifecycle logs, run tuning experiments, and diagnose overload.
- [tcmalloc & profiling](operations/profiling.md) — Enable `tcmalloc`, run gperftools CPU/heap profiling and guarded sampling, inspect `fast_clock`, and run benchmarks.
- [Upgrading](operations/upgrading.md) — Review the supported surface inventory, ABI compatibility rules, and upgrade checklists.

## Next steps

- Read [Compatibility & scope](compatibility.md) for platform requirements, interoperability coverage, and unsupported features.
- Jump into the [Zig quickstart](zig/getting-started.md) or [C & C++ quickstart](c-cpp/getting-started.md) to build your first example.
