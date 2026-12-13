---
title: Metrics & tuning
description: Collect Channel and Server operational metrics, audit resource budgets, configure runtime logging, and diagnose overload.
---

# Metrics & tuning

This operational guide covers live transport ownership observation, deployment-specific capacity calibration, runtime logging, and overload diagnosis; it does not prescribe universal per-core stream counts or RSS guarantees. For foundational budget and ownership boundaries, read [Resource limits](resource-limits.md).

## Prerequisites and availability

Verify deployed header and runtime versions before relying on operational metrics (especially during rolling upgrades):

| Layer | Requirement |
| --- | --- |
| Unary & stream admission options/stats | Zig: `unaryAdmissionStats()` / `streamAdmissionStats()`; C/C++: ABI 1.7 (unary) and 1.8 (streams) |
| Zig operational metrics | `Channel.operationalStats()` (`grpc.ChannelOperationalStats`) and `Server.operationalStats()` (`grpc.ServerOperationalStats`) |
| C / C++ operational metrics | Requires ABI **1.9** headers **and runtime**; raw `grpc_lite` layer only (`grpc_lite_channel_get_operational_stats`, `grpc_lite_server_get_operational_stats`, `grpc_lite::Channel::GetOperationalStats`, `grpc_lite::Server::GetOperationalStats`), omitted on the `grpc::` facade |
| Bounded executor reference example | Pair [`examples/cpp_bounded_executor`](../../examples/cpp_bounded_executor/main.cc) with a matching transpiled-C bundle for no-Zig builds |

When older components omit operational metrics, combine admission stats, application status counters, lifecycle logs, and process sampling, marking missing runtime queue, reconnect, and server counters as **unavailable** rather than zero.

## Operational metrics API

Metric getters do not allocate memory, fire callbacks, or require separate destruction—they return plain value copies owned by the caller.

- **Concurrency & owning-object lifetime:** Sampling is safe concurrently with normal RPCs, `shutdown`, and `wait` (including after `wait` returns before destruction). Calling `deinit` (or C++ move assignment) on `Channel` or `Server` requires exclusive ownership: stop and join all metric readers beforehand, even if client stream handles remain alive. Synchronize shared output structs in caller code.
- **Initialization & monotonicity:** Fields start at zero at owner creation (a `Channel` whose initial connect succeeds before `init` returns may already report `active_connections = 1`) and have no reset call. Event counters saturate at `maxInt(u64)`, high-water marks are monotonic non-decreasing, local gauge counters maintain matching increments/decrements, and server sums saturate cleanly. Readings are **not** atomic snapshots across fields or across objects.

### Zig

Read operational and admission metrics from `Channel` and `Server`; when `.tcmalloc = true` is enabled, pair them with `tcmalloc` heap properties (see [tcmalloc & profiling](profiling.md)):

```zig
const grpc = @import("grpc_lite");

// 1. Channel and Server operational metrics (lock-free / lightweight value copy, no deinit)
const ch_stats: grpc.ChannelOperationalStats = channel.operationalStats();
const reserved_capacity = ch_stats.stream_admission.reserved_buffer_bytes;
const queued_frames = ch_stats.stream_outbound_bytes;

const srv_stats: grpc.ServerOperationalStats = server.operationalStats();
const active_rpcs = srv_stats.active_rpcs;

// 2. Client unary and stream admission stats directly
const unary_stats = channel.unaryAdmissionStats();
const stream_stats = channel.streamAdmissionStats();
```

### C (ABI 1.9+)

Initialize output structs with `GRPC_LITE_CHANNEL_OPERATIONAL_STATS_INIT` / `GRPC_LITE_SERVER_OPERATIONAL_STATS_INIT`:

```c
#include <grpc_lite/grpc_lite.h>

void sample(grpc_lite_channel *channel, const grpc_lite_server *server) {
  grpc_lite_channel_operational_stats cs =
      GRPC_LITE_CHANNEL_OPERATIONAL_STATS_INIT;
  grpc_lite_server_operational_stats ss =
      GRPC_LITE_SERVER_OPERATIONAL_STATS_INIT;
  grpc_lite_error ce = grpc_lite_channel_get_operational_stats(channel, &cs);
  grpc_lite_error se = grpc_lite_server_get_operational_stats(server, &ss);
  if (ce != GRPC_LITE_OK || se != GRPC_LITE_OK) return;
  /* Consume cs and ss as independent samples rather than a cross-object transaction. */
}
```

Truncated output structs must end on a complete metric boundary (on Linux x86_64 and ARM64, both `GRPC_LITE_CHANNEL_OPERATIONAL_STATS_MIN_SIZE` and `GRPC_LITE_SERVER_OPERATIONAL_STATS_MIN_SIZE` are 16 bytes). Known metrics within `struct_size` are populated while preserving `struct_size` and unknown trailing bytes. Null output pointers or misaligned sizes return `GRPC_LITE_ERROR_INVALID_ARGUMENT` without writing; valid outputs paired with null owner pointers zero known fields and return `GRPC_LITE_ERROR_INVALID_ARGUMENT`.

### Low-level C++ (ABI 1.9+)

```cpp
#include <grpc_lite/grpc_lite.hpp>

void Sample(const grpc_lite::Channel& channel, const grpc_lite::Server& server) {
  grpc_lite::ChannelOperationalStats cs;
  grpc_lite::ServerOperationalStats ss;
  const grpc_lite::Error ce = channel.GetOperationalStats(&cs);
  const grpc_lite::Error se = server.GetOperationalStats(&ss);
  if (!ce.ok() || !se.ok()) return;
  // Consume cs and ss as independent samples rather than a cross-object transaction.
}
```

Null outputs or empty/moved-from owners return `ErrorCode::InvalidArgument` (including `Server`, not `InvalidState`) and zero non-null outputs. C and C++ flatten the six admission fields under `unary_*` and `stream_*` prefixes (such as `stream_reserved_buffer_bytes`).

### Channel metrics reference

Sampling runs in O(1); runtime counters copy under one stats lock while each admission budget reads independently.

| Field | Meaning & ownership boundary |
| --- | --- |
| `unary_admission` | `UnaryAdmissionStats`: `retained_calls`, `retained_request_bytes`, `rejected_calls` (`unary_*` in C/C++). |
| `stream_admission` | `StreamAdmissionStats`: `retained_streams`, `reserved_buffer_bytes`, `rejected_streams` (`stream_*` in C/C++). |
| `active_unary_calls`, `active_streams` | From admission acceptance until first terminal transition (decremented before callback); rejected starts and lingering terminal handles are excluded. |
| `active_connections` | Usable transport connections (including `GOAWAY` draining), excluding connecting, backoff, and closing (at most 1). |
| `pending_unary_calls` | Accepted unary calls before submission starts or pre-submit terminal completion, including calls waiting for reconnect. |
| `pending_unary_calls_high_water` | Peak queued unary calls over the `Channel` lifetime. |
| `stream_inbound_bytes` | Queued decoded uncompressed payload + 5-byte frame charge awaiting reads (excludes decoder scratch and eager callback payloads). |
| `stream_inbound_bytes_high_water` | Aggregate queued inbound charge peak over the `Channel` lifetime. |
| `stream_outbound_bytes` | Full encoded frame bytes (post-`gzip` size when compressed); partially sent frames retain full charge until completely written or dropped. |
| `stream_outbound_bytes_high_water` | Aggregate outbound queue peak over the `Channel` lifetime (not a sum of per-stream peaks). |
| `socket_write_bytes` | Held socket write buffers until completely sent or dropped, including in-flight writes (ciphertext when TLS is enabled); does not confirm peer receipt. |
| `socket_write_bytes_high_water` | Peak held socket write bytes over the `Channel` lifetime. |
| `terminal_ok`, `terminal_cancelled`, `terminal_deadline_exceeded`, `terminal_other` | Mutually exclusive terminal classification per accepted unary or streaming RPC (counted even when callbacks are suppressed). `terminal_other` covers unavailable, resource exhaustion, and application errors. |
| `reconnect_attempts` | TCP connect submissions after the initial attempt; excludes backoff timers. |
| `reconnect_successes` | Subsequent TCP attempts that activated a usable transport. |
| `reconnect_goaway` | Graceful drain entries triggered by `GOAWAY`. |
| `reconnect_transport_failure` | Transport failures triggering recovery when reconnect is enabled (may overlap `reconnect_goaway`). |

Note that stream queue byte metrics include buffers belonging to terminal, detached streams whose handles remain alive in application code, **so they may remain non-zero after `Channel.wait()`**.

### Server metrics reference

Sampling runs in O(reactors), performing lock-free atomic loads across reactors; readings are **approximate** rather than globally synchronized.

| Field | Meaning & ownership boundary |
| --- | --- |
| `admitted_connections` | Connections accepted by the coordinator: tracks initializing, active, draining, and async-closing slots until final destruction. |
| `active_rpcs` | Inserted inbound HTTP/2 request stream entries (including malformed or unimplemented methods) until transport exit; excludes lingering retained `ServerCall` handles afterward. |
| `rejected_connections` | Accepts rejected due to `max_connections` only (excludes graceful drain and setup failures). |
| `pre_ack_rejected_streams` | Pre-`SETTINGS`-ACK stream cap rejections (`NGHTTP2_ERR_REFUSED_STREAM`) plus defensive bounds checks; general post-ACK protocol refusals are unobservable and excluded. |
| `streaming_outbound_reserved_bytes` | Remaining encoded outbound stream bytes (including cross-thread queued send commands), reduced on partial writes; excludes unary replies and temporary encoding scratch. |
| `streaming_outbound_reserved_bytes_high_water_sum` | Sum of per-reactor outbound queue peaks (not a true global peak). |
| `socket_queued_write_bytes` | Held socket write buffers until completion or drop (ciphertext under TLS); excludes nghttp2/TLS internal pending buffers. |
| `socket_queued_write_bytes_high_water_sum` | Sum of per-reactor socket write buffer peaks. |
| `close_peer_transport` | Read/write transport failure or TLS peer EOF. |
| `close_protocol_local` | Protocol/local errors or nghttp2 session termination (including TLS handshake timeout). |
| `close_preface_timeout` | Cleartext preface absolute timeout. |
| `close_idle_timeout` | Idle timeout closures (both post-`GOAWAY` flush and timeout force-close paths). |
| `close_graceful_drain` | Clean connection close after graceful drain finishes. |
| `close_forced_shutdown` | Immediate shutdown or graceful drain timeout expiry. |

Close counters classify each occupied connection slot mutually exclusively: the first effective close path latches the reason and increments the counter once upon final connection destruction.

### Memory scope warning

Neither operational metrics set measures or caps total process heap or RSS. Uncounted items include container overhead, decoder buffers, metadata/HPACK tables, compression scratch, TLS and C dependency allocations, kernel buffers, allocator fragmentation/caches, and application copies. Always pair transport metrics with process and allocator profiling when investigating memory growth.

## Worked budget math before changing limits

All examples below use binary powers of 1024 (`KiB`, `MiB`, `GiB`) to illustrate charge math—they are **not** universal deployment recommendations:

- **Unary charging example:** Charged as `path + 5 + uncompressed_payload + raw_metadata`. For `/test.Echo/Unary` (16 B), a 64 KiB payload, and `x-key: value` (10 B), a single call charges `65,567` bytes—allowing `min(4096, floor(64 MiB / 65567)) = 1023` retained calls under the default `64 MiB` budget (the 1024th call overflows `64 MiB`).
- **Unary receive storage & compression:** For uncompressed unary messages, the receive buffer reserves `declared_payload + 5` bytes as soon as the complete gRPC header arrives, so partial unread requests still reserve storage. Complete `identity` unary payloads borrow receive buffers directly in server handlers and async client callbacks; blocking/task results copy payloads once, while `gzip` decompression allocates inflated storage.
- **Streams:** Charged strictly by `inbound_capacity + outbound_capacity` (default `8 + 8 = 16 MiB`), independent of actual traffic—capping `1 GiB` at `64` retained streams. Sixty active streams plus four terminal un-destroyed handles still fill `1 GiB`.
- **Capacity vs. occupancy:** Four default streams reserve `64 MiB` of admission budget; if each queues one `1 MiB` outbound message, `stream_outbound_bytes` reads `4 × (1048576 + 5) = 4,194,324` bytes.
- **Smaller queues shift concurrency limits:** Setting `1 MiB` max messages with `2 + 2 = 4 MiB` buffers raises capacity under the same `1 GiB` budget to `256` streams (each direction must be at least `max_message_size + 5`). Multiple `Channel`s add independent budgets.

Admission rejection (`UnaryAdmissionRejected` / `StreamAdmissionRejected` / C `WOULD_BLOCK`) differs from queue saturation (`send` returning `WouldBlock`—wait for writable notification rather than spinning or building unbounded retry queues).

## Runtime logging (`Logger` and `nanozlog`)

Alongside numeric metrics, grpc-lite provides two low-overhead runtime logging mechanisms:

### 1. Transport lifecycle callback (`grpc.Logger` / `grpc_lite_logger`)

Attach `.logger` (`grpc.Logger`, or `grpc_lite_logger` in C) when initializing a `Channel` or `Server` to receive connect, reconnect, `GOAWAY`, startup, and graceful drain events. Formatting runs in a stack-allocated 1024-byte buffer with zero heap allocation; the logger config is borrowed at creation while its user context must outlive the owning `Channel` / `Server`:

```c
#include <grpc_lite/grpc_lite.h>
#include <stdio.h>

static void on_log(void *ctx, uint32_t level, grpc_lite_bytes_view msg) {
  (void)ctx;
  fprintf(stderr, "[grpc level=%u] %.*s\n", level, (int)msg.size, (const char *)msg.data);
}

grpc_lite_logger logger = { .context = NULL, .callback = on_log };
```

### 2. Async global logger with lock-free level switching (`grpc.log`)

`grpc.log` wraps `nanozlog` for background async stderr logging (polling every 100 ms and flushing every 200 ms by default). Each entry includes a microsecond timestamp (`YYYY/MM/DD HH:MM:SS.mmmmmm`) and thread ID, with atomic lock-free switching between `info` and `debug` levels (`.debug` also emits source file and line info):

```zig
try grpc.log.initGlobal(allocator, io, false); // false = info, true = debug
defer grpc.log.deinitGlobal(allocator);

grpc.log.info(@src(), "server started on port {d}", .{listen_port});
grpc.log.warn(@src(), "connection backlog reached {d}", .{pending_count});
grpc.log.err(@src(), "listen failed: {s}", .{@errorName(err)});

grpc.log.setRuntimeLevel(.debug); // Atomic lock-free switch at runtime
if (grpc.log.getRuntimeLevel() == .debug) {
    grpc.log.debug(@src(), "accepted stream {d}", .{stream_id});
    grpc.log.trace(@src(), "frame payload bytes={d}", .{payload.len});
}
```

## Controlled tuning experiments

1. **Characterize workload & SLOs first:** Record payload and metadata distributions, compression ratio, call cardinality, slow-consumer pauses, arrival rates, latency/error targets, and host/cgroup limits; pin binary revision, allocator, and build flags.
2. **Sample baselines across phases:** Measure throughput and latency via [tcmalloc & profiling](profiling.md), sampling RSS, FDs, and thread counts across warmup, steady state, overload, and idle drain. Remember fixed-concurrency load generators can mask arrival overload.
3. **Sweep Channels, streams, and reactors separately:** Because each connection pins to one server reactor, multi-reactor scaling checks need at least as many `Channel`s as `reactor_count` (without assuming perfect `SO_REUSEPORT` balance). Stop scaling up once tail latency or headroom exceeds SLOs even if raw throughput still rises.
4. **Size queues around bursts drainable within deadlines:** Watch `WouldBlock` rates, queue high-water marks, and drain times. Smaller buffers curb tail latency and retained memory; only raise queue sizes once consumers clearly keep pace with producers.
5. **Budget deadlines end-to-end:** Include reconnect delays (pending unary calls preserve original deadlines; submitted calls never replay), executor queuing, and reply flushes inside SLO budgets. Note server idle timeouts do not preempt stalled active streams, and graceful drain does not join application worker threads.
6. **Bound application executors separately:** Keep transport callbacks non-blocking and cap worker threads, queued work, and copied payload memory independently (see [`examples/cpp_bounded_executor`](../../examples/cpp_bounded_executor/main.cc)).
7. **Verify repeatability and idle reclaim:** Compare A/B runs under identical conditions, confirm zeroed retained stats after idle drain and teardown, and record build hashes and flags for clean rollback.

## Overload troubleshooting matrix

| Symptom | Metrics & checks |
| --- | --- |
| Rejected requests | Compare `unary_admission.rejected_calls` / `stream_admission.rejected_streams` against retained counts and bytes to spot leaked terminal stream handles first; on the server inspect `rejected_connections`, `pre_ack_rejected_streams`, and executor rejections to isolate the bottleneck tier. |
| Slow consumer / frequent `WouldBlock` | Correlate `stream_inbound_bytes`, `stream_outbound_bytes`, server `streaming_outbound_reserved_bytes`, live socket bytes, pause/writable events, and latency. Resume reads or pace producers; enlarge queues only when consumption fits within deadlines. |
| Reconnect or deadline spikes | Inspect `active_connections`, `pending_unary_calls`, `reconnect_*`, `terminal_*`, and lifecycle logs. Check peer health and end-to-end deadline budgets without assuming automatic retries or replays. |
| Elevated server connection slots | Track `admitted_connections`, `active_rpcs`, and `close_*` deltas (distinguishing idle/preface timeouts from graceful drains), and check for un-released `ServerCall` handles. |
| RSS grows while active load drops | Inspect retained admission budgets, queued/socket bytes, executor backlog, FDs, threads, and post-idle RSS. Destroy terminal client handles and confirm live counters drop to zero; if counters return to zero while RSS stays elevated, capture heap and live-object profiles. |

## Scope of existing baseline evidence

A historical streaming soak run established baseline resource-growth stability on one `grpc-go` connection, one persistent bidirectional stream, and a ReleaseSafe cleartext x86_64 native Zig server. That run is **not** a multi-channel, multi-reactor capacity sweep, does not prove absence of leaks universally, and does not constitute a sizing guarantee for TLS/mTLS, ARM64, or C/C++. Validate production deployments against your own target workload (see historical notes on GitHub at [streaming soak baseline](../../development/evidence/streaming-soak-baseline/README.md)).

## Next steps

- Enable `tcmalloc`, run gperftools profiling, and inspect `fast_clock` in [tcmalloc & profiling](profiling.md).
- Revisit default capacities and ownership contracts in [Resource limits](resource-limits.md).
