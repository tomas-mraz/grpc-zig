---
title: tcmalloc & profiling
description: Swap in tcmalloc and inspect heap properties, run gperftools CPU/heap profiling and guarded sampling, and check fast_clock and benchmarks.
---

# tcmalloc & profiling

Linux builds offer optional **gperftools** integration (providing the `tcmalloc` allocator, runtime numeric memory properties, CPU and heap profiling, and guarded allocation sampling) alongside a built-in hardware cycle clock (`fast_clock`) and representative transport benchmarks.

## 1. Enabling `tcmalloc` and allocator controls

In a source checkout, fetch and prepare the pinned gperftools dependency first:

```sh
mise run prepare-gperftools
```

In downstream Zig projects, pass `.tcmalloc` and `.gperftools` to `b.dependency` and import `grpc_lite_gperftools`:

```zig
const grpc = b.dependency("grpc_lite", .{
    .target = target,
    .optimize = optimize,
    .tcmalloc = true,    // Set .gperftools = false for allocator replacement only
    .gperftools = true,  // Enables profiling APIs (also enables .tcmalloc = true by default)
});
exe.root_module.addImport("grpc_lite_gperftools", grpc.module("grpc_lite_gperftools"));
```

Summary of option combinations:

| Build options | Capabilities enabled | Recommended for |
| --- | --- | --- |
| `.tcmalloc = true, .gperftools = false` | Minimal `tcmalloc` only (replaces C allocator) | Production binaries using `tcmalloc` without CPU/heap profilers |
| `.gperftools = true` | `tcmalloc` + CPU profiler + heap profiler + guarded sampling | Development or load-test diagnosis of CPU hotspots and heap growth |
| `.gperftools = true, .tcmalloc = false` | CPU profiler only (keeps system C allocator) | Isolating CPU profiles without replacing the allocator |

### Sharing `tcmalloc` and reading heap properties

With `.tcmalloc = true`, C dependencies such as `nghttp2` use `tcmalloc` automatically. Pass `perf.allocator` (backed by `std.heap.c_allocator`) to Zig runtime APIs so Zig and C allocations share one heap pool and report unified metrics:

```zig
const std = @import("std");
const grpc = @import("grpc_lite");
const perf = @import("grpc_lite_gperftools");

pub fn main() !void {
    const allocator = perf.allocator;
    var server = try grpc.Server.init(allocator, .{ .port = 50051 });
    defer server.deinit();

    // Query live tcmalloc numeric properties or return idle pages to the OS:
    if (perf.has_tcmalloc) {
        if (perf.getNumericProperty("generic.current_allocated_bytes")) |bytes| {
            std.debug.print("allocated: {d} bytes\n", .{bytes});
        }
        perf.releaseFreeMemory();
    }
}
```

Available `MallocExtension` helpers (guarded at compile time—calling an unenabled helper triggers `@compileError`, so gate calls with `perf.has_tcmalloc`, `perf.has_cpu_profiler`, or `perf.has_heap_profiler`):

- `perf.owns(ptr)` — Reports whether `ptr` belongs to the `tcmalloc` heap.
- `perf.getNumericProperty(name)` — Reads live byte counters such as `generic.current_allocated_bytes`, `generic.heap_size`, and `tcmalloc.pageheap_free_bytes`.
- `perf.releaseFreeMemory()` — Prompts `tcmalloc` to return idle pages back to the kernel.

> **Platform and sanitizer constraints:** `gperftools` and `tcmalloc` support **Linux only**, and `tcmalloc` cannot be combined with ThreadSanitizer (`-Dsanitize-thread=true`). In the repository checkout, verify integration with `mise run build-gperftools` and `mise run test-gperftools`.

## 2. gperftools CPU profiling, heap profiling, and guarded sampling

### CPU profiling

With `.gperftools = true`, start and stop process-wide CPU profiling programmatically (or via the standard `CPUPROFILE` environment variable):

```zig
const perf = @import("grpc_lite_gperftools");

try perf.startCpuProfiler("server.prof");
defer perf.stopCpuProfiler();

if (perf.cpuProfilerRunning()) perf.flushCpuProfiler();
```

### Heap profiling and guarded allocation sampling

Heap profiling requires both `.gperftools = true` and `.tcmalloc = true` (`perf.has_heap_profiler == true`) and also honors `HEAPPROFILE`:

```zig
const perf = @import("grpc_lite_gperftools");

perf.startHeapProfiler("server-heap"); // Writes server-heap.0001.heap, etc.
defer perf.stopHeapProfiler();

// Trigger an explicit heap profile dump during steady state:
perf.dumpHeapProfile("steady-state");

// Enable low-overhead guarded sampling for bounds/UAF detection:
perf.setGuardedSamplingInterval(4096);
perf.activateGuardedSampling();
```

## 3. Built-in low-overhead hardware clock (`fast_clock`)

- **Automatic warmup and hot-path usage:** Both `Server` and `Channel` automatically run a 10 ms initial frequency calibration sample at startup with zero user configuration. Internally, grpc-lite uses `fast_clock` for high-frequency RPC deadline checks and connection idle/preface timers to avoid hot-path syscalls.
- **Strict hardware verification:** Powered by `libcpucycles`, `fast_clock` accepts only verified invariant cycle implementations (`amd64-tsc`, `amd64-tscasm`, `x86-tsc`, `x86-tscasm`, and `arm64-vct`): x86 / x86_64 hosts must expose both `constant_tsc` and `nonstop_tsc` in `/proc/cpuinfo` plus `tsc` in `/sys/devices/system/clocksource/clocksource0/available_clocksource`, while ARM64 hosts must expose `arch_sys_counter`.
- **Periodic calibration and automatic fallback:** Every 100 ms `fast_clock` re-calibrates against the OS monotonic clock with a 2 ms drift tolerance, and critical deadline checks perform an extra validation pass against monotonic time. Unsupported implementations, unstable clocksources, invalid frequencies, counter regressions, conversion overflow, runtime drift, or ThreadSanitizer builds fall back cleanly to the kernel monotonic clock.

Read-only diagnostic and benchmark helpers live under `grpc.internal` (an internal namespace outside stable public API guarantees) so you can inspect whether hardware cycles are active or why fallback occurred (`fastClockFallbackReason()` returns `"none"` when healthy, or a fallback tag such as `"unsupported_implementation"`, `"unstable_platform"`, or `"runtime_drift"`):

```zig
const uses_cycles = grpc.internal.fastClockUsesCpuCycles();
const impl_name = grpc.internal.fastClockImplementation();
const fallback = grpc.internal.fastClockFallbackReason();
const now_ns = grpc.internal.fastNowNs(io);
```

## 4. Allocator guidance

During development and testing, use Zig's `DebugAllocator` on `Channel.init` / `Server.init` to catch leaks (with `zio`, never override `std_options_debug_io` with `zio.debug_io`; see [Task-based RPCs](../zig/task-based.md#buffering-allocation-and-ownership)). For production load testing and deployment, prefer `tcmalloc` (`perf.allocator`) with `.tcmalloc = true` so Zig and C dependencies share one allocator heap instead of maintaining separate pools.

## 5. Built-in benchmarks

Run representative transport benchmarks from a repository checkout:

```sh
mise run bench -- --scenario bidi-ping-pong --transport typed
mise run bench -- --reactors=4 --channels=16 --streams=512
mise run bench-all
```

- **Scenarios:** `unary`, `bidi-ping-pong`, and `bidi-throughput`.
- **Common flags:** `--warmup`, `--duration`, `--streams`, `--channels`, `--reactors`, `--pipeline`, `--payload-bytes`, `--payload-pattern`, and `--compression`.
- **Split peers and JSON output:** Run `mise run bench-server` and `mise run bench-client` separately; results emit JSON (`--compact` for single-line output).

### Interpreting benchmark results

- **Payload validation consumes client CPU:** All raw and typed scenarios validate responses by length and `XXH64` digest (`payload_validation: "length-and-xxhash64"` in JSON): computing an expected digest before warmup and hashing every received payload. Keep validation settings consistent when comparing runs (`std.hash.XxHash64` avoids vector-load codegen regressions observed in Zig 0.17 on `std.mem.eql` and `std.hash.XxHash3`).
- **Counters track completed exchanges and app payloads:** Counts measure exchanges completed after warmup rather than queued sends, and byte rates reflect application payload bytes rather than HTTP/2 wire bytes (`unary` counts RPCs; bidirectional scenarios count stream messages). Typed unary runs include Protobuf serialization and worker-thread dispatch, so do not equate them directly with raw transport throughput.
- **Fixed-concurrency pacing:** The harness awaits in-flight completion before issuing the next batch and drains eligible calls during shutdown; percentiles/means may use deterministic reservoir sampling. Match load shape, hardware, allocator, and build mode across comparisons, and configure at least as many `Channel`s as `reactor_count` when testing multi-reactor scaling.

For fixed arrivals, run `mise run bench -- --arrival-rate=1000 --streams=32` (raw unary only).
The rate is shared across channels; `--streams` caps outstanding RPCs. Warmup uses the same rate.
Each window schedules its first arrival at its start and excludes its end. After a late wakeup,
only the newest due arrival can be sent. Older arrivals (`rejected_missed`), a full slot pool
(`rejected_capacity`), and local channel admission rejections (`rejected_admission`) are never retried.
No arrivals queue up. At measurement end, scheduling stops; outstanding calls get up to 5 seconds to drain before channel shutdown.

`offered = completed + rejected + timed_out + failed` counts arrivals scheduled in the measurement
window, including those that finish during drain. `latency` measures only successful calls, from
scheduled arrival to completion. Read it alongside the rejection and timeout counts: missed arrivals
can indicate a slow load generator. Rejections alone do not fail a run. RPC failures, timeouts, and
an expired drain produce JSON before the client exits with an error.

## Next steps

- Combine operational metrics with `tcmalloc` stats during controlled sweeps in [Metrics & tuning](tuning-and-snapshots.md).
- Verify budget defaults before high-stream benchmarks in [Resource limits](resource-limits.md).
