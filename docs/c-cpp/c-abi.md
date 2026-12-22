---
title: C ABI & pure C
description: Pure C raw-byte RPC example, versioned C ABI rules, managed channels, and admission defaults.
---

# C ABI & pure C

`<grpc_lite/grpc_lite.h>` defines grpc-lite's own versioned C ABI (distinct from `grpc-core` or `grpcpp`) with opaque handles, explicit error codes, and pointer-length byte views (`grpc_lite_bytes_view`). Both the C layer and its headers omit Protobuf and Abseil, operate on raw wire bytes, and currently support cleartext transport only.

## 1. Calling from pure C

The `main.c` example below sends a blocking unary call to an Echo server on `127.0.0.1:50051` (request and response carry a single string field numbered `1`):

```c
#include <grpc_lite/grpc_lite.h>
#include <stdio.h>
#include <string.h>

static grpc_lite_bytes_view text(const char *s) {
  return (grpc_lite_bytes_view){(const uint8_t *)s, strlen(s)};
}

int main(void) {
  grpc_lite_channel *channel = NULL;
  grpc_lite_error err = grpc_lite_channel_create(
      NULL, text("127.0.0.1:50051"), &channel);
  if (err != GRPC_LITE_OK) return 1;

  /* Protobuf field 1, length-delimited string "hello". */
  const uint8_t request[] = {0x0a, 5, 'h', 'e', 'l', 'l', 'o'};
  grpc_lite_unary_result *result = NULL;
  err = grpc_lite_channel_call_unary(
      channel, text("/demo.EchoService/Echo"),
      (grpc_lite_bytes_view){request, sizeof(request)}, NULL, &result);
  int exit_code = 1;
  if (err == GRPC_LITE_OK) {
    if (grpc_lite_unary_result_status_code(result) == 0) {
      grpc_lite_bytes_view payload = grpc_lite_unary_result_payload(result);
      printf("Received %zu protobuf bytes\n", payload.size);
      exit_code = 0;
    }
    grpc_lite_unary_result_destroy(result);
  }
  grpc_lite_channel_destroy(channel);
  return exit_code;
}
```

When linking against an installation prefix in `zig-out`:

```bash
cc main.c \
  -Izig-out/include \
  -Lzig-out/lib -Wl,-rpath,"$PWD/zig-out/lib" \
  -lgrpc_lite
```

Keep three lifetime rules in mind when using the C API:

- Check **both** the C return code and the gRPC status code.
- Destroy every allocated handle and result via its `*_destroy` function; response byte views borrow from `result`, so copy or decode them before `grpc_lite_unary_result_destroy`.
- Host name targets require a `grpc_lite_runtime`, whose threads resolve them with the system resolver; without one, channel creation fails with `GRPC_LITE_ERROR_INVALID_STATE`. IP literal targets accept `NULL`.

## 2. Versioned C ABI rules

- **Independent ABI version:** Product release versions and C ABI versions evolve independently. Verify the minimum required ABI version before deploying code using newer C symbols against an older shared library.
- **`struct_size` and `*_INIT` macros:** Initialize option and stats structs with `GRPC_LITE_*_INIT` and preserve `struct_size`. Supported older prefix structs automatically receive bounded defaults for omitted trailing fields.
- **Feature probing:** `grpc_lite_features()` reports capabilities **usable through the C ABI**, not every Zig feature compiled into the archive. `GRPC_LITE_FEATURE_TLS` remains defined for source compatibility and reports zeroed (`-Dtls=true` enables TLS for Zig APIs only without altering C struct layouts).
- **Callbacks & emergency abort:** C/C++ callbacks run synchronously on caller or transport threads and can execute concurrently; callbacks **must not block** outside the synchronous facade. `grpc_lite_server_call_abort` (and `grpc_lite::ServerCall::Abort`) performs allocation-free, thread-safe termination of retained server calls: it queues `RST_STREAM(INTERNAL_ERROR)` or drops the whole connection if queuing the reset fails.

## 3. Managed channels and shutdown

`grpc_lite_channel_create_managed` creates a durable `Channel` with reconnect backoff and admission limits:

- Set `allow_initial_offline` to return before initial connect completes. Managed channels reconnect with bounded exponential backoff, **never replaying** committed RPCs; pending unsubmitted unary calls keep their original deadline.
- Pass `grpc_lite_logger` to channel/server options to observe reconnects, `GOAWAY`, startup, and drain events (logger options are borrowed at creation; user context must outlive the owning handle).
- When calls may be in flight concurrently, invoke `grpc_lite_channel_shutdown` to stop admission and wait for in-flight RPCs, follow with `grpc_lite_channel_wait`, and finish with exclusive `grpc_lite_channel_destroy`.

## 4. Admission budgets and server defaults

### Unary & stream admission (ABI 1.7 / 1.8)

- **Unary admission (ABI 1.7):** `grpc_lite_channel_options` ends with `max_unary_calls` (default `4096`) and `max_unary_request_bytes` (default `64 MiB`), both required to be non-zero `size_t` values. Rejections produce a gRPC `RESOURCE_EXHAUSTED` result rather than a C API error. Charging covers path bytes + 5-byte frame header + uncompressed payload + raw metadata key/value bytes, excluding response storage and total heap memory. Query via `GRPC_LITE_UNARY_ADMISSION_STATS_INIT` and `grpc_lite_channel_get_unary_admission_stats`.
- **Stream admission (ABI 1.8):** Defaults to `1024` retained streams and `1 GiB` aggregate configured buffer bytes (at most 64 streams at default 8 MiB inbound + 8 MiB outbound), returning `GRPC_LITE_ERROR_WOULD_BLOCK` when exceeded. Both `max_streams` and `max_stream_buffer_bytes` are non-zero `size_t` fields. Terminal streams keep their budget reserved until both application handle ownership and transport ownership finish. Query via `GRPC_LITE_STREAM_ADMISSION_STATS_INIT` and `grpc_lite_channel_get_stream_admission_stats`.

Admission stat getters are thread-safe while the `Channel` stays alive (do not race with destruction); unary and stream budgets are independent. See [Resource limits](../operations/resource-limits.md) for ownership boundaries and [Metrics & tuning](../operations/tuning-and-snapshots.md) for ABI 1.9 operational metrics.

### Response header lists and server defaults

- **`max_response_header_list_size`:** Defaults to `65536` (valid range `1..UINT32_MAX`), enforced cumulatively across all initial response headers and trailing metadata per RPC (`name.len + value.len + 32` per decoded physical entry). Oversized blocks are dropped without delivery, failing only that RPC with `RESOURCE_EXHAUSTED` while keeping the connection reusable.
- **Server defaults:** `grpc_lite_server_options` defaults to `max_connections = 1024` across reactors, `max_concurrent_streams_per_connection = 100`, `cleartext_preface_timeout_ns = 10_000_000_000` (10 s absolute timer from cleartext preface to first non-ACK `SETTINGS` frame), and `connection_idle_timeout_ns = 300_000_000_000` (5 m idle limit while no inbound RPC streams are active). All four must be non-zero, and older `struct_size` prefixes inherit these defaults. Pre-ACK stream excess resets with `REFUSED_STREAM`; post-ACK excess triggers `GOAWAY(PROTOCOL_ERROR)`; idle eviction sends `GOAWAY(NO_ERROR)`.

## Next steps

- Read operational metrics from C and C++ in [Metrics & tuning](../operations/tuning-and-snapshots.md).
- Inspect ABI milestones and public headers in [Upgrading](../operations/upgrading.md).
