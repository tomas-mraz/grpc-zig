#ifndef GRPC_LITE_GRPC_LITE_H
#define GRPC_LITE_GRPC_LITE_H

#include <stddef.h>
#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

#define GRPC_LITE_ABI_MAJOR 1u
#define GRPC_LITE_ABI_MINOR 9u
#define GRPC_LITE_ABI_VERSION \
  ((GRPC_LITE_ABI_MAJOR << 16) | GRPC_LITE_ABI_MINOR)

typedef int32_t grpc_lite_error;

enum {
  GRPC_LITE_OK = 0,
  GRPC_LITE_ERROR_INVALID_ARGUMENT = 1,
  GRPC_LITE_ERROR_INVALID_STATE = 2,
  GRPC_LITE_ERROR_OUT_OF_MEMORY = 3,
  GRPC_LITE_ERROR_UNSUPPORTED = 4,
  GRPC_LITE_ERROR_UNAVAILABLE = 5,
  GRPC_LITE_ERROR_OUT_OF_RANGE = 6,
  GRPC_LITE_ERROR_CLOSED = 7,
  GRPC_LITE_ERROR_WOULD_BLOCK = 8,
  GRPC_LITE_ERROR_INTERNAL = 255,
};

typedef uint64_t grpc_lite_feature_bits;

#define GRPC_LITE_FEATURE_RAW_UNARY (UINT64_C(1) << 0)
#define GRPC_LITE_FEATURE_STREAMING (UINT64_C(1) << 1)
#define GRPC_LITE_FEATURE_GZIP (UINT64_C(1) << 2)
/* Never reported: targets are IP literals, host names are not resolved. */
#define GRPC_LITE_FEATURE_DNS (UINT64_C(1) << 3)
/* Reserved for source compatibility; the C API currently exposes insecure transport. */
#define GRPC_LITE_FEATURE_TLS (UINT64_C(1) << 4)
#define GRPC_LITE_FEATURE_GRACEFUL_SERVER_DRAIN (UINT64_C(1) << 5)
#define GRPC_LITE_FEATURE_C_STREAMING (UINT64_C(1) << 6)
#define GRPC_LITE_FEATURE_C_SERVER (UINT64_C(1) << 7)
#define GRPC_LITE_FEATURE_MANAGED_CHANNEL (UINT64_C(1) << 8)
#define GRPC_LITE_FEATURE_LOGGING_CALLBACK (UINT64_C(1) << 9)

typedef struct grpc_lite_runtime grpc_lite_runtime;
typedef struct grpc_lite_metadata grpc_lite_metadata;
typedef struct grpc_lite_channel grpc_lite_channel;
typedef struct grpc_lite_unary_result grpc_lite_unary_result;
typedef struct grpc_lite_metadata_view grpc_lite_metadata_view;
typedef struct grpc_lite_client_stream grpc_lite_client_stream;
typedef struct grpc_lite_server grpc_lite_server;
typedef struct grpc_lite_server_stream grpc_lite_server_stream;
typedef struct grpc_lite_server_call grpc_lite_server_call;
typedef struct grpc_lite_server_context grpc_lite_server_context;

typedef struct grpc_lite_bytes_view {
  const uint8_t *data;
  size_t size;
} grpc_lite_bytes_view;

enum {
  GRPC_LITE_LOG_DEBUG = 0,
  GRPC_LITE_LOG_INFO = 1,
  GRPC_LITE_LOG_WARN = 2,
  GRPC_LITE_LOG_ERROR = 3,
};

typedef struct grpc_lite_logger {
  size_t struct_size;
  void *user_data;
  void (*log)(
      void *user_data,
      uint32_t level,
      grpc_lite_bytes_view message);
} grpc_lite_logger;

#define GRPC_LITE_LOGGER_INIT \
  { sizeof(grpc_lite_logger), NULL, NULL }

/*
 * Log callbacks run synchronously on API caller or transport threads and may run
 * concurrently. They should return promptly and must not call back into the originating
 * handle. The message is borrowed for the call.
 * Logger storage is borrowed during handle creation; user_data must outlive the handle.
 */

typedef struct grpc_lite_metadata_entry_view {
  grpc_lite_bytes_view key;
  grpc_lite_bytes_view value;
} grpc_lite_metadata_entry_view;

uint32_t grpc_lite_abi_version(void);
/* Returned strings are immutable library-owned storage and must not be freed. */
const char *grpc_lite_library_version(void);
/* Reports capabilities usable through this C API, not all compiled transport features. */
grpc_lite_feature_bits grpc_lite_features(void);
const char *grpc_lite_error_string(grpc_lite_error error_code);

/*
 * Runtime initialization must happen before the application creates threads.
 * Only one Runtime may be active. Destroy it after all dependent handles.
 * Every non-NULL owning handle must be destroyed exactly once.
 */
grpc_lite_error grpc_lite_runtime_create(grpc_lite_runtime **out_runtime);
void grpc_lite_runtime_destroy(grpc_lite_runtime *runtime);

/* Metadata handles require external synchronization when shared across threads. */
grpc_lite_error grpc_lite_metadata_create(grpc_lite_metadata **out_metadata);
void grpc_lite_metadata_destroy(grpc_lite_metadata *metadata);
/* Key and value bytes are copied before this function returns. */
grpc_lite_error grpc_lite_metadata_add(
    grpc_lite_metadata *metadata,
    grpc_lite_bytes_view key,
    grpc_lite_bytes_view value);
size_t grpc_lite_metadata_count(const grpc_lite_metadata *metadata);
/* Returned views are immutable and remain valid until metadata is destroyed. */
grpc_lite_error grpc_lite_metadata_at(
    const grpc_lite_metadata *metadata,
    size_t index,
    grpc_lite_metadata_entry_view *out_entry);

enum {
  GRPC_LITE_COMPRESSION_IDENTITY = 0,
  GRPC_LITE_COMPRESSION_GZIP = 1,
};

typedef struct grpc_lite_unary_options {
  size_t struct_size;
  const grpc_lite_metadata *metadata;
  uint32_t has_timeout;
  uint32_t request_compression;
  uint64_t timeout_ns;
  uint64_t max_response_size;
} grpc_lite_unary_options;

#define GRPC_LITE_UNARY_OPTIONS_INIT \
  { sizeof(grpc_lite_unary_options), NULL, 0, GRPC_LITE_COMPRESSION_IDENTITY, \
    0, UINT64_C(4194304) }

typedef struct grpc_lite_channel_options {
  size_t struct_size;
  uint32_t allow_initial_offline;
  uint64_t initial_backoff_ns;
  uint64_t max_backoff_ns;
  uint32_t multiplier_millis;
  uint32_t jitter_percent;
  const grpc_lite_logger *logger;
  /* Finite cumulative response metadata limit; valid range is 1..UINT32_MAX. */
  uint64_t max_response_header_list_size;
  /* Nonzero retained unary limits. Bytes charge logical request data, not total heap. */
  uint64_t max_unary_calls;
  uint64_t max_unary_request_bytes;
  /* Nonzero retained stream count and sum of configured inbound/outbound capacities. */
  uint64_t max_streams;
  uint64_t max_stream_buffer_bytes;
} grpc_lite_channel_options;

#define GRPC_LITE_CHANNEL_OPTIONS_INIT \
  { sizeof(grpc_lite_channel_options), 0, UINT64_C(1000000000), \
    UINT64_C(120000000000), 1600, 20, NULL, UINT64_C(65536), 4096, UINT64_C(67108864), \
    1024, UINT64_C(1073741824) }

typedef struct grpc_lite_unary_admission_stats {
  size_t struct_size;
  uint64_t retained_calls;
  uint64_t retained_request_bytes;
  uint64_t rejected_calls;
} grpc_lite_unary_admission_stats;

#define GRPC_LITE_UNARY_ADMISSION_STATS_INIT \
  { sizeof(grpc_lite_unary_admission_stats), 0, 0, 0 }

/* Thread-safe snapshot; initialize out_stats with the macro above.
 * Do not race channel destruction. Unknown output tail bytes are untouched. */
grpc_lite_error grpc_lite_channel_get_unary_admission_stats(
    grpc_lite_channel *channel, grpc_lite_unary_admission_stats *out_stats);

typedef struct grpc_lite_stream_admission_stats {
  size_t struct_size;
  uint64_t retained_streams;
  uint64_t reserved_buffer_bytes;
  uint64_t rejected_streams;
} grpc_lite_stream_admission_stats;

#define GRPC_LITE_STREAM_ADMISSION_STATS_INIT \
  { sizeof(grpc_lite_stream_admission_stats), 0, 0, 0 }

/* Thread-safe snapshot; initialize out_stats with the macro above.
 * Do not race channel destruction. Unknown output tail bytes are untouched. */
grpc_lite_error grpc_lite_channel_get_stream_admission_stats(
    grpc_lite_channel *channel, grpc_lite_stream_admission_stats *out_stats);

/* Operational snapshots require ABI 1.9. Initialize with the matching INIT macro.
 * struct_size uses the existing size_t ABI envelope; all metrics are uint64_t.
 * Supported short outputs end at any complete metric field, starting at MIN_SIZE;
 * other short sizes are invalid. Sizes >= sizeof the known struct are accepted.
 * Only present known metrics are written; struct_size and unknown tail stay intact.
 * NULL output or invalid size: INVALID_ARGUMENT, no writes. NULL owner with valid
 * output: INVALID_ARGUMENT, present known metrics zeroed. Otherwise: OK.
 * Supply a valid, aligned writable output of struct_size bytes and a live owner.
 * Forged/destroyed non-NULL handles are invalid, not detectable error arguments.
 * No allocation, callbacks, borrowed pointers or snapshot destruction required.
 * Safe alongside supported operations/shutdown/wait, including after wait, but
 * NEVER during/after owner destruction. Stop and join readers before destroy,
 * even if client stream handles survive. Synchronize shared output storage.
 * Samples are not transport transactions. Counters saturate; lifetime high-water
 * marks do not decrease; no reset. Byte metrics do not measure/bound heap or RSS:
 * decoder, metadata/HPACK, scratch, TLS internals, spare capacity, OS overhead and
 * application copies are excluded. See docs/zig-api.md Operational Snapshots.
 */
/* O(1): operational fields share one accounting lock; unary/stream admission
 * are independently sampled. Admission counts include retained terminal handles;
 * stream_reserved_buffer_bytes sums configured capacities, not queued bytes.
 * active_* RPC counts end at first terminal outcome, before callbacks; usable
 * active_connections includes GOAWAY drain, excludes dialing/backoff (at most 1).
 * pending_unary_calls ends at submission start or pre-submit terminal outcome.
 * Inbound bytes charge decoded payload + 5 bytes/frame; outbound bytes charge
 * whole encoded frames until consumed/destroyed. Both include retained detached
 * queues and may remain nonzero after wait. Socket writes charge owned buffers
 * until completion/discard. High waters are Channel-lifetime aggregate peaks.
 * terminal_* are disjoint final-status buckets for accepted RPCs. Reconnect
 * attempts count later TCP submissions (not backoff); successes activate them.
 * GOAWAY/recovery triggers may overlap and do not imply replay or all dial errors.
 */
typedef struct grpc_lite_channel_operational_stats {
  size_t struct_size;
  uint64_t unary_retained_calls;
  uint64_t unary_retained_request_bytes;
  uint64_t unary_rejected_calls;
  uint64_t stream_retained_streams;
  uint64_t stream_reserved_buffer_bytes;
  uint64_t stream_rejected_streams;
  uint64_t active_unary_calls;
  uint64_t active_streams;
  uint64_t active_connections;
  uint64_t pending_unary_calls;
  uint64_t pending_unary_calls_high_water;
  uint64_t stream_inbound_bytes;
  uint64_t stream_inbound_bytes_high_water;
  uint64_t stream_outbound_bytes;
  uint64_t stream_outbound_bytes_high_water;
  uint64_t socket_write_bytes;
  uint64_t socket_write_bytes_high_water;
  uint64_t terminal_ok;
  uint64_t terminal_cancelled;
  uint64_t terminal_deadline_exceeded;
  uint64_t terminal_other;
  uint64_t reconnect_attempts;
  uint64_t reconnect_successes;
  uint64_t reconnect_goaway;
  uint64_t reconnect_transport_failure;
} grpc_lite_channel_operational_stats;

#define GRPC_LITE_CHANNEL_OPERATIONAL_STATS_INIT \
  { sizeof(grpc_lite_channel_operational_stats), \
    0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0 }
#define GRPC_LITE_CHANNEL_OPERATIONAL_STATS_MIN_SIZE \
  (offsetof(grpc_lite_channel_operational_stats, unary_retained_calls) + sizeof(uint64_t))

grpc_lite_error grpc_lite_channel_get_operational_stats(
    grpc_lite_channel *channel, grpc_lite_channel_operational_stats *out_stats);

/* O(reactors): independent atomic samples, approximate (not globally consistent);
 * aggregate sums saturate. admitted_connections includes initializing/closing
 * slots; active_rpcs includes invalid/unhandled inbound entries until retirement,
 * not retained ServerCall controls. Rejections count connection-cap and pre-ACK
 * stream-cap/defensive-guard refusals, not drain/init/allocation failures; generic
 * post-ACK protocol stream rejections are unavailable, not measured as zero.
 * Streaming bytes charge remaining encoded frames including queued commands,
 * excluding unary responses/send temporaries. Socket bytes charge owned buffers
 * until completion/discard. *_high_water_sum sums non-simultaneous reactor peaks,
 * NOT true global peaks. close_* are disjoint final connection-destruction counts:
 * first effective close reason wins; pre-object failures excluded. protocol_local
 * includes TLS handshake timeout; forced_shutdown includes drain timeout.
 */
typedef struct grpc_lite_server_operational_stats {
  size_t struct_size;
  uint64_t admitted_connections;
  uint64_t active_rpcs;
  uint64_t rejected_connections;
  uint64_t pre_ack_rejected_streams;
  uint64_t streaming_outbound_reserved_bytes;
  uint64_t streaming_outbound_reserved_bytes_high_water_sum;
  uint64_t socket_queued_write_bytes;
  uint64_t socket_queued_write_bytes_high_water_sum;
  uint64_t close_peer_transport;
  uint64_t close_protocol_local;
  uint64_t close_preface_timeout;
  uint64_t close_idle_timeout;
  uint64_t close_graceful_drain;
  uint64_t close_forced_shutdown;
} grpc_lite_server_operational_stats;

#define GRPC_LITE_SERVER_OPERATIONAL_STATS_INIT \
  { sizeof(grpc_lite_server_operational_stats), 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0 }
#define GRPC_LITE_SERVER_OPERATIONAL_STATS_MIN_SIZE \
  (offsetof(grpc_lite_server_operational_stats, admitted_connections) + sizeof(uint64_t))

grpc_lite_error grpc_lite_server_get_operational_stats(
    const grpc_lite_server *server, grpc_lite_server_operational_stats *out_stats);

/* Creates a connected insecure channel. The target is an IP literal; host names are not resolved. */
grpc_lite_error grpc_lite_channel_create(
    grpc_lite_runtime *runtime,
    grpc_lite_bytes_view target,
    grpc_lite_channel **out_channel);
/*
 * Creates an insecure channel that reconnects after connection loss.
 * NULL options select GRPC_LITE_CHANNEL_OPTIONS_INIT defaults. With
 * allow_initial_offline set, creation may succeed before the first connection.
 * The target is an IP literal; host names are not resolved. The target and options are borrowed for this call.
 */
grpc_lite_error grpc_lite_channel_create_managed(
    grpc_lite_runtime *runtime,
    grpc_lite_bytes_view target,
    const grpc_lite_channel_options *options,
    grpc_lite_channel **out_channel);
/*
 * Starts shutdown and promptly completes active calls. Thread-safe with calls.
 * grpc_lite_channel_wait blocks until shutdown completes and must be called only
 * after shutdown. Neither function releases the handle; NULL is a no-op.
 */
void grpc_lite_channel_shutdown(grpc_lite_channel *channel);
void grpc_lite_channel_wait(grpc_lite_channel *channel);
/*
 * Implicitly shuts down and waits, then releases the handle. Requires exclusive
 * access after all concurrent calls have returned. NULL is a no-op.
 */
void grpc_lite_channel_destroy(grpc_lite_channel *channel);

/* Blocks until the RPC completes. RPC failures are stored in out_result. */
grpc_lite_error grpc_lite_channel_call_unary(
    grpc_lite_channel *channel,
    grpc_lite_bytes_view full_method_path,
    grpc_lite_bytes_view request,
    const grpc_lite_unary_options *options,
    grpc_lite_unary_result **out_result);
void grpc_lite_unary_result_destroy(grpc_lite_unary_result *result);
int32_t grpc_lite_unary_result_status_code(const grpc_lite_unary_result *result);
grpc_lite_bytes_view grpc_lite_unary_result_status_message(
    const grpc_lite_unary_result *result);
grpc_lite_bytes_view grpc_lite_unary_result_payload(
    const grpc_lite_unary_result *result);
uint32_t grpc_lite_unary_result_response_compression(
    const grpc_lite_unary_result *result);
/* trailing == 0 selects initial metadata; any other value selects trailing. */
size_t grpc_lite_unary_result_metadata_count(
    const grpc_lite_unary_result *result, uint32_t trailing);
grpc_lite_error grpc_lite_unary_result_metadata_at(
    const grpc_lite_unary_result *result,
    uint32_t trailing,
    size_t index,
    grpc_lite_metadata_entry_view *out_entry);

/* Metadata views are borrowed and remain valid only during their callback. */
size_t grpc_lite_metadata_view_count(const grpc_lite_metadata_view *metadata);
grpc_lite_error grpc_lite_metadata_view_at(
    const grpc_lite_metadata_view *metadata,
    size_t index,
    grpc_lite_metadata_entry_view *out_entry);

enum {
  GRPC_LITE_RECEIVE_CONTINUE = 0,
  GRPC_LITE_RECEIVE_PAUSE = 1,
};

typedef struct grpc_lite_client_stream_options {
  size_t struct_size;
  const grpc_lite_metadata *metadata;
  uint32_t has_timeout;
  uint32_t send_compression;
  uint64_t timeout_ns;
  uint64_t max_message_size;
  uint64_t max_inbound_buffer_size;
  uint64_t max_outbound_buffer_size;
} grpc_lite_client_stream_options;

#define GRPC_LITE_CLIENT_STREAM_OPTIONS_INIT \
  { sizeof(grpc_lite_client_stream_options), NULL, 0, \
    GRPC_LITE_COMPRESSION_IDENTITY, 0, UINT64_C(4194304), \
    UINT64_C(8388608), UINT64_C(8388608) }

typedef struct grpc_lite_client_stream_callbacks {
  size_t struct_size;
  void *user_data;
  void (*on_headers)(
      void *user_data,
      grpc_lite_client_stream *stream,
      const grpc_lite_metadata_view *headers);
  uint32_t (*on_message)(
      void *user_data,
      grpc_lite_client_stream *stream,
      grpc_lite_bytes_view payload,
      uint32_t compression);
  void (*on_remote_end)(
      void *user_data,
      grpc_lite_client_stream *stream);
  void (*on_writable)(
      void *user_data,
      grpc_lite_client_stream *stream);
  void (*on_terminal)(
      void *user_data,
      grpc_lite_client_stream *stream,
      int32_t status_code,
      grpc_lite_bytes_view status_message,
      const grpc_lite_metadata_view *trailing_metadata);
} grpc_lite_client_stream_callbacks;

/* on_message and on_terminal are required. Callback data is borrowed. */
#define GRPC_LITE_CLIENT_STREAM_CALLBACKS_INIT \
  { sizeof(grpc_lite_client_stream_callbacks), NULL, NULL, NULL, NULL, NULL, NULL }

grpc_lite_error grpc_lite_channel_open_stream(
    grpc_lite_channel *channel,
    grpc_lite_bytes_view full_method_path,
    const grpc_lite_client_stream_options *options,
    const grpc_lite_client_stream_callbacks *callbacks,
    grpc_lite_client_stream **out_stream);
/* Commands are thread-safe while the owning handle remains alive. */
/* GRPC_LITE_ERROR_WOULD_BLOCK is retryable. */
grpc_lite_error grpc_lite_client_stream_send(
    grpc_lite_client_stream *stream,
    grpc_lite_bytes_view payload,
    uint32_t compression);
grpc_lite_error grpc_lite_client_stream_close_send(
    grpc_lite_client_stream *stream);
void grpc_lite_client_stream_cancel(grpc_lite_client_stream *stream);
grpc_lite_error grpc_lite_client_stream_resume_receive(
    grpc_lite_client_stream *stream);
/* Destroy exactly once, outside callbacks and synchronized with all commands. */
void grpc_lite_client_stream_destroy(grpc_lite_client_stream *stream);

typedef struct grpc_lite_server_options {
  size_t struct_size;
  grpc_lite_bytes_view host;
  uint32_t port;
  uint32_t reactor_count;
  uint64_t max_message_size;
  uint64_t max_inbound_buffer_size;
  uint64_t max_outbound_buffer_size;
  const grpc_lite_logger *logger;
  /* Aggregate across every reactor owned by this server. */
  uint64_t max_connections;
  /* Absolute cleartext deadline through the initial non-ACK SETTINGS. */
  uint64_t cleartext_preface_timeout_ns;
  /* Maximum continuous interval with no active inbound RPC streams. */
  uint64_t connection_idle_timeout_ns;
  /* Simultaneous inbound HTTP/2 request streams on one connection. */
  uint32_t max_concurrent_streams_per_connection;
} grpc_lite_server_options;

/* Resource limits and timeouts are finite and must all be nonzero. */
#define GRPC_LITE_SERVER_OPTIONS_INIT \
  { sizeof(grpc_lite_server_options), \
    { (const uint8_t *)"127.0.0.1", sizeof("127.0.0.1") - 1 }, 0, 1, \
    UINT64_C(4194304), UINT64_C(8388608), UINT64_C(8388608), NULL, \
    UINT64_C(1024), UINT64_C(10000000000), UINT64_C(300000000000), 100 }

typedef struct grpc_lite_server_method_options {
  size_t struct_size;
  uint32_t receive_initially_paused;
  uint32_t explicit_initial_metadata;
} grpc_lite_server_method_options;

#define GRPC_LITE_SERVER_METHOD_OPTIONS_INIT \
  { sizeof(grpc_lite_server_method_options), 0, 1 }

enum {
  GRPC_LITE_SERVER_TERMINAL_COMPLETED = 0,
  GRPC_LITE_SERVER_TERMINAL_PEER_CANCELLED = 1,
  GRPC_LITE_SERVER_TERMINAL_DEADLINE_EXCEEDED = 2,
  GRPC_LITE_SERVER_TERMINAL_SERVER_SHUTDOWN = 3,
  GRPC_LITE_SERVER_TERMINAL_TRANSPORT_ERROR = 4,
  GRPC_LITE_SERVER_TERMINAL_LOCAL_ERROR = 5,
};

typedef struct grpc_lite_server_method_callbacks {
  size_t struct_size;
  void *user_data;
  void (*on_start)(
      void *user_data,
      grpc_lite_server_stream *stream,
      const grpc_lite_server_context *context);
  uint32_t (*on_message)(
      void *user_data,
      grpc_lite_server_stream *stream,
      const grpc_lite_server_context *context,
      grpc_lite_bytes_view payload,
      uint32_t compression);
  void (*on_remote_end)(
      void *user_data,
      grpc_lite_server_stream *stream,
      const grpc_lite_server_context *context);
  void (*on_writable)(
      void *user_data,
      grpc_lite_server_stream *stream,
      const grpc_lite_server_context *context);
  void (*on_cancel)(
      void *user_data,
      grpc_lite_server_stream *stream,
      const grpc_lite_server_context *context);
  void (*on_terminal)(
      void *user_data,
      size_t call_id,
      uint32_t reason);
} grpc_lite_server_method_callbacks;

#define GRPC_LITE_SERVER_METHOD_CALLBACKS_INIT \
  { sizeof(grpc_lite_server_method_callbacks), NULL, NULL, NULL, NULL, NULL, NULL, NULL }

/* on_message is required. Callbacks run on reactor threads and must not block. */
/* Different calls may invoke the same user_data concurrently. */
/* Server configuration, start, wait, and destroy require external serialization. */
/* wait and destroy must not be called from a server callback. */
grpc_lite_error grpc_lite_server_create(
    const grpc_lite_server_options *options,
    grpc_lite_server **out_server);
grpc_lite_error grpc_lite_server_register_stream(
    grpc_lite_server *server,
    grpc_lite_bytes_view full_method_path,
    const grpc_lite_server_method_options *options,
    const grpc_lite_server_method_callbacks *callbacks);
grpc_lite_error grpc_lite_server_start(grpc_lite_server *server);
grpc_lite_error grpc_lite_server_port(
    const grpc_lite_server *server,
    uint32_t *out_port);
void grpc_lite_server_shutdown(grpc_lite_server *server);
void grpc_lite_server_shutdown_gracefully(
    grpc_lite_server *server,
    uint64_t timeout_ns);
void grpc_lite_server_wait(grpc_lite_server *server);
/* All retained calls must be destroyed before their server. */
void grpc_lite_server_destroy(grpc_lite_server *server);

/* Server stream and context pointers are borrowed for their callback only. */
size_t grpc_lite_server_stream_id(const grpc_lite_server_stream *stream);
grpc_lite_error grpc_lite_server_stream_retain(
    const grpc_lite_server_stream *stream,
    grpc_lite_server_call **out_call);

/* Retained server-call commands copy all input before returning. */
/* Commands are thread-safe while the handle remains alive. */
/* Destroy must be synchronized with all commands using that handle. */
grpc_lite_error grpc_lite_server_call_clone(
    const grpc_lite_server_call *call,
    grpc_lite_server_call **out_call);
void grpc_lite_server_call_destroy(grpc_lite_server_call *call);
size_t grpc_lite_server_call_id(const grpc_lite_server_call *call);
uint32_t grpc_lite_server_call_is_cancelled(const grpc_lite_server_call *call);
uint32_t grpc_lite_server_call_is_terminal(const grpc_lite_server_call *call);
/* Allocation-free emergency request. Sends RST_STREAM(INTERNAL_ERROR), or closes */
/* the connection if reset submission fails. Inactive calls are unchanged. */
void grpc_lite_server_call_abort(grpc_lite_server_call *call);
grpc_lite_error grpc_lite_server_call_send_initial_metadata(
    grpc_lite_server_call *call,
    const grpc_lite_metadata *metadata,
    uint32_t compression);
grpc_lite_error grpc_lite_server_call_send(
    grpc_lite_server_call *call,
    grpc_lite_bytes_view payload,
    uint32_t compression);
grpc_lite_error grpc_lite_server_call_finish(
    grpc_lite_server_call *call,
    uint32_t status_code,
    grpc_lite_bytes_view status_message,
    const grpc_lite_metadata *trailing_metadata);
/*
 * May be called during on_message before a returned PAUSE has been committed.
 * Repeated resume requests for the same pause are idempotent.
 */
grpc_lite_error grpc_lite_server_call_resume_receive(
    grpc_lite_server_call *call);

const grpc_lite_metadata_view *grpc_lite_server_context_request_metadata(
    const grpc_lite_server_context *context);
uint32_t grpc_lite_server_context_request_compression(
    const grpc_lite_server_context *context);
uint32_t grpc_lite_server_context_has_deadline(
    const grpc_lite_server_context *context);
uint64_t grpc_lite_server_context_remaining_time_ns(
    const grpc_lite_server_context *context);

#ifdef __cplusplus
}
#endif

#endif
