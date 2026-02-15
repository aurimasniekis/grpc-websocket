//
//
// Copyright 2024 gRPC authors.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.
//
//

#ifndef GRPC_SRC_CORE_EXT_TRANSPORT_WEBSOCKET_TRANSPORT_INTERNAL_H
#define GRPC_SRC_CORE_EXT_TRANSPORT_WEBSOCKET_TRANSPORT_INTERNAL_H

// Channel arg that enables native WS framing mode (browser handles WS framing).
// When true, the transport skips its own WS frame encode/decode and sends raw
// HTTP/2 frames directly. Used for Emscripten/browser WebSocket where
// WebSocket.send() already creates WS frames.
#define GRPC_ARG_NATIVE_WS_FRAMING "grpc.native_ws_framing"

#include <grpc/event_engine/event_engine.h>
#include <grpc/event_engine/memory_allocator.h>
#include <grpc/grpc.h>
#include <grpc/slice.h>
#include <grpc/support/port_platform.h>
#include <grpc/support/time.h>
#include <stddef.h>
#include <stdint.h>

#include <atomic>
#include <memory>
#include <optional>
#include <utility>
#include <variant>

#include "src/core/call/metadata.h"
#include "src/core/call/metadata_batch.h"
#include "src/core/channelz/channelz.h"
#include "src/core/ext/transport/chttp2/transport/flow_control.h"
#include "src/core/ext/transport/chttp2/transport/frame.h"
#include "src/core/ext/transport/chttp2/transport/frame_goaway.h"
#include "src/core/ext/transport/chttp2/transport/frame_ping.h"
#include "src/core/ext/transport/chttp2/transport/frame_rst_stream.h"
#include "src/core/ext/transport/chttp2/transport/frame_settings.h"
#include "src/core/ext/transport/chttp2/transport/frame_window_update.h"
#include "src/core/ext/transport/chttp2/transport/hpack_encoder.h"
#include "src/core/ext/transport/chttp2/transport/hpack_parser.h"
#include "src/core/ext/transport/chttp2/transport/http2_settings.h"
#include "src/core/ext/transport/chttp2/transport/http2_settings_manager.h"
#include "src/core/ext/transport/chttp2/transport/http2_ztrace_collector.h"
#include "src/core/ext/transport/chttp2/transport/ping_abuse_policy.h"
#include "src/core/ext/transport/chttp2/transport/ping_callbacks.h"
#include "src/core/ext/transport/chttp2/transport/ping_rate_policy.h"
#include "src/core/ext/transport/chttp2/transport/write_size_policy.h"
#include "src/core/ext/transport/websocket/transport/legacy_frame.h"
#include "src/core/ext/transport/websocket/transport/ws_frame_codec.h"
#include "src/core/lib/channel/channel_args.h"
#include "src/core/lib/debug/trace.h"
#include "src/core/lib/iomgr/closure.h"
#include "src/core/lib/iomgr/combiner.h"
#include "src/core/lib/iomgr/endpoint.h"
#include "src/core/lib/iomgr/error.h"
#include "src/core/lib/iomgr/iomgr_fwd.h"
#include "src/core/lib/resource_quota/arena.h"
#include "src/core/lib/resource_quota/memory_quota.h"
#include "src/core/lib/resource_quota/stream_quota.h"
#include "src/core/lib/slice/slice.h"
#include "src/core/lib/slice/slice_buffer.h"
#include "src/core/lib/surface/init_internally.h"
#include "src/core/lib/transport/connectivity_state.h"
#include "src/core/lib/transport/transport.h"
#include "src/core/lib/transport/transport_framing_endpoint_extension.h"
#include "src/core/telemetry/call_tracer.h"
#include "src/core/telemetry/context_list_entry.h"
#include "src/core/telemetry/stats.h"
#include "src/core/telemetry/tcp_tracer.h"
#include "src/core/util/bitset.h"
#include "src/core/util/debug_location.h"
#include "src/core/util/ref_counted.h"
#include "src/core/util/ref_counted_ptr.h"
#include "src/core/util/time.h"
#include "absl/container/flat_hash_map.h"
#include "absl/random/random.h"
#include "absl/status/status.h"
#include "absl/strings/string_view.h"

// Flag that this closure barrier may be covering a write in a pollset
#define CLOSURE_BARRIER_MAY_COVER_WRITE (1 << 0)
#define CLOSURE_BARRIER_FIRST_REF_BIT (1 << 16)

// Stream list IDs for organizing streams by state.
typedef enum {
  GRPC_WEBSOCKET_LIST_WRITABLE,
  GRPC_WEBSOCKET_LIST_WRITING,
  GRPC_WEBSOCKET_LIST_STALLED_BY_TRANSPORT,
  GRPC_WEBSOCKET_LIST_STALLED_BY_STREAM,
  GRPC_WEBSOCKET_LIST_WAITING_FOR_CONCURRENCY,
  STREAM_LIST_COUNT  // must be last
} grpc_websocket_stream_list_id;

typedef enum {
  GRPC_WEBSOCKET_WRITE_STATE_IDLE,
  GRPC_WEBSOCKET_WRITE_STATE_WRITING,
  GRPC_WEBSOCKET_WRITE_STATE_WRITING_WITH_MORE,
} grpc_websocket_write_state;

typedef enum {
  GRPC_WEBSOCKET_INITIATE_WRITE_INITIAL_WRITE,
  GRPC_WEBSOCKET_INITIATE_WRITE_START_NEW_STREAM,
  GRPC_WEBSOCKET_INITIATE_WRITE_SEND_MESSAGE,
  GRPC_WEBSOCKET_INITIATE_WRITE_SEND_INITIAL_METADATA,
  GRPC_WEBSOCKET_INITIATE_WRITE_SEND_TRAILING_METADATA,
  GRPC_WEBSOCKET_INITIATE_WRITE_RETRY_SEND_PING,
  GRPC_WEBSOCKET_INITIATE_WRITE_CONTINUE_PINGS,
  GRPC_WEBSOCKET_INITIATE_WRITE_GOAWAY_SENT,
  GRPC_WEBSOCKET_INITIATE_WRITE_RST_STREAM,
  GRPC_WEBSOCKET_INITIATE_WRITE_CLOSE_FROM_API,
  GRPC_WEBSOCKET_INITIATE_WRITE_STREAM_FLOW_CONTROL,
  GRPC_WEBSOCKET_INITIATE_WRITE_TRANSPORT_FLOW_CONTROL,
  GRPC_WEBSOCKET_INITIATE_WRITE_SEND_SETTINGS,
  GRPC_WEBSOCKET_INITIATE_WRITE_SETTINGS_ACK,
  GRPC_WEBSOCKET_INITIATE_WRITE_FLOW_CONTROL_UNSTALLED_BY_SETTING,
  GRPC_WEBSOCKET_INITIATE_WRITE_FLOW_CONTROL_UNSTALLED_BY_UPDATE,
  GRPC_WEBSOCKET_INITIATE_WRITE_APPLICATION_PING,
  GRPC_WEBSOCKET_INITIATE_WRITE_BDP_PING,
  GRPC_WEBSOCKET_INITIATE_WRITE_KEEPALIVE_PING,
  GRPC_WEBSOCKET_INITIATE_WRITE_TRANSPORT_FLOW_CONTROL_UNSTALLED,
  GRPC_WEBSOCKET_INITIATE_WRITE_PING_RESPONSE,
  GRPC_WEBSOCKET_INITIATE_WRITE_FORCE_RST_STREAM,
} grpc_websocket_initiate_write_reason;

const char* grpc_websocket_initiate_write_reason_string(
    grpc_websocket_initiate_write_reason reason);

// WebSocket-specific deframe state machine.
// Unlike chttp2, there are no HTTP/2 connection preface bytes.
// Each WebSocket binary message contains one gRPC sub-protocol frame.
typedef enum {
  // Reading WebSocket frame header (2-14 bytes).
  GRPC_WS_DTS_READING_WS_HEADER,
  // Reading WebSocket frame payload (contains gRPC sub-protocol frame).
  GRPC_WS_DTS_READING_WS_PAYLOAD,
  // Processing the gRPC sub-protocol frame (9-byte header + payload).
  GRPC_WS_DTS_READING_GRPC_FRAME_HEADER,
  // Reading gRPC frame payload.
  GRPC_WS_DTS_READING_GRPC_FRAME_PAYLOAD,
  // Processing the complete gRPC frame.
  GRPC_WS_DTS_PROCESSING_GRPC_FRAME,
} grpc_websocket_deframe_transport_state;

struct grpc_websocket_stream_list {
  grpc_websocket_stream* head;
  grpc_websocket_stream* tail;
};
struct grpc_websocket_stream_link {
  grpc_websocket_stream* next;
  grpc_websocket_stream* prev;
};

typedef enum {
  GRPC_WEBSOCKET_NO_GOAWAY_SEND,
  GRPC_WEBSOCKET_GRACEFUL_GOAWAY,
  GRPC_WEBSOCKET_FINAL_GOAWAY_SEND_SCHEDULED,
  GRPC_WEBSOCKET_FINAL_GOAWAY_SENT,
} grpc_websocket_sent_goaway_state;

typedef struct grpc_websocket_write_cb {
  int64_t call_at_byte;
  grpc_closure* closure;
  struct grpc_websocket_write_cb* next;
} grpc_websocket_write_cb;

typedef enum {
  GRPC_WEBSOCKET_KEEPALIVE_STATE_WAITING,
  GRPC_WEBSOCKET_KEEPALIVE_STATE_PINGING,
  GRPC_WEBSOCKET_KEEPALIVE_STATE_DYING,
  GRPC_WEBSOCKET_KEEPALIVE_STATE_DISABLED,
} grpc_websocket_keepalive_state;

struct grpc_websocket_transport final : public grpc_core::FilterStackTransport,
                                        public grpc_core::KeepsGrpcInitialized {
  grpc_websocket_transport(const grpc_core::ChannelArgs& channel_args,
                           grpc_core::OrphanablePtr<grpc_endpoint> endpoint,
                           bool is_client);
  ~grpc_websocket_transport() override;

  class ChannelzDataSource final : public grpc_core::channelz::DataSource {
   public:
    explicit ChannelzDataSource(grpc_websocket_transport* transport)
        : grpc_core::channelz::DataSource(transport->channelz_socket),
          transport_(transport->Ref()) {
      SourceConstructed();
    }
    ~ChannelzDataSource() { SourceDestructing(); }

    void AddData(grpc_core::channelz::DataSink sink) override;
    std::unique_ptr<grpc_core::channelz::ZTrace> GetZTrace(
        absl::string_view name) override;

   private:
    grpc_core::RefCountedPtr<grpc_websocket_transport> transport_;
  };

  void Orphan() override;

  grpc_core::RefCountedPtr<grpc_websocket_transport> Ref() {
    return grpc_core::FilterStackTransport::RefAsSubclass<
        grpc_websocket_transport>();
  }

  size_t SizeOfStream() const override;
  bool HackyDisableStreamOpBatchCoalescingInConnectedChannel() const override;
  void PerformStreamOp(grpc_stream* gs,
                       grpc_transport_stream_op_batch* op) override;
  void DestroyStream(grpc_stream* gs,
                     grpc_closure* then_schedule_closure) override;

  grpc_core::FilterStackTransport* filter_stack_transport() override {
    return this;
  }
  grpc_core::ClientTransport* client_transport() override { return nullptr; }
  grpc_core::ServerTransport* server_transport() override { return nullptr; }

  absl::string_view GetTransportName() const override;
  grpc_core::RefCountedPtr<grpc_core::channelz::SocketNode> GetSocketNode()
      const override {
    return channelz_socket;
  }
  void InitStream(grpc_stream* gs, grpc_stream_refcount* refcount,
                  const void* server_data, grpc_core::Arena* arena) override;
  void SetPollset(grpc_stream* stream, grpc_pollset* pollset) override;
  void SetPollsetSet(grpc_stream* stream,
                     grpc_pollset_set* pollset_set) override;
  void PerformOp(grpc_transport_op* op) override;

  void StartWatch(grpc_core::RefCountedPtr<StateWatcher> watcher) override;
  void StopWatch(grpc_core::RefCountedPtr<StateWatcher> watcher) override;

  void NotifyStateWatcherOnDisconnectLocked(
      absl::Status status, StateWatcher::DisconnectInfo disconnect_info);

  void MaybeNotifyOnReceiveSettingsLocked(
      absl::StatusOr<uint32_t> max_concurrent_streams);

  // Endpoint management.
  grpc_core::OrphanablePtr<grpc_endpoint> ep;
  grpc_core::Mutex ep_destroy_mu;

  grpc_core::Slice peer_string;

  grpc_core::MemoryOwner memory_owner;
  grpc_core::StreamQuotaRefPtr stream_quota;
  const grpc_core::MemoryAllocator::Reservation self_reservation;
  grpc_core::ReclamationSweep active_reclamation;

  std::shared_ptr<grpc_event_engine::experimental::EventEngine> event_engine;
  grpc_core::Combiner* combiner;

  grpc_pollset_set* interested_parties_until_recv_settings = nullptr;

  absl::AnyInvocable<void(absl::StatusOr<uint32_t>)> notify_on_receive_settings;
  grpc_closure* notify_on_close = nullptr;

  grpc_error_handle closed_with_error;

  grpc_websocket_stream_list lists[STREAM_LIST_COUNT] = {};
  absl::flat_hash_map<uint32_t, grpc_websocket_stream*> stream_map;
  size_t extra_streams = 0;

  class RemovedStreamHandle {
   public:
    RemovedStreamHandle() = default;
    explicit RemovedStreamHandle(
        grpc_core::RefCountedPtr<grpc_websocket_transport> t)
        : transport_(std::move(t)) {
      ++transport_->extra_streams;
    }
    ~RemovedStreamHandle() {
      if (transport_ != nullptr) {
        --transport_->extra_streams;
      }
    }
    RemovedStreamHandle(const RemovedStreamHandle&) = delete;
    RemovedStreamHandle& operator=(const RemovedStreamHandle&) = delete;
    RemovedStreamHandle(RemovedStreamHandle&&) = default;
    RemovedStreamHandle& operator=(RemovedStreamHandle&&) = default;

   private:
    grpc_core::RefCountedPtr<grpc_websocket_transport> transport_;
  };

  grpc_closure write_action_begin_locked;
  grpc_closure write_action_end_locked;
  grpc_closure read_action_locked;

  grpc_slice_buffer read_buffer;

  grpc_websocket_stream** accepting_stream = nullptr;
  void (*accept_stream_cb)(void* user_data, grpc_core::Transport* transport,
                           const void* server_data);
  void (*registered_method_matcher_cb)(
      void* user_data, grpc_core::ServerMetadata* metadata) = nullptr;
  void* accept_stream_cb_user_data;

  grpc_core::RefCountedPtr<StateWatcher> watcher;
  uint32_t last_reported_max_concurrent_streams;
  bool max_concurrent_streams_notification_in_flight;
  grpc_core::ConnectivityStateTracker state_tracker;

  grpc_core::SliceBuffer outbuf;
  grpc_core::HPackCompressor hpack_compressor;
  grpc_slice_buffer qbuf;

  // WS-level control frames (CLOSE, PONG) that must NOT be wrapped in a
  // Binary frame.  These are appended to outbuf AFTER Binary wrapping.
  grpc_slice_buffer ws_control_qbuf;

  size_t max_requests_per_read;

  grpc_error_handle goaway_error;
  grpc_websocket_sent_goaway_state sent_goaway_state =
      GRPC_WEBSOCKET_NO_GOAWAY_SEND;

  grpc_core::Http2SettingsManager settings;

  grpc_event_engine::experimental::EventEngine::TaskHandle
      settings_ack_watchdog =
          grpc_event_engine::experimental::EventEngine::TaskHandle::kInvalid;

  uint32_t next_stream_id = 0;
  uint32_t last_new_stream_id = 0;
  uint32_t num_incoming_streams_before_settings_ack = 0;

  // Use chttp2 ping types directly.
  grpc_core::Chttp2PingAbusePolicy ping_abuse_policy;
  grpc_core::Chttp2PingRatePolicy ping_rate_policy;
  grpc_core::Chttp2PingCallbacks ping_callbacks;
  grpc_event_engine::experimental::EventEngine::TaskHandle
      delayed_ping_timer_handle =
          grpc_event_engine::experimental::EventEngine::TaskHandle::kInvalid;
  grpc_closure retry_initiate_ping_locked;

  size_t ping_ack_count = 0;
  size_t ping_ack_capacity = 0;
  uint64_t* ping_acks = nullptr;

  grpc_core::HPackParser hpack_parser;

  // Frame parsers (reuse chttp2 parsers directly).
  union {
    grpc_chttp2_window_update_parser window_update;
    grpc_chttp2_settings_parser settings_parser;
    grpc_chttp2_ping_parser ping;
    grpc_chttp2_rst_stream_parser rst_stream;
  } simple;
  grpc_chttp2_goaway_parser goaway_parser;

  // Use chttp2 flow control directly.
  grpc_core::chttp2::TransportFlowControl flow_control;

  int64_t initial_window_update = 0;

  // WebSocket-specific deframing state.
  grpc_websocket_deframe_transport_state deframe_state =
      GRPC_WS_DTS_READING_WS_HEADER;
  uint8_t incoming_frame_type = 0;
  uint8_t incoming_frame_flags = 0;
  uint8_t header_eof = 0;
  bool is_first_frame = true;
  uint32_t expect_continuation_stream_id = 0;
  uint32_t incoming_frame_size = 0;

  // Current WebSocket frame being read.
  grpc_core::websocket::WsFrameHeader current_ws_frame_header;
  // Remaining bytes in the current WebSocket frame payload.
  // Decremented as gRPC sub-protocol frames are consumed.
  size_t ws_payload_remaining = 0;
  // Tracks how many WS payload bytes have been unmasked so far.
  // Needed because WsMask uses (offset % 4) to pick the correct mask byte.
  size_t ws_mask_offset = 0;
  // Buffer for accumulating partial gRPC frame header bytes across reads.
  // Unlike chttp2 which uses byte-by-byte states (FH_0..FH_8), we buffer
  // the 9-byte header and parse it once complete.
  uint8_t frame_header_buffer[9] = {};
  uint8_t frame_header_bytes_received = 0;
  bool is_client;
  // When true, the browser's native WebSocket handles WS framing.
  // Write path skips EncodeFrame(), read path skips WS header parsing,
  // and WS control frames (PING/PONG/CLOSE) are handled by the browser.
  bool native_ws_framing = false;

  grpc_websocket_stream* incoming_stream = nullptr;

  grpc_websocket_write_cb* write_cb_pool = nullptr;

  grpc_closure next_bdp_ping_timer_expired_locked;
  grpc_closure start_bdp_ping_locked;
  grpc_closure finish_bdp_ping_locked;

  grpc_error_handle close_transport_on_writes_finished;
  grpc_closure_list run_after_write = GRPC_CLOSURE_LIST_INIT;

  grpc_closure benign_reclaimer_locked;
  grpc_closure destructive_reclaimer_locked;

  grpc_event_engine::experimental::EventEngine::TaskHandle
      next_bdp_ping_timer_handle =
          grpc_event_engine::experimental::EventEngine::TaskHandle::kInvalid;

  grpc_closure init_keepalive_ping_locked;
  grpc_closure finish_keepalive_ping_locked;
  grpc_event_engine::experimental::EventEngine::TaskHandle
      keepalive_ping_timer_handle =
          grpc_event_engine::experimental::EventEngine::TaskHandle::kInvalid;
  grpc_core::Duration keepalive_time;
  grpc_core::Timestamp next_adjusted_keepalive_timestamp;
  grpc_core::Duration keepalive_timeout;
  std::atomic<size_t> streams_allocated{0};
  grpc_websocket_keepalive_state keepalive_state;
  uint32_t max_header_list_size_soft_limit = 0;
  grpc_core::ContextList* context_list = nullptr;
  grpc_core::RefCountedPtr<grpc_core::channelz::SocketNode> channelz_socket;
  std::unique_ptr<ChannelzDataSource> channelz_data_source;
  uint32_t num_messages_in_next_write = 0;
  uint32_t num_pending_induced_frames = 0;
  uint32_t incoming_stream_id = 0;

  grpc_core::Duration ping_timeout;
  grpc_event_engine::experimental::EventEngine::TaskHandle
      keepalive_ping_timeout_handle =
          grpc_event_engine::experimental::EventEngine::TaskHandle::kInvalid;
  grpc_core::Duration settings_timeout;

  uint32_t write_buffer_size = grpc_core::chttp2::kDefaultWindow;

  grpc_websocket_write_state write_state = GRPC_WEBSOCKET_WRITE_STATE_IDLE;

  // Use chttp2 write size policy directly.
  grpc_core::Chttp2WriteSizePolicy write_size_policy;

  bool reading_paused_on_pending_induced_frames = false;
  bool enable_preferred_rx_crypto_frame_advertisement = false;
  uint8_t closure_barrier_may_cover_write = CLOSURE_BARRIER_MAY_COVER_WRITE;

  bool benign_reclaimer_registered = false;
  bool destructive_reclaimer_registered = false;
  bool keepalive_permit_without_calls = false;
  bool bdp_ping_blocked = false;
  uint8_t destroying = false;
  bool bdp_ping_started = false;
  bool ack_pings = true;
  bool keepalive_incoming_data_wanted = false;
  bool max_concurrent_streams_overload_protection = false;
  bool max_concurrent_streams_reject_on_client = false;

  // RFC 6455 Section 7.1.4: Track whether we've already sent a CLOSE frame.
  // Once sent, we MUST NOT send any further data frames.
  bool ws_close_sent = false;

  uint8_t ping_on_rst_stream_percent;
  grpc_core::Timestamp last_window_update_time =
      grpc_core::Timestamp::InfPast();

  std::shared_ptr<grpc_core::Http2StatsCollector> http2_stats;
  grpc_core::Http2ZTraceCollector http2_ztrace_collector;
  grpc_core::Timestamp last_ztrace_time = grpc_core::Timestamp::InfPast();

  int min_tarpit_duration_ms;
  int max_tarpit_duration_ms;
  bool allow_tarpit;

  GPR_NO_UNIQUE_ADDRESS grpc_core::latent_see::Flow write_flow;
};

typedef enum {
  GRPC_METADATA_NOT_PUBLISHED,
  GRPC_METADATA_SYNTHESIZED_FROM_FAKE,
  GRPC_METADATA_PUBLISHED_FROM_WIRE,
  GRPC_METADATA_PUBLISHED_AT_CLOSE
} grpc_published_metadata_method;

struct grpc_websocket_stream;

namespace grpc_core {

// A CallTracer wrapper that records transport byte sizes for WebSocket streams.
// Similar to Chttp2CallTracerWrapper but for grpc_websocket_stream.
class WsCallTracerWrapper final : public CallTracerInterface {
 public:
  explicit WsCallTracerWrapper(grpc_websocket_stream* stream)
      : stream_(stream) {}

  void RecordIncomingBytes(
      const TransportByteSize& transport_byte_size) override;
  void RecordOutgoingBytes(
      const TransportByteSize& transport_byte_size) override;

  // Everything else is a no-op.
  void RecordSendInitialMetadata(grpc_metadata_batch*) override {}
  void MutateSendInitialMetadata(grpc_metadata_batch*) override {}
  void RecordSendTrailingMetadata(grpc_metadata_batch*) override {}
  void MutateSendTrailingMetadata(grpc_metadata_batch*) override {}
  void RecordSendMessage(const Message&) override {}
  void RecordSendCompressedMessage(const Message&) override {}
  void RecordReceivedInitialMetadata(grpc_metadata_batch*) override {}
  void RecordReceivedMessage(const Message&) override {}
  void RecordReceivedDecompressedMessage(const Message&) override {}
  void RecordCancel(grpc_error_handle) override {}
  std::shared_ptr<TcpCallTracer> StartNewTcpTrace() override { return nullptr; }
  void RecordAnnotation(absl::string_view) override {}
  void RecordAnnotation(const Annotation&) override {}
  std::string TraceId() override { return ""; }
  std::string SpanId() override { return ""; }
  bool IsSampled() override { return false; }

 private:
  grpc_websocket_stream* stream_;
};

}  // namespace grpc_core

struct grpc_websocket_stream {
  grpc_websocket_stream(grpc_websocket_transport* t,
                        grpc_stream_refcount* refcount, const void* server_data,
                        grpc_core::Arena* arena);
  ~grpc_websocket_stream();

  const grpc_core::RefCountedPtr<grpc_websocket_transport> t;
  grpc_stream_refcount* refcount;
  grpc_core::Arena* const arena;

  grpc_closure destroy_stream;
  grpc_closure* destroy_stream_arg;

  grpc_websocket_stream_link links[STREAM_LIST_COUNT];

  uint32_t id = 0;

  grpc_metadata_batch* send_initial_metadata = nullptr;
  grpc_closure* send_initial_metadata_finished = nullptr;
  grpc_metadata_batch* send_trailing_metadata = nullptr;
  bool* sent_trailing_metadata_op = nullptr;
  grpc_closure* send_trailing_metadata_finished = nullptr;

  int64_t next_message_end_offset;
  int64_t flow_controlled_bytes_written = 0;
  int64_t flow_controlled_bytes_flowed = 0;
  grpc_closure* send_message_finished = nullptr;

  grpc_metadata_batch* recv_initial_metadata;
  grpc_closure* recv_initial_metadata_ready = nullptr;
  bool* trailing_metadata_available = nullptr;
  std::optional<grpc_core::SliceBuffer>* recv_message = nullptr;
  uint32_t* recv_message_flags = nullptr;
  bool* call_failed_before_recv_message = nullptr;
  grpc_closure* recv_message_ready = nullptr;
  grpc_metadata_batch* recv_trailing_metadata;
  grpc_closure* recv_trailing_metadata_finished = nullptr;

  grpc_transport_stream_stats* collecting_stats = nullptr;
  grpc_transport_stream_stats stats = grpc_transport_stream_stats();

  bool write_closed = false;
  bool read_closed = false;
  bool all_incoming_byte_streams_finished = false;
  bool seen_error = false;
  bool write_buffering = false;
  bool eos_received = false;
  bool eos_sent = false;

  grpc_core::BitSet<STREAM_LIST_COUNT> included;

  grpc_error_handle read_closed_error;
  grpc_error_handle write_closed_error;

  grpc_published_metadata_method published_metadata[2] = {};

  grpc_metadata_batch initial_metadata_buffer;
  grpc_metadata_batch trailing_metadata_buffer;

  grpc_slice_buffer frame_storage;

  grpc_core::Timestamp deadline = grpc_core::Timestamp::InfFuture();

  int64_t received_bytes = 0;

  // Use chttp2 stream flow control directly.
  grpc_core::chttp2::StreamFlowControl flow_control;

  grpc_slice_buffer flow_controlled_buffer;

  grpc_websocket_write_cb* on_flow_controlled_cbs = nullptr;
  grpc_websocket_write_cb* on_write_finished_cbs = nullptr;
  grpc_websocket_write_cb* finish_after_write = nullptr;
  size_t sending_bytes = 0;
  size_t byte_counter = 0;
  int64_t write_counter = 0;

  grpc_core::WsCallTracerWrapper call_tracer_wrapper;
  grpc_core::RefCountedPtr<grpc_core::channelz::CallNode> channelz_call_node;

  grpc_core::CallTracer* call_tracer = nullptr;
  grpc_core::CallTracerAnnotationInterface* parent_call_tracer = nullptr;

  gpr_timespec creation_time = gpr_now(GPR_CLOCK_MONOTONIC);

  bool parsed_trailers_only = false;
  bool final_metadata_requested = false;
  bool received_last_frame = false;
  uint8_t header_frames_received = 0;
  bool sent_initial_metadata = false;
  bool sent_trailing_metadata = false;
  bool traced = false;

  grpc_core::Timestamp last_window_update_time =
      grpc_core::Timestamp::InfPast();
};

// Transport writing call flow.
void grpc_websocket_initiate_write(grpc_websocket_transport* t,
                                   grpc_websocket_initiate_write_reason reason);

struct TcpCallTracerWithOffset {
  std::shared_ptr<grpc_core::TcpCallTracer> tcp_call_tracer;
  size_t byte_offset;
};

struct grpc_websocket_begin_write_result {
  bool writing;
  bool partial;
  bool early_results_scheduled;
  std::vector<TcpCallTracerWithOffset> tcp_call_tracers;
};
grpc_websocket_begin_write_result grpc_websocket_begin_write(
    grpc_websocket_transport* t);
void grpc_websocket_end_write(grpc_websocket_transport* t,
                              grpc_error_handle error);

std::variant<size_t, absl::Status> grpc_websocket_perform_read(
    grpc_websocket_transport* t, const grpc_slice& slice,
    size_t& requests_started);

void grpc_websocket_act_on_flowctl_action(
    const grpc_core::chttp2::FlowControlAction& action,
    grpc_websocket_transport* t, grpc_websocket_stream* s);

inline grpc_websocket_stream* grpc_websocket_parsing_lookup_stream(
    grpc_websocket_transport* t, uint32_t id) {
  auto it = t->stream_map.find(id);
  if (it == t->stream_map.end()) return nullptr;
  return it->second;
}
grpc_websocket_stream* grpc_websocket_parsing_accept_stream(
    grpc_websocket_transport* t, uint32_t id);

void grpc_websocket_add_incoming_goaway(grpc_websocket_transport* t,
                                        uint32_t goaway_error,
                                        uint32_t last_stream_id,
                                        absl::string_view goaway_text);

void grpc_websocket_parsing_become_skip_parser(grpc_websocket_transport* t);

void grpc_websocket_complete_closure_step(grpc_websocket_transport* t,
                                          grpc_closure** pclosure,
                                          grpc_error_handle error,
                                          const char* desc,
                                          grpc_core::DebugLocation whence = {});

void grpc_websocket_keepalive_timeout(
    grpc_core::RefCountedPtr<grpc_websocket_transport> t);
void grpc_websocket_ping_timeout(
    grpc_core::RefCountedPtr<grpc_websocket_transport> t);
void grpc_websocket_settings_timeout(
    grpc_core::RefCountedPtr<grpc_websocket_transport> t);

#define GRPC_HEADER_SIZE_IN_BYTES 5
#define MAX_SIZE_T (~(size_t)0)

#define GRPC_WEBSOCKET_IF_TRACING(severity) \
  LOG_IF(severity, GRPC_TRACE_FLAG_ENABLED(http))

void grpc_websocket_fake_status(grpc_websocket_transport* t,
                                grpc_websocket_stream* stream,
                                grpc_error_handle error);
grpc_websocket_transport::RemovedStreamHandle grpc_websocket_mark_stream_closed(
    grpc_websocket_transport* t, grpc_websocket_stream* s, int close_reads,
    int close_writes, grpc_error_handle error);
void grpc_websocket_start_writing(grpc_websocket_transport* t);

#ifndef NDEBUG
#define GRPC_WEBSOCKET_STREAM_REF(stream, reason) \
  grpc_websocket_stream_ref(stream, reason)
#define GRPC_WEBSOCKET_STREAM_UNREF(stream, reason) \
  grpc_websocket_stream_unref(stream, reason)
void grpc_websocket_stream_ref(grpc_websocket_stream* s, const char* reason);
void grpc_websocket_stream_unref(grpc_websocket_stream* s, const char* reason);
#else
#define GRPC_WEBSOCKET_STREAM_REF(stream, reason) \
  grpc_websocket_stream_ref(stream)
#define GRPC_WEBSOCKET_STREAM_UNREF(stream, reason) \
  grpc_websocket_stream_unref(stream)
void grpc_websocket_stream_ref(grpc_websocket_stream* s);
void grpc_websocket_stream_unref(grpc_websocket_stream* s);
#endif

void grpc_websocket_ack_ping(grpc_websocket_transport* t, uint64_t id);
void grpc_websocket_exceeded_ping_strikes(grpc_websocket_transport* t);
void grpc_websocket_reset_ping_clock(grpc_websocket_transport* t);
void grpc_websocket_mark_stream_writable(grpc_websocket_transport* t,
                                         grpc_websocket_stream* s);

void grpc_websocket_cancel_stream(
    grpc_websocket_transport* t, grpc_websocket_stream* s,
    grpc_error_handle due_to_error, bool tarpit,
    grpc_core::ServerMetadataHandle send_trailing_metadata = nullptr);

void grpc_websocket_maybe_complete_recv_initial_metadata(
    grpc_websocket_transport* t, grpc_websocket_stream* s);
void grpc_websocket_maybe_complete_recv_message(grpc_websocket_transport* t,
                                                grpc_websocket_stream* s);
void grpc_websocket_maybe_complete_recv_trailing_metadata(
    grpc_websocket_transport* t, grpc_websocket_stream* s);

void grpc_websocket_fail_pending_writes(grpc_websocket_transport* t,
                                        grpc_websocket_stream* s,
                                        grpc_error_handle error);

void grpc_websocket_retry_initiate_ping(
    grpc_core::RefCountedPtr<grpc_websocket_transport> t);

void schedule_bdp_ping_locked(
    grpc_core::RefCountedPtr<grpc_websocket_transport> t);

uint32_t grpc_websocket_min_read_progress_size(grpc_websocket_transport* t);

#endif  // GRPC_SRC_CORE_EXT_TRANSPORT_WEBSOCKET_TRANSPORT_INTERNAL_H
