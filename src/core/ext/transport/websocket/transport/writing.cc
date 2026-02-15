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

#include <grpc/event_engine/event_engine.h>
#include <grpc/slice_buffer.h>
#include <grpc/support/port_platform.h>
#include <grpc/support/time.h>
#include <inttypes.h>
#include <stddef.h>

#include <algorithm>
#include <limits>
#include <memory>
#include <optional>
#include <string>
#include <utility>

#include "src/core/call/metadata_batch.h"
#include "src/core/ext/transport/chttp2/transport/call_tracer_wrapper.h"
#include "src/core/ext/transport/chttp2/transport/flow_control.h"
#include "src/core/ext/transport/chttp2/transport/frame_data.h"
#include "src/core/ext/transport/chttp2/transport/frame_ping.h"
#include "src/core/ext/transport/chttp2/transport/frame_rst_stream.h"
#include "src/core/ext/transport/chttp2/transport/frame_settings.h"
#include "src/core/ext/transport/chttp2/transport/frame_window_update.h"
#include "src/core/ext/transport/chttp2/transport/hpack_encoder.h"
#include "src/core/ext/transport/chttp2/transport/http2_settings.h"
#include "src/core/ext/transport/chttp2/transport/http2_settings_manager.h"
#include "src/core/ext/transport/chttp2/transport/ping_callbacks.h"
#include "src/core/ext/transport/chttp2/transport/ping_rate_policy.h"
#include "src/core/ext/transport/chttp2/transport/write_size_policy.h"
#include "src/core/ext/transport/websocket/transport/internal.h"
#include "src/core/ext/transport/websocket/transport/legacy_frame.h"
#include "src/core/ext/transport/websocket/transport/stream_lists.h"
#include "src/core/ext/transport/websocket/transport/ws_endpoint.h"
#include "src/core/ext/transport/websocket/transport/ws_frame_codec.h"
#include "src/core/lib/debug/trace.h"
#include "src/core/lib/experiments/experiments.h"
#include "src/core/lib/iomgr/endpoint.h"
#include "src/core/lib/iomgr/error.h"
#include "src/core/lib/iomgr/exec_ctx.h"
#include "src/core/lib/slice/slice.h"
#include "src/core/lib/slice/slice_buffer.h"
#include "src/core/lib/transport/transport.h"
#include "src/core/telemetry/call_tracer.h"
#include "src/core/telemetry/stats.h"
#include "src/core/util/grpc_check.h"
#include "src/core/util/match.h"
#include "src/core/util/ref_counted.h"
#include "src/core/util/ref_counted_ptr.h"
#include "src/core/util/shared_bit_gen.h"
#include "src/core/util/time.h"
#include "absl/log/log.h"
#include "absl/status/status.h"

static void add_to_write_list(grpc_websocket_write_cb** list,
                              grpc_websocket_write_cb* cb) {
  cb->next = *list;
  *list = cb;
}

static void finish_write_cb(grpc_websocket_transport* t,
                            grpc_websocket_write_cb* cb,
                            grpc_error_handle error) {
  grpc_websocket_complete_closure_step(t, &cb->closure, error,
                                       "finish_write_cb");
  cb->next = t->write_cb_pool;
  t->write_cb_pool = cb;
}

static bool update_list(grpc_websocket_transport* t, int64_t send_bytes,
                        grpc_websocket_write_cb** list, int64_t* ctr,
                        grpc_error_handle error) {
  bool sched_any = false;
  grpc_websocket_write_cb* cb = *list;
  *list = nullptr;
  *ctr += send_bytes;
  while (cb) {
    grpc_websocket_write_cb* next = cb->next;
    if (cb->call_at_byte <= *ctr) {
      sched_any = true;
      finish_write_cb(t, cb, error);
    } else {
      add_to_write_list(list, cb);
    }
    cb = next;
  }
  return sched_any;
}

static void report_stall(grpc_websocket_transport* t, grpc_websocket_stream* s,
                         const char* staller) {
  GRPC_TRACE_VLOG(flowctl, 2)
      << t->peer_string.as_string_view() << ":" << t << " stream " << s->id
      << " moved to stalled list by " << staller;
}

namespace {

class WriteContext {
 public:
  explicit WriteContext(grpc_websocket_transport* t) : t_(t) {}

  void FlushSettings() {
    auto update = t_->settings.MaybeSendUpdate();
    if (update.has_value()) {
      grpc_core::Http2Frame frame(std::move(*update));
      Serialize(absl::Span<grpc_core::Http2Frame>(&frame, 1), t_->outbuf);
    }
  }

  void FlushQueuedBuffers() {
    grpc_slice_buffer_move_into(&t_->qbuf, t_->outbuf.c_slice_buffer());
    t_->num_pending_induced_frames = 0;
    GRPC_CHECK_EQ(t_->qbuf.count, 0u);
  }

  void FlushWindowUpdates() {
    uint32_t transport_announce = t_->flow_control.MaybeSendUpdate(
        t_->outbuf.c_slice_buffer()->count > 0);
    if (transport_announce) {
      grpc_slice_buffer_add(
          t_->outbuf.c_slice_buffer(),
          grpc_chttp2_window_update_create(0, transport_announce, nullptr));
      grpc_websocket_reset_ping_clock(t_);
    }
  }

  void FlushPingAcks() {
    if (t_->ping_ack_count == 0) return;
    target_write_size_ = 0;
    for (size_t i = 0; i < t_->ping_ack_count; i++) {
      grpc_slice_buffer_add(t_->outbuf.c_slice_buffer(),
                            grpc_chttp2_ping_create(true, t_->ping_acks[i]));
    }
    t_->ping_ack_count = 0;
  }

  void EnactHpackSettings() {
    t_->hpack_compressor.SetMaxTableSize(
        t_->settings.peer().header_table_size());
  }

  void UpdateStreamsNoLongerStalled() {
    grpc_websocket_stream* s;
    while (grpc_websocket_list_pop_stalled_by_transport(t_, &s)) {
      if (t_->closed_with_error.ok() &&
          grpc_websocket_list_add_writable_stream(t_, s)) {
        if (!s->refcount->refs.RefIfNonZero()) {
          grpc_websocket_list_remove_writable_stream(t_, s);
        }
      }
    }
  }

  grpc_websocket_stream* NextStream() {
    if (t_->outbuf.c_slice_buffer()->length >= target_write_size_) {
      result_.partial = true;
      return nullptr;
    }

    grpc_websocket_stream* s;
    if (!grpc_websocket_list_pop_writable_stream(t_, &s)) {
      return nullptr;
    }
    return s;
  }

  void NoteScheduledResults() { result_.early_results_scheduled = true; }

  grpc_websocket_transport* transport() const { return t_; }

  grpc_websocket_begin_write_result Result() {
    result_.writing = t_->outbuf.c_slice_buffer()->count > 0;
    return result_;
  }

  size_t target_write_size() const { return target_write_size_; }

 private:
  grpc_websocket_transport* const t_;
  size_t target_write_size_ = t_->write_size_policy.WriteTargetSize();
  grpc_websocket_begin_write_result result_ = {false, false, false, {}};
};

class StreamWriteContext {
 public:
  StreamWriteContext(WriteContext* write_context, grpc_websocket_stream* s)
      : t_(write_context->transport()), s_(s) {}

  void FlushInitialMetadata() {
    if (s_->send_initial_metadata == nullptr) return;
    if (s_->sent_initial_metadata) return;

    grpc_metadata_batch* md = s_->send_initial_metadata;
    grpc_core::HPackCompressor::EncodeHeaderOptions options;
    options.stream_id = s_->id;
    options.is_end_of_stream = false;
    options.use_true_binary_metadata =
        t_->settings.peer().allow_true_binary_metadata();
    options.max_frame_size = t_->settings.peer().max_frame_size();
    options.call_tracer = &s_->call_tracer_wrapper;
    options.ztrace_collector = &t_->http2_ztrace_collector;

    t_->hpack_compressor.EncodeHeaders(options, *md,
                                       t_->outbuf.c_slice_buffer());
    grpc_websocket_reset_ping_clock(t_);

    s_->sent_initial_metadata = true;
    s_->send_initial_metadata = nullptr;
    grpc_websocket_complete_closure_step(
        t_, &s_->send_initial_metadata_finished, absl::OkStatus(),
        "send_initial_metadata_finished");
    stream_became_writable_ = true;
  }

  void FlushWindowUpdates() {
    uint32_t stream_announce = s_->flow_control.MaybeSendUpdate();
    if (stream_announce != 0) {
      grpc_slice_buffer_add(
          t_->outbuf.c_slice_buffer(),
          grpc_chttp2_window_update_create(s_->id, stream_announce, nullptr));
      grpc_websocket_reset_ping_clock(t_);
    }
  }

  void FlushData() {
    if (s_->flow_controlled_buffer.length == 0) {
      return;
    }
    if (!s_->sent_initial_metadata) {
      return;
    }

    int64_t max_outgoing = std::min(
        t_->settings.peer().max_frame_size(),
        static_cast<uint32_t>(std::max(
            int64_t{0},
            std::min(static_cast<int64_t>(t_->flow_control.remote_window()),
                     s_->flow_control.remote_window_delta() +
                         static_cast<int64_t>(
                             t_->settings.peer().initial_window_size())))));

    if (max_outgoing <= 0) {
      // Flow control blocked.
      if (t_->flow_control.remote_window() <= 0) {
        report_stall(t_, s_, "transport");
        grpc_websocket_list_add_stalled_by_transport(t_, s_);
      } else {
        report_stall(t_, s_, "stream");
        grpc_websocket_list_add_stalled_by_stream(t_, s_);
      }
      return;
    }

    size_t send_bytes = std::min(static_cast<size_t>(max_outgoing),
                                 s_->flow_controlled_buffer.length);

    // Build DATA frame header (9 bytes).
    uint8_t header[9];
    header[0] = static_cast<uint8_t>(send_bytes >> 16);
    header[1] = static_cast<uint8_t>(send_bytes >> 8);
    header[2] = static_cast<uint8_t>(send_bytes);
    header[3] = GRPC_WEBSOCKET_FRAME_DATA;
    header[4] = 0;  // flags
    header[5] = static_cast<uint8_t>(s_->id >> 24);
    header[6] = static_cast<uint8_t>(s_->id >> 16);
    header[7] = static_cast<uint8_t>(s_->id >> 8);
    header[8] = static_cast<uint8_t>(s_->id);

    grpc_slice hdr_slice =
        grpc_slice_from_copied_buffer(reinterpret_cast<const char*>(header), 9);
    grpc_slice_buffer_add(t_->outbuf.c_slice_buffer(), hdr_slice);

    // Move data from flow-controlled buffer to output.
    grpc_slice_buffer_move_first(&s_->flow_controlled_buffer, send_bytes,
                                 t_->outbuf.c_slice_buffer());

    {
      grpc_core::chttp2::StreamFlowControl::OutgoingUpdateContext sfc_upd(
          &s_->flow_control);
      sfc_upd.SentData(send_bytes);
    }
    s_->sending_bytes += send_bytes;

    grpc_websocket_reset_ping_clock(t_);
    stream_became_writable_ = true;

    if (s_->flow_controlled_buffer.length > 0) {
      // More data to send.
      if (t_->flow_control.remote_window() <= 0) {
        grpc_websocket_list_add_stalled_by_transport(t_, s_);
      } else if (s_->flow_control.remote_window_delta() +
                     static_cast<int64_t>(
                         t_->settings.peer().initial_window_size()) <=
                 0) {
        grpc_websocket_list_add_stalled_by_stream(t_, s_);
      } else {
        grpc_websocket_mark_stream_writable(t_, s_);
      }
    } else {
      // All message bytes flushed — complete the send_message barrier.
      grpc_websocket_complete_closure_step(t_, &s_->send_message_finished,
                                           absl::OkStatus(),
                                           "send_message_finished");
    }
  }

  void FlushTrailingMetadata() {
    if (s_->send_trailing_metadata == nullptr) return;
    if (!s_->sent_initial_metadata) return;
    if (s_->flow_controlled_buffer.length > 0) return;

    grpc_metadata_batch* md = s_->send_trailing_metadata;
    grpc_core::HPackCompressor::EncodeHeaderOptions options;
    options.stream_id = s_->id;
    options.is_end_of_stream = true;
    options.use_true_binary_metadata =
        t_->settings.peer().allow_true_binary_metadata();
    options.max_frame_size = t_->settings.peer().max_frame_size();
    options.call_tracer = &s_->call_tracer_wrapper;
    options.ztrace_collector = &t_->http2_ztrace_collector;

    t_->hpack_compressor.EncodeHeaders(options, *md,
                                       t_->outbuf.c_slice_buffer());
    grpc_websocket_reset_ping_clock(t_);

    s_->sent_trailing_metadata = true;
    s_->send_trailing_metadata = nullptr;

    if (s_->sent_trailing_metadata_op != nullptr) {
      *s_->sent_trailing_metadata_op = true;
    }
    grpc_websocket_complete_closure_step(
        t_, &s_->send_trailing_metadata_finished, absl::OkStatus(),
        "send_trailing_metadata_finished");
    // Close the stream: server closes both sides, client closes write only.
    grpc_websocket_mark_stream_closed(t_, s_, !t_->is_client, 1,
                                      absl::OkStatus());
    stream_became_writable_ = true;
  }

  bool stream_became_writable() const { return stream_became_writable_; }

 private:
  grpc_websocket_transport* t_;
  grpc_websocket_stream* s_;
  bool stream_became_writable_ = false;
};

}  // namespace

const char* grpc_websocket_initiate_write_reason_string(
    grpc_websocket_initiate_write_reason reason) {
  switch (reason) {
    case GRPC_WEBSOCKET_INITIATE_WRITE_INITIAL_WRITE:
      return "INITIAL_WRITE";
    case GRPC_WEBSOCKET_INITIATE_WRITE_START_NEW_STREAM:
      return "START_NEW_STREAM";
    case GRPC_WEBSOCKET_INITIATE_WRITE_SEND_MESSAGE:
      return "SEND_MESSAGE";
    case GRPC_WEBSOCKET_INITIATE_WRITE_SEND_INITIAL_METADATA:
      return "SEND_INITIAL_METADATA";
    case GRPC_WEBSOCKET_INITIATE_WRITE_SEND_TRAILING_METADATA:
      return "SEND_TRAILING_METADATA";
    case GRPC_WEBSOCKET_INITIATE_WRITE_RETRY_SEND_PING:
      return "RETRY_SEND_PING";
    case GRPC_WEBSOCKET_INITIATE_WRITE_CONTINUE_PINGS:
      return "CONTINUE_PINGS";
    case GRPC_WEBSOCKET_INITIATE_WRITE_GOAWAY_SENT:
      return "GOAWAY_SENT";
    case GRPC_WEBSOCKET_INITIATE_WRITE_RST_STREAM:
      return "RST_STREAM";
    case GRPC_WEBSOCKET_INITIATE_WRITE_CLOSE_FROM_API:
      return "CLOSE_FROM_API";
    case GRPC_WEBSOCKET_INITIATE_WRITE_STREAM_FLOW_CONTROL:
      return "STREAM_FLOW_CONTROL";
    case GRPC_WEBSOCKET_INITIATE_WRITE_TRANSPORT_FLOW_CONTROL:
      return "TRANSPORT_FLOW_CONTROL";
    case GRPC_WEBSOCKET_INITIATE_WRITE_SEND_SETTINGS:
      return "SEND_SETTINGS";
    case GRPC_WEBSOCKET_INITIATE_WRITE_SETTINGS_ACK:
      return "SETTINGS_ACK";
    case GRPC_WEBSOCKET_INITIATE_WRITE_FLOW_CONTROL_UNSTALLED_BY_SETTING:
      return "FLOW_CONTROL_UNSTALLED_BY_SETTING";
    case GRPC_WEBSOCKET_INITIATE_WRITE_FLOW_CONTROL_UNSTALLED_BY_UPDATE:
      return "FLOW_CONTROL_UNSTALLED_BY_UPDATE";
    case GRPC_WEBSOCKET_INITIATE_WRITE_APPLICATION_PING:
      return "APPLICATION_PING";
    case GRPC_WEBSOCKET_INITIATE_WRITE_BDP_PING:
      return "BDP_PING";
    case GRPC_WEBSOCKET_INITIATE_WRITE_KEEPALIVE_PING:
      return "KEEPALIVE_PING";
    case GRPC_WEBSOCKET_INITIATE_WRITE_TRANSPORT_FLOW_CONTROL_UNSTALLED:
      return "TRANSPORT_FLOW_CONTROL_UNSTALLED";
    case GRPC_WEBSOCKET_INITIATE_WRITE_PING_RESPONSE:
      return "PING_RESPONSE";
    case GRPC_WEBSOCKET_INITIATE_WRITE_FORCE_RST_STREAM:
      return "FORCE_RST_STREAM";
  }
  GPR_UNREACHABLE_CODE(return "unknown");
}

static grpc_core::Duration NextAllowedPingInterval(
    grpc_websocket_transport* t) {
  if (t->is_client) {
    return (t->keepalive_permit_without_calls == 0 && t->stream_map.empty())
               ? grpc_core::Duration::Hours(2)
               : grpc_core::Duration::Seconds(1);
  }
  if (t->sent_goaway_state != GRPC_WEBSOCKET_GRACEFUL_GOAWAY) {
    if (grpc_core::IsMultipingEnabled()) {
      return grpc_core::Duration::Seconds(1);
    }
    return t->keepalive_time == grpc_core::Duration::Infinity()
               ? grpc_core::Duration::Seconds(20)
               : t->keepalive_time / 2;
  }
  return grpc_core::Duration::Zero();
}

static void maybe_initiate_ping(grpc_websocket_transport* t) {
  if (!t->ping_callbacks.ping_requested()) {
    return;
  }
  grpc_core::ExecCtx::Get()->InvalidateNow();
  grpc_core::Match(
      t->ping_rate_policy.RequestSendPing(NextAllowedPingInterval(t),
                                          t->ping_callbacks.pings_inflight()),
      [t](grpc_core::Chttp2PingRatePolicy::SendGranted) {
        t->ping_rate_policy.SentPing();
        grpc_core::SharedBitGen g;
        const uint64_t id = t->ping_callbacks.StartPing(g);
        t->http2_ztrace_collector.Append(
            grpc_core::H2PingTrace<false>{false, id});
        grpc_slice_buffer_add(t->outbuf.c_slice_buffer(),
                              grpc_chttp2_ping_create(false, id));
        t->keepalive_incoming_data_wanted = true;
        if (t->channelz_socket != nullptr) {
          t->channelz_socket->RecordKeepaliveSent();
        }
        t->http2_stats->IncrementHttp2PingsSent();
        GRPC_TRACE_LOG(http, INFO)
            << (t->is_client ? "CLIENT" : "SERVER") << "[" << t << "]: Ping "
            << id << " sent [" << std::string(t->peer_string.as_string_view())
            << "]: " << t->ping_rate_policy.GetDebugString();
      },
      [t](grpc_core::Chttp2PingRatePolicy::TooManyRecentPings) {
        GRPC_TRACE_LOG(http, INFO)
            << (t->is_client ? "CLIENT" : "SERVER") << "[" << t
            << "]: Ping delayed ["
            << std::string(t->peer_string.as_string_view())
            << "]: too many recent pings: "
            << t->ping_rate_policy.GetDebugString();
      },
      [t](grpc_core::Chttp2PingRatePolicy::TooSoon too_soon) {
        GRPC_TRACE_LOG(http, INFO)
            << (t->is_client ? "CLIENT" : "SERVER") << "[" << t
            << "]: Ping delayed ["
            << std::string(t->peer_string.as_string_view())
            << "]: not enough time elapsed since last ping. Last ping:"
            << too_soon.last_ping
            << ", minimum wait:" << too_soon.next_allowed_ping_interval
            << ", need to wait:" << too_soon.wait;
        if (t->delayed_ping_timer_handle ==
            grpc_event_engine::experimental::EventEngine::TaskHandle::
                kInvalid) {
          t->delayed_ping_timer_handle = t->event_engine->RunAfter(
              too_soon.wait, [t = t->Ref()]() mutable {
                grpc_core::ExecCtx exec_ctx;
                grpc_websocket_retry_initiate_ping(std::move(t));
              });
        }
      });
}

// Gather pending writes from all streams, serialize as gRPC sub-protocol
// frames, then wrap in WebSocket binary frames.
grpc_websocket_begin_write_result grpc_websocket_begin_write(
    grpc_websocket_transport* t) {
  WriteContext ctx(t);

  ctx.FlushSettings();
  ctx.FlushPingAcks();
  ctx.FlushQueuedBuffers();
  ctx.EnactHpackSettings();

  if (t->flow_control.remote_window() > 0) {
    ctx.UpdateStreamsNoLongerStalled();
  }

  // For each writable stream, gather data and add to output buffer.
  while (grpc_websocket_stream* s = ctx.NextStream()) {
    StreamWriteContext stream_ctx(&ctx, s);
    stream_ctx.FlushInitialMetadata();
    stream_ctx.FlushWindowUpdates();
    stream_ctx.FlushData();
    stream_ctx.FlushTrailingMetadata();
    if (stream_ctx.stream_became_writable()) {
      if (!grpc_websocket_list_add_writing_stream(t, s)) {
        GRPC_WEBSOCKET_STREAM_UNREF(s, "ws_writing:already_writing");
      }
    } else {
      GRPC_WEBSOCKET_STREAM_UNREF(s, "ws_writing:no_write");
    }
  }

  ctx.FlushWindowUpdates();

  maybe_initiate_ping(t);

  if (!t->native_ws_framing) {
    // Wrap the entire outbuf in a WebSocket binary frame.
    // The outbuf contains serialized gRPC sub-protocol frames.
    if (t->outbuf.c_slice_buffer()->count > 0) {
      grpc_core::SliceBuffer ws_output;
      grpc_core::websocket::WsEndpoint::EncodeFrame(
          grpc_core::websocket::WsOpcode::kBinary, t->outbuf, t->is_client, 0,
          &ws_output);
      grpc_slice_buffer_reset_and_unref(t->outbuf.c_slice_buffer());
      grpc_slice_buffer_move_into(ws_output.c_slice_buffer(),
                                  t->outbuf.c_slice_buffer());
    }

    // Append WS-level control frames (CLOSE, PONG) AFTER Binary wrapping.
    // These are already fully-encoded WS frames and must not be wrapped.
    if (t->ws_control_qbuf.count > 0) {
      grpc_slice_buffer_move_into(&t->ws_control_qbuf,
                                  t->outbuf.c_slice_buffer());
    }
  }
  // When native_ws_framing is true, the browser handles WS framing:
  // - outbuf contains raw HTTP/2 frames sent directly via WebSocket.send()
  // - WS control frames (PING/PONG/CLOSE) are managed by the browser.

  return ctx.Result();
}

void grpc_websocket_end_write(grpc_websocket_transport* t,
                              grpc_error_handle error) {
  grpc_websocket_stream* s;

  if (t->channelz_socket != nullptr) {
    t->channelz_socket->RecordMessagesSent(t->num_messages_in_next_write);
  }
  t->num_messages_in_next_write = 0;

  if (t->ping_callbacks.started_new_ping_without_setting_timeout() &&
      t->keepalive_timeout != grpc_core::Duration::Infinity()) {
    const auto timeout = t->ping_timeout;
    t->ping_callbacks.OnPingTimeout(timeout, t->event_engine.get(),
                                    [t = t->Ref()] {
                                      grpc_core::ExecCtx exec_ctx;
                                      grpc_websocket_ping_timeout(t);
                                    });
  }

  while (grpc_websocket_list_pop_writing_stream(t, &s)) {
    if (s->sending_bytes != 0) {
      update_list(t, static_cast<int64_t>(s->sending_bytes),
                  &s->on_write_finished_cbs, &s->flow_controlled_bytes_written,
                  error);
      s->sending_bytes = 0;
    }
    GRPC_WEBSOCKET_STREAM_UNREF(s, "ws_writing:end");
  }
  grpc_slice_buffer_reset_and_unref(t->outbuf.c_slice_buffer());
}
