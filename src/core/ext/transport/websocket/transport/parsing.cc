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

#include <grpc/slice.h>
#include <grpc/slice_buffer.h>
#include <grpc/status.h>
#include <grpc/support/alloc.h>
#include <grpc/support/port_platform.h>
#include <inttypes.h>
#include <string.h>

#include <algorithm>
#include <limits>
#include <memory>
#include <string>
#include <utility>
#include <variant>

#include "src/core/call/metadata_batch.h"
#include "src/core/ext/transport/chttp2/transport/call_tracer_wrapper.h"
#include "src/core/ext/transport/chttp2/transport/flow_control.h"
#include "src/core/ext/transport/chttp2/transport/frame_data.h"
#include "src/core/ext/transport/chttp2/transport/frame_goaway.h"
#include "src/core/ext/transport/chttp2/transport/frame_ping.h"
#include "src/core/ext/transport/chttp2/transport/frame_rst_stream.h"
#include "src/core/ext/transport/chttp2/transport/frame_settings.h"
#include "src/core/ext/transport/chttp2/transport/frame_window_update.h"
#include "src/core/ext/transport/chttp2/transport/hpack_parser.h"
#include "src/core/ext/transport/chttp2/transport/http2_settings.h"
#include "src/core/ext/transport/chttp2/transport/http2_settings_manager.h"
#include "src/core/ext/transport/chttp2/transport/http2_status.h"
#include "src/core/ext/transport/websocket/transport/internal.h"
#include "src/core/ext/transport/websocket/transport/legacy_frame.h"
#include "src/core/ext/transport/websocket/transport/stream_lists.h"
#include "src/core/ext/transport/websocket/transport/ws_endpoint.h"
#include "src/core/ext/transport/websocket/transport/ws_frame_codec.h"
#include "src/core/lib/debug/trace.h"
#include "src/core/lib/iomgr/closure.h"
#include "src/core/lib/iomgr/combiner.h"
#include "src/core/lib/iomgr/error.h"
#include "src/core/lib/slice/slice.h"
#include "src/core/lib/transport/error_utils.h"
#include "src/core/lib/transport/transport.h"
#include "src/core/telemetry/call_tracer.h"
#include "src/core/telemetry/stats.h"
#include "src/core/util/grpc_check.h"
#include "src/core/util/shared_bit_gen.h"
#include "src/core/util/status_helper.h"
#include "absl/log/log.h"
#include "absl/status/status.h"
#include "absl/strings/str_cat.h"
#include "absl/strings/str_format.h"

using grpc_core::HPackParser;

static grpc_error_handle init_frame_parser(grpc_websocket_transport* t,
                                           size_t& requests_started);
static grpc_error_handle init_header_frame_parser(grpc_websocket_transport* t,
                                                  int is_continuation,
                                                  size_t& requests_started);
static grpc_error_handle init_data_frame_parser(grpc_websocket_transport* t);
static grpc_error_handle init_rst_stream_parser(grpc_websocket_transport* t);
static grpc_error_handle init_settings_frame_parser(
    grpc_websocket_transport* t);
static grpc_error_handle init_window_update_frame_parser(
    grpc_websocket_transport* t);
static grpc_error_handle init_ping_parser(grpc_websocket_transport* t);
static grpc_error_handle init_goaway_parser(grpc_websocket_transport* t);
static grpc_error_handle init_non_header_skip_frame_parser(
    grpc_websocket_transport* t);

static grpc_error_handle parse_frame_slice(grpc_websocket_transport* t,
                                           const grpc_slice& slice,
                                           int is_last);

// Send a WS CLOSE frame with the given status code (RFC 6455 Section 7.4)
// before returning a protocol error. This ensures the browser/client sees a
// clean disconnect rather than a silent TCP close.
static void send_ws_close_protocol_error(grpc_websocket_transport* t,
                                         uint16_t close_code) {
  if (t->ws_close_sent) return;
  t->ws_close_sent = true;
  uint8_t code_buf[2];
  code_buf[0] = static_cast<uint8_t>(close_code >> 8);
  code_buf[1] = static_cast<uint8_t>(close_code);
  grpc_core::SliceBuffer close_payload;
  close_payload.Append(grpc_core::Slice::FromCopiedBuffer(
      reinterpret_cast<const char*>(code_buf), 2));
  grpc_core::SliceBuffer close_frame;
  grpc_core::websocket::WsEndpoint::EncodeFrame(
      grpc_core::websocket::WsOpcode::kClose, close_payload, t->is_client, 0,
      &close_frame);
  grpc_slice_buffer_move_into(close_frame.c_slice_buffer(),
                              &t->ws_control_qbuf);
  t->num_pending_induced_frames++;
  grpc_websocket_initiate_write(t,
                                GRPC_WEBSOCKET_INITIATE_WRITE_CLOSE_FROM_API);
}

uint32_t grpc_websocket_min_read_progress_size(grpc_websocket_transport* t) {
  switch (t->deframe_state) {
    case GRPC_WS_DTS_READING_WS_HEADER:
      return 2;  // Minimum WS frame header is 2 bytes.
    case GRPC_WS_DTS_READING_WS_PAYLOAD:
      // Need the rest of the WS payload to proceed.
      return t->current_ws_frame_header.payload_length;
    case GRPC_WS_DTS_READING_GRPC_FRAME_HEADER:
      return 9 - t->frame_header_bytes_received;
    case GRPC_WS_DTS_READING_GRPC_FRAME_PAYLOAD:
      return t->incoming_frame_size;
    case GRPC_WS_DTS_PROCESSING_GRPC_FRAME:
      return 0;
  }
  GPR_UNREACHABLE_CODE(return 1);
}

// Parse incoming data from the WebSocket endpoint.
// Unlike chttp2 which reads raw HTTP/2 frames from TCP, WebSocket transport
// first unwraps the WebSocket framing, then processes the contained gRPC
// sub-protocol frames.
//
// The deframe state machine:
//   READING_WS_HEADER -> READING_WS_PAYLOAD -> READING_GRPC_FRAME_HEADER
//     -> READING_GRPC_FRAME_PAYLOAD -> PROCESSING_GRPC_FRAME
//     -> back to READING_GRPC_FRAME_HEADER (if more frames in WS payload)
//     -> back to READING_WS_HEADER (when WS payload exhausted)
std::variant<size_t, absl::Status> grpc_websocket_perform_read(
    grpc_websocket_transport* t, const grpc_slice& slice,
    size_t& requests_started) {
  const uint8_t* beg = GRPC_SLICE_START_PTR(slice);
  const uint8_t* end = GRPC_SLICE_END_PTR(slice);
  const uint8_t* cur = beg;
  grpc_error_handle err;

  GRPC_TRACE_LOG(http, INFO)
      << "WS_TRANSPORT: perform_read is_client=" << t->is_client
      << " slice_len=" << (end - beg)
      << " deframe_state=" << static_cast<int>(t->deframe_state);

  if (cur == end) return absl::OkStatus();

  // When native_ws_framing is true, the browser handles WS framing so we
  // never enter the WS header parsing state. Jump directly to gRPC frame
  // header parsing.
  if (t->native_ws_framing &&
      t->deframe_state == GRPC_WS_DTS_READING_WS_HEADER) {
    t->deframe_state = GRPC_WS_DTS_READING_GRPC_FRAME_HEADER;
  }

  switch (t->deframe_state) {
    case GRPC_WS_DTS_READING_WS_HEADER: {
    ws_frame_start:
      // Parse WebSocket frame header. We need at least 2 bytes for the
      // basic header, potentially more for extended payload length + mask.
      size_t available = static_cast<size_t>(end - cur);
      auto result = grpc_core::websocket::WsFrameHeader::Parse(cur, available);
      if (!result.ok()) {
        send_ws_close_protocol_error(t, 1002);  // Protocol Error
        return GRPC_ERROR_CREATE(
            absl::StrCat("WebSocket frame header parse error: ",
                         result.status().ToString()));
      }
      auto [header, header_size] = *result;

      // Handle control frames inline (Close, Ping, Pong).
      if (header.opcode == grpc_core::websocket::WsOpcode::kClose) {
        // RFC 6455 Section 7.1.4: Upon receiving a Close frame without
        // having previously sent one, an endpoint MUST send a Close frame
        // in response.
        if (!t->ws_close_sent) {
          t->ws_close_sent = true;
          uint16_t close_code = 1000;  // Normal Closure default.
          size_t close_len = header.payload_length;
          if (close_len >= 2 && (cur + header_size + close_len <= end)) {
            const uint8_t* close_payload = cur + header_size;
            // Unmask the payload if needed before reading the close code.
            if (header.masked) {
              grpc_core::websocket::WsMask(const_cast<uint8_t*>(close_payload),
                                           close_len, header.masking_key, 0);
            }
            close_code = (static_cast<uint16_t>(close_payload[0]) << 8) |
                         static_cast<uint16_t>(close_payload[1]);
          }
          // Echo CLOSE frame with the received (or default) code.
          uint8_t code_buf[2];
          code_buf[0] = static_cast<uint8_t>(close_code >> 8);
          code_buf[1] = static_cast<uint8_t>(close_code);
          grpc_core::SliceBuffer close_resp_payload;
          close_resp_payload.Append(grpc_core::Slice::FromCopiedBuffer(
              reinterpret_cast<const char*>(code_buf), 2));
          grpc_core::SliceBuffer close_frame;
          grpc_core::websocket::WsEndpoint::EncodeFrame(
              grpc_core::websocket::WsOpcode::kClose, close_resp_payload,
              t->is_client, 0, &close_frame);
          grpc_slice_buffer_move_into(close_frame.c_slice_buffer(),
                                      &t->ws_control_qbuf);
          t->num_pending_induced_frames++;
          grpc_websocket_initiate_write(
              t, GRPC_WEBSOCKET_INITIATE_WRITE_CLOSE_FROM_API);
        }
        return GRPC_ERROR_CREATE("WebSocket connection closed by peer");
      }
      if (header.opcode == grpc_core::websocket::WsOpcode::kPing) {
        // Send WebSocket PONG with the same payload.
        size_t ping_len = header.payload_length;
        if (ping_len > 0 && (cur + header_size + ping_len <= end)) {
          const uint8_t* payload = cur + header_size;
          // Unmask the payload if needed before echoing.
          if (header.masked) {
            grpc_core::websocket::WsMask(const_cast<uint8_t*>(payload),
                                         ping_len, header.masking_key, 0);
          }
          grpc_core::SliceBuffer pong_payload;
          pong_payload.Append(grpc_core::Slice::FromCopiedBuffer(
              reinterpret_cast<const char*>(payload), ping_len));
          grpc_core::SliceBuffer pong_frame;
          grpc_core::websocket::WsEndpoint::EncodeFrame(
              grpc_core::websocket::WsOpcode::kPong, pong_payload, t->is_client,
              0, &pong_frame);
          grpc_slice_buffer_move_into(pong_frame.c_slice_buffer(),
                                      &t->ws_control_qbuf);
          t->num_pending_induced_frames++;
          grpc_websocket_initiate_write(
              t, GRPC_WEBSOCKET_INITIATE_WRITE_PING_RESPONSE);
        } else if (ping_len == 0) {
          // Empty PING — send empty PONG.
          grpc_core::SliceBuffer pong_payload;
          grpc_core::SliceBuffer pong_frame;
          grpc_core::websocket::WsEndpoint::EncodeFrame(
              grpc_core::websocket::WsOpcode::kPong, pong_payload, t->is_client,
              0, &pong_frame);
          grpc_slice_buffer_move_into(pong_frame.c_slice_buffer(),
                                      &t->ws_control_qbuf);
          t->num_pending_induced_frames++;
          grpc_websocket_initiate_write(
              t, GRPC_WEBSOCKET_INITIATE_WRITE_PING_RESPONSE);
        }
        cur += header_size + ping_len;
        if (cur >= end) return absl::OkStatus();
        goto ws_header_start;
      }
      if (header.opcode == grpc_core::websocket::WsOpcode::kPong) {
        cur += header_size + header.payload_length;
        if (cur >= end) return absl::OkStatus();
        goto ws_header_start;
      }

      // Binary frame - contains gRPC sub-protocol data.
      if (header.opcode != grpc_core::websocket::WsOpcode::kBinary &&
          header.opcode != grpc_core::websocket::WsOpcode::kContinuation) {
        // RFC 6455 Section 7.4.1: 1003 = Unsupported Data
        send_ws_close_protocol_error(t, 1003);
        return GRPC_ERROR_CREATE(absl::StrCat("Unexpected WebSocket opcode: ",
                                              static_cast<int>(header.opcode)));
      }

      t->current_ws_frame_header = header;
      t->ws_payload_remaining = header.payload_length;
      t->ws_mask_offset = 0;
      t->frame_header_bytes_received = 0;
      cur += header_size;

      // Fall through to reading the gRPC frame header from the WS payload.
      t->deframe_state = GRPC_WS_DTS_READING_GRPC_FRAME_HEADER;
    }
      [[fallthrough]];

    case GRPC_WS_DTS_READING_GRPC_FRAME_HEADER: {
    ws_header_start:
      // If we've consumed the entire WebSocket frame payload, transition
      // to reading the next WebSocket frame header.
      // When native_ws_framing is true, there's no WS header to parse —
      // each Read() callback delivers a complete WS message payload, so
      // we just stay in gRPC frame header state.
      if (t->ws_payload_remaining == 0 && !t->native_ws_framing) {
        t->deframe_state = GRPC_WS_DTS_READING_WS_HEADER;
        t->frame_header_bytes_received = 0;
        if (cur < end) {
          goto ws_frame_start;
        }
        return absl::OkStatus();
      }

      if (requests_started >= t->max_requests_per_read) {
        t->deframe_state = GRPC_WS_DTS_READING_GRPC_FRAME_HEADER;
        return static_cast<size_t>(cur - beg);
      }

      // Accumulate bytes toward the 9-byte gRPC sub-protocol frame header.
      // Unlike chttp2 which uses byte-by-byte states (FH_0..FH_8), we buffer
      // partial bytes across reads and parse once we have all 9.
      {
        size_t needed = 9 - t->frame_header_bytes_received;
        size_t available = static_cast<size_t>(end - cur);
        // When native_ws_framing is true, the browser handles WS framing so
        // ws_payload_remaining is not tracked. Use available bytes directly.
        size_t to_copy =
            t->native_ws_framing
                ? std::min(needed, available)
                : std::min({needed, available, t->ws_payload_remaining});

        // Unmask before copying into the header buffer.
        // Skip unmasking when native_ws_framing — the browser handles it.
        if (!t->native_ws_framing && t->current_ws_frame_header.masked &&
            to_copy > 0) {
          grpc_core::websocket::WsMask(const_cast<uint8_t*>(cur), to_copy,
                                       t->current_ws_frame_header.masking_key,
                                       t->ws_mask_offset);
          t->ws_mask_offset += to_copy;
        }

        memcpy(t->frame_header_buffer + t->frame_header_bytes_received, cur,
               to_copy);
        t->frame_header_bytes_received += static_cast<uint8_t>(to_copy);
        cur += to_copy;
        if (!t->native_ws_framing) {
          t->ws_payload_remaining -= to_copy;
        }

        if (t->frame_header_bytes_received < 9) {
          // Not enough bytes yet; save state and wait for more data.
          t->deframe_state = GRPC_WS_DTS_READING_GRPC_FRAME_HEADER;
          return absl::OkStatus();
        }
      }

      // Parse the 9-byte gRPC sub-protocol frame header from the buffer.
      {
        const uint8_t* hdr = t->frame_header_buffer;
        t->incoming_frame_size = (static_cast<uint32_t>(hdr[0]) << 16) |
                                 (static_cast<uint32_t>(hdr[1]) << 8) |
                                 static_cast<uint32_t>(hdr[2]);
        t->incoming_frame_type = hdr[3];
        t->incoming_frame_flags = hdr[4];
        t->incoming_stream_id = (static_cast<uint32_t>(hdr[5]) << 24) |
                                (static_cast<uint32_t>(hdr[6]) << 16) |
                                (static_cast<uint32_t>(hdr[7]) << 8) |
                                static_cast<uint32_t>(hdr[8]);
        t->incoming_stream_id &= 0x7fffffffu;  // Clear reserved bit.
        t->frame_header_bytes_received = 0;
      }

      GRPC_TRACE_LOG(http, INFO)
          << "WS[" << t << "]: incoming frame: type="
          << static_cast<int>(t->incoming_frame_type)
          << " flags=" << static_cast<int>(t->incoming_frame_flags)
          << " stream_id=" << t->incoming_stream_id
          << " length=" << t->incoming_frame_size
          << " ws_payload_remaining=" << t->ws_payload_remaining;

      err = init_frame_parser(t, requests_started);
      if (!err.ok()) {
        return err;
      }

      if (t->incoming_frame_size == 0) {
        // Zero-length payload - process immediately.
        grpc_slice empty = grpc_empty_slice();
        err = parse_frame_slice(t, empty, 1);
        grpc_slice_unref(empty);
        if (!err.ok()) {
          return err;
        }
        // Check if there are more gRPC frames in this WS message.
        goto ws_header_start;
      }

      t->deframe_state = GRPC_WS_DTS_READING_GRPC_FRAME_PAYLOAD;
    }
      [[fallthrough]];

    case GRPC_WS_DTS_READING_GRPC_FRAME_PAYLOAD: {
      // Feed payload data to the frame parser.
      if (cur == end) {
        return absl::OkStatus();
      }

      size_t available = static_cast<size_t>(end - cur);
      size_t to_consume =
          std::min(available, static_cast<size_t>(t->incoming_frame_size));

      // Unmask the payload bytes if needed.
      // Skip unmasking when native_ws_framing — the browser handles it.
      if (!t->native_ws_framing && t->current_ws_frame_header.masked &&
          to_consume > 0) {
        grpc_core::websocket::WsMask(const_cast<uint8_t*>(cur), to_consume,
                                     t->current_ws_frame_header.masking_key,
                                     t->ws_mask_offset);
        t->ws_mask_offset += to_consume;
      }

      grpc_slice sub =
          grpc_slice_sub_no_ref(slice, static_cast<size_t>(cur - beg),
                                static_cast<size_t>(cur - beg) + to_consume);
      int is_last = (to_consume == t->incoming_frame_size) ? 1 : 0;
      err = parse_frame_slice(t, sub, is_last);
      if (!err.ok()) {
        return err;
      }
      cur += to_consume;
      t->incoming_frame_size -= static_cast<uint32_t>(to_consume);
      if (!t->native_ws_framing) {
        t->ws_payload_remaining -= to_consume;
      }

      if (t->incoming_frame_size == 0) {
        // gRPC frame payload fully consumed. Check for more in this WS frame.
        goto ws_header_start;
      }

      return absl::OkStatus();
    }

    case GRPC_WS_DTS_READING_WS_PAYLOAD:
    case GRPC_WS_DTS_PROCESSING_GRPC_FRAME:
      // These states should not be reached in the main parse loop.
      return GRPC_ERROR_CREATE("Invalid deframe state");
  }

  GPR_UNREACHABLE_CODE(return absl::OkStatus());
}

// Initialize the appropriate parser for the incoming frame type.
static grpc_error_handle init_frame_parser(grpc_websocket_transport* t,
                                           size_t& requests_started) {
  if (t->expect_continuation_stream_id != 0) {
    if (t->incoming_frame_type != GRPC_WEBSOCKET_FRAME_CONTINUATION) {
      return GRPC_ERROR_CREATE("Expected CONTINUATION frame");
    }
    return init_header_frame_parser(t, 1, requests_started);
  }

  switch (t->incoming_frame_type) {
    case GRPC_WEBSOCKET_FRAME_DATA:
      return init_data_frame_parser(t);
    case GRPC_WEBSOCKET_FRAME_HEADER:
      return init_header_frame_parser(t, 0, requests_started);
    case GRPC_WEBSOCKET_FRAME_CONTINUATION:
      return GRPC_ERROR_CREATE("Unexpected CONTINUATION frame");
    case GRPC_WEBSOCKET_FRAME_RST_STREAM:
      return init_rst_stream_parser(t);
    case GRPC_WEBSOCKET_FRAME_SETTINGS:
      return init_settings_frame_parser(t);
    case GRPC_WEBSOCKET_FRAME_PING:
      return init_ping_parser(t);
    case GRPC_WEBSOCKET_FRAME_GOAWAY:
      return init_goaway_parser(t);
    case GRPC_WEBSOCKET_FRAME_WINDOW_UPDATE:
      return init_window_update_frame_parser(t);
    case GRPC_WEBSOCKET_FRAME_SECURITY:
      return init_non_header_skip_frame_parser(t);
    default:
      // Unknown frame type - reject with protocol error.
      // Unlike HTTP/2 which is extensible, the gRPC sub-protocol uses a fixed
      // set of frame types. Unknown types indicate an invalid client.
      send_ws_close_protocol_error(t, 1002);  // 1002 = Protocol Error
      return GRPC_ERROR_CREATE(
          absl::StrCat("Unknown gRPC frame type: ",
                       static_cast<int>(t->incoming_frame_type)));
  }
}

static grpc_error_handle init_header_frame_parser(grpc_websocket_transport* t,
                                                  int is_continuation,
                                                  size_t& requests_started) {
  const bool is_eoh =
      (t->incoming_frame_flags & GRPC_WEBSOCKET_DATA_FLAG_END_HEADERS) != 0;
  const uint32_t id = t->incoming_stream_id;

  if (id == 0) {
    return GRPC_ERROR_CREATE("HEADERS frame with stream_id 0");
  }

  grpc_websocket_stream* s = grpc_websocket_parsing_lookup_stream(t, id);

  if (s == nullptr) {
    // New stream.
    if (t->is_client) {
      // Client should not receive HEADERS on a new stream.
      if (id > 0 && (id & 1) == 0) {
        // Server-initiated stream (push promise) - not supported.
        return GRPC_ERROR_CREATE("Server push not supported");
      }
    } else {
      // Server receives new client-initiated streams.
      if ((id & 1) == 0) {
        return GRPC_ERROR_CREATE("Even stream ID from client");
      }
      s = grpc_websocket_parsing_accept_stream(t, id);
      if (s == nullptr) {
        // Stream rejected - skip the frame.
        grpc_websocket_parsing_become_skip_parser(t);
        return absl::OkStatus();
      }
      requests_started++;
    }
  }

  if (s != nullptr) {
    t->incoming_stream = s;
    t->header_eof =
        (t->incoming_frame_flags & GRPC_WEBSOCKET_DATA_FLAG_END_STREAM) != 0
            ? 1
            : 0;

    HPackParser::Boundary boundary =
        is_eoh ? (t->header_eof ? HPackParser::Boundary::EndOfStream
                                : HPackParser::Boundary::EndOfHeaders)
               : HPackParser::Boundary::None;

    HPackParser::LogInfo log_info = {id, HPackParser::LogInfo::kHeaders, false};

    if (s->header_frames_received == 0) {
      // Initial metadata.
      t->hpack_parser.BeginFrame(&s->initial_metadata_buffer,
                                 /*metadata_size_soft_limit=*/
                                 t->max_header_list_size_soft_limit,
                                 /*metadata_size_hard_limit=*/
                                 t->settings.peer().max_header_list_size(),
                                 boundary, HPackParser::Priority::None,
                                 log_info);
    } else {
      // Trailing metadata.
      t->hpack_parser.BeginFrame(&s->trailing_metadata_buffer,
                                 /*metadata_size_soft_limit=*/
                                 t->max_header_list_size_soft_limit,
                                 /*metadata_size_hard_limit=*/
                                 t->settings.peer().max_header_list_size(),
                                 boundary, HPackParser::Priority::None,
                                 log_info);
    }
  }

  if (!is_eoh) {
    t->expect_continuation_stream_id = id;
  } else {
    t->expect_continuation_stream_id = 0;
  }

  return absl::OkStatus();
}

static grpc_error_handle init_data_frame_parser(grpc_websocket_transport* t) {
  grpc_websocket_stream* s =
      grpc_websocket_parsing_lookup_stream(t, t->incoming_stream_id);

  // Incoming flow control: account for received data.
  absl::Status status;
  grpc_core::chttp2::FlowControlAction action;
  if (s == nullptr) {
    grpc_core::chttp2::TransportFlowControl::IncomingUpdateContext upd(
        &t->flow_control);
    status = upd.RecvData(t->incoming_frame_size);
    action = upd.MakeAction();
  } else {
    grpc_core::chttp2::StreamFlowControl::IncomingUpdateContext upd(
        &s->flow_control);
    status = upd.RecvData(t->incoming_frame_size);
    action = upd.MakeAction();
  }
  grpc_websocket_act_on_flowctl_action(action, t, s);
  if (!status.ok()) {
    return absl_status_to_grpc_error(status);
  }

  if (s == nullptr) {
    grpc_websocket_parsing_become_skip_parser(t);
    return absl::OkStatus();
  }
  s->received_bytes += t->incoming_frame_size;
  s->call_tracer_wrapper.RecordIncomingBytes({9, 0, 0});

  t->incoming_stream = s;
  t->header_eof =
      (t->incoming_frame_flags & GRPC_WEBSOCKET_DATA_FLAG_END_STREAM) != 0 ? 1
                                                                           : 0;
  return absl::OkStatus();
}

static grpc_error_handle init_rst_stream_parser(grpc_websocket_transport* t) {
  grpc_websocket_stream* s =
      grpc_websocket_parsing_lookup_stream(t, t->incoming_stream_id);
  if (s == nullptr) {
    grpc_websocket_parsing_become_skip_parser(t);
    return absl::OkStatus();
  }
  t->incoming_stream = s;
  return grpc_chttp2_rst_stream_parser_begin_frame(
      &t->simple.rst_stream, t->incoming_frame_size, t->incoming_frame_flags);
}

static grpc_error_handle init_settings_frame_parser(
    grpc_websocket_transport* t) {
  if (t->incoming_stream_id != 0) {
    return GRPC_ERROR_CREATE("SETTINGS frame on non-zero stream");
  }
  return grpc_chttp2_settings_parser_begin_frame(
      &t->simple.settings_parser, t->incoming_frame_size,
      t->incoming_frame_flags, t->settings.mutable_peer());
}

static grpc_error_handle init_window_update_frame_parser(
    grpc_websocket_transport* t) {
  return grpc_chttp2_window_update_parser_begin_frame(&t->simple.window_update,
                                                      t->incoming_frame_size,
                                                      t->incoming_frame_flags);
}

static grpc_error_handle init_ping_parser(grpc_websocket_transport* t) {
  if (t->incoming_stream_id != 0) {
    return GRPC_ERROR_CREATE("PING frame on non-zero stream");
  }
  return grpc_chttp2_ping_parser_begin_frame(
      &t->simple.ping, t->incoming_frame_size, t->incoming_frame_flags);
}

static grpc_error_handle init_goaway_parser(grpc_websocket_transport* t) {
  if (t->incoming_stream_id != 0) {
    return GRPC_ERROR_CREATE("GOAWAY frame on non-zero stream");
  }
  return grpc_chttp2_goaway_parser_begin_frame(
      &t->goaway_parser, t->incoming_frame_size, t->incoming_frame_flags);
}

static grpc_error_handle init_non_header_skip_frame_parser(
    grpc_websocket_transport* t) {
  // Skip unknown frame types.
  grpc_websocket_parsing_become_skip_parser(t);
  return absl::OkStatus();
}

// Parse a slice of frame payload data.
static grpc_error_handle parse_frame_slice(grpc_websocket_transport* t,
                                           const grpc_slice& slice,
                                           int is_last) {
  grpc_error_handle err;
  switch (t->incoming_frame_type) {
    case GRPC_WEBSOCKET_FRAME_HEADER:
    case GRPC_WEBSOCKET_FRAME_CONTINUATION: {
      {
        grpc_core::SharedBitGen g;
        grpc_core::CallSpan* call_tracer = nullptr;
        if (t->incoming_stream != nullptr) {
          call_tracer = t->incoming_stream->call_tracer;
        }
        err = t->hpack_parser.Parse(slice, is_last != 0, absl::BitGenRef(g),
                                    call_tracer);
      }
      if (!err.ok()) return err;
      if (is_last) {
        grpc_websocket_stream* s = t->incoming_stream;
        if (s != nullptr) {
          GRPC_TRACE_LOG(http, INFO)
              << "WS_TRANSPORT: HEADERS parse complete is_client="
              << t->is_client << " stream_id=" << s->id
              << " is_boundary=" << t->hpack_parser.is_boundary()
              << " is_eof=" << t->hpack_parser.is_eof()
              << " header_frames_received="
              << static_cast<int>(s->header_frames_received);
          if (t->hpack_parser.is_boundary()) {
            if (s->header_frames_received == 2) {
              return GRPC_ERROR_CREATE("Too many trailer frames");
            }
            s->published_metadata[s->header_frames_received] =
                GRPC_METADATA_PUBLISHED_FROM_WIRE;
            if (s->header_frames_received == 0) {
              grpc_websocket_maybe_complete_recv_initial_metadata(t, s);
            } else {
              grpc_websocket_maybe_complete_recv_trailing_metadata(t, s);
            }
            s->header_frames_received++;
          }
          if (t->hpack_parser.is_eof()) {
            s->eos_received = true;
            grpc_websocket_mark_stream_closed(t, s, 1, 0, absl::OkStatus());
          }
        }
      }
      break;
    }
    case GRPC_WEBSOCKET_FRAME_DATA: {
      grpc_websocket_stream* s = t->incoming_stream;
      if (s != nullptr) {
        grpc_slice_buffer_add(&s->frame_storage, grpc_slice_ref(slice));
        GRPC_TRACE_LOG(http, INFO)
            << "WS_TRANSPORT: DATA frame slice is_client=" << t->is_client
            << " stream_id=" << s->id
            << " slice_len=" << GRPC_SLICE_LENGTH(slice)
            << " is_last=" << is_last
            << " frame_storage_len=" << s->frame_storage.length
            << " header_eof=" << static_cast<int>(t->header_eof);
        if (is_last) {
          if (t->header_eof) {
            s->eos_received = true;
            grpc_websocket_mark_stream_closed(t, s, 1, 0, absl::OkStatus());
          }
          grpc_websocket_maybe_complete_recv_message(t, s);
        }
      }
      break;
    }
    case GRPC_WEBSOCKET_FRAME_RST_STREAM: {
      const uint8_t* cur = GRPC_SLICE_START_PTR(slice);
      const uint8_t* end = GRPC_SLICE_END_PTR(slice);
      grpc_chttp2_rst_stream_parser* p = &t->simple.rst_stream;
      while (p->byte != 4 && cur != end) {
        p->reason_bytes[p->byte] = *cur;
        cur++;
        p->byte++;
      }
      if (is_last && p->byte == 4) {
        uint32_t reason = (static_cast<uint32_t>(p->reason_bytes[0]) << 24) |
                          (static_cast<uint32_t>(p->reason_bytes[1]) << 16) |
                          (static_cast<uint32_t>(p->reason_bytes[2]) << 8) |
                          static_cast<uint32_t>(p->reason_bytes[3]);
        grpc_websocket_stream* s = t->incoming_stream;
        if (s != nullptr) {
          // Match chttp2: RST_STREAM with NO_ERROR when trailing metadata
          // is already buffered is a normal close (OkStatus).
          grpc_error_handle error;
          if (reason != static_cast<uint32_t>(
                            grpc_core::http2::Http2ErrorCode::kNoError) ||
              s->trailing_metadata_buffer.empty()) {
            error = grpc_error_set_int(
                grpc_error_set_str(
                    GRPC_ERROR_CREATE("RST_STREAM"),
                    grpc_core::StatusStrProperty::kGrpcMessage,
                    absl::StrCat("Received RST_STREAM with error code ",
                                 reason)),
                grpc_core::StatusIntProperty::kHttp2Error,
                static_cast<intptr_t>(reason));
          }
          // Use mark_stream_closed (not cancel_stream) to avoid sending
          // RST_STREAM back in response — matching chttp2 behavior.
          grpc_websocket_mark_stream_closed(t, s, true, true, error);
        }
      }
      break;
    }
    case GRPC_WEBSOCKET_FRAME_SETTINGS: {
      grpc_chttp2_settings_parser* p = &t->simple.settings_parser;
      if (p->is_ack) {
        // Peer is acknowledging our settings.
        if (!t->settings.AckLastSend()) {
          return GRPC_ERROR_CREATE("Received unexpected settings ack");
        }
        break;
      }
      const uint8_t* cur = GRPC_SLICE_START_PTR(slice);
      const uint8_t* end = GRPC_SLICE_END_PTR(slice);
      for (;;) {
        switch (p->state) {
          case GRPC_CHTTP2_SPS_ID0:
            if (cur == end) {
              p->state = GRPC_CHTTP2_SPS_ID0;
              if (is_last) {
                // All settings parsed - apply to peer.
                *p->target_settings = *p->incoming_settings;
                t->num_pending_induced_frames++;
                grpc_slice_buffer_add(&t->qbuf,
                                      grpc_chttp2_settings_ack_create());
                grpc_websocket_initiate_write(
                    t, GRPC_WEBSOCKET_INITIATE_WRITE_SETTINGS_ACK);
                t->MaybeNotifyOnReceiveSettingsLocked(
                    p->target_settings->max_concurrent_streams());
              }
              goto settings_done;
            }
            p->id = static_cast<uint16_t>(static_cast<uint16_t>(*cur) << 8);
            cur++;
            [[fallthrough]];
          case GRPC_CHTTP2_SPS_ID1:
            if (cur == end) {
              p->state = GRPC_CHTTP2_SPS_ID1;
              goto settings_done;
            }
            p->id = static_cast<uint16_t>(p->id | (*cur));
            cur++;
            [[fallthrough]];
          case GRPC_CHTTP2_SPS_VAL0:
            if (cur == end) {
              p->state = GRPC_CHTTP2_SPS_VAL0;
              goto settings_done;
            }
            p->value = (static_cast<uint32_t>(*cur)) << 24;
            cur++;
            [[fallthrough]];
          case GRPC_CHTTP2_SPS_VAL1:
            if (cur == end) {
              p->state = GRPC_CHTTP2_SPS_VAL1;
              goto settings_done;
            }
            p->value |= (static_cast<uint32_t>(*cur)) << 16;
            cur++;
            [[fallthrough]];
          case GRPC_CHTTP2_SPS_VAL2:
            if (cur == end) {
              p->state = GRPC_CHTTP2_SPS_VAL2;
              goto settings_done;
            }
            p->value |= (static_cast<uint32_t>(*cur)) << 8;
            cur++;
            [[fallthrough]];
          case GRPC_CHTTP2_SPS_VAL3: {
            if (cur == end) {
              p->state = GRPC_CHTTP2_SPS_VAL3;
              goto settings_done;
            } else {
              p->state = GRPC_CHTTP2_SPS_ID0;
            }
            p->value |= *cur;
            cur++;
            if (p->id == grpc_core::Http2Settings::kInitialWindowSizeWireId) {
              t->initial_window_update +=
                  static_cast<int64_t>(p->value) -
                  p->incoming_settings->initial_window_size();
            }
            auto error = p->incoming_settings->Apply(p->id, p->value);
            if (error != grpc_core::http2::Http2ErrorCode::kNoError) {
              return GRPC_ERROR_CREATE(absl::StrFormat(
                  "invalid value %u passed for %s", p->value,
                  grpc_core::Http2Settings::WireIdToName(p->id).c_str()));
            }
          } break;
        }
      }
    settings_done:
      break;
    }
    case GRPC_WEBSOCKET_FRAME_PING: {
      const uint8_t* cur = GRPC_SLICE_START_PTR(slice);
      const uint8_t* end = GRPC_SLICE_END_PTR(slice);
      grpc_chttp2_ping_parser* p = &t->simple.ping;
      while (p->byte != 8 && cur != end) {
        p->opaque_8bytes |= (static_cast<uint64_t>(*cur)) << (56 - 8 * p->byte);
        cur++;
        p->byte++;
      }
      if (is_last && p->byte == 8) {
        if (p->is_ack) {
          grpc_websocket_ack_ping(t, p->opaque_8bytes);
        } else if (t->ack_pings) {
          // Send PING ACK.
          grpc_slice ping_ack = grpc_chttp2_ping_create(true, p->opaque_8bytes);
          grpc_slice_buffer_add(&t->qbuf, ping_ack);
          grpc_websocket_initiate_write(
              t, GRPC_WEBSOCKET_INITIATE_WRITE_PING_RESPONSE);
        }
      }
      break;
    }
    case GRPC_WEBSOCKET_FRAME_GOAWAY: {
      const uint8_t* cur = GRPC_SLICE_START_PTR(slice);
      const uint8_t* end = GRPC_SLICE_END_PTR(slice);
      grpc_chttp2_goaway_parser* p = &t->goaway_parser;
      // State machine: parse last_stream_id (4B), error_code (4B), debug data.
      switch (p->state) {
        case GRPC_CHTTP2_GOAWAY_LSI0:
          if (cur == end) {
            p->state = GRPC_CHTTP2_GOAWAY_LSI0;
            break;
          }
          p->last_stream_id = (static_cast<uint32_t>(*cur)) << 24;
          ++cur;
          [[fallthrough]];
        case GRPC_CHTTP2_GOAWAY_LSI1:
          if (cur == end) {
            p->state = GRPC_CHTTP2_GOAWAY_LSI1;
            break;
          }
          p->last_stream_id |= (static_cast<uint32_t>(*cur)) << 16;
          ++cur;
          [[fallthrough]];
        case GRPC_CHTTP2_GOAWAY_LSI2:
          if (cur == end) {
            p->state = GRPC_CHTTP2_GOAWAY_LSI2;
            break;
          }
          p->last_stream_id |= (static_cast<uint32_t>(*cur)) << 8;
          ++cur;
          [[fallthrough]];
        case GRPC_CHTTP2_GOAWAY_LSI3:
          if (cur == end) {
            p->state = GRPC_CHTTP2_GOAWAY_LSI3;
            break;
          }
          p->last_stream_id |= (static_cast<uint32_t>(*cur));
          ++cur;
          [[fallthrough]];
        case GRPC_CHTTP2_GOAWAY_ERR0:
          if (cur == end) {
            p->state = GRPC_CHTTP2_GOAWAY_ERR0;
            break;
          }
          p->error_code = (static_cast<uint32_t>(*cur)) << 24;
          ++cur;
          [[fallthrough]];
        case GRPC_CHTTP2_GOAWAY_ERR1:
          if (cur == end) {
            p->state = GRPC_CHTTP2_GOAWAY_ERR1;
            break;
          }
          p->error_code |= (static_cast<uint32_t>(*cur)) << 16;
          ++cur;
          [[fallthrough]];
        case GRPC_CHTTP2_GOAWAY_ERR2:
          if (cur == end) {
            p->state = GRPC_CHTTP2_GOAWAY_ERR2;
            break;
          }
          p->error_code |= (static_cast<uint32_t>(*cur)) << 8;
          ++cur;
          [[fallthrough]];
        case GRPC_CHTTP2_GOAWAY_ERR3:
          if (cur == end) {
            p->state = GRPC_CHTTP2_GOAWAY_ERR3;
            break;
          }
          p->error_code |= (static_cast<uint32_t>(*cur));
          ++cur;
          [[fallthrough]];
        case GRPC_CHTTP2_GOAWAY_DEBUG:
          if (end != cur) {
            memcpy(p->debug_data + p->debug_pos, cur,
                   static_cast<size_t>(end - cur));
          }
          GRPC_CHECK((size_t)(end - cur) < UINT32_MAX - p->debug_pos);
          p->debug_pos += static_cast<uint32_t>(end - cur);
          p->state = GRPC_CHTTP2_GOAWAY_DEBUG;
          if (is_last) {
            grpc_websocket_add_incoming_goaway(
                t, p->error_code, p->last_stream_id,
                absl::string_view(p->debug_data, p->debug_length));
            gpr_free(p->debug_data);
            p->debug_data = nullptr;
          }
          break;
      }
      break;
    }
    case GRPC_WEBSOCKET_FRAME_WINDOW_UPDATE: {
      const uint8_t* cur = GRPC_SLICE_START_PTR(slice);
      const uint8_t* end = GRPC_SLICE_END_PTR(slice);
      grpc_chttp2_window_update_parser* p = &t->simple.window_update;
      while (p->byte != 4 && cur != end) {
        p->amount |= (static_cast<uint32_t>(*cur)) << (8 * (3 - p->byte));
        cur++;
        p->byte++;
      }
      if (is_last && p->byte == 4) {
        uint32_t received_update = p->amount & 0x7fffffffu;
        if (received_update == 0) {
          return GRPC_ERROR_CREATE(
              absl::StrCat("invalid window update bytes: ", p->amount));
        }
        if (t->incoming_stream_id == 0) {
          // Transport-level window update.
          grpc_core::chttp2::TransportFlowControl::OutgoingUpdateContext upd(
              &t->flow_control);
          upd.RecvUpdate(received_update);
          if (upd.Finish() == grpc_core::chttp2::StallEdge::kUnstalled) {
            grpc_websocket_initiate_write(
                t,
                GRPC_WEBSOCKET_INITIATE_WRITE_TRANSPORT_FLOW_CONTROL_UNSTALLED);
          }
        } else {
          // Stream-level window update.
          grpc_websocket_stream* s =
              grpc_websocket_parsing_lookup_stream(t, t->incoming_stream_id);
          if (s != nullptr) {
            grpc_core::chttp2::StreamFlowControl::OutgoingUpdateContext(
                &s->flow_control)
                .RecvUpdate(received_update);
            if (grpc_websocket_list_remove_stalled_by_stream(t, s)) {
              grpc_websocket_mark_stream_writable(t, s);
              grpc_websocket_initiate_write(
                  t,
                  GRPC_WEBSOCKET_INITIATE_WRITE_FLOW_CONTROL_UNSTALLED_BY_UPDATE);
            }
          }
        }
      }
      break;
    }
    default:
      // Unknown frame type - skip.
      break;
  }
  return absl::OkStatus();
}

grpc_websocket_stream* grpc_websocket_parsing_accept_stream(
    grpc_websocket_transport* t, uint32_t id) {
  GRPC_TRACE_LOG(http, INFO)
      << "WS_TRANSPORT: parsing_accept_stream is_client=" << t->is_client
      << " stream_id=" << id << " accept_stream_cb="
      << (t->accept_stream_cb != nullptr ? "SET" : "NULL");
  if (t->accept_stream_cb == nullptr) {
    return nullptr;
  }
  grpc_websocket_stream* accepting = nullptr;
  GRPC_CHECK_EQ(t->accepting_stream, nullptr);
  t->accepting_stream = &accepting;
  t->accept_stream_cb(t->accept_stream_cb_user_data, t,
                      reinterpret_cast<void*>(static_cast<uintptr_t>(id)));
  t->accepting_stream = nullptr;
  GRPC_TRACE_LOG(http, INFO) << "WS_TRANSPORT: parsing_accept_stream result="
                             << (accepting != nullptr ? "ACCEPTED" : "REJECTED")
                             << " stream_id=" << id;
  return accepting;
}

void grpc_websocket_parsing_become_skip_parser(grpc_websocket_transport* t) {
  t->incoming_stream = nullptr;
}

void grpc_websocket_add_incoming_goaway(grpc_websocket_transport* t,
                                        uint32_t goaway_error,
                                        uint32_t last_stream_id,
                                        absl::string_view goaway_text) {
  if (!t->goaway_error.ok()) {
    return;
  }
  t->goaway_error = grpc_error_set_int(
      grpc_error_set_int(
          grpc_core::StatusCreate(
              absl::StatusCode::kUnavailable,
              absl::StrFormat("GOAWAY received; Error code: %u; Debug Text: %s",
                              goaway_error, goaway_text),
              DEBUG_LOCATION, {}),
          grpc_core::StatusIntProperty::kHttp2Error,
          static_cast<intptr_t>(goaway_error)),
      grpc_core::StatusIntProperty::kRpcStatus, GRPC_STATUS_UNAVAILABLE);

  // Cancel streams with IDs higher than last_stream_id.
  std::vector<grpc_websocket_stream*> to_cancel;
  for (auto& [stream_id, stream] : t->stream_map) {
    if (stream_id > last_stream_id) {
      to_cancel.push_back(stream);
    }
  }
  for (auto* s : to_cancel) {
    s->trailing_metadata_buffer.Set(
        grpc_core::GrpcStreamNetworkState(),
        grpc_core::GrpcStreamNetworkState::kNotSeenByServer);
    grpc_websocket_cancel_stream(t, s, t->goaway_error, false);
  }
}

void grpc_websocket_act_on_flowctl_action(
    const grpc_core::chttp2::FlowControlAction& action,
    grpc_websocket_transport* t, grpc_websocket_stream* s) {
  switch (action.send_transport_update()) {
    case grpc_core::chttp2::FlowControlAction::Urgency::NO_ACTION_NEEDED:
      break;
    case grpc_core::chttp2::FlowControlAction::Urgency::UPDATE_IMMEDIATELY:
    case grpc_core::chttp2::FlowControlAction::Urgency::QUEUE_UPDATE:
      grpc_websocket_initiate_write(
          t, GRPC_WEBSOCKET_INITIATE_WRITE_TRANSPORT_FLOW_CONTROL);
      break;
  }
  switch (action.send_stream_update()) {
    case grpc_core::chttp2::FlowControlAction::Urgency::NO_ACTION_NEEDED:
      break;
    case grpc_core::chttp2::FlowControlAction::Urgency::UPDATE_IMMEDIATELY:
    case grpc_core::chttp2::FlowControlAction::Urgency::QUEUE_UPDATE:
      if (s != nullptr) {
        grpc_websocket_mark_stream_writable(t, s);
        grpc_websocket_initiate_write(
            t, GRPC_WEBSOCKET_INITIATE_WRITE_STREAM_FLOW_CONTROL);
      }
      break;
  }
  switch (action.send_initial_window_update()) {
    case grpc_core::chttp2::FlowControlAction::Urgency::NO_ACTION_NEEDED:
      break;
    case grpc_core::chttp2::FlowControlAction::Urgency::UPDATE_IMMEDIATELY:
    case grpc_core::chttp2::FlowControlAction::Urgency::QUEUE_UPDATE:
      grpc_websocket_initiate_write(
          t, GRPC_WEBSOCKET_INITIATE_WRITE_SEND_SETTINGS);
      break;
  }
}
