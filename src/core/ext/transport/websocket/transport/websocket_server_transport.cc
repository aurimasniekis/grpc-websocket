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

#include "src/core/ext/transport/websocket/transport/websocket_server_transport.h"

#include <cstddef>
#include <cstdint>
#include <memory>
#include <string>
#include <utility>
#include <vector>

#include "src/core/call/call_spine.h"
#include "src/core/call/metadata.h"
#include "src/core/ext/transport/chttp2/transport/frame.h"
#include "src/core/ext/transport/chttp2/transport/http2_status.h"
#include "src/core/ext/transport/websocket/transport/ws_frame_codec.h"
#include "src/core/lib/iomgr/exec_ctx.h"
#include "src/core/lib/promise/loop.h"
#include "src/core/lib/promise/map.h"
#include "src/core/lib/promise/match_promise.h"
#include "src/core/lib/promise/try_seq.h"
#include "src/core/lib/resource_quota/arena.h"
#include "src/core/lib/resource_quota/resource_quota.h"
#include "src/core/lib/slice/slice.h"
#include "src/core/lib/transport/transport.h"
#include "absl/log/log.h"
#include "absl/status/status.h"
#include "absl/strings/str_cat.h"
#include "absl/types/span.h"

namespace grpc_core {
namespace websocket {

using grpc_event_engine::experimental::EventEngine;
using http2::Http2Status;
using http2::ValueOrHttp2Status;

constexpr size_t kFrameHeaderSize = 9;
constexpr uint64_t kMpscSize = 10;

#define GRPC_WS_SERVER_DLOG \
  DLOG_IF(INFO, GRPC_TRACE_FLAG_ENABLED(websocket_transport))

WebSocketServerTransport::WebSocketServerTransport(
    PromiseEndpoint endpoint, const ChannelArgs& channel_args,
    std::shared_ptr<EventEngine> event_engine)
    : ws_endpoint_(std::move(endpoint), /*is_client=*/false),
      event_engine_(std::move(event_engine)),
      outgoing_frames_(kMpscSize),
      memory_owner_(channel_args.GetObject<ResourceQuota>()
                        ->memory_quota()
                        ->CreateMemoryOwner()),
      flow_control_(
          "websocket_server",
          channel_args.GetBool(GRPC_ARG_HTTP2_BDP_PROBE).value_or(true),
          &memory_owner_) {
  auto arena = SimpleArenaAllocator(0)->MakeArena();
  arena->SetContext(event_engine_.get());
  general_party_ = Party::Make(std::move(arena));
}

WebSocketServerTransport::~WebSocketServerTransport() {
  GRPC_WS_SERVER_DLOG << "WebSocketServerTransport destroyed";
}

void WebSocketServerTransport::SetCallDestination(
    RefCountedPtr<UnstartedCallDestination> call_destination) {
  call_destination_ = std::move(call_destination);
}

// Frame processing methods (defined before ReadLoop/WriteLoop to avoid
// "deduced return type cannot be used before it is defined" errors).

Http2Status WebSocketServerTransport::ProcessHttp2HeaderFrame(
    Http2HeaderFrame frame) {
  GRPC_WS_SERVER_DLOG << "Server HEADERS, stream_id=" << frame.stream_id;

  MutexLock lock(&transport_mutex_);
  auto it = stream_list_.find(frame.stream_id);
  if (it == stream_list_.end()) {
    if (frame.stream_id % 2 == 0) {
      return Http2Status::Http2ConnectionError(
          http2::Http2ErrorCode::kProtocolError,
          "Server received even stream ID");
    }

    if (call_destination_ != nullptr) {
      // TODO: Decode HPACK headers, create CallInitiator, add to stream_list_.
      GRPC_WS_SERVER_DLOG << "Creating new stream " << frame.stream_id;
    }
  }

  return Http2Status::Ok();
}

Http2Status WebSocketServerTransport::ProcessHttp2DataFrame(
    Http2DataFrame frame) {
  GRPC_WS_SERVER_DLOG << "Server DATA, stream_id=" << frame.stream_id;
  return Http2Status::Ok();
}

Http2Status WebSocketServerTransport::ProcessHttp2SettingsFrame(
    Http2SettingsFrame frame) {
  GRPC_WS_SERVER_DLOG << "Server SETTINGS, ack=" << frame.ack;
  if (!frame.ack) {
    Http2SettingsFrame ack;
    ack.ack = true;
    std::vector<Http2Frame> frames;
    frames.push_back(std::move(ack));
    SliceBuffer output;
    Serialize(absl::Span<Http2Frame>(frames), output);
    ws_endpoint_.WriteMessage(WsOpcode::kBinary, std::move(output));
  }
  return Http2Status::Ok();
}

Http2Status WebSocketServerTransport::ProcessHttp2PingFrame(
    Http2PingFrame frame) {
  if (!frame.ack) {
    Http2PingFrame ping_ack;
    ping_ack.ack = true;
    ping_ack.opaque = frame.opaque;
    std::vector<Http2Frame> frames;
    frames.push_back(std::move(ping_ack));
    SliceBuffer output;
    Serialize(absl::Span<Http2Frame>(frames), output);
    ws_endpoint_.WriteMessage(WsOpcode::kBinary, std::move(output));
  }
  return Http2Status::Ok();
}

Http2Status WebSocketServerTransport::ProcessHttp2GoawayFrame(
    Http2GoawayFrame frame) {
  GRPC_WS_SERVER_DLOG << "Server GOAWAY, last_stream_id="
                      << frame.last_stream_id;
  return Http2Status::Ok();
}

Http2Status WebSocketServerTransport::ProcessHttp2WindowUpdateFrame(
    Http2WindowUpdateFrame frame) {
  if (frame.stream_id == 0) {
    chttp2::TransportFlowControl::OutgoingUpdateContext ctx(&flow_control_);
    ctx.RecvUpdate(frame.increment);
    ctx.Finish();
  }
  return Http2Status::Ok();
}

Http2Status WebSocketServerTransport::ProcessHttp2RstStreamFrame(
    Http2RstStreamFrame frame) {
  GRPC_WS_SERVER_DLOG << "Server RST_STREAM, stream_id=" << frame.stream_id;
  MutexLock lock(&transport_mutex_);
  stream_list_.erase(frame.stream_id);
  return Http2Status::Ok();
}

auto WebSocketServerTransport::ProcessOneFrame(Http2Frame frame) {
  return AssertResultType<Http2Status>(MatchPromise(
      std::move(frame),
      [this](Http2DataFrame f) { return ProcessHttp2DataFrame(std::move(f)); },
      [this](Http2HeaderFrame f) {
        return ProcessHttp2HeaderFrame(std::move(f));
      },
      [this](Http2RstStreamFrame f) {
        return ProcessHttp2RstStreamFrame(std::move(f));
      },
      [this](Http2SettingsFrame f) {
        return ProcessHttp2SettingsFrame(std::move(f));
      },
      [this](Http2PingFrame f) { return ProcessHttp2PingFrame(std::move(f)); },
      [this](Http2GoawayFrame f) {
        return ProcessHttp2GoawayFrame(std::move(f));
      },
      [this](Http2WindowUpdateFrame f) {
        return ProcessHttp2WindowUpdateFrame(std::move(f));
      },
      [](GRPC_UNUSED Http2ContinuationFrame f) { return Http2Status::Ok(); },
      [](GRPC_UNUSED Http2SecurityFrame f) { return Http2Status::Ok(); },
      [](GRPC_UNUSED Http2UnknownFrame f) { return Http2Status::Ok(); },
      [](GRPC_UNUSED Http2EmptyFrame f) { return Http2Status::Ok(); }));
}

auto WebSocketServerTransport::ReadAndProcessOneFrame() {
  return AssertResultType<absl::Status>(TrySeq(
      ws_endpoint_.endpoint().ReadSlice(kFrameHeaderSize),
      [](Slice header_bytes) -> Http2FrameHeader {
        return Http2FrameHeader::Parse(header_bytes.begin());
      },
      [this](Http2FrameHeader hdr) {
        current_frame_header_ = hdr;
        return AssertResultType<absl::StatusOr<SliceBuffer>>(
            ws_endpoint_.endpoint().Read(hdr.length));
      },
      [this](SliceBuffer payload) -> absl::StatusOr<Http2Frame> {
        ValueOrHttp2Status<Http2Frame> frame =
            ParseFramePayload(current_frame_header_, std::move(payload));
        if (frame.IsOk()) {
          return TakeValue(std::move(frame));
        }
        return HandleError(
            ValueOrHttp2Status<Http2Frame>::TakeStatus(std::move(frame)));
      },
      [this](Http2Frame frame) {
        return Map(ProcessOneFrame(std::move(frame)),
                   [this](Http2Status status) {
                     if (status.IsOk()) {
                       return absl::OkStatus();
                     }
                     return HandleError(std::move(status));
                   });
      }));
}

auto WebSocketServerTransport::ReadLoop() {
  return AssertResultType<absl::Status>(Loop([this]() {
    return TrySeq(ReadAndProcessOneFrame(),
                  []() -> LoopCtl<absl::Status> { return Continue(); });
  }));
}

auto WebSocketServerTransport::WriteLoop() {
  return AssertResultType<absl::Status>(Loop([this]() {
    return TrySeq(
        outgoing_frames_.Next(),
        [this](MpscQueued<Http2Frame> queued) -> LoopCtl<absl::Status> {
          Http2Frame frame = std::move(*queued);
          std::vector<Http2Frame> frames;
          frames.push_back(std::move(frame));
          SliceBuffer output;
          Serialize(absl::Span<Http2Frame>(frames), output);
          ws_endpoint_.WriteMessage(WsOpcode::kBinary, std::move(output));
          return Continue();
        });
  }));
}

void WebSocketServerTransport::SpawnTransportLoops() {
  GRPC_WS_SERVER_DLOG << "SpawnTransportLoops";

  // Send initial SETTINGS frame.
  {
    Http2SettingsFrame settings_frame;
    settings_frame.ack = false;
    std::vector<Http2Frame> initial_frames;
    initial_frames.push_back(std::move(settings_frame));
    SliceBuffer output;
    Serialize(absl::Span<Http2Frame>(initial_frames), output);
    ws_endpoint_.WriteMessage(WsOpcode::kBinary, std::move(output));
  }

  // Spawn ReadLoop.
  general_party_->Spawn(
      "ws_server_read_loop",
      [self = RefAsSubclass<WebSocketServerTransport>()]() {
        return self->ReadLoop();
      },
      [](absl::Status status) {
        if (!status.ok()) {
          GRPC_WS_SERVER_DLOG << "Server ReadLoop finished: " << status;
        }
      });

  // Spawn WriteLoop.
  general_party_->Spawn(
      "ws_server_write_loop",
      [self = RefAsSubclass<WebSocketServerTransport>()]() {
        return self->WriteLoop();
      },
      [](absl::Status status) {
        if (!status.ok()) {
          GRPC_WS_SERVER_DLOG << "Server WriteLoop finished: " << status;
        }
      });
}

void WebSocketServerTransport::PerformOp(grpc_transport_op* op) {
  GRPC_WS_SERVER_DLOG << "WebSocketServerTransport PerformOp";
  if (op->disconnect_with_error.ok()) {
    // no-op
  } else {
    CloseTransport();
  }
  if (op->on_consumed != nullptr) {
    ExecCtx::Run(DEBUG_LOCATION, op->on_consumed, absl::OkStatus());
  }
}

void WebSocketServerTransport::Orphan() {
  GRPC_WS_SERVER_DLOG << "WebSocketServerTransport Orphan";
  ws_endpoint_.SendClose(1000, "server transport orphaned");
  CloseTransport();
  Unref();
}

void WebSocketServerTransport::CloseStream(uint32_t stream_id,
                                           absl::Status /*status*/) {
  MutexLock lock(&transport_mutex_);
  stream_list_.erase(stream_id);
}

void WebSocketServerTransport::CloseTransport() {
  MutexLock lock(&transport_mutex_);
  if (is_transport_closed_) return;
  is_transport_closed_ = true;
  stream_list_.clear();
}

absl::Status WebSocketServerTransport::HandleError(Http2Status status) {
  CloseTransport();
  return absl::InternalError(status.DebugString());
}

}  // namespace websocket
}  // namespace grpc_core
