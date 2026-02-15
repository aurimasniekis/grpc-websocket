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

#ifndef GRPC_SRC_CORE_EXT_TRANSPORT_WEBSOCKET_TRANSPORT_WEBSOCKET_SERVER_TRANSPORT_H
#define GRPC_SRC_CORE_EXT_TRANSPORT_WEBSOCKET_TRANSPORT_WEBSOCKET_SERVER_TRANSPORT_H

#include <grpc/event_engine/event_engine.h>
#include <grpc/grpc.h>
#include <grpc/support/port_platform.h>

#include <cstddef>
#include <cstdint>
#include <memory>
#include <optional>
#include <utility>

#include "src/core/call/call_destination.h"
#include "src/core/call/call_spine.h"
#include "src/core/call/metadata.h"
#include "src/core/channelz/channelz.h"
#include "src/core/ext/transport/chttp2/transport/flow_control.h"
#include "src/core/ext/transport/chttp2/transport/frame.h"
#include "src/core/ext/transport/chttp2/transport/hpack_encoder.h"
#include "src/core/ext/transport/chttp2/transport/hpack_parser.h"
#include "src/core/ext/transport/chttp2/transport/http2_settings.h"
#include "src/core/ext/transport/chttp2/transport/http2_settings_manager.h"
#include "src/core/ext/transport/chttp2/transport/http2_status.h"
#include "src/core/ext/transport/chttp2/transport/stream.h"
#include "src/core/ext/transport/websocket/transport/ws_endpoint.h"
#include "src/core/lib/channel/channel_args.h"
#include "src/core/lib/iomgr/iomgr_fwd.h"
#include "src/core/lib/promise/latch.h"
#include "src/core/lib/promise/mpsc.h"
#include "src/core/lib/promise/party.h"
#include "src/core/lib/promise/poll.h"
#include "src/core/lib/resource_quota/memory_quota.h"
#include "src/core/lib/slice/slice_buffer.h"
#include "src/core/lib/transport/connectivity_state.h"
#include "src/core/lib/transport/promise_endpoint.h"
#include "src/core/lib/transport/transport.h"
#include "src/core/util/ref_counted.h"
#include "src/core/util/ref_counted_ptr.h"
#include "src/core/util/sync.h"
#include "absl/base/thread_annotations.h"
#include "absl/container/flat_hash_map.h"
#include "absl/status/status.h"
#include "absl/strings/string_view.h"

namespace grpc_core {
namespace websocket {

// Promise-based WebSocket server transport.
// Handles incoming gRPC calls over WebSocket, creating streams when
// HEADERS frames arrive on new stream IDs.
class WebSocketServerTransport final : public ServerTransport {
 public:
  WebSocketServerTransport(
      PromiseEndpoint endpoint, const ChannelArgs& channel_args,
      std::shared_ptr<grpc_event_engine::experimental::EventEngine>
          event_engine);
  ~WebSocketServerTransport() override;

  FilterStackTransport* filter_stack_transport() override { return nullptr; }
  ClientTransport* client_transport() override { return nullptr; }
  ServerTransport* server_transport() override { return this; }
  absl::string_view GetTransportName() const override { return "websocket"; }

  void SetPollset(grpc_stream*, grpc_pollset*) override {}
  void SetPollsetSet(grpc_stream*, grpc_pollset_set*) override {}

  void StartWatch(RefCountedPtr<StateWatcher>) override {}
  void StopWatch(RefCountedPtr<StateWatcher>) override {}

  void SetCallDestination(
      RefCountedPtr<UnstartedCallDestination> call_destination) override;

  void PerformOp(grpc_transport_op*) override;
  void Orphan() override;

  RefCountedPtr<channelz::SocketNode> GetSocketNode() const override {
    return nullptr;
  }

  // Spawns transport loops. Must be called after construction.
  void SpawnTransportLoops();

 private:
  // Reading from WebSocket endpoint.
  auto ReadLoop();
  auto ReadAndProcessOneFrame();
  auto ProcessOneFrame(Http2Frame frame);

  // Writing to WebSocket endpoint (via MPSC queue).
  auto WriteLoop();

  // Frame processing.
  http2::Http2Status ProcessHttp2DataFrame(Http2DataFrame frame);
  http2::Http2Status ProcessHttp2HeaderFrame(Http2HeaderFrame frame);
  http2::Http2Status ProcessHttp2RstStreamFrame(Http2RstStreamFrame frame);
  http2::Http2Status ProcessHttp2SettingsFrame(Http2SettingsFrame frame);
  http2::Http2Status ProcessHttp2PingFrame(Http2PingFrame frame);
  http2::Http2Status ProcessHttp2GoawayFrame(Http2GoawayFrame frame);
  http2::Http2Status ProcessHttp2WindowUpdateFrame(
      Http2WindowUpdateFrame frame);

  void CloseStream(uint32_t stream_id, absl::Status status);
  void CloseTransport();
  absl::Status HandleError(http2::Http2Status status);

  // Nested Stream struct for server-side streams.
  struct Stream : public RefCounted<Stream> {
    explicit Stream(CallInitiator call) : call(std::move(call)) {}
    CallInitiator call;
    uint32_t stream_id = 0;
  };

  WsEndpoint ws_endpoint_;
  RefCountedPtr<Party> general_party_;
  std::shared_ptr<grpc_event_engine::experimental::EventEngine> event_engine_;

  RefCountedPtr<UnstartedCallDestination> call_destination_;
  Http2FrameHeader current_frame_header_;

  Http2SettingsManager settings_;
  MpscReceiver<Http2Frame> outgoing_frames_;

  Mutex transport_mutex_;
  absl::flat_hash_map<uint32_t, RefCountedPtr<Stream>> stream_list_
      ABSL_GUARDED_BY(transport_mutex_);

  HPackCompressor encoder_;
  HPackParser parser_;

  MemoryOwner memory_owner_;
  chttp2::TransportFlowControl flow_control_;

  bool is_transport_closed_ ABSL_GUARDED_BY(transport_mutex_) = false;
};

}  // namespace websocket
}  // namespace grpc_core

#endif  // GRPC_SRC_CORE_EXT_TRANSPORT_WEBSOCKET_TRANSPORT_WEBSOCKET_SERVER_TRANSPORT_H
