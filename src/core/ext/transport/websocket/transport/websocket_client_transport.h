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

#ifndef GRPC_SRC_CORE_EXT_TRANSPORT_WEBSOCKET_TRANSPORT_WEBSOCKET_CLIENT_TRANSPORT_H
#define GRPC_SRC_CORE_EXT_TRANSPORT_WEBSOCKET_TRANSPORT_WEBSOCKET_CLIENT_TRANSPORT_H

#include <grpc/event_engine/event_engine.h>
#include <grpc/grpc.h>
#include <grpc/support/port_platform.h>

#include <cstddef>
#include <cstdint>
#include <memory>
#include <optional>
#include <utility>

#include "src/core/call/call_spine.h"
#include "src/core/call/metadata.h"
#include "src/core/channelz/channelz.h"
#include "src/core/ext/transport/chttp2/transport/flow_control.h"
#include "src/core/ext/transport/chttp2/transport/frame.h"
#include "src/core/ext/transport/chttp2/transport/hpack_encoder.h"
#include "src/core/ext/transport/chttp2/transport/hpack_parser.h"
#include "src/core/ext/transport/chttp2/transport/http2_status.h"
#include "src/core/ext/transport/websocket/transport/ws_endpoint.h"
#include "src/core/lib/channel/channel_args.h"
#include "src/core/lib/iomgr/iomgr_fwd.h"
#include "src/core/lib/promise/latch.h"
#include "src/core/lib/promise/mpsc.h"
#include "src/core/lib/promise/party.h"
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
#include "absl/functional/any_invocable.h"
#include "absl/status/status.h"
#include "absl/status/statusor.h"
#include "absl/strings/string_view.h"

namespace grpc_core {
namespace websocket {

using http2::Http2Status;

// Promise-based WebSocket client transport.
// Uses WebSocket binary frames to carry gRPC sub-protocol frames (9-byte
// HTTP/2-compatible headers). Reuses HPACK, flow control, settings, and frame
// parsing from chttp2.
class WebSocketClientTransport final : public ClientTransport,
                                       public channelz::DataSource {
 public:
  WebSocketClientTransport(
      PromiseEndpoint endpoint, const ChannelArgs& channel_args,
      std::shared_ptr<grpc_event_engine::experimental::EventEngine>
          event_engine,
      absl::AnyInvocable<void(absl::StatusOr<uint32_t>)> on_receive_settings);

  WebSocketClientTransport(const WebSocketClientTransport&) = delete;
  WebSocketClientTransport& operator=(const WebSocketClientTransport&) = delete;
  WebSocketClientTransport(WebSocketClientTransport&&) = delete;
  WebSocketClientTransport& operator=(WebSocketClientTransport&&) = delete;
  ~WebSocketClientTransport() override;

  FilterStackTransport* filter_stack_transport() override { return nullptr; }
  ClientTransport* client_transport() override { return this; }
  ServerTransport* server_transport() override { return nullptr; }
  absl::string_view GetTransportName() const override { return "websocket"; }

  void SetPollset(grpc_stream*, grpc_pollset*) override {}
  void SetPollsetSet(grpc_stream*, grpc_pollset_set*) override {}

  void StartCall(CallHandler call_handler) override;
  void PerformOp(grpc_transport_op*) override;

  void StartConnectivityWatch(
      grpc_connectivity_state state,
      OrphanablePtr<ConnectivityStateWatcherInterface> watcher);
  void StopConnectivityWatch(ConnectivityStateWatcherInterface* watcher);

  void StartWatch(RefCountedPtr<StateWatcher> watcher) override;
  void StopWatch(RefCountedPtr<StateWatcher> watcher) override;

  void Orphan() override;

  RefCountedPtr<channelz::SocketNode> GetSocketNode() const override;

  void AddData(channelz::DataSink sink) override;
  void SpawnAddChannelzData(RefCountedPtr<Party> party,
                            channelz::DataSink sink);

  // Spawns the read and write loops on the transport party.
  // Must be called after construction.
  void SpawnTransportLoops();

 private:
  // Nested Stream struct for client-side streams.
  struct Stream : public RefCounted<Stream> {
    explicit Stream(CallHandler call_handler) : call(std::move(call_handler)) {}
    CallHandler call;
    uint32_t stream_id = 0;
  };

  // Frame processing - mirrors Http2ClientTransport.
  Http2Status ProcessHttp2DataFrame(Http2DataFrame frame);
  Http2Status ProcessHttp2HeaderFrame(Http2HeaderFrame frame);
  Http2Status ProcessHttp2RstStreamFrame(Http2RstStreamFrame frame);
  Http2Status ProcessHttp2SettingsFrame(Http2SettingsFrame frame);
  Http2Status ProcessHttp2PingFrame(Http2PingFrame frame);
  Http2Status ProcessHttp2GoawayFrame(Http2GoawayFrame frame);
  Http2Status ProcessHttp2WindowUpdateFrame(Http2WindowUpdateFrame frame);

  // Reading from WebSocket endpoint.
  auto ReadLoop();
  auto ReadAndProcessOneFrame();
  auto ProcessOneFrame(Http2Frame frame);

  // Writing to WebSocket endpoint (via MPSC queue).
  auto WriteLoop();

  // Stream management.
  absl::StatusOr<uint32_t> NextStreamId();
  RefCountedPtr<Stream> LookupStream(uint32_t stream_id);
  void CloseStream(uint32_t stream_id, absl::Status status);
  void CloseTransport();
  absl::Status HandleError(Http2Status status);

  void NotifyStateWatcherOnDisconnectLocked(
      absl::Status status, StateWatcher::DisconnectInfo disconnect_info)
      ABSL_EXCLUSIVE_LOCKS_REQUIRED(&transport_mutex_);

  // WebSocket endpoint (wraps PromiseEndpoint with WS framing).
  WsEndpoint ws_endpoint_;

  RefCountedPtr<Party> general_party_;
  std::shared_ptr<grpc_event_engine::experimental::EventEngine> event_engine_;

  MpscReceiver<Http2Frame> outgoing_frames_;
  Http2FrameHeader current_frame_header_;

  Mutex transport_mutex_;
  absl::flat_hash_map<uint32_t, RefCountedPtr<Stream>> stream_list_
      ABSL_GUARDED_BY(transport_mutex_);

  uint32_t next_stream_id_ = 1;  // Client sends odd-numbered stream IDs.
  HPackCompressor encoder_;
  HPackParser parser_;
  bool is_transport_closed_ ABSL_GUARDED_BY(transport_mutex_) = false;
  Latch<void> transport_closed_latch_;

  ConnectivityStateTracker state_tracker_ ABSL_GUARDED_BY(transport_mutex_){
      "websocket_client", GRPC_CHANNEL_READY};
  RefCountedPtr<StateWatcher> watcher_ ABSL_GUARDED_BY(transport_mutex_);

  MemoryOwner memory_owner_;
  chttp2::TransportFlowControl flow_control_;

  absl::AnyInvocable<void(absl::StatusOr<uint32_t>)> on_receive_settings_;
};

}  // namespace websocket
}  // namespace grpc_core

#endif  // GRPC_SRC_CORE_EXT_TRANSPORT_WEBSOCKET_TRANSPORT_WEBSOCKET_CLIENT_TRANSPORT_H
