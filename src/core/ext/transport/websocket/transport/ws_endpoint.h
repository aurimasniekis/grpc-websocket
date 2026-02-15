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

#ifndef GRPC_SRC_CORE_EXT_TRANSPORT_WEBSOCKET_TRANSPORT_WS_ENDPOINT_H
#define GRPC_SRC_CORE_EXT_TRANSPORT_WEBSOCKET_TRANSPORT_WS_ENDPOINT_H

#include <grpc/support/port_platform.h>

#include <cstddef>
#include <cstdint>
#include <memory>

#include "src/core/ext/transport/websocket/transport/ws_frame_codec.h"
#include "src/core/lib/promise/poll.h"
#include "src/core/lib/slice/slice_buffer.h"
#include "src/core/lib/transport/promise_endpoint.h"
#include "absl/status/status.h"
#include "absl/status/statusor.h"

namespace grpc_core {
namespace websocket {

// A complete WebSocket message (may have been reassembled from fragments).
struct WsMessage {
  WsOpcode opcode;
  SliceBuffer payload;
};

// Promise-based WebSocket endpoint wrapper.
// Wraps a PromiseEndpoint and handles WebSocket framing transparently.
// Automatically handles ping/pong and close frames.
class WsEndpoint {
 public:
  WsEndpoint(PromiseEndpoint endpoint, bool is_client);
  ~WsEndpoint() = default;

  WsEndpoint(const WsEndpoint&) = delete;
  WsEndpoint& operator=(const WsEndpoint&) = delete;
  WsEndpoint(WsEndpoint&&) = default;
  WsEndpoint& operator=(WsEndpoint&&) = default;

  // Read one complete WebSocket message (reassembles fragments).
  // Automatically responds to ping frames with pong.
  // Returns the message opcode and payload.
  auto ReadMessage() -> decltype(std::declval<PromiseEndpoint>().Read(0));

  // Write a WebSocket message. If is_client_, applies masking.
  // Serializes the payload into a single WebSocket binary frame.
  void WriteMessage(WsOpcode opcode, SliceBuffer payload);

  // Send a WebSocket close frame.
  void SendClose(uint16_t code, absl::string_view reason);

  // Access the underlying endpoint for address queries etc.
  PromiseEndpoint& endpoint() { return endpoint_; }
  const PromiseEndpoint& endpoint() const { return endpoint_; }

  bool is_client() const { return is_client_; }

  // Encode payload into a WebSocket frame and append to output buffer.
  // This is the core framing function used by WriteMessage.
  static void EncodeFrame(WsOpcode opcode, const SliceBuffer& payload,
                          bool masked, uint32_t masking_key,
                          SliceBuffer* output);

 private:
  PromiseEndpoint endpoint_;
  bool is_client_;
};

}  // namespace websocket
}  // namespace grpc_core

#endif  // GRPC_SRC_CORE_EXT_TRANSPORT_WEBSOCKET_TRANSPORT_WS_ENDPOINT_H
