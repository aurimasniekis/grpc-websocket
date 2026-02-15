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

#ifndef GRPC_SRC_CORE_EXT_TRANSPORT_WEBSOCKET_TRANSPORT_WS_FRAME_CODEC_H
#define GRPC_SRC_CORE_EXT_TRANSPORT_WEBSOCKET_TRANSPORT_WS_FRAME_CODEC_H

#include <grpc/support/port_platform.h>

#include <cstddef>
#include <cstdint>
#include <utility>

#include "absl/status/statusor.h"

namespace grpc_core {
namespace websocket {

// WebSocket opcodes per RFC 6455 Section 5.2.
enum class WsOpcode : uint8_t {
  kContinuation = 0x0,
  kText = 0x1,
  kBinary = 0x2,
  // 0x3-0x7 reserved for further non-control frames
  kClose = 0x8,
  kPing = 0x9,
  kPong = 0xA,
  // 0xB-0xF reserved for further control frames
};

// Maximum payload length for control frames (per RFC 6455 Section 5.5).
static constexpr size_t kWsMaxControlFramePayload = 125;

// WebSocket frame header as defined in RFC 6455 Section 5.2.
struct WsFrameHeader {
  bool fin = true;
  WsOpcode opcode = WsOpcode::kBinary;
  bool masked = false;
  uint64_t payload_length = 0;
  uint32_t masking_key = 0;

  // Parse a WebSocket frame header from a byte buffer.
  // Returns the parsed header and the number of bytes consumed, or an error.
  // If the buffer is too small to contain a complete header, returns
  // absl::InvalidArgumentError.
  static absl::StatusOr<std::pair<WsFrameHeader, size_t>> Parse(
      const uint8_t* data, size_t len);

  // Returns the number of bytes needed to serialize this header.
  size_t SerializedSize() const;

  // Serialize the header into the provided buffer (must have at least
  // SerializedSize() bytes available).
  void Serialize(uint8_t* output) const;
};

// Apply or remove WebSocket masking (XOR with the 4-byte masking key).
// The offset parameter allows masking to continue across multiple calls
// for fragmented payloads.
void WsMask(uint8_t* data, size_t len, uint32_t masking_key, size_t offset = 0);

}  // namespace websocket
}  // namespace grpc_core

#endif  // GRPC_SRC_CORE_EXT_TRANSPORT_WEBSOCKET_TRANSPORT_WS_FRAME_CODEC_H
