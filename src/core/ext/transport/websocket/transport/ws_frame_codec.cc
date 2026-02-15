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

#include "src/core/ext/transport/websocket/transport/ws_frame_codec.h"

#include <cstring>

#include "absl/status/status.h"
#include "absl/strings/str_cat.h"

namespace grpc_core {
namespace websocket {

absl::StatusOr<std::pair<WsFrameHeader, size_t>> WsFrameHeader::Parse(
    const uint8_t* data, size_t len) {
  if (len < 2) {
    return absl::InvalidArgumentError("Need at least 2 bytes for WS header");
  }

  WsFrameHeader header;
  size_t pos = 0;

  // Byte 0: FIN (1 bit), RSV1-3 (3 bits), Opcode (4 bits)
  header.fin = (data[0] & 0x80) != 0;
  uint8_t rsv = (data[0] >> 4) & 0x07;
  if (rsv != 0) {
    return absl::InvalidArgumentError(absl::StrCat("Non-zero RSV bits: ", rsv));
  }
  header.opcode = static_cast<WsOpcode>(data[0] & 0x0F);
  pos++;

  // Byte 1: MASK (1 bit), Payload length (7 bits)
  header.masked = (data[1] & 0x80) != 0;
  uint8_t payload_len7 = data[1] & 0x7F;
  pos++;

  if (payload_len7 <= 125) {
    header.payload_length = payload_len7;
  } else if (payload_len7 == 126) {
    // Next 2 bytes are the payload length (big-endian).
    if (len < pos + 2) {
      return absl::InvalidArgumentError(
          "Need 2 more bytes for 16-bit payload length");
    }
    header.payload_length =
        (static_cast<uint64_t>(data[pos]) << 8) | data[pos + 1];
    if (header.payload_length < 126) {
      return absl::InvalidArgumentError(
          "Payload length must use minimal encoding");
    }
    pos += 2;
  } else {  // payload_len7 == 127
    // Next 8 bytes are the payload length (big-endian).
    if (len < pos + 8) {
      return absl::InvalidArgumentError(
          "Need 8 more bytes for 64-bit payload length");
    }
    header.payload_length = 0;
    for (int i = 0; i < 8; i++) {
      header.payload_length = (header.payload_length << 8) | data[pos + i];
    }
    // MSB must be 0 per RFC 6455.
    if (header.payload_length & (static_cast<uint64_t>(1) << 63)) {
      return absl::InvalidArgumentError(
          "Most significant bit of 64-bit payload length must be 0");
    }
    if (header.payload_length <= 0xFFFF) {
      return absl::InvalidArgumentError(
          "Payload length must use minimal encoding");
    }
    pos += 8;
  }

  // Validate control frame constraints.
  if (static_cast<uint8_t>(header.opcode) >= 0x8) {
    if (!header.fin) {
      return absl::InvalidArgumentError(
          "Control frames must not be fragmented");
    }
    if (header.payload_length > kWsMaxControlFramePayload) {
      return absl::InvalidArgumentError(absl::StrCat(
          "Control frame payload too large: ", header.payload_length));
    }
  }

  // Masking key (4 bytes, present only if MASK bit is set).
  if (header.masked) {
    if (len < pos + 4) {
      return absl::InvalidArgumentError("Need 4 more bytes for masking key");
    }
    header.masking_key = (static_cast<uint32_t>(data[pos]) << 24) |
                         (static_cast<uint32_t>(data[pos + 1]) << 16) |
                         (static_cast<uint32_t>(data[pos + 2]) << 8) |
                         static_cast<uint32_t>(data[pos + 3]);
    pos += 4;
  }

  return std::make_pair(header, pos);
}

size_t WsFrameHeader::SerializedSize() const {
  size_t size = 2;  // First two bytes always present.
  if (payload_length > 0xFFFF) {
    size += 8;  // 64-bit extended payload length
  } else if (payload_length >= 126) {
    size += 2;  // 16-bit extended payload length
  }
  if (masked) {
    size += 4;  // Masking key
  }
  return size;
}

void WsFrameHeader::Serialize(uint8_t* output) const {
  size_t pos = 0;

  // Byte 0: FIN + Opcode (RSV bits = 0).
  output[pos++] = (fin ? 0x80 : 0x00) | (static_cast<uint8_t>(opcode) & 0x0F);

  // Byte 1: MASK + Payload length.
  uint8_t mask_bit = masked ? 0x80 : 0x00;
  if (payload_length <= 125) {
    output[pos++] = mask_bit | static_cast<uint8_t>(payload_length);
  } else if (payload_length <= 0xFFFF) {
    output[pos++] = mask_bit | 126;
    output[pos++] = static_cast<uint8_t>(payload_length >> 8);
    output[pos++] = static_cast<uint8_t>(payload_length);
  } else {
    output[pos++] = mask_bit | 127;
    for (int i = 7; i >= 0; i--) {
      output[pos++] = static_cast<uint8_t>(payload_length >> (i * 8));
    }
  }

  // Masking key.
  if (masked) {
    output[pos++] = static_cast<uint8_t>(masking_key >> 24);
    output[pos++] = static_cast<uint8_t>(masking_key >> 16);
    output[pos++] = static_cast<uint8_t>(masking_key >> 8);
    output[pos++] = static_cast<uint8_t>(masking_key);
  }
}

void WsMask(uint8_t* data, size_t len, uint32_t masking_key, size_t offset) {
  // Extract the 4 masking bytes.
  uint8_t mask[4];
  mask[0] = static_cast<uint8_t>(masking_key >> 24);
  mask[1] = static_cast<uint8_t>(masking_key >> 16);
  mask[2] = static_cast<uint8_t>(masking_key >> 8);
  mask[3] = static_cast<uint8_t>(masking_key);

  for (size_t i = 0; i < len; i++) {
    data[i] ^= mask[(offset + i) % 4];
  }
}

}  // namespace websocket
}  // namespace grpc_core
