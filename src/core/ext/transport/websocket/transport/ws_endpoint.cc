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

#include "src/core/ext/transport/websocket/transport/ws_endpoint.h"

#include <openssl/rand.h>

#include <cstring>

#include "src/core/lib/slice/slice.h"
#include "absl/log/log.h"
#include "absl/strings/str_cat.h"

namespace grpc_core {
namespace websocket {

WsEndpoint::WsEndpoint(PromiseEndpoint endpoint, bool is_client)
    : endpoint_(std::move(endpoint)), is_client_(is_client) {}

// static
void WsEndpoint::EncodeFrame(WsOpcode opcode, const SliceBuffer& payload,
                             bool masked, uint32_t masking_key,
                             SliceBuffer* output) {
  WsFrameHeader header;
  header.fin = true;
  header.opcode = opcode;
  header.masked = masked;
  header.payload_length = payload.Length();
  header.masking_key = masking_key;

  // Serialize the header.
  size_t header_size = header.SerializedSize();
  uint8_t header_buf[14];  // Max WS header size is 14 bytes.
  header.Serialize(header_buf);
  output->Append(Slice::FromCopiedBuffer(
      reinterpret_cast<const char*>(header_buf), header_size));

  // Copy and potentially mask the payload.
  if (payload.Length() > 0) {
    // Linearize the payload for masking.
    SliceBuffer payload_copy;
    for (size_t i = 0; i < payload.Count(); i++) {
      payload_copy.Append(payload.RefSlice(i).Copy());
    }
    if (masked) {
      // Need to mask the data.
      Slice linearized = payload_copy.JoinIntoSlice();
      uint8_t* data = const_cast<uint8_t*>(linearized.begin());
      WsMask(data, linearized.size(), masking_key, 0);
      output->Append(std::move(linearized));
    } else {
      output->Append(std::move(payload_copy));
    }
  }
}

void WsEndpoint::WriteMessage(WsOpcode opcode, SliceBuffer payload) {
  uint32_t masking_key = 0;
  if (is_client_) {
    // Generate a random masking key.
    RAND_bytes(reinterpret_cast<uint8_t*>(&masking_key), sizeof(masking_key));
  }

  SliceBuffer output;
  EncodeFrame(opcode, payload, is_client_, masking_key, &output);

  // Write to the underlying endpoint.
  // Note: This is a fire-and-forget write. The promise-based write will
  // be handled by the transport's write loop.
  // For now we just move the data into the endpoint's write path.
  endpoint_.Write(std::move(output), PromiseEndpoint::WriteArgs());
}

void WsEndpoint::SendClose(uint16_t code, absl::string_view reason) {
  SliceBuffer payload;
  // Close frame payload: 2-byte status code + optional reason.
  uint8_t code_buf[2];
  code_buf[0] = static_cast<uint8_t>(code >> 8);
  code_buf[1] = static_cast<uint8_t>(code);
  std::string close_payload(reinterpret_cast<const char*>(code_buf), 2);
  close_payload.append(reason.data(), reason.size());
  payload.Append(Slice::FromCopiedString(close_payload));
  WriteMessage(WsOpcode::kClose, std::move(payload));
}

}  // namespace websocket
}  // namespace grpc_core
