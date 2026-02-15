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

#ifndef GRPC_SRC_CORE_EXT_TRANSPORT_WEBSOCKET_TRANSPORT_WS_HANDSHAKE_H
#define GRPC_SRC_CORE_EXT_TRANSPORT_WEBSOCKET_TRANSPORT_WS_HANDSHAKE_H

#include <grpc/support/port_platform.h>

#include <string>

#include "src/core/lib/slice/slice_buffer.h"
#include "absl/status/status.h"
#include "absl/strings/string_view.h"

namespace grpc_core {
namespace websocket {

// Generate a random 16-byte WebSocket key, base64-encoded (24 chars).
std::string GenerateWebSocketKey();

// Compute the Sec-WebSocket-Accept value per RFC 6455 Section 4.2.2.
// input: the Sec-WebSocket-Key value from the client request.
// Returns: the base64-encoded SHA-1 hash of (key + GUID).
std::string ComputeWebSocketAccept(absl::string_view key);

// Format the client-side HTTP/1.1 Upgrade request.
// host: the Host header value
// path: the request path (e.g., "/")
// key: the Sec-WebSocket-Key value
SliceBuffer FormatClientUpgradeRequest(absl::string_view host,
                                       absl::string_view path,
                                       absl::string_view key);

// Validate the server's 101 Switching Protocols response.
// response: the raw response bytes
// expected_accept: the expected Sec-WebSocket-Accept value
// out_bytes_consumed: set to the number of bytes consumed from response
absl::Status ValidateServerUpgradeResponse(absl::string_view response,
                                           absl::string_view expected_accept,
                                           size_t* out_bytes_consumed);

// Format the server-side 101 Switching Protocols response.
// accept_key: the computed Sec-WebSocket-Accept value
SliceBuffer FormatServerUpgradeResponse(absl::string_view accept_key);

// Parse the client's HTTP/1.1 Upgrade request and extract the accept key.
// request: the raw request bytes
// out_accept_key: set to the computed Sec-WebSocket-Accept value
// out_bytes_consumed: set to the number of bytes consumed from request
absl::Status ParseClientUpgradeRequest(absl::string_view request,
                                       std::string* out_accept_key,
                                       size_t* out_bytes_consumed);

// Format an HTTP error response with the given status code, reason, and body.
// Used to respond to non-WebSocket HTTP requests with a helpful error.
SliceBuffer FormatHttpErrorResponse(int status_code, absl::string_view reason,
                                    absl::string_view body);

}  // namespace websocket
}  // namespace grpc_core

#endif  // GRPC_SRC_CORE_EXT_TRANSPORT_WEBSOCKET_TRANSPORT_WS_HANDSHAKE_H
