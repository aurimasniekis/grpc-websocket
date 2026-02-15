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

#include <string>

#include "src/core/ext/transport/websocket/transport/ws_handshake.h"
#include "src/core/lib/slice/slice_buffer.h"
#include "gtest/gtest.h"
#include "absl/status/status.h"

namespace grpc_core {
namespace websocket {
namespace {

// Helper: Build a 101 response with given headers.
std::string Build101Response(const std::string& accept_key,
                             const std::string& extra_headers = "") {
  return "HTTP/1.1 101 Switching Protocols\r\n"
         "Upgrade: websocket\r\n"
         "Connection: Upgrade\r\n"
         "Sec-WebSocket-Accept: " +
         accept_key + "\r\n" + extra_headers + "\r\n";
}

///////////////////////////////////////////////////////////////////////////////
// Client sends grpc subprotocol
///////////////////////////////////////////////////////////////////////////////

TEST(WebSocketSubprotocolTest, ClientSendsGrpcSubprotocol) {
  const std::string key = GenerateWebSocketKey();
  SliceBuffer request_sb = FormatClientUpgradeRequest("example.com", "/", key);
  std::string request = request_sb.JoinIntoString();

  // Verify the request includes Sec-WebSocket-Protocol: grpc.
  EXPECT_NE(request.find("Sec-WebSocket-Protocol: grpc\r\n"), std::string::npos)
      << "Client upgrade request should include Sec-WebSocket-Protocol: grpc";
}

///////////////////////////////////////////////////////////////////////////////
// Server echoes grpc subprotocol
///////////////////////////////////////////////////////////////////////////////

TEST(WebSocketSubprotocolTest, ServerEchoesGrpcSubprotocol) {
  const std::string accept_key =
      ComputeWebSocketAccept("dGhlIHNhbXBsZSBub25jZQ==");
  SliceBuffer response_sb = FormatServerUpgradeResponse(accept_key);
  std::string response = response_sb.JoinIntoString();

  EXPECT_NE(response.find("Sec-WebSocket-Protocol: grpc\r\n"),
            std::string::npos)
      << "Server response should include Sec-WebSocket-Protocol: grpc";
}

///////////////////////////////////////////////////////////////////////////////
// Client rejects wrong subprotocol
///////////////////////////////////////////////////////////////////////////////

TEST(WebSocketSubprotocolTest, ClientRejectsWrongSubprotocol) {
  const std::string key = "dGhlIHNhbXBsZSBub25jZQ==";
  const std::string accept_key = ComputeWebSocketAccept(key);

  // Server responds with "chat" instead of "grpc".
  std::string response =
      Build101Response(accept_key, "Sec-WebSocket-Protocol: chat\r\n");

  size_t bytes_consumed = 0;
  absl::Status status =
      ValidateServerUpgradeResponse(response, accept_key, &bytes_consumed);
  EXPECT_FALSE(status.ok());
  EXPECT_TRUE(absl::IsInvalidArgument(status)) << status;
  EXPECT_NE(status.message().find("Sec-WebSocket-Protocol"), std::string::npos)
      << "Error should mention Sec-WebSocket-Protocol: " << status;
}

///////////////////////////////////////////////////////////////////////////////
// Client rejects missing subprotocol
///////////////////////////////////////////////////////////////////////////////

TEST(WebSocketSubprotocolTest, ClientRejectsMissingSubprotocol) {
  const std::string key = "dGhlIHNhbXBsZSBub25jZQ==";
  const std::string accept_key = ComputeWebSocketAccept(key);

  // Server responds WITHOUT Sec-WebSocket-Protocol header.
  std::string response = Build101Response(accept_key);

  size_t bytes_consumed = 0;
  absl::Status status =
      ValidateServerUpgradeResponse(response, accept_key, &bytes_consumed);
  EXPECT_FALSE(status.ok())
      << "Client should reject response missing Sec-WebSocket-Protocol";
  EXPECT_TRUE(absl::IsInvalidArgument(status)) << status;
}

///////////////////////////////////////////////////////////////////////////////
// Subprotocol is case insensitive
///////////////////////////////////////////////////////////////////////////////

TEST(WebSocketSubprotocolTest, SubprotocolIsCaseInsensitive) {
  const std::string key = "dGhlIHNhbXBsZSBub25jZQ==";
  const std::string accept_key = ComputeWebSocketAccept(key);

  // Server responds with uppercase "GRPC".
  std::string response =
      Build101Response(accept_key, "Sec-WebSocket-Protocol: GRPC\r\n");

  size_t bytes_consumed = 0;
  absl::Status status =
      ValidateServerUpgradeResponse(response, accept_key, &bytes_consumed);
  EXPECT_TRUE(status.ok()) << "Client should accept case-insensitive 'GRPC': "
                           << status;
}

TEST(WebSocketSubprotocolTest, SubprotocolMixedCase) {
  const std::string key = "dGhlIHNhbXBsZSBub25jZQ==";
  const std::string accept_key = ComputeWebSocketAccept(key);

  // Server responds with mixed case "Grpc".
  std::string response =
      Build101Response(accept_key, "Sec-WebSocket-Protocol: Grpc\r\n");

  size_t bytes_consumed = 0;
  absl::Status status =
      ValidateServerUpgradeResponse(response, accept_key, &bytes_consumed);
  EXPECT_TRUE(status.ok()) << "Client should accept case-insensitive 'Grpc': "
                           << status;
}

}  // namespace
}  // namespace websocket
}  // namespace grpc_core

int main(int argc, char** argv) {
  ::testing::InitGoogleTest(&argc, argv);
  return RUN_ALL_TESTS();
}
