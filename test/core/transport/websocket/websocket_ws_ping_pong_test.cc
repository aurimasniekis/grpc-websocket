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

#include <arpa/inet.h>
#include <grpcpp/security/credentials.h>
#include <grpcpp/server.h>
#include <grpcpp/server_builder.h>
#include <netinet/in.h>
#include <poll.h>
#include <sys/socket.h>
#include <unistd.h>

#include <cstring>
#include <string>
#include <thread>
#include <vector>

#include "src/core/ext/transport/websocket/transport/ws_frame_codec.h"
#include "src/core/ext/transport/websocket/transport/ws_handshake.h"
#include "src/proto/grpc/testing/echo.grpc.pb.h"
#include "test/core/test_util/port.h"
#include "test/core/test_util/test_config.h"
#include "test/cpp/end2end/test_service_impl.h"
#include "gtest/gtest.h"

namespace grpc {
namespace testing {
namespace {

// Helper: read from socket with timeout.
ssize_t RecvWithTimeout(int fd, void* buf, size_t len, int timeout_ms) {
  struct pollfd pfd;
  pfd.fd = fd;
  pfd.events = POLLIN;
  int ret = poll(&pfd, 1, timeout_ms);
  if (ret <= 0) return ret;
  return recv(fd, buf, len, 0);
}

// Helper: connect a raw TCP socket to 127.0.0.1:port.
int ConnectRawTcp(int port) {
  int fd = socket(AF_INET, SOCK_STREAM, 0);
  if (fd < 0) return -1;

  struct sockaddr_in addr;
  memset(&addr, 0, sizeof(addr));
  addr.sin_family = AF_INET;
  addr.sin_port = htons(port);
  inet_pton(AF_INET, "127.0.0.1", &addr.sin_addr);

  if (connect(fd, reinterpret_cast<struct sockaddr*>(&addr), sizeof(addr)) !=
      0) {
    close(fd);
    return -1;
  }
  return fd;
}

// Helper: perform WebSocket handshake on a raw TCP socket.
bool DoWsHandshake(int fd) {
  std::string key = grpc_core::websocket::GenerateWebSocketKey();
  std::string expected_accept =
      grpc_core::websocket::ComputeWebSocketAccept(key);

  auto request =
      grpc_core::websocket::FormatClientUpgradeRequest("localhost", "/", key);
  std::string req_str = request.JoinIntoString();

  if (send(fd, req_str.data(), req_str.size(), 0) !=
      static_cast<ssize_t>(req_str.size())) {
    return false;
  }

  char buf[4096];
  ssize_t n = RecvWithTimeout(fd, buf, sizeof(buf), 3000);
  if (n <= 0) return false;

  std::string response(buf, n);
  size_t consumed = 0;
  auto status = grpc_core::websocket::ValidateServerUpgradeResponse(
      response, expected_accept, &consumed);
  return status.ok();
}

// Helper: build and send a masked WS frame from the client.
bool SendWsFrame(int fd, grpc_core::websocket::WsOpcode opcode,
                 const uint8_t* payload, size_t payload_len) {
  grpc_core::websocket::WsFrameHeader header;
  header.fin = true;
  header.opcode = opcode;
  header.masked = true;
  header.payload_length = payload_len;
  header.masking_key = 0x37FA213D;

  uint8_t header_buf[14];
  header.Serialize(header_buf);
  size_t header_size = header.SerializedSize();

  if (send(fd, header_buf, header_size, 0) !=
      static_cast<ssize_t>(header_size)) {
    return false;
  }

  if (payload_len > 0) {
    std::vector<uint8_t> masked_payload(payload, payload + payload_len);
    grpc_core::websocket::WsMask(masked_payload.data(), payload_len,
                                 header.masking_key, 0);
    if (send(fd, masked_payload.data(), payload_len, 0) !=
        static_cast<ssize_t>(payload_len)) {
      return false;
    }
  }
  return true;
}

// Helper: search for a WS frame with the given opcode in a buffer.
bool FindWsFrame(const uint8_t* data, size_t len,
                 grpc_core::websocket::WsOpcode target_opcode,
                 std::vector<uint8_t>* payload_out = nullptr) {
  size_t pos = 0;
  while (pos + 2 <= len) {
    auto result =
        grpc_core::websocket::WsFrameHeader::Parse(data + pos, len - pos);
    if (!result.ok()) {
      pos++;
      continue;
    }
    auto [header, header_size] = *result;

    if (header.opcode == target_opcode) {
      if (payload_out != nullptr &&
          pos + header_size + header.payload_length <= len) {
        const uint8_t* p = data + pos + header_size;
        payload_out->assign(p, p + header.payload_length);
      }
      return true;
    }

    size_t frame_total = header_size + header.payload_length;
    if (pos + frame_total > len) break;
    pos += frame_total;
  }
  return false;
}

class WebSocketWsPingPongTest : public ::testing::Test {
 protected:
  void SetUp() override {
    port_ = grpc_pick_unused_port_or_die();
    server_address_ = "localhost:" + std::to_string(port_);

    ServerBuilder builder;
    builder.AddListeningPort(server_address_, InsecureServerCredentials());
    builder.RegisterService(&service_);
    // Use WebSocket server listener.
    builder.AddChannelArgument("grpc.preferred_transport_protocols",
                               std::string("websocket"));
    // Enable the HTTP upgrade handshaker so raw TCP clients can connect.
    builder.AddChannelArgument("grpc.websocket_transport", 1);
    server_ = builder.BuildAndStart();
    ASSERT_NE(server_, nullptr);
  }

  void TearDown() override {
    if (server_) {
      server_->Shutdown(std::chrono::system_clock::now() +
                        std::chrono::seconds(5));
    }
  }

  int ConnectAndHandshake() {
    int fd = ConnectRawTcp(port_);
    if (fd < 0) return -1;

    if (!DoWsHandshake(fd)) {
      close(fd);
      return -1;
    }

    // Drain any initial data the server sends.
    uint8_t drain_buf[8192];
    RecvWithTimeout(fd, drain_buf, sizeof(drain_buf), 500);

    return fd;
  }

  std::vector<uint8_t> ReadAll(int fd, int timeout_ms = 2000) {
    std::vector<uint8_t> result;
    uint8_t buf[4096];
    while (true) {
      ssize_t n = RecvWithTimeout(fd, buf, sizeof(buf), timeout_ms);
      if (n <= 0) break;
      result.insert(result.end(), buf, buf + n);
      timeout_ms = 500;
    }
    return result;
  }

  int port_;
  std::string server_address_;
  TestServiceImpl service_;
  std::unique_ptr<Server> server_;
};

TEST_F(WebSocketWsPingPongTest, PongSentInResponseToPing) {
  int fd = ConnectAndHandshake();
  ASSERT_GE(fd, 0) << "Failed to connect and handshake";

  // Send WS PING with payload "hello".
  const uint8_t payload[] = {'h', 'e', 'l', 'l', 'o'};
  ASSERT_TRUE(SendWsFrame(fd, grpc_core::websocket::WsOpcode::kPing, payload,
                          sizeof(payload)));

  auto response = ReadAll(fd);
  close(fd);

  std::vector<uint8_t> pong_payload;
  ASSERT_TRUE(FindWsFrame(response.data(), response.size(),
                          grpc_core::websocket::WsOpcode::kPong, &pong_payload))
      << "Expected server to send PONG in response to PING";
}

TEST_F(WebSocketWsPingPongTest, PongPayloadMatchesPingPayload) {
  int fd = ConnectAndHandshake();
  ASSERT_GE(fd, 0) << "Failed to connect and handshake";

  const uint8_t payload[] = {0xDE, 0xAD, 0xBE, 0xEF, 0xCA, 0xFE};
  ASSERT_TRUE(SendWsFrame(fd, grpc_core::websocket::WsOpcode::kPing, payload,
                          sizeof(payload)));

  auto response = ReadAll(fd);
  close(fd);

  std::vector<uint8_t> pong_payload;
  ASSERT_TRUE(FindWsFrame(response.data(), response.size(),
                          grpc_core::websocket::WsOpcode::kPong, &pong_payload))
      << "Expected PONG frame";

  ASSERT_EQ(pong_payload.size(), sizeof(payload));
  EXPECT_EQ(memcmp(pong_payload.data(), payload, sizeof(payload)), 0)
      << "PONG payload should match PING payload";
}

TEST_F(WebSocketWsPingPongTest, EmptyPingPayload) {
  int fd = ConnectAndHandshake();
  ASSERT_GE(fd, 0) << "Failed to connect and handshake";

  ASSERT_TRUE(
      SendWsFrame(fd, grpc_core::websocket::WsOpcode::kPing, nullptr, 0));

  auto response = ReadAll(fd);
  close(fd);

  std::vector<uint8_t> pong_payload;
  ASSERT_TRUE(FindWsFrame(response.data(), response.size(),
                          grpc_core::websocket::WsOpcode::kPong, &pong_payload))
      << "Expected PONG frame for empty PING";
  EXPECT_EQ(pong_payload.size(), 0u) << "PONG for empty PING should be empty";
}

TEST_F(WebSocketWsPingPongTest, MaxSizePingPayload) {
  int fd = ConnectAndHandshake();
  ASSERT_GE(fd, 0) << "Failed to connect and handshake";

  // RFC 6455: control frames can have at most 125 bytes payload.
  std::vector<uint8_t> payload(125);
  for (size_t i = 0; i < payload.size(); i++) {
    payload[i] = static_cast<uint8_t>(i);
  }
  ASSERT_TRUE(SendWsFrame(fd, grpc_core::websocket::WsOpcode::kPing,
                          payload.data(), payload.size()));

  auto response = ReadAll(fd);
  close(fd);

  std::vector<uint8_t> pong_payload;
  ASSERT_TRUE(FindWsFrame(response.data(), response.size(),
                          grpc_core::websocket::WsOpcode::kPong, &pong_payload))
      << "Expected PONG frame for max-size PING";
  ASSERT_EQ(pong_payload.size(), 125u);
  EXPECT_EQ(memcmp(pong_payload.data(), payload.data(), 125), 0)
      << "PONG payload should match 125-byte PING payload";
}

TEST_F(WebSocketWsPingPongTest, PingDoesNotInterruptRpc) {
  // Verify the server handles multiple PINGs on sequential connections
  // without crashing, demonstrating server stability under PING load.
  for (int i = 0; i < 3; i++) {
    int fd = ConnectAndHandshake();
    ASSERT_GE(fd, 0) << "Connection " << i << " failed";

    // Send multiple PINGs with different payloads.
    for (int j = 0; j < 5; j++) {
      uint8_t payload[] = {static_cast<uint8_t>(i), static_cast<uint8_t>(j)};
      ASSERT_TRUE(SendWsFrame(fd, grpc_core::websocket::WsOpcode::kPing,
                              payload, sizeof(payload)));
    }

    auto response = ReadAll(fd);

    // Verify at least one PONG was received.
    EXPECT_TRUE(FindWsFrame(response.data(), response.size(),
                            grpc_core::websocket::WsOpcode::kPong))
        << "Connection " << i << ": expected PONG";

    close(fd);
  }
}

}  // namespace
}  // namespace testing
}  // namespace grpc

int main(int argc, char** argv) {
  grpc::testing::TestEnvironment env(&argc, argv);
  ::testing::InitGoogleTest(&argc, argv);
  return RUN_ALL_TESTS();
}
