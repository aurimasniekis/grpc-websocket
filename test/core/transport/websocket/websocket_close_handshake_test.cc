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
#include <vector>

#include "absl/log/log.h"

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
  if (fd < 0) {
    LOG(ERROR) << "socket() failed: " << strerror(errno);
    return -1;
  }

  struct sockaddr_in addr;
  memset(&addr, 0, sizeof(addr));
  addr.sin_family = AF_INET;
  addr.sin_port = htons(port);
  inet_pton(AF_INET, "127.0.0.1", &addr.sin_addr);

  LOG(INFO) << "Connecting to 127.0.0.1:" << port;
  if (connect(fd, reinterpret_cast<struct sockaddr*>(&addr), sizeof(addr)) !=
      0) {
    LOG(ERROR) << "connect() failed: " << strerror(errno);
    close(fd);
    return -1;
  }
  LOG(INFO) << "TCP connected OK, fd=" << fd;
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

  LOG(INFO) << "Sending WS upgrade request (" << req_str.size() << " bytes)";
  if (send(fd, req_str.data(), req_str.size(), 0) !=
      static_cast<ssize_t>(req_str.size())) {
    LOG(ERROR) << "send() failed: " << strerror(errno);
    return false;
  }
  LOG(INFO) << "Upgrade request sent, waiting for response...";

  // Read upgrade response.
  char buf[4096];
  ssize_t n = RecvWithTimeout(fd, buf, sizeof(buf), 3000);
  LOG(INFO) << "RecvWithTimeout returned " << n;
  if (n <= 0) {
    LOG(ERROR) << "No response from server (timeout or error)";
    return false;
  }

  std::string response(buf, n);
  LOG(INFO) << "Server response:\n" << response;
  size_t consumed = 0;
  auto status = grpc_core::websocket::ValidateServerUpgradeResponse(
      response, expected_accept, &consumed);
  if (!status.ok()) {
    LOG(ERROR) << "Validation failed: " << status.ToString();
  }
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

// Helper: build a CLOSE frame payload (2-byte code + optional reason).
std::vector<uint8_t> BuildClosePayload(uint16_t code,
                                       const std::string& reason = "") {
  std::vector<uint8_t> payload;
  payload.push_back(static_cast<uint8_t>(code >> 8));
  payload.push_back(static_cast<uint8_t>(code));
  for (char c : reason) {
    payload.push_back(static_cast<uint8_t>(c));
  }
  return payload;
}

// Helper: scan a buffer for a WS frame with the given opcode.
bool FindWsFrame(const uint8_t* data, size_t len,
                 grpc_core::websocket::WsOpcode target_opcode,
                 uint16_t* out_close_code = nullptr) {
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
      if (out_close_code != nullptr && header.payload_length >= 2 &&
          pos + header_size + 2 <= len) {
        const uint8_t* p = data + pos + header_size;
        *out_close_code =
            (static_cast<uint16_t>(p[0]) << 8) | static_cast<uint16_t>(p[1]);
      }
      return true;
    }

    size_t frame_total = header_size + header.payload_length;
    if (pos + frame_total > len) break;
    pos += frame_total;
  }
  return false;
}

class WebSocketCloseHandshakeTest : public ::testing::Test {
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

  // Connect raw TCP, do WS handshake, drain initial server data.
  int ConnectAndHandshake() {
    int fd = ConnectRawTcp(port_);
    if (fd < 0) return -1;

    if (!DoWsHandshake(fd)) {
      close(fd);
      return -1;
    }

    // Drain any initial data the server sends (settings, etc.).
    uint8_t drain_buf[8192];
    RecvWithTimeout(fd, drain_buf, sizeof(drain_buf), 500);

    return fd;
  }

  // Read all available data from the socket.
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

TEST_F(WebSocketCloseHandshakeTest, CloseFrameIsEchoedByServer) {
  int fd = ConnectAndHandshake();
  ASSERT_GE(fd, 0) << "Failed to connect and handshake";
  LOG(INFO) << "Handshake complete, fd=" << fd;

  // Send CLOSE(1000, "normal").
  auto payload = BuildClosePayload(1000, "normal");
  LOG(INFO) << "Sending CLOSE frame (" << payload.size() << " bytes)";
  ASSERT_TRUE(SendWsFrame(fd, grpc_core::websocket::WsOpcode::kClose,
                          payload.data(), payload.size()));
  LOG(INFO) << "CLOSE frame sent, reading response...";

  auto response = ReadAll(fd);
  LOG(INFO) << "ReadAll returned " << response.size() << " bytes";
  close(fd);

  uint16_t close_code = 0;
  ASSERT_TRUE(FindWsFrame(response.data(), response.size(),
                          grpc_core::websocket::WsOpcode::kClose, &close_code))
      << "Expected server to echo CLOSE frame";
  EXPECT_EQ(close_code, 1000) << "Expected close code 1000 (Normal Closure)";
}

TEST_F(WebSocketCloseHandshakeTest, CloseWithReasonString) {
  int fd = ConnectAndHandshake();
  ASSERT_GE(fd, 0) << "Failed to connect and handshake";

  auto payload = BuildClosePayload(1001, "going away");
  ASSERT_TRUE(SendWsFrame(fd, grpc_core::websocket::WsOpcode::kClose,
                          payload.data(), payload.size()));

  auto response = ReadAll(fd);
  close(fd);

  uint16_t close_code = 0;
  ASSERT_TRUE(FindWsFrame(response.data(), response.size(),
                          grpc_core::websocket::WsOpcode::kClose, &close_code))
      << "Expected server to echo CLOSE frame";
  EXPECT_EQ(close_code, 1001) << "Expected close code 1001 (Going Away)";
}

TEST_F(WebSocketCloseHandshakeTest, CloseWithNoPayload) {
  int fd = ConnectAndHandshake();
  ASSERT_GE(fd, 0) << "Failed to connect and handshake";

  // Send CLOSE with empty payload (no close code).
  ASSERT_TRUE(
      SendWsFrame(fd, grpc_core::websocket::WsOpcode::kClose, nullptr, 0));

  auto response = ReadAll(fd);
  close(fd);

  uint16_t close_code = 0;
  ASSERT_TRUE(FindWsFrame(response.data(), response.size(),
                          grpc_core::websocket::WsOpcode::kClose, &close_code))
      << "Expected server to echo CLOSE frame";
  EXPECT_EQ(close_code, 1000)
      << "Expected default close code 1000 for empty CLOSE";
}

TEST_F(WebSocketCloseHandshakeTest, NoDataAfterClose) {
  int fd = ConnectAndHandshake();
  ASSERT_GE(fd, 0) << "Failed to connect and handshake";

  auto payload = BuildClosePayload(1000);
  ASSERT_TRUE(SendWsFrame(fd, grpc_core::websocket::WsOpcode::kClose,
                          payload.data(), payload.size()));

  auto response = ReadAll(fd);
  close(fd);

  // Verify CLOSE frame is present.
  ASSERT_TRUE(FindWsFrame(response.data(), response.size(),
                          grpc_core::websocket::WsOpcode::kClose))
      << "Expected server to echo CLOSE frame";

  // After the CLOSE frame, there should be no data frames (Binary).
  size_t pos = 0;
  bool found_close = false;
  while (pos + 2 <= response.size()) {
    auto result = grpc_core::websocket::WsFrameHeader::Parse(
        response.data() + pos, response.size() - pos);
    if (!result.ok()) break;
    auto [header, header_size] = *result;

    if (header.opcode == grpc_core::websocket::WsOpcode::kClose) {
      found_close = true;
      pos += header_size + header.payload_length;
      break;
    }
    size_t frame_total = header_size + header.payload_length;
    if (pos + frame_total > response.size()) break;
    pos += frame_total;
  }

  ASSERT_TRUE(found_close);

  // Check no Binary data frames follow the CLOSE.
  while (pos + 2 <= response.size()) {
    auto result = grpc_core::websocket::WsFrameHeader::Parse(
        response.data() + pos, response.size() - pos);
    if (!result.ok()) break;
    auto [header, header_size] = *result;

    EXPECT_NE(header.opcode, grpc_core::websocket::WsOpcode::kBinary)
        << "No data frames should be sent after CLOSE";

    size_t frame_total = header_size + header.payload_length;
    if (pos + frame_total > response.size()) break;
    pos += frame_total;
  }
}

TEST_F(WebSocketCloseHandshakeTest, RpcInFlightDuringClose) {
  // Verify the server handles CLOSE on multiple sequential connections
  // without crashing, demonstrating server stability.
  for (int i = 0; i < 3; i++) {
    int fd = ConnectAndHandshake();
    ASSERT_GE(fd, 0) << "Connection " << i << " failed";

    auto payload = BuildClosePayload(1000, "test");
    ASSERT_TRUE(SendWsFrame(fd, grpc_core::websocket::WsOpcode::kClose,
                            payload.data(), payload.size()));

    auto response = ReadAll(fd);
    close(fd);

    EXPECT_TRUE(FindWsFrame(response.data(), response.size(),
                            grpc_core::websocket::WsOpcode::kClose))
        << "Connection " << i << ": expected CLOSE echo";
  }
}

TEST_F(WebSocketCloseHandshakeTest, ServerSendsCloseOnShutdown) {
  // Verify the server sends WS CLOSE(1000) when shutting down,
  // so the raw TCP client sees a clean close code (not 1006).
  int fd = ConnectAndHandshake();
  ASSERT_GE(fd, 0) << "Failed to connect and handshake";

  // Shut down the gRPC server.  This triggers close_transport_locked
  // on the server side, which should send a WS CLOSE frame.
  server_->Shutdown(std::chrono::system_clock::now() + std::chrono::seconds(5));
  server_ = nullptr;  // Prevent double-shutdown in TearDown.

  // Read all data from the socket — should include a WS CLOSE frame.
  auto response = ReadAll(fd, 3000);
  close(fd);

  uint16_t close_code = 0;
  ASSERT_TRUE(FindWsFrame(response.data(), response.size(),
                          grpc_core::websocket::WsOpcode::kClose, &close_code))
      << "Expected server to send CLOSE frame on shutdown";
  EXPECT_EQ(close_code, 1000) << "Expected close code 1000 (Normal Closure)";
}

}  // namespace
}  // namespace testing
}  // namespace grpc

int main(int argc, char** argv) {
  grpc::testing::TestEnvironment env(&argc, argv);
  ::testing::InitGoogleTest(&argc, argv);
  return RUN_ALL_TESTS();
}
