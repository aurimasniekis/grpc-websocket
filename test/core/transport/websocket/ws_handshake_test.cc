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

#include "src/core/ext/transport/websocket/transport/ws_handshake.h"

#include <string>

#include "src/core/lib/slice/slice_buffer.h"
#include "gtest/gtest.h"
#include "absl/status/status.h"

namespace grpc_core {
namespace websocket {
namespace {

///////////////////////////////////////////////////////////////////////////////
// RFC 6455 Section 4.2.2 test vector
///////////////////////////////////////////////////////////////////////////////

TEST(WsHandshakeTest, Rfc6455TestVector) {
  // The RFC 6455 example key and expected accept value.
  const std::string key = "dGhlIHNhbXBsZSBub25jZQ==";
  const std::string expected_accept = "s3pPLMBiTxaQ9kYGzzhZRbK+xOo=";
  EXPECT_EQ(ComputeWebSocketAccept(key), expected_accept);
}

///////////////////////////////////////////////////////////////////////////////
// GenerateWebSocketKey
///////////////////////////////////////////////////////////////////////////////

TEST(WsHandshakeTest, GenerateWebSocketKeyLength) {
  // A 16-byte random value base64-encoded should be 24 characters.
  std::string key = GenerateWebSocketKey();
  EXPECT_EQ(key.size(), 24u);
}

TEST(WsHandshakeTest, GenerateWebSocketKeyIsBase64) {
  std::string key = GenerateWebSocketKey();
  // Base64 characters: A-Z, a-z, 0-9, +, /, =
  for (char c : key) {
    bool is_base64 = (c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z') ||
                     (c >= '0' && c <= '9') || c == '+' || c == '/' || c == '=';
    EXPECT_TRUE(is_base64) << "Non-base64 character found: " << c;
  }
}

TEST(WsHandshakeTest, GenerateWebSocketKeyUniqueness) {
  // Two calls should produce different keys (random).
  std::string key1 = GenerateWebSocketKey();
  std::string key2 = GenerateWebSocketKey();
  EXPECT_NE(key1, key2);
}

///////////////////////////////////////////////////////////////////////////////
// FormatClientUpgradeRequest + ParseClientUpgradeRequest round-trip
///////////////////////////////////////////////////////////////////////////////

TEST(WsHandshakeTest, ClientRequestRoundTrip) {
  const std::string key = GenerateWebSocketKey();
  const std::string host = "example.com";
  const std::string path = "/grpc";

  // Format the client upgrade request.
  SliceBuffer request_sb = FormatClientUpgradeRequest(host, path, key);
  std::string request = request_sb.JoinIntoString();

  // The request should contain the expected HTTP headers.
  EXPECT_NE(request.find("GET /grpc HTTP/1.1\r\n"), std::string::npos);
  EXPECT_NE(request.find("Host: example.com\r\n"), std::string::npos);
  EXPECT_NE(request.find("Upgrade: websocket\r\n"), std::string::npos);
  EXPECT_NE(request.find("Connection: Upgrade\r\n"), std::string::npos);
  EXPECT_NE(request.find("Sec-WebSocket-Key: " + key + "\r\n"),
            std::string::npos);
  EXPECT_NE(request.find("Sec-WebSocket-Version: 13\r\n"), std::string::npos);

  // Parse the request and verify the accept key.
  std::string out_accept_key;
  size_t bytes_consumed = 0;
  absl::Status status =
      ParseClientUpgradeRequest(request, &out_accept_key, &bytes_consumed);
  ASSERT_TRUE(status.ok()) << status;
  EXPECT_EQ(bytes_consumed, request.size());

  // The parsed accept key should match what ComputeWebSocketAccept produces.
  std::string expected_accept = ComputeWebSocketAccept(key);
  EXPECT_EQ(out_accept_key, expected_accept);
}

TEST(WsHandshakeTest, ClientRequestRoundTripRootPath) {
  const std::string key = GenerateWebSocketKey();
  const std::string host = "localhost:8080";
  const std::string path = "/";

  SliceBuffer request_sb = FormatClientUpgradeRequest(host, path, key);
  std::string request = request_sb.JoinIntoString();

  EXPECT_NE(request.find("GET / HTTP/1.1\r\n"), std::string::npos);
  EXPECT_NE(request.find("Host: localhost:8080\r\n"), std::string::npos);

  std::string out_accept_key;
  size_t bytes_consumed = 0;
  absl::Status status =
      ParseClientUpgradeRequest(request, &out_accept_key, &bytes_consumed);
  ASSERT_TRUE(status.ok()) << status;
  EXPECT_EQ(out_accept_key, ComputeWebSocketAccept(key));
}

///////////////////////////////////////////////////////////////////////////////
// FormatServerUpgradeResponse + ValidateServerUpgradeResponse round-trip
///////////////////////////////////////////////////////////////////////////////

TEST(WsHandshakeTest, ServerResponseRoundTrip) {
  const std::string key = GenerateWebSocketKey();
  const std::string accept_key = ComputeWebSocketAccept(key);

  // Format the server upgrade response.
  SliceBuffer response_sb = FormatServerUpgradeResponse(accept_key);
  std::string response = response_sb.JoinIntoString();

  // The response should contain the expected HTTP status and headers.
  EXPECT_NE(response.find("HTTP/1.1 101 Switching Protocols\r\n"),
            std::string::npos);
  EXPECT_NE(response.find("Upgrade: websocket\r\n"), std::string::npos);
  EXPECT_NE(response.find("Connection: Upgrade\r\n"), std::string::npos);
  EXPECT_NE(response.find("Sec-WebSocket-Accept: " + accept_key + "\r\n"),
            std::string::npos);

  // Validate the response.
  size_t bytes_consumed = 0;
  absl::Status status =
      ValidateServerUpgradeResponse(response, accept_key, &bytes_consumed);
  ASSERT_TRUE(status.ok()) << status;
  EXPECT_EQ(bytes_consumed, response.size());
}

TEST(WsHandshakeTest, FullHandshakeRoundTrip) {
  // Simulate a complete handshake flow: client generates key, formats request,
  // server parses it and responds, client validates response.
  const std::string client_key = GenerateWebSocketKey();
  const std::string expected_accept = ComputeWebSocketAccept(client_key);

  // Client formats the upgrade request.
  SliceBuffer request_sb =
      FormatClientUpgradeRequest("example.com", "/", client_key);
  std::string request = request_sb.JoinIntoString();

  // Server parses the client request.
  std::string server_accept_key;
  size_t request_bytes_consumed = 0;
  absl::Status parse_status = ParseClientUpgradeRequest(
      request, &server_accept_key, &request_bytes_consumed);
  ASSERT_TRUE(parse_status.ok()) << parse_status;
  EXPECT_EQ(server_accept_key, expected_accept);

  // Server formats the upgrade response with the computed accept key.
  SliceBuffer response_sb = FormatServerUpgradeResponse(server_accept_key);
  std::string response = response_sb.JoinIntoString();

  // Client validates the server response.
  size_t response_bytes_consumed = 0;
  absl::Status validate_status = ValidateServerUpgradeResponse(
      response, expected_accept, &response_bytes_consumed);
  ASSERT_TRUE(validate_status.ok()) << validate_status;
  EXPECT_EQ(response_bytes_consumed, response.size());
}

///////////////////////////////////////////////////////////////////////////////
// ValidateServerUpgradeResponse error cases
///////////////////////////////////////////////////////////////////////////////

TEST(WsHandshakeTest, ValidateServerResponseWrongAcceptKey) {
  const std::string accept_key =
      ComputeWebSocketAccept("dGhlIHNhbXBsZSBub25jZQ==");

  SliceBuffer response_sb = FormatServerUpgradeResponse(accept_key);
  std::string response = response_sb.JoinIntoString();

  // Validate with a different (wrong) accept key.
  size_t bytes_consumed = 0;
  absl::Status status = ValidateServerUpgradeResponse(
      response, "wrong_accept_key", &bytes_consumed);
  EXPECT_FALSE(status.ok());
}

TEST(WsHandshakeTest, ValidateServerResponseMissing101Status) {
  // Craft a response that is NOT a 101 status.
  std::string bad_response =
      "HTTP/1.1 200 OK\r\n"
      "Upgrade: websocket\r\n"
      "Connection: Upgrade\r\n"
      "Sec-WebSocket-Accept: s3pPLMBiTxaQ9kYGzzhZRbK+xOo=\r\n"
      "\r\n";

  size_t bytes_consumed = 0;
  absl::Status status = ValidateServerUpgradeResponse(
      bad_response, "s3pPLMBiTxaQ9kYGzzhZRbK+xOo=", &bytes_consumed);
  EXPECT_FALSE(status.ok());
}

TEST(WsHandshakeTest, ValidateServerResponseEmptyInput) {
  size_t bytes_consumed = 0;
  absl::Status status =
      ValidateServerUpgradeResponse("", "some_accept_key", &bytes_consumed);
  EXPECT_FALSE(status.ok());
}

TEST(WsHandshakeTest, ValidateServerResponseIncompleteResponse) {
  // Incomplete response -- missing the final \r\n terminator.
  std::string incomplete_response =
      "HTTP/1.1 101 Switching Protocols\r\n"
      "Upgrade: websocket\r\n";

  size_t bytes_consumed = 0;
  absl::Status status = ValidateServerUpgradeResponse(
      incomplete_response, "some_accept_key", &bytes_consumed);
  EXPECT_FALSE(status.ok());
}

///////////////////////////////////////////////////////////////////////////////
// ParseClientUpgradeRequest error cases
///////////////////////////////////////////////////////////////////////////////

TEST(WsHandshakeTest, ParseClientRequestMissingUpgradeHeader) {
  // A request that is missing the "Upgrade: websocket" header.
  std::string bad_request =
      "GET / HTTP/1.1\r\n"
      "Host: example.com\r\n"
      "Connection: Upgrade\r\n"
      "Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n"
      "Sec-WebSocket-Version: 13\r\n"
      "\r\n";

  std::string out_accept_key;
  size_t bytes_consumed = 0;
  absl::Status status =
      ParseClientUpgradeRequest(bad_request, &out_accept_key, &bytes_consumed);
  EXPECT_FALSE(status.ok());
}

TEST(WsHandshakeTest, ParseClientRequestMissingWebSocketKey) {
  // A request that is missing the "Sec-WebSocket-Key" header.
  std::string bad_request =
      "GET / HTTP/1.1\r\n"
      "Host: example.com\r\n"
      "Upgrade: websocket\r\n"
      "Connection: Upgrade\r\n"
      "Sec-WebSocket-Version: 13\r\n"
      "\r\n";

  std::string out_accept_key;
  size_t bytes_consumed = 0;
  absl::Status status =
      ParseClientUpgradeRequest(bad_request, &out_accept_key, &bytes_consumed);
  EXPECT_FALSE(status.ok());
}

TEST(WsHandshakeTest, ParseClientRequestEmptyInput) {
  std::string out_accept_key;
  size_t bytes_consumed = 0;
  absl::Status status =
      ParseClientUpgradeRequest("", &out_accept_key, &bytes_consumed);
  EXPECT_FALSE(status.ok());
}

TEST(WsHandshakeTest, ParseClientRequestIncompleteRequest) {
  // Incomplete request -- missing the final \r\n terminator.
  std::string incomplete_request =
      "GET / HTTP/1.1\r\n"
      "Host: example.com\r\n";

  std::string out_accept_key;
  size_t bytes_consumed = 0;
  absl::Status status = ParseClientUpgradeRequest(
      incomplete_request, &out_accept_key, &bytes_consumed);
  EXPECT_FALSE(status.ok());
}

///////////////////////////////////////////////////////////////////////////////
// ComputeWebSocketAccept additional cases
///////////////////////////////////////////////////////////////////////////////

TEST(WsHandshakeTest, ComputeWebSocketAcceptDeterministic) {
  // Same input should always produce the same output.
  const std::string key = "dGhlIHNhbXBsZSBub25jZQ==";
  std::string accept1 = ComputeWebSocketAccept(key);
  std::string accept2 = ComputeWebSocketAccept(key);
  EXPECT_EQ(accept1, accept2);
}

TEST(WsHandshakeTest, ComputeWebSocketAcceptDifferentKeys) {
  // Different keys should produce different accept values.
  std::string accept1 = ComputeWebSocketAccept("dGhlIHNhbXBsZSBub25jZQ==");
  std::string accept2 = ComputeWebSocketAccept("AAAAAAAAAAAAAAAAAAAAAA==");
  EXPECT_NE(accept1, accept2);
}

///////////////////////////////////////////////////////////////////////////////
// Sec-WebSocket-Protocol enforcement (RFC 6455 compliance)
///////////////////////////////////////////////////////////////////////////////

TEST(WsHandshakeTest, ValidateServerResponseMissingProtocol) {
  // Server responds with all required headers EXCEPT Sec-WebSocket-Protocol.
  const std::string key = "dGhlIHNhbXBsZSBub25jZQ==";
  const std::string accept_key = ComputeWebSocketAccept(key);

  std::string response =
      "HTTP/1.1 101 Switching Protocols\r\n"
      "Upgrade: websocket\r\n"
      "Connection: Upgrade\r\n"
      "Sec-WebSocket-Accept: " +
      accept_key +
      "\r\n"
      "\r\n";

  size_t bytes_consumed = 0;
  absl::Status status =
      ValidateServerUpgradeResponse(response, accept_key, &bytes_consumed);
  EXPECT_FALSE(status.ok())
      << "Should reject response missing Sec-WebSocket-Protocol";
  EXPECT_TRUE(absl::IsInvalidArgument(status)) << status;
}

TEST(WsHandshakeTest, ValidateServerResponseWrongProtocol) {
  // Server responds with wrong Sec-WebSocket-Protocol (chat instead of grpc).
  const std::string key = "dGhlIHNhbXBsZSBub25jZQ==";
  const std::string accept_key = ComputeWebSocketAccept(key);

  std::string response =
      "HTTP/1.1 101 Switching Protocols\r\n"
      "Upgrade: websocket\r\n"
      "Connection: Upgrade\r\n"
      "Sec-WebSocket-Accept: " +
      accept_key +
      "\r\n"
      "Sec-WebSocket-Protocol: chat\r\n"
      "\r\n";

  size_t bytes_consumed = 0;
  absl::Status status =
      ValidateServerUpgradeResponse(response, accept_key, &bytes_consumed);
  EXPECT_FALSE(status.ok())
      << "Should reject response with wrong Sec-WebSocket-Protocol";
  EXPECT_TRUE(absl::IsInvalidArgument(status)) << status;
}

}  // namespace
}  // namespace websocket
}  // namespace grpc_core

int main(int argc, char** argv) {
  ::testing::InitGoogleTest(&argc, argv);
  return RUN_ALL_TESTS();
}
