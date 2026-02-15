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

#include <cstdint>
#include <cstring>
#include <vector>

#include "src/core/ext/transport/websocket/transport/ws_frame_codec.h"
#include "gtest/gtest.h"

namespace grpc_core {
namespace websocket {
namespace {

// Helper to create a serialized WS binary frame header + payload.
std::vector<uint8_t> MakeWsBinaryFrame(const std::vector<uint8_t>& payload,
                                       bool masked = false,
                                       uint32_t masking_key = 0) {
  WsFrameHeader header;
  header.fin = true;
  header.opcode = WsOpcode::kBinary;
  header.masked = masked;
  header.payload_length = payload.size();
  header.masking_key = masking_key;

  std::vector<uint8_t> frame(header.SerializedSize() + payload.size());
  header.Serialize(frame.data());
  memcpy(frame.data() + header.SerializedSize(), payload.data(),
         payload.size());

  if (masked) {
    WsMask(frame.data() + header.SerializedSize(), payload.size(), masking_key,
           0);
  }

  return frame;
}

// Helper to create a 9-byte gRPC sub-protocol frame header.
// Format: 3 bytes length, 1 byte type, 1 byte flags, 4 bytes stream_id
std::vector<uint8_t> MakeGrpcFrameHeader(uint32_t length, uint8_t type,
                                         uint8_t flags, uint32_t stream_id) {
  std::vector<uint8_t> header(9);
  header[0] = static_cast<uint8_t>((length >> 16) & 0xFF);
  header[1] = static_cast<uint8_t>((length >> 8) & 0xFF);
  header[2] = static_cast<uint8_t>(length & 0xFF);
  header[3] = type;
  header[4] = flags;
  header[5] = static_cast<uint8_t>((stream_id >> 24) & 0x7F);
  header[6] = static_cast<uint8_t>((stream_id >> 16) & 0xFF);
  header[7] = static_cast<uint8_t>((stream_id >> 8) & 0xFF);
  header[8] = static_cast<uint8_t>(stream_id & 0xFF);
  return header;
}

// Helper to create a WS PING frame.
std::vector<uint8_t> MakeWsPingFrame(const std::vector<uint8_t>& payload) {
  WsFrameHeader header;
  header.fin = true;
  header.opcode = WsOpcode::kPing;
  header.masked = false;
  header.payload_length = payload.size();

  std::vector<uint8_t> frame(header.SerializedSize() + payload.size());
  header.Serialize(frame.data());
  memcpy(frame.data() + header.SerializedSize(), payload.data(),
         payload.size());
  return frame;
}

TEST(WsParsingTest, WsFrameHeaderRoundTrip) {
  // Verify that serializing and parsing a WS frame header round-trips.
  WsFrameHeader original;
  original.fin = true;
  original.opcode = WsOpcode::kBinary;
  original.masked = false;
  original.payload_length = 100;

  std::vector<uint8_t> buf(original.SerializedSize());
  original.Serialize(buf.data());

  auto result = WsFrameHeader::Parse(buf.data(), buf.size());
  ASSERT_TRUE(result.ok()) << result.status();
  auto [parsed, consumed] = *result;
  EXPECT_EQ(consumed, original.SerializedSize());
  EXPECT_EQ(parsed.fin, original.fin);
  EXPECT_EQ(parsed.opcode, original.opcode);
  EXPECT_EQ(parsed.masked, original.masked);
  EXPECT_EQ(parsed.payload_length, original.payload_length);
}

TEST(WsParsingTest, WsFrameHeader16BitLength) {
  // Test 16-bit extended payload length (126-65535).
  WsFrameHeader original;
  original.fin = true;
  original.opcode = WsOpcode::kBinary;
  original.masked = false;
  original.payload_length = 1000;

  EXPECT_EQ(original.SerializedSize(), 4u);  // 2 base + 2 extended

  std::vector<uint8_t> buf(original.SerializedSize());
  original.Serialize(buf.data());

  auto result = WsFrameHeader::Parse(buf.data(), buf.size());
  ASSERT_TRUE(result.ok()) << result.status();
  auto [parsed, consumed] = *result;
  EXPECT_EQ(parsed.payload_length, 1000u);
}

TEST(WsParsingTest, WsFrameHeader64BitLength) {
  // Test 64-bit extended payload length (>65535).
  WsFrameHeader original;
  original.fin = true;
  original.opcode = WsOpcode::kBinary;
  original.masked = false;
  original.payload_length = 100000;

  EXPECT_EQ(original.SerializedSize(), 10u);  // 2 base + 8 extended

  std::vector<uint8_t> buf(original.SerializedSize());
  original.Serialize(buf.data());

  auto result = WsFrameHeader::Parse(buf.data(), buf.size());
  ASSERT_TRUE(result.ok()) << result.status();
  auto [parsed, consumed] = *result;
  EXPECT_EQ(parsed.payload_length, 100000u);
}

TEST(WsParsingTest, WsFrameHeaderMasked) {
  WsFrameHeader original;
  original.fin = true;
  original.opcode = WsOpcode::kBinary;
  original.masked = true;
  original.payload_length = 50;
  original.masking_key = 0xDEADBEEF;

  std::vector<uint8_t> buf(original.SerializedSize());
  original.Serialize(buf.data());

  auto result = WsFrameHeader::Parse(buf.data(), buf.size());
  ASSERT_TRUE(result.ok()) << result.status();
  auto [parsed, consumed] = *result;
  EXPECT_TRUE(parsed.masked);
  EXPECT_EQ(parsed.masking_key, 0xDEADBEEF);
  EXPECT_EQ(parsed.payload_length, 50u);
}

TEST(WsParsingTest, MaskingRoundTrip) {
  // Verify that masking and unmasking produce the original data.
  std::vector<uint8_t> data = {0x48, 0x65, 0x6C, 0x6C, 0x6F};  // "Hello"
  std::vector<uint8_t> original = data;
  uint32_t key = 0x37FA213D;

  WsMask(data.data(), data.size(), key, 0);
  // Data should be different after masking.
  EXPECT_NE(data, original);

  // Unmask.
  WsMask(data.data(), data.size(), key, 0);
  EXPECT_EQ(data, original);
}

TEST(WsParsingTest, MaskingWithOffset) {
  // Verify that masking with offset works correctly for fragmented payloads.
  std::vector<uint8_t> full_data = {1, 2, 3, 4, 5, 6, 7, 8};
  std::vector<uint8_t> full_copy = full_data;
  uint32_t key = 0xAABBCCDD;

  // Mask the full data in one shot.
  WsMask(full_data.data(), full_data.size(), key, 0);

  // Mask the copy in two parts with offset.
  WsMask(full_copy.data(), 4, key, 0);
  WsMask(full_copy.data() + 4, 4, key, 4);

  // Both should produce the same result.
  EXPECT_EQ(full_data, full_copy);
}

TEST(WsParsingTest, MultipleWsFramesConcatenated) {
  // Two WS binary frames concatenated in one buffer.
  std::vector<uint8_t> payload1 = {1, 2, 3, 4, 5, 6, 7, 8, 9};
  auto frame1 = MakeWsBinaryFrame(payload1);

  std::vector<uint8_t> payload2 = {10, 11, 12, 13, 14, 15, 16, 17, 18};
  auto frame2 = MakeWsBinaryFrame(payload2);

  // Concatenate.
  std::vector<uint8_t> combined;
  combined.insert(combined.end(), frame1.begin(), frame1.end());
  combined.insert(combined.end(), frame2.begin(), frame2.end());

  // Parse first frame.
  auto result1 = WsFrameHeader::Parse(combined.data(), combined.size());
  ASSERT_TRUE(result1.ok()) << result1.status();
  auto [header1, consumed1] = *result1;
  EXPECT_EQ(header1.payload_length, payload1.size());
  EXPECT_EQ(header1.opcode, WsOpcode::kBinary);

  // Parse second frame (starting after the first).
  size_t offset = consumed1 + header1.payload_length;
  auto result2 =
      WsFrameHeader::Parse(combined.data() + offset, combined.size() - offset);
  ASSERT_TRUE(result2.ok()) << result2.status();
  auto [header2, consumed2] = *result2;
  EXPECT_EQ(header2.payload_length, payload2.size());
  EXPECT_EQ(header2.opcode, WsOpcode::kBinary);
}

TEST(WsParsingTest, ZeroLengthPayload) {
  // WS frame with zero-length payload.
  auto frame = MakeWsBinaryFrame({});

  auto result = WsFrameHeader::Parse(frame.data(), frame.size());
  ASSERT_TRUE(result.ok()) << result.status();
  auto [header, consumed] = *result;
  EXPECT_EQ(header.payload_length, 0u);
  EXPECT_EQ(consumed, frame.size());
}

TEST(WsParsingTest, PingFrameParsing) {
  // Verify PING frame parses correctly.
  std::vector<uint8_t> ping_payload = {0x01, 0x02, 0x03, 0x04};
  auto frame = MakeWsPingFrame(ping_payload);

  auto result = WsFrameHeader::Parse(frame.data(), frame.size());
  ASSERT_TRUE(result.ok()) << result.status();
  auto [header, consumed] = *result;
  EXPECT_EQ(header.opcode, WsOpcode::kPing);
  EXPECT_TRUE(header.fin);
  EXPECT_EQ(header.payload_length, ping_payload.size());
}

TEST(WsParsingTest, ControlFrameTooLarge) {
  // Control frames must have payload <= 125 bytes.
  WsFrameHeader header;
  header.fin = true;
  header.opcode = WsOpcode::kPing;
  header.masked = false;
  header.payload_length = 126;

  std::vector<uint8_t> buf(header.SerializedSize());
  header.Serialize(buf.data());

  auto result = WsFrameHeader::Parse(buf.data(), buf.size());
  EXPECT_FALSE(result.ok());
}

TEST(WsParsingTest, FragmentedControlFrame) {
  // Control frames must not be fragmented (FIN must be set).
  // Manually construct a PING frame with FIN=0.
  uint8_t buf[2] = {
      0x09,  // FIN=0, opcode=PING (this is invalid)
      0x00,  // no mask, length=0
  };
  // FIN=0 for control frame is invalid.
  buf[0] = 0x09;  // opcode=PING, FIN=0

  auto result = WsFrameHeader::Parse(buf, sizeof(buf));
  EXPECT_FALSE(result.ok());
}

TEST(WsParsingTest, IncompletHeader) {
  // Buffer too small for even a basic header.
  uint8_t buf[1] = {0x82};
  auto result = WsFrameHeader::Parse(buf, 1);
  EXPECT_FALSE(result.ok());
}

TEST(WsParsingTest, MaxSizeWsFrame) {
  // Large WS frame header with 64-bit payload length.
  WsFrameHeader header;
  header.fin = true;
  header.opcode = WsOpcode::kBinary;
  header.masked = false;
  header.payload_length = 1000000;  // 1MB — uses 64-bit length encoding

  std::vector<uint8_t> buf(header.SerializedSize());
  header.Serialize(buf.data());

  auto result = WsFrameHeader::Parse(buf.data(), buf.size());
  ASSERT_TRUE(result.ok()) << result.status();
  auto [parsed, consumed] = *result;
  EXPECT_EQ(parsed.payload_length, 1000000u);
}

TEST(WsParsingTest, GrpcFrameHeaderFormat) {
  // Verify gRPC sub-protocol frame header construction.
  auto header = MakeGrpcFrameHeader(256, 0x01, 0x04, 1);
  EXPECT_EQ(header.size(), 9u);
  // Length: 256 = 0x000100
  EXPECT_EQ(header[0], 0x00);
  EXPECT_EQ(header[1], 0x01);
  EXPECT_EQ(header[2], 0x00);
  // Type: 0x01 (HEADERS)
  EXPECT_EQ(header[3], 0x01);
  // Flags: 0x04 (END_HEADERS)
  EXPECT_EQ(header[4], 0x04);
  // Stream ID: 1
  EXPECT_EQ(header[5], 0x00);
  EXPECT_EQ(header[6], 0x00);
  EXPECT_EQ(header[7], 0x00);
  EXPECT_EQ(header[8], 0x01);
}

TEST(WsParsingTest, MultipleGrpcFrameHeadersInPayload) {
  // Verify that we can construct multiple gRPC frame headers that would
  // fit inside a single WS frame payload.
  auto grpc_header1 = MakeGrpcFrameHeader(0, 0x01, 0x05, 1);
  auto grpc_header2 = MakeGrpcFrameHeader(10, 0x00, 0x01, 1);
  std::vector<uint8_t> data_payload(10, 0xAB);

  // Combined payload: HEADERS(0 bytes) + DATA(10 bytes)
  std::vector<uint8_t> combined_payload;
  combined_payload.insert(combined_payload.end(), grpc_header1.begin(),
                          grpc_header1.end());
  combined_payload.insert(combined_payload.end(), grpc_header2.begin(),
                          grpc_header2.end());
  combined_payload.insert(combined_payload.end(), data_payload.begin(),
                          data_payload.end());

  // Wrap in a WS binary frame.
  auto ws_frame = MakeWsBinaryFrame(combined_payload);

  // Parse WS header.
  auto result = WsFrameHeader::Parse(ws_frame.data(), ws_frame.size());
  ASSERT_TRUE(result.ok()) << result.status();
  auto [header, consumed] = *result;
  EXPECT_EQ(header.opcode, WsOpcode::kBinary);
  // The payload should contain both gRPC frames.
  EXPECT_EQ(header.payload_length, combined_payload.size());
}

}  // namespace
}  // namespace websocket
}  // namespace grpc_core

int main(int argc, char** argv) {
  ::testing::InitGoogleTest(&argc, argv);
  return RUN_ALL_TESTS();
}
