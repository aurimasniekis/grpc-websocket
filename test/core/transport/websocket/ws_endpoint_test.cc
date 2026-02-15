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

#include <cstdint>
#include <cstring>
#include <string>
#include <utility>
#include <vector>

#include "src/core/ext/transport/websocket/transport/ws_frame_codec.h"
#include "src/core/lib/slice/slice.h"
#include "src/core/lib/slice/slice_buffer.h"
#include "gtest/gtest.h"
#include "absl/status/statusor.h"

namespace grpc_core {
namespace websocket {
namespace {

// Helper: linearize a SliceBuffer into a vector of bytes.
std::vector<uint8_t> SliceBufferToBytes(const SliceBuffer& sb) {
  Slice joined = sb.JoinIntoSlice();
  return std::vector<uint8_t>(joined.begin(), joined.end());
}

// Helper: create a SliceBuffer from a string.
SliceBuffer SliceBufferFromString(const std::string& s) {
  SliceBuffer sb;
  sb.Append(Slice::FromCopiedString(s));
  return sb;
}

// Helper: parse header from encoded bytes, returning the header and the
// number of header bytes consumed.
absl::StatusOr<std::pair<WsFrameHeader, size_t>> ParseHeader(
    const std::vector<uint8_t>& data) {
  return WsFrameHeader::Parse(data.data(), data.size());
}

// ---- EncodeFrame: unmasked (server-side) frames ----

TEST(WsEndpointEncodeFrame, UnmaskedBinaryFrameSmallPayload) {
  SliceBuffer payload = SliceBufferFromString("Hello");
  SliceBuffer output;
  WsEndpoint::EncodeFrame(WsOpcode::kBinary, payload, /*masked=*/false,
                          /*masking_key=*/0, &output);

  std::vector<uint8_t> bytes = SliceBufferToBytes(output);
  // Header: 0x82 (FIN=1, opcode=2), 0x05 (MASK=0, len=5)
  // Followed by 5 bytes of payload.
  ASSERT_EQ(bytes.size(), 2 + 5);
  EXPECT_EQ(bytes[0], 0x82);  // FIN + binary opcode
  EXPECT_EQ(bytes[1], 0x05);  // No mask, length=5
  EXPECT_EQ(std::string(bytes.begin() + 2, bytes.end()), "Hello");
}

TEST(WsEndpointEncodeFrame, UnmaskedTextFrame) {
  SliceBuffer payload = SliceBufferFromString("Hi");
  SliceBuffer output;
  WsEndpoint::EncodeFrame(WsOpcode::kText, payload, /*masked=*/false,
                          /*masking_key=*/0, &output);

  std::vector<uint8_t> bytes = SliceBufferToBytes(output);
  ASSERT_EQ(bytes.size(), 2 + 2);
  EXPECT_EQ(bytes[0], 0x81);  // FIN + text opcode
  EXPECT_EQ(bytes[1], 0x02);
  EXPECT_EQ(bytes[2], 'H');
  EXPECT_EQ(bytes[3], 'i');
}

TEST(WsEndpointEncodeFrame, EmptyPayload) {
  SliceBuffer payload;
  SliceBuffer output;
  WsEndpoint::EncodeFrame(WsOpcode::kBinary, payload, /*masked=*/false,
                          /*masking_key=*/0, &output);

  std::vector<uint8_t> bytes = SliceBufferToBytes(output);
  // Header only: FIN + binary opcode, zero length.
  ASSERT_EQ(bytes.size(), 2u);
  EXPECT_EQ(bytes[0], 0x82);
  EXPECT_EQ(bytes[1], 0x00);
}

TEST(WsEndpointEncodeFrame, EmptyPayloadMasked) {
  SliceBuffer payload;
  SliceBuffer output;
  uint32_t masking_key = 0xAABBCCDD;
  WsEndpoint::EncodeFrame(WsOpcode::kBinary, payload, /*masked=*/true,
                          masking_key, &output);

  std::vector<uint8_t> bytes = SliceBufferToBytes(output);
  // Header: 2 bytes + 4 bytes masking key, no payload.
  ASSERT_EQ(bytes.size(), 6u);
  EXPECT_EQ(bytes[0], 0x82);
  EXPECT_EQ(bytes[1], 0x80);  // MASK bit set, length 0
  // Masking key bytes (big-endian).
  EXPECT_EQ(bytes[2], 0xAA);
  EXPECT_EQ(bytes[3], 0xBB);
  EXPECT_EQ(bytes[4], 0xCC);
  EXPECT_EQ(bytes[5], 0xDD);
}

// ---- EncodeFrame: masked (client-side) frames ----

TEST(WsEndpointEncodeFrame, MaskedBinaryFrame) {
  std::string original = "Hello";
  SliceBuffer payload = SliceBufferFromString(original);
  SliceBuffer output;
  uint32_t masking_key = 0x37FA213D;
  WsEndpoint::EncodeFrame(WsOpcode::kBinary, payload, /*masked=*/true,
                          masking_key, &output);

  std::vector<uint8_t> bytes = SliceBufferToBytes(output);
  // Header: 2 bytes + 4 bytes masking key + 5 bytes payload = 11 bytes total.
  ASSERT_EQ(bytes.size(), 2u + 4u + 5u);
  EXPECT_EQ(bytes[0], 0x82);         // FIN + binary
  EXPECT_EQ(bytes[1], 0x80 | 0x05);  // MASK + length 5

  // Verify masking key in header.
  EXPECT_EQ(bytes[2], 0x37);
  EXPECT_EQ(bytes[3], 0xFA);
  EXPECT_EQ(bytes[4], 0x21);
  EXPECT_EQ(bytes[5], 0x3D);

  // Verify the payload is masked: unmask it and compare.
  std::vector<uint8_t> masked_payload(bytes.begin() + 6, bytes.end());
  WsMask(masked_payload.data(), masked_payload.size(), masking_key, 0);
  EXPECT_EQ(std::string(masked_payload.begin(), masked_payload.end()),
            original);
}

// ---- EncodeFrame round-trip with WsFrameHeader::Parse ----

TEST(WsEndpointEncodeFrame, RoundTripUnmasked) {
  std::string payload_str = "test payload data";
  SliceBuffer payload = SliceBufferFromString(payload_str);
  SliceBuffer output;
  WsEndpoint::EncodeFrame(WsOpcode::kBinary, payload, /*masked=*/false,
                          /*masking_key=*/0, &output);

  std::vector<uint8_t> bytes = SliceBufferToBytes(output);

  // Parse the header back.
  auto result = ParseHeader(bytes);
  ASSERT_TRUE(result.ok()) << result.status();
  WsFrameHeader header = result->first;
  size_t header_size = result->second;

  EXPECT_TRUE(header.fin);
  EXPECT_EQ(header.opcode, WsOpcode::kBinary);
  EXPECT_FALSE(header.masked);
  EXPECT_EQ(header.payload_length, payload_str.size());
  EXPECT_EQ(header_size, 2u);  // Small payload => 2-byte header.

  // Extract payload bytes and verify.
  std::string decoded_payload(bytes.begin() + header_size, bytes.end());
  EXPECT_EQ(decoded_payload, payload_str);
}

TEST(WsEndpointEncodeFrame, RoundTripMasked) {
  std::string payload_str = "masked round trip";
  SliceBuffer payload = SliceBufferFromString(payload_str);
  SliceBuffer output;
  uint32_t masking_key = 0xDEADBEEF;
  WsEndpoint::EncodeFrame(WsOpcode::kBinary, payload, /*masked=*/true,
                          masking_key, &output);

  std::vector<uint8_t> bytes = SliceBufferToBytes(output);

  // Parse the header.
  auto result = ParseHeader(bytes);
  ASSERT_TRUE(result.ok()) << result.status();
  WsFrameHeader header = result->first;
  size_t header_size = result->second;

  EXPECT_TRUE(header.fin);
  EXPECT_EQ(header.opcode, WsOpcode::kBinary);
  EXPECT_TRUE(header.masked);
  EXPECT_EQ(header.masking_key, masking_key);
  EXPECT_EQ(header.payload_length, payload_str.size());
  // Small masked payload: 2 bytes base header + 4 bytes mask key = 6.
  EXPECT_EQ(header_size, 6u);

  // Unmask and verify.
  std::vector<uint8_t> masked_payload(bytes.begin() + header_size, bytes.end());
  ASSERT_EQ(masked_payload.size(), payload_str.size());
  WsMask(masked_payload.data(), masked_payload.size(), masking_key, 0);
  EXPECT_EQ(std::string(masked_payload.begin(), masked_payload.end()),
            payload_str);
}

TEST(WsEndpointEncodeFrame, RoundTripCloseFrame) {
  // Build a close frame payload: 2-byte status code + reason string.
  uint16_t close_code = 1000;  // Normal closure.
  std::string reason = "going away";
  std::string close_payload;
  close_payload.push_back(static_cast<char>(close_code >> 8));
  close_payload.push_back(static_cast<char>(close_code & 0xFF));
  close_payload.append(reason);

  SliceBuffer payload = SliceBufferFromString(close_payload);
  SliceBuffer output;
  WsEndpoint::EncodeFrame(WsOpcode::kClose, payload, /*masked=*/false,
                          /*masking_key=*/0, &output);

  std::vector<uint8_t> bytes = SliceBufferToBytes(output);

  auto result = ParseHeader(bytes);
  ASSERT_TRUE(result.ok()) << result.status();
  WsFrameHeader header = result->first;
  size_t header_size = result->second;

  EXPECT_TRUE(header.fin);
  EXPECT_EQ(header.opcode, WsOpcode::kClose);
  EXPECT_FALSE(header.masked);
  EXPECT_EQ(header.payload_length, close_payload.size());

  // Verify the payload contains the status code and reason.
  std::vector<uint8_t> frame_payload(bytes.begin() + header_size, bytes.end());
  ASSERT_GE(frame_payload.size(), 2u);
  uint16_t decoded_code =
      (static_cast<uint16_t>(frame_payload[0]) << 8) | frame_payload[1];
  EXPECT_EQ(decoded_code, close_code);
  std::string decoded_reason(frame_payload.begin() + 2, frame_payload.end());
  EXPECT_EQ(decoded_reason, reason);
}

// ---- Multiple frame encoding ----

TEST(WsEndpointEncodeFrame, MultipleFramesAreIndependent) {
  SliceBuffer output;

  // Encode first frame.
  SliceBuffer payload1 = SliceBufferFromString("first");
  WsEndpoint::EncodeFrame(WsOpcode::kBinary, payload1, /*masked=*/false,
                          /*masking_key=*/0, &output);
  size_t first_frame_size = output.Length();

  // Encode second frame into the same output buffer.
  SliceBuffer payload2 = SliceBufferFromString("second");
  WsEndpoint::EncodeFrame(WsOpcode::kBinary, payload2, /*masked=*/false,
                          /*masking_key=*/0, &output);

  std::vector<uint8_t> bytes = SliceBufferToBytes(output);
  ASSERT_EQ(bytes.size(), first_frame_size + 2 + 6);

  // Parse first frame.
  auto result1 = ParseHeader(bytes);
  ASSERT_TRUE(result1.ok()) << result1.status();
  EXPECT_EQ(result1->first.payload_length, 5u);
  size_t frame1_total = result1->second + result1->first.payload_length;

  // Parse second frame.
  auto result2 = WsFrameHeader::Parse(bytes.data() + frame1_total,
                                      bytes.size() - frame1_total);
  ASSERT_TRUE(result2.ok()) << result2.status();
  EXPECT_EQ(result2->first.payload_length, 6u);
  size_t frame2_header_size = result2->second;

  // Verify payloads.
  std::string first_payload(bytes.begin() + result1->second,
                            bytes.begin() + frame1_total);
  EXPECT_EQ(first_payload, "first");

  std::string second_payload(bytes.begin() + frame1_total + frame2_header_size,
                             bytes.end());
  EXPECT_EQ(second_payload, "second");
}

TEST(WsEndpointEncodeFrame, MultipleFramesMasked) {
  uint32_t key1 = 0x11223344;
  uint32_t key2 = 0x55667788;
  SliceBuffer output;

  SliceBuffer payload1 = SliceBufferFromString("AAA");
  WsEndpoint::EncodeFrame(WsOpcode::kBinary, payload1, /*masked=*/true, key1,
                          &output);
  size_t first_frame_size = output.Length();

  SliceBuffer payload2 = SliceBufferFromString("BBBBB");
  WsEndpoint::EncodeFrame(WsOpcode::kBinary, payload2, /*masked=*/true, key2,
                          &output);

  std::vector<uint8_t> bytes = SliceBufferToBytes(output);

  // Parse and validate first frame.
  auto result1 = ParseHeader(bytes);
  ASSERT_TRUE(result1.ok()) << result1.status();
  EXPECT_TRUE(result1->first.masked);
  EXPECT_EQ(result1->first.masking_key, key1);
  EXPECT_EQ(result1->first.payload_length, 3u);

  size_t h1 = result1->second;
  std::vector<uint8_t> p1(bytes.begin() + h1, bytes.begin() + h1 + 3);
  WsMask(p1.data(), p1.size(), key1, 0);
  EXPECT_EQ(std::string(p1.begin(), p1.end()), "AAA");

  // Parse and validate second frame.
  size_t frame2_start = first_frame_size;
  auto result2 = WsFrameHeader::Parse(bytes.data() + frame2_start,
                                      bytes.size() - frame2_start);
  ASSERT_TRUE(result2.ok()) << result2.status();
  EXPECT_TRUE(result2->first.masked);
  EXPECT_EQ(result2->first.masking_key, key2);
  EXPECT_EQ(result2->first.payload_length, 5u);

  size_t h2 = result2->second;
  std::vector<uint8_t> p2(bytes.begin() + frame2_start + h2, bytes.end());
  WsMask(p2.data(), p2.size(), key2, 0);
  EXPECT_EQ(std::string(p2.begin(), p2.end()), "BBBBB");
}

// ---- Medium payload (126-65535 bytes, uses 16-bit extended length) ----

TEST(WsEndpointEncodeFrame, MediumPayloadLength) {
  // Payload of exactly 126 bytes triggers 16-bit extended length encoding.
  std::string payload_str(126, 'X');
  SliceBuffer payload = SliceBufferFromString(payload_str);
  SliceBuffer output;
  WsEndpoint::EncodeFrame(WsOpcode::kBinary, payload, /*masked=*/false,
                          /*masking_key=*/0, &output);

  std::vector<uint8_t> bytes = SliceBufferToBytes(output);
  // Header: 2 base bytes + 2 extended length bytes = 4.
  ASSERT_EQ(bytes.size(), 4u + 126u);
  EXPECT_EQ(bytes[0], 0x82);
  EXPECT_EQ(bytes[1], 126);   // 16-bit extended length marker
  EXPECT_EQ(bytes[2], 0x00);  // High byte of 126
  EXPECT_EQ(bytes[3], 126);   // Low byte of 126

  // Round-trip the header.
  auto result = ParseHeader(bytes);
  ASSERT_TRUE(result.ok()) << result.status();
  EXPECT_EQ(result->first.payload_length, 126u);
  EXPECT_EQ(result->second, 4u);
}

// ---- Ping/Pong opcode encoding ----

TEST(WsEndpointEncodeFrame, PingFrame) {
  SliceBuffer payload = SliceBufferFromString("ping");
  SliceBuffer output;
  WsEndpoint::EncodeFrame(WsOpcode::kPing, payload, /*masked=*/false,
                          /*masking_key=*/0, &output);

  std::vector<uint8_t> bytes = SliceBufferToBytes(output);
  EXPECT_EQ(bytes[0], 0x89);  // FIN + Ping opcode (0x9)
  EXPECT_EQ(bytes[1], 4);

  auto result = ParseHeader(bytes);
  ASSERT_TRUE(result.ok()) << result.status();
  EXPECT_EQ(result->first.opcode, WsOpcode::kPing);
  EXPECT_TRUE(result->first.fin);
}

TEST(WsEndpointEncodeFrame, PongFrame) {
  SliceBuffer payload = SliceBufferFromString("pong");
  SliceBuffer output;
  WsEndpoint::EncodeFrame(WsOpcode::kPong, payload, /*masked=*/false,
                          /*masking_key=*/0, &output);

  std::vector<uint8_t> bytes = SliceBufferToBytes(output);
  EXPECT_EQ(bytes[0], 0x8A);  // FIN + Pong opcode (0xA)

  auto result = ParseHeader(bytes);
  ASSERT_TRUE(result.ok()) << result.status();
  EXPECT_EQ(result->first.opcode, WsOpcode::kPong);
}

// ---- Masking correctness: verify XOR is applied per RFC 6455 ----

TEST(WsEndpointEncodeFrame, MaskingIsCorrectPerRFC6455) {
  // Use a known payload and masking key to verify byte-level masking.
  // RFC 6455 Section 5.7 example (adapted):
  //   masking key = 0x37FA213D
  //   original = "Hello"
  //   masked[i] = original[i] XOR mask[i % 4]
  std::string original = "Hello";
  uint32_t masking_key = 0x37FA213D;
  uint8_t mask[4] = {0x37, 0xFA, 0x21, 0x3D};

  // Compute expected masked bytes.
  std::vector<uint8_t> expected_masked;
  for (size_t i = 0; i < original.size(); i++) {
    expected_masked.push_back(static_cast<uint8_t>(original[i]) ^ mask[i % 4]);
  }

  SliceBuffer payload = SliceBufferFromString(original);
  SliceBuffer output;
  WsEndpoint::EncodeFrame(WsOpcode::kBinary, payload, /*masked=*/true,
                          masking_key, &output);

  std::vector<uint8_t> bytes = SliceBufferToBytes(output);
  // Header is 6 bytes (2 base + 4 mask key) for small masked frame.
  ASSERT_EQ(bytes.size(), 6u + 5u);

  std::vector<uint8_t> actual_masked(bytes.begin() + 6, bytes.end());
  EXPECT_EQ(actual_masked, expected_masked);
}

// ---- Multi-slice payload ----

TEST(WsEndpointEncodeFrame, MultiSlicePayload) {
  // Verify that a payload composed of multiple slices is properly encoded.
  SliceBuffer payload;
  payload.Append(Slice::FromCopiedString("Hello"));
  payload.Append(Slice::FromCopiedString(", "));
  payload.Append(Slice::FromCopiedString("World!"));

  SliceBuffer output;
  WsEndpoint::EncodeFrame(WsOpcode::kBinary, payload, /*masked=*/false,
                          /*masking_key=*/0, &output);

  std::vector<uint8_t> bytes = SliceBufferToBytes(output);
  auto result = ParseHeader(bytes);
  ASSERT_TRUE(result.ok()) << result.status();
  EXPECT_EQ(result->first.payload_length, 13u);  // "Hello, World!" = 13

  std::string decoded(bytes.begin() + result->second, bytes.end());
  EXPECT_EQ(decoded, "Hello, World!");
}

TEST(WsEndpointEncodeFrame, MultiSlicePayloadMasked) {
  SliceBuffer payload;
  payload.Append(Slice::FromCopiedString("AB"));
  payload.Append(Slice::FromCopiedString("CD"));

  uint32_t masking_key = 0x01020304;
  SliceBuffer output;
  WsEndpoint::EncodeFrame(WsOpcode::kBinary, payload, /*masked=*/true,
                          masking_key, &output);

  std::vector<uint8_t> bytes = SliceBufferToBytes(output);
  auto result = ParseHeader(bytes);
  ASSERT_TRUE(result.ok()) << result.status();
  EXPECT_EQ(result->first.payload_length, 4u);
  EXPECT_TRUE(result->first.masked);

  // Unmask and verify the full concatenated payload.
  size_t hdr_size = result->second;
  std::vector<uint8_t> masked_data(bytes.begin() + hdr_size, bytes.end());
  WsMask(masked_data.data(), masked_data.size(), masking_key, 0);
  EXPECT_EQ(std::string(masked_data.begin(), masked_data.end()), "ABCD");
}

// ---- Output buffer accumulation ----

TEST(WsEndpointEncodeFrame, AppendsToExistingOutputBuffer) {
  SliceBuffer output;
  // Put some pre-existing data in the output buffer.
  output.Append(Slice::FromCopiedString("PREFIX"));
  size_t prefix_len = output.Length();

  SliceBuffer payload = SliceBufferFromString("data");
  WsEndpoint::EncodeFrame(WsOpcode::kBinary, payload, /*masked=*/false,
                          /*masking_key=*/0, &output);

  std::vector<uint8_t> bytes = SliceBufferToBytes(output);
  // Prefix should still be there.
  std::string prefix(bytes.begin(), bytes.begin() + prefix_len);
  EXPECT_EQ(prefix, "PREFIX");

  // The frame follows the prefix.
  auto result = WsFrameHeader::Parse(bytes.data() + prefix_len,
                                     bytes.size() - prefix_len);
  ASSERT_TRUE(result.ok()) << result.status();
  EXPECT_EQ(result->first.opcode, WsOpcode::kBinary);
  EXPECT_EQ(result->first.payload_length, 4u);
}

}  // namespace
}  // namespace websocket
}  // namespace grpc_core

int main(int argc, char** argv) {
  ::testing::InitGoogleTest(&argc, argv);
  return RUN_ALL_TESTS();
}
