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

#include <cstdint>
#include <cstring>
#include <vector>

#include "gtest/gtest.h"

namespace grpc_core {
namespace websocket {
namespace {

// ---------------------------------------------------------------------------
// Helper: Serialize a header into a vector and return it.
// ---------------------------------------------------------------------------
std::vector<uint8_t> SerializeHeader(const WsFrameHeader& header) {
  std::vector<uint8_t> buf(header.SerializedSize());
  header.Serialize(buf.data());
  return buf;
}

// ---------------------------------------------------------------------------
// Helper: Round-trip a header through Serialize then Parse, returning the
// parsed header. Asserts that Parse succeeds and consumes exactly the
// expected number of bytes.
// ---------------------------------------------------------------------------
WsFrameHeader RoundTrip(const WsFrameHeader& original) {
  std::vector<uint8_t> buf = SerializeHeader(original);
  auto result = WsFrameHeader::Parse(buf.data(), buf.size());
  EXPECT_TRUE(result.ok()) << result.status();
  EXPECT_EQ(result->second, buf.size());
  return result->first;
}

// ===================================================================
// 1. Serialize + Parse round-trip tests
// ===================================================================

TEST(WsFrameCodecTest, RoundTripSmallUnmaskedBinaryFrame) {
  WsFrameHeader original;
  original.fin = true;
  original.opcode = WsOpcode::kBinary;
  original.masked = false;
  original.payload_length = 100;

  WsFrameHeader parsed = RoundTrip(original);
  EXPECT_TRUE(parsed.fin);
  EXPECT_EQ(parsed.opcode, WsOpcode::kBinary);
  EXPECT_FALSE(parsed.masked);
  EXPECT_EQ(parsed.payload_length, 100u);
}

TEST(WsFrameCodecTest, RoundTripMediumUnmaskedFrame) {
  WsFrameHeader original;
  original.fin = true;
  original.opcode = WsOpcode::kBinary;
  original.masked = false;
  original.payload_length = 300;  // Uses 16-bit extended length.

  WsFrameHeader parsed = RoundTrip(original);
  EXPECT_TRUE(parsed.fin);
  EXPECT_EQ(parsed.opcode, WsOpcode::kBinary);
  EXPECT_FALSE(parsed.masked);
  EXPECT_EQ(parsed.payload_length, 300u);
}

TEST(WsFrameCodecTest, RoundTripLargeUnmaskedFrame) {
  WsFrameHeader original;
  original.fin = true;
  original.opcode = WsOpcode::kBinary;
  original.masked = false;
  original.payload_length = 100000;  // Uses 64-bit extended length.

  WsFrameHeader parsed = RoundTrip(original);
  EXPECT_TRUE(parsed.fin);
  EXPECT_EQ(parsed.opcode, WsOpcode::kBinary);
  EXPECT_FALSE(parsed.masked);
  EXPECT_EQ(parsed.payload_length, 100000u);
}

TEST(WsFrameCodecTest, RoundTripMaskedBinaryFrame) {
  WsFrameHeader original;
  original.fin = true;
  original.opcode = WsOpcode::kBinary;
  original.masked = true;
  original.payload_length = 50;
  original.masking_key = 0xDEADBEEF;

  WsFrameHeader parsed = RoundTrip(original);
  EXPECT_TRUE(parsed.fin);
  EXPECT_EQ(parsed.opcode, WsOpcode::kBinary);
  EXPECT_TRUE(parsed.masked);
  EXPECT_EQ(parsed.payload_length, 50u);
  EXPECT_EQ(parsed.masking_key, 0xDEADBEEF);
}

TEST(WsFrameCodecTest, RoundTripTextFrame) {
  WsFrameHeader original;
  original.fin = true;
  original.opcode = WsOpcode::kText;
  original.masked = false;
  original.payload_length = 42;

  WsFrameHeader parsed = RoundTrip(original);
  EXPECT_EQ(parsed.opcode, WsOpcode::kText);
  EXPECT_EQ(parsed.payload_length, 42u);
}

TEST(WsFrameCodecTest, RoundTripCloseFrame) {
  WsFrameHeader original;
  original.fin = true;
  original.opcode = WsOpcode::kClose;
  original.masked = false;
  original.payload_length = 2;  // Status code only.

  WsFrameHeader parsed = RoundTrip(original);
  EXPECT_TRUE(parsed.fin);
  EXPECT_EQ(parsed.opcode, WsOpcode::kClose);
  EXPECT_EQ(parsed.payload_length, 2u);
}

TEST(WsFrameCodecTest, RoundTripPingFrame) {
  WsFrameHeader original;
  original.fin = true;
  original.opcode = WsOpcode::kPing;
  original.masked = false;
  original.payload_length = 5;

  WsFrameHeader parsed = RoundTrip(original);
  EXPECT_TRUE(parsed.fin);
  EXPECT_EQ(parsed.opcode, WsOpcode::kPing);
  EXPECT_EQ(parsed.payload_length, 5u);
}

TEST(WsFrameCodecTest, RoundTripPongFrame) {
  WsFrameHeader original;
  original.fin = true;
  original.opcode = WsOpcode::kPong;
  original.masked = false;
  original.payload_length = 5;

  WsFrameHeader parsed = RoundTrip(original);
  EXPECT_TRUE(parsed.fin);
  EXPECT_EQ(parsed.opcode, WsOpcode::kPong);
  EXPECT_EQ(parsed.payload_length, 5u);
}

TEST(WsFrameCodecTest, RoundTripContinuationFrame) {
  WsFrameHeader original;
  original.fin = false;
  original.opcode = WsOpcode::kContinuation;
  original.masked = false;
  original.payload_length = 64;

  WsFrameHeader parsed = RoundTrip(original);
  EXPECT_FALSE(parsed.fin);
  EXPECT_EQ(parsed.opcode, WsOpcode::kContinuation);
  EXPECT_EQ(parsed.payload_length, 64u);
}

TEST(WsFrameCodecTest, RoundTripFinFalseFragmentedFrame) {
  WsFrameHeader original;
  original.fin = false;
  original.opcode = WsOpcode::kBinary;
  original.masked = false;
  original.payload_length = 1024;

  WsFrameHeader parsed = RoundTrip(original);
  EXPECT_FALSE(parsed.fin);
  EXPECT_EQ(parsed.opcode, WsOpcode::kBinary);
  EXPECT_EQ(parsed.payload_length, 1024u);
}

// Boundary value: payload_length = 125 (max for 7-bit encoding).
TEST(WsFrameCodecTest, RoundTripPayloadLength125) {
  WsFrameHeader original;
  original.fin = true;
  original.opcode = WsOpcode::kBinary;
  original.masked = false;
  original.payload_length = 125;

  WsFrameHeader parsed = RoundTrip(original);
  EXPECT_EQ(parsed.payload_length, 125u);
  EXPECT_EQ(original.SerializedSize(), 2u);
}

// Boundary value: payload_length = 126 (first value requiring 16-bit ext).
TEST(WsFrameCodecTest, RoundTripPayloadLength126) {
  WsFrameHeader original;
  original.fin = true;
  original.opcode = WsOpcode::kBinary;
  original.masked = false;
  original.payload_length = 126;

  WsFrameHeader parsed = RoundTrip(original);
  EXPECT_EQ(parsed.payload_length, 126u);
  EXPECT_EQ(original.SerializedSize(), 4u);
}

// Boundary value: payload_length = 0xFFFF (max for 16-bit encoding).
TEST(WsFrameCodecTest, RoundTripPayloadLength0xFFFF) {
  WsFrameHeader original;
  original.fin = true;
  original.opcode = WsOpcode::kBinary;
  original.masked = false;
  original.payload_length = 0xFFFF;

  WsFrameHeader parsed = RoundTrip(original);
  EXPECT_EQ(parsed.payload_length, 0xFFFFu);
  EXPECT_EQ(original.SerializedSize(), 4u);
}

// Boundary value: payload_length = 0x10000 (first value requiring 64-bit ext).
TEST(WsFrameCodecTest, RoundTripPayloadLength0x10000) {
  WsFrameHeader original;
  original.fin = true;
  original.opcode = WsOpcode::kBinary;
  original.masked = false;
  original.payload_length = 0x10000;

  WsFrameHeader parsed = RoundTrip(original);
  EXPECT_EQ(parsed.payload_length, 0x10000u);
  EXPECT_EQ(original.SerializedSize(), 10u);
}

// Zero payload length.
TEST(WsFrameCodecTest, RoundTripZeroPayloadLength) {
  WsFrameHeader original;
  original.fin = true;
  original.opcode = WsOpcode::kBinary;
  original.masked = false;
  original.payload_length = 0;

  WsFrameHeader parsed = RoundTrip(original);
  EXPECT_EQ(parsed.payload_length, 0u);
}

// Masked frame with medium payload.
TEST(WsFrameCodecTest, RoundTripMaskedMediumFrame) {
  WsFrameHeader original;
  original.fin = true;
  original.opcode = WsOpcode::kBinary;
  original.masked = true;
  original.payload_length = 300;
  original.masking_key = 0x12345678;

  WsFrameHeader parsed = RoundTrip(original);
  EXPECT_TRUE(parsed.masked);
  EXPECT_EQ(parsed.payload_length, 300u);
  EXPECT_EQ(parsed.masking_key, 0x12345678u);
}

// Masked frame with large payload.
TEST(WsFrameCodecTest, RoundTripMaskedLargeFrame) {
  WsFrameHeader original;
  original.fin = true;
  original.opcode = WsOpcode::kBinary;
  original.masked = true;
  original.payload_length = 100000;
  original.masking_key = 0xAABBCCDD;

  WsFrameHeader parsed = RoundTrip(original);
  EXPECT_TRUE(parsed.masked);
  EXPECT_EQ(parsed.payload_length, 100000u);
  EXPECT_EQ(parsed.masking_key, 0xAABBCCDDu);
}

// Parse succeeds when the buffer contains extra trailing bytes.
TEST(WsFrameCodecTest, ParseIgnoresTrailingBytes) {
  WsFrameHeader original;
  original.fin = true;
  original.opcode = WsOpcode::kBinary;
  original.masked = false;
  original.payload_length = 10;

  std::vector<uint8_t> buf = SerializeHeader(original);
  size_t header_size = buf.size();
  // Append some extra bytes to simulate payload data following the header.
  buf.push_back(0xFF);
  buf.push_back(0xFE);
  buf.push_back(0xFD);

  auto result = WsFrameHeader::Parse(buf.data(), buf.size());
  ASSERT_TRUE(result.ok()) << result.status();
  EXPECT_EQ(result->second, header_size);
  EXPECT_EQ(result->first.payload_length, 10u);
}

// ===================================================================
// 2. Parse error cases
// ===================================================================

TEST(WsFrameCodecTest, ParseFailsWithZeroBytes) {
  auto result = WsFrameHeader::Parse(nullptr, 0);
  EXPECT_FALSE(result.ok());
}

TEST(WsFrameCodecTest, ParseFailsWithOneByte) {
  uint8_t data[] = {0x82};
  auto result = WsFrameHeader::Parse(data, 1);
  EXPECT_FALSE(result.ok());
}

TEST(WsFrameCodecTest, ParseFailsBufferTooShortFor16BitLength) {
  // Construct a header that claims 16-bit extended payload length but only
  // provide the first 2 mandatory bytes and 1 of the 2 extended bytes.
  uint8_t data[] = {0x82, 126, 0x01};  // Missing second ext byte.
  auto result = WsFrameHeader::Parse(data, 3);
  EXPECT_FALSE(result.ok());
}

TEST(WsFrameCodecTest, ParseFailsBufferTooShortFor64BitLength) {
  // Construct a header that claims 64-bit extended payload length but only
  // provide 2 mandatory bytes + 4 of the required 8 extended bytes.
  uint8_t data[] = {0x82, 127, 0x00, 0x00, 0x00, 0x00};
  auto result = WsFrameHeader::Parse(data, 6);
  EXPECT_FALSE(result.ok());
}

TEST(WsFrameCodecTest, ParseFailsBufferTooShortForMaskingKey) {
  // Valid small frame, masked, but buffer does not contain the masking key.
  uint8_t data[] = {0x82, 0x85, 0x01, 0x02};  // Need 4 mask bytes, only 2.
  auto result = WsFrameHeader::Parse(data, 4);
  EXPECT_FALSE(result.ok());
}

TEST(WsFrameCodecTest, ParseFailsNonZeroRsvBits) {
  // RSV1 bit set (bit 6 of byte 0).
  uint8_t data[] = {0xC2, 0x00};  // FIN=1, RSV1=1, opcode=2
  auto result = WsFrameHeader::Parse(data, 2);
  EXPECT_FALSE(result.ok());
}

TEST(WsFrameCodecTest, ParseFailsControlFrameFragmented) {
  // Control frame (Close) with FIN=false is invalid per RFC 6455.
  uint8_t data[] = {0x08, 0x00};  // FIN=0, opcode=Close, payload_length=0
  auto result = WsFrameHeader::Parse(data, 2);
  EXPECT_FALSE(result.ok());
}

TEST(WsFrameCodecTest, ParseFailsControlFramePayloadTooLarge) {
  // Control frame (Ping) with payload > 125 bytes is invalid.
  // Use 16-bit extended payload of 200.
  uint8_t data[] = {0x89, 126, 0x00, 200};  // FIN=1, Ping, length=200
  auto result = WsFrameHeader::Parse(data, 4);
  EXPECT_FALSE(result.ok());
}

// ===================================================================
// 3. SerializedSize tests
// ===================================================================

TEST(WsFrameCodecTest, SerializedSizeSmallUnmasked) {
  WsFrameHeader header;
  header.masked = false;
  header.payload_length = 100;
  EXPECT_EQ(header.SerializedSize(), 2u);
}

TEST(WsFrameCodecTest, SerializedSizeMediumUnmasked) {
  WsFrameHeader header;
  header.masked = false;
  header.payload_length = 300;
  EXPECT_EQ(header.SerializedSize(), 4u);  // 2 + 2 (16-bit ext)
}

TEST(WsFrameCodecTest, SerializedSizeLargeUnmasked) {
  WsFrameHeader header;
  header.masked = false;
  header.payload_length = 100000;
  EXPECT_EQ(header.SerializedSize(), 10u);  // 2 + 8 (64-bit ext)
}

TEST(WsFrameCodecTest, SerializedSizeSmallMasked) {
  WsFrameHeader header;
  header.masked = true;
  header.payload_length = 100;
  EXPECT_EQ(header.SerializedSize(), 6u);  // 2 + 4 (mask)
}

TEST(WsFrameCodecTest, SerializedSizeMediumMasked) {
  WsFrameHeader header;
  header.masked = true;
  header.payload_length = 300;
  EXPECT_EQ(header.SerializedSize(), 8u);  // 2 + 2 (16-bit ext) + 4 (mask)
}

TEST(WsFrameCodecTest, SerializedSizeLargeMasked) {
  WsFrameHeader header;
  header.masked = true;
  header.payload_length = 100000;
  EXPECT_EQ(header.SerializedSize(), 14u);  // 2 + 8 (64-bit ext) + 4 (mask)
}

// ===================================================================
// 4. WsMask tests
// ===================================================================

TEST(WsFrameCodecTest, MaskAndUnmaskAreIdentical) {
  // Masking is XOR -- applying the same mask twice recovers the original.
  std::vector<uint8_t> original = {0x48, 0x65, 0x6C, 0x6C,
                                   0x6F, 0x2C, 0x20, 0x57};
  std::vector<uint8_t> data = original;
  uint32_t key = 0x37FA213D;

  WsMask(data.data(), data.size(), key);
  // After masking, data should differ from original.
  EXPECT_NE(data, original);

  // Unmask by applying the same operation.
  WsMask(data.data(), data.size(), key);
  EXPECT_EQ(data, original);
}

TEST(WsFrameCodecTest, MaskWithKnownValues) {
  // Per RFC 6455 Section 5.7, masking is: transformed[i] = original[i] XOR
  // mask[i % 4]. We verify this manually.
  uint32_t key = 0x01020304;
  std::vector<uint8_t> data = {0x10, 0x20, 0x30, 0x40, 0x50};
  WsMask(data.data(), data.size(), key);

  EXPECT_EQ(data[0], 0x10 ^ 0x01);
  EXPECT_EQ(data[1], 0x20 ^ 0x02);
  EXPECT_EQ(data[2], 0x30 ^ 0x03);
  EXPECT_EQ(data[3], 0x40 ^ 0x04);
  EXPECT_EQ(data[4], 0x50 ^ 0x01);  // Wraps around to mask[0].
}

TEST(WsFrameCodecTest, MaskWithOffsetContinuesKeyRotation) {
  // Masking with an offset should continue the masking key rotation from
  // where a prior call left off. This supports chunked/fragmented payloads.
  uint32_t key = 0xAABBCCDD;
  std::vector<uint8_t> data_all = {0x01, 0x02, 0x03, 0x04,
                                   0x05, 0x06, 0x07, 0x08};
  std::vector<uint8_t> data_chunked = data_all;

  // Mask the entire buffer at once.
  WsMask(data_all.data(), data_all.size(), key);

  // Mask in two chunks with offset.
  WsMask(data_chunked.data(), 3, key, 0);
  WsMask(data_chunked.data() + 3, 5, key, 3);

  EXPECT_EQ(data_all, data_chunked);
}

TEST(WsFrameCodecTest, MaskWithOffsetNonZeroStart) {
  // Starting from a non-zero offset should skip into the masking key.
  uint32_t key = 0xAABBCCDD;
  uint8_t mask_bytes[4] = {0xAA, 0xBB, 0xCC, 0xDD};

  std::vector<uint8_t> data = {0x11, 0x22, 0x33};
  WsMask(data.data(), data.size(), key, 2);

  // offset=2 means we start with mask[2]=0xCC, mask[3]=0xDD, mask[0]=0xAA.
  EXPECT_EQ(data[0], 0x11 ^ mask_bytes[2]);
  EXPECT_EQ(data[1], 0x22 ^ mask_bytes[3]);
  EXPECT_EQ(data[2], 0x33 ^ mask_bytes[0]);
}

TEST(WsFrameCodecTest, MaskEmptyDataIsNoop) {
  uint32_t key = 0xDEADBEEF;
  // Should not crash or modify anything.
  WsMask(nullptr, 0, key);
}

TEST(WsFrameCodecTest, MaskSingleByte) {
  uint32_t key = 0xAB000000;
  uint8_t data = 0xFF;
  WsMask(&data, 1, key);
  EXPECT_EQ(data, 0xFF ^ 0xAB);
}

// ===================================================================
// Additional edge cases
// ===================================================================

// Verify that Serialize produces the exact expected byte pattern for a simple
// unmasked binary frame (manual verification against the wire format).
TEST(WsFrameCodecTest, SerializeProducesExpectedBytes) {
  WsFrameHeader header;
  header.fin = true;
  header.opcode = WsOpcode::kBinary;
  header.masked = false;
  header.payload_length = 5;

  std::vector<uint8_t> buf = SerializeHeader(header);
  ASSERT_EQ(buf.size(), 2u);
  // Byte 0: FIN=1 (0x80) | opcode=0x02 => 0x82
  EXPECT_EQ(buf[0], 0x82);
  // Byte 1: MASK=0 | length=5 => 0x05
  EXPECT_EQ(buf[1], 0x05);
}

// Verify wire bytes for a masked text frame with 16-bit length.
TEST(WsFrameCodecTest, SerializeMaskedTextMediumExpectedBytes) {
  WsFrameHeader header;
  header.fin = true;
  header.opcode = WsOpcode::kText;
  header.masked = true;
  header.payload_length = 256;
  header.masking_key = 0x01020304;

  std::vector<uint8_t> buf = SerializeHeader(header);
  ASSERT_EQ(buf.size(), 8u);
  // Byte 0: FIN=1 (0x80) | opcode=0x01 => 0x81
  EXPECT_EQ(buf[0], 0x81);
  // Byte 1: MASK=1 (0x80) | 126 => 0xFE
  EXPECT_EQ(buf[1], 0xFE);
  // Bytes 2-3: payload length 256 in big-endian => 0x01 0x00
  EXPECT_EQ(buf[2], 0x01);
  EXPECT_EQ(buf[3], 0x00);
  // Bytes 4-7: masking key 0x01020304 in big-endian
  EXPECT_EQ(buf[4], 0x01);
  EXPECT_EQ(buf[5], 0x02);
  EXPECT_EQ(buf[6], 0x03);
  EXPECT_EQ(buf[7], 0x04);
}

// Verify default-constructed WsFrameHeader has sensible defaults.
TEST(WsFrameCodecTest, DefaultConstructedHeader) {
  WsFrameHeader header;
  EXPECT_TRUE(header.fin);
  EXPECT_EQ(header.opcode, WsOpcode::kBinary);
  EXPECT_FALSE(header.masked);
  EXPECT_EQ(header.payload_length, 0u);
  EXPECT_EQ(header.masking_key, 0u);
}

// Verify the kWsMaxControlFramePayload constant.
TEST(WsFrameCodecTest, MaxControlFramePayloadConstant) {
  EXPECT_EQ(kWsMaxControlFramePayload, 125u);
}

}  // namespace
}  // namespace websocket
}  // namespace grpc_core

int main(int argc, char** argv) {
  ::testing::InitGoogleTest(&argc, argv);
  return RUN_ALL_TESTS();
}
