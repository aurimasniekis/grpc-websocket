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

#include <openssl/evp.h>
#include <openssl/rand.h>

#include <cstring>

#include "src/core/ext/transport/chttp2/transport/bin_encoder.h"
#include "src/core/lib/slice/slice.h"
#include "src/core/util/http_client/parser.h"
#include "absl/strings/match.h"
#include "absl/strings/str_cat.h"

namespace grpc_core {
namespace websocket {

namespace {

// The magic GUID string from RFC 6455 Section 4.2.2.
constexpr absl::string_view kWebSocketGuid =
    "258EAFA5-E914-47DA-95CA-C5AB0DC85B11";

// Simple base64 encoding for the 16-byte random key and SHA-1 digest.
std::string Base64Encode(const uint8_t* data, size_t len) {
  static const char kBase64Chars[] =
      "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
  std::string result;
  result.reserve(((len + 2) / 3) * 4);
  for (size_t i = 0; i < len; i += 3) {
    uint32_t triple = static_cast<uint32_t>(data[i]) << 16;
    if (i + 1 < len) triple |= static_cast<uint32_t>(data[i + 1]) << 8;
    if (i + 2 < len) triple |= static_cast<uint32_t>(data[i + 2]);
    result.push_back(kBase64Chars[(triple >> 18) & 0x3F]);
    result.push_back(kBase64Chars[(triple >> 12) & 0x3F]);
    result.push_back((i + 1 < len) ? kBase64Chars[(triple >> 6) & 0x3F] : '=');
    result.push_back((i + 2 < len) ? kBase64Chars[triple & 0x3F] : '=');
  }
  return result;
}

}  // namespace

std::string GenerateWebSocketKey() {
  // Generate 16 random bytes and base64-encode them.
  uint8_t random_bytes[16];
  // Use OpenSSL RAND to get cryptographically random bytes.
  RAND_bytes(random_bytes, sizeof(random_bytes));
  return Base64Encode(random_bytes, sizeof(random_bytes));
}

std::string ComputeWebSocketAccept(absl::string_view key) {
  // Concatenate key + GUID.
  std::string input = absl::StrCat(key, kWebSocketGuid);

  // SHA-1 hash.
  uint8_t sha1_digest[EVP_MAX_MD_SIZE];
  unsigned int digest_len = 0;
  EVP_Digest(input.data(), input.size(), sha1_digest, &digest_len, EVP_sha1(),
             nullptr);

  // Base64 encode the SHA-1 digest.
  return Base64Encode(sha1_digest, digest_len);
}

SliceBuffer FormatClientUpgradeRequest(absl::string_view host,
                                       absl::string_view path,
                                       absl::string_view key) {
  std::string request = absl::StrCat(
      "GET ", path, " HTTP/1.1\r\n", "Host: ", host, "\r\n",
      "Upgrade: websocket\r\n", "Connection: Upgrade\r\n",
      "Sec-WebSocket-Key: ", key, "\r\n", "Sec-WebSocket-Version: 13\r\n",
      "Sec-WebSocket-Protocol: grpc\r\n", "\r\n");
  SliceBuffer buf;
  buf.Append(Slice::FromCopiedString(request));
  return buf;
}

absl::Status ValidateServerUpgradeResponse(absl::string_view response,
                                           absl::string_view expected_accept,
                                           size_t* out_bytes_consumed) {
  // Find the end of the HTTP response headers.
  auto header_end = response.find("\r\n\r\n");
  if (header_end == absl::string_view::npos) {
    return absl::InvalidArgumentError("Incomplete HTTP response");
  }
  size_t total_consumed = header_end + 4;

  // Use grpc_http_parser to parse the response.
  grpc_http_parser parser;
  grpc_http_response http_response;
  memset(&http_response, 0, sizeof(http_response));
  grpc_http_parser_init(&parser, GRPC_HTTP_RESPONSE, &http_response);

  grpc_slice slice =
      grpc_slice_from_copied_buffer(response.data(), total_consumed);
  grpc_error_handle error = grpc_http_parser_parse(&parser, slice, nullptr);
  grpc_slice_unref(slice);

  if (!error.ok()) {
    grpc_http_parser_destroy(&parser);
    grpc_http_response_destroy(&http_response);
    return absl::InvalidArgumentError(
        absl::StrCat("Failed to parse HTTP response: ", StatusToString(error)));
  }

  error = grpc_http_parser_eof(&parser);
  if (!error.ok()) {
    grpc_http_parser_destroy(&parser);
    grpc_http_response_destroy(&http_response);
    return absl::InvalidArgumentError("Incomplete HTTP response at EOF");
  }

  // Validate status code.
  if (http_response.status != 101) {
    grpc_http_parser_destroy(&parser);
    grpc_http_response_destroy(&http_response);
    return absl::InvalidArgumentError(
        absl::StrCat("Expected HTTP 101, got ", http_response.status));
  }

  // Check required headers.
  bool found_upgrade = false;
  bool found_connection = false;
  bool found_accept = false;
  bool found_protocol = false;

  for (size_t i = 0; i < http_response.hdr_count; i++) {
    absl::string_view name(http_response.hdrs[i].key);
    absl::string_view value(http_response.hdrs[i].value);

    if (absl::EqualsIgnoreCase(name, "upgrade")) {
      if (!absl::EqualsIgnoreCase(value, "websocket")) {
        grpc_http_parser_destroy(&parser);
        grpc_http_response_destroy(&http_response);
        return absl::InvalidArgumentError(
            absl::StrCat("Invalid Upgrade header: ", value));
      }
      found_upgrade = true;
    } else if (absl::EqualsIgnoreCase(name, "connection")) {
      if (!absl::EqualsIgnoreCase(value, "upgrade")) {
        grpc_http_parser_destroy(&parser);
        grpc_http_response_destroy(&http_response);
        return absl::InvalidArgumentError(
            absl::StrCat("Invalid Connection header: ", value));
      }
      found_connection = true;
    } else if (absl::EqualsIgnoreCase(name, "sec-websocket-accept")) {
      if (value != expected_accept) {
        grpc_http_parser_destroy(&parser);
        grpc_http_response_destroy(&http_response);
        return absl::InvalidArgumentError(
            absl::StrCat("Sec-WebSocket-Accept mismatch: got ", value,
                         " expected ", expected_accept));
      }
      found_accept = true;
    } else if (absl::EqualsIgnoreCase(name, "sec-websocket-protocol")) {
      if (!absl::EqualsIgnoreCase(value, "grpc")) {
        grpc_http_parser_destroy(&parser);
        grpc_http_response_destroy(&http_response);
        return absl::InvalidArgumentError(
            absl::StrCat("Invalid Sec-WebSocket-Protocol: ", value));
      }
      found_protocol = true;
    }
  }

  grpc_http_parser_destroy(&parser);
  grpc_http_response_destroy(&http_response);

  if (!found_upgrade) {
    return absl::InvalidArgumentError("Missing Upgrade header");
  }
  if (!found_connection) {
    return absl::InvalidArgumentError("Missing Connection header");
  }
  if (!found_accept) {
    return absl::InvalidArgumentError("Missing Sec-WebSocket-Accept header");
  }
  if (!found_protocol) {
    return absl::InvalidArgumentError(
        "Missing Sec-WebSocket-Protocol header in server response");
  }

  *out_bytes_consumed = total_consumed;
  return absl::OkStatus();
}

SliceBuffer FormatServerUpgradeResponse(absl::string_view accept_key) {
  std::string response = absl::StrCat(
      "HTTP/1.1 101 Switching Protocols\r\n", "Upgrade: websocket\r\n",
      "Connection: Upgrade\r\n", "Sec-WebSocket-Accept: ", accept_key, "\r\n",
      "Sec-WebSocket-Protocol: grpc\r\n", "\r\n");
  SliceBuffer buf;
  buf.Append(Slice::FromCopiedString(response));
  return buf;
}

absl::Status ParseClientUpgradeRequest(absl::string_view request,
                                       std::string* out_accept_key,
                                       size_t* out_bytes_consumed) {
  // Find the end of the HTTP request headers.
  auto header_end = request.find("\r\n\r\n");
  if (header_end == absl::string_view::npos) {
    return absl::InvalidArgumentError("Incomplete HTTP request");
  }
  size_t total_consumed = header_end + 4;

  // Use grpc_http_parser to parse the request.
  grpc_http_parser parser;
  grpc_http_request http_request;
  memset(&http_request, 0, sizeof(http_request));
  grpc_http_parser_init(&parser, GRPC_HTTP_REQUEST, &http_request);

  grpc_slice slice =
      grpc_slice_from_copied_buffer(request.data(), total_consumed);
  grpc_error_handle error = grpc_http_parser_parse(&parser, slice, nullptr);
  grpc_slice_unref(slice);

  if (!error.ok()) {
    grpc_http_parser_destroy(&parser);
    grpc_http_request_destroy(&http_request);
    return absl::InvalidArgumentError(
        absl::StrCat("Failed to parse HTTP request: ", StatusToString(error)));
  }

  error = grpc_http_parser_eof(&parser);
  if (!error.ok()) {
    grpc_http_parser_destroy(&parser);
    grpc_http_request_destroy(&http_request);
    return absl::InvalidArgumentError("Incomplete HTTP request at EOF");
  }

  // Validate the request.
  bool found_upgrade = false;
  bool found_connection = false;
  bool found_version = false;
  std::string ws_key;

  for (size_t i = 0; i < http_request.hdr_count; i++) {
    absl::string_view name(http_request.hdrs[i].key);
    absl::string_view value(http_request.hdrs[i].value);

    if (absl::EqualsIgnoreCase(name, "upgrade")) {
      if (!absl::EqualsIgnoreCase(value, "websocket")) {
        grpc_http_parser_destroy(&parser);
        grpc_http_request_destroy(&http_request);
        return absl::InvalidArgumentError(
            absl::StrCat("Invalid Upgrade header: ", value));
      }
      found_upgrade = true;
    } else if (absl::EqualsIgnoreCase(name, "connection")) {
      if (!absl::EqualsIgnoreCase(value, "upgrade")) {
        grpc_http_parser_destroy(&parser);
        grpc_http_request_destroy(&http_request);
        return absl::InvalidArgumentError(
            absl::StrCat("Invalid Connection header: ", value));
      }
      found_connection = true;
    } else if (absl::EqualsIgnoreCase(name, "sec-websocket-key")) {
      ws_key = std::string(value);
    } else if (absl::EqualsIgnoreCase(name, "sec-websocket-version")) {
      if (value != "13") {
        grpc_http_parser_destroy(&parser);
        grpc_http_request_destroy(&http_request);
        return absl::InvalidArgumentError(
            absl::StrCat("Unsupported WebSocket version: ", value));
      }
      found_version = true;
    }
  }

  grpc_http_parser_destroy(&parser);
  grpc_http_request_destroy(&http_request);

  if (!found_upgrade) {
    return absl::InvalidArgumentError("Missing Upgrade header");
  }
  if (!found_connection) {
    return absl::InvalidArgumentError("Missing Connection header");
  }
  if (ws_key.empty()) {
    return absl::InvalidArgumentError("Missing Sec-WebSocket-Key header");
  }
  if (!found_version) {
    return absl::InvalidArgumentError("Missing Sec-WebSocket-Version header");
  }

  *out_accept_key = ComputeWebSocketAccept(ws_key);
  *out_bytes_consumed = total_consumed;
  return absl::OkStatus();
}

SliceBuffer FormatHttpErrorResponse(int status_code, absl::string_view reason,
                                    absl::string_view body) {
  std::string response = absl::StrCat(
      "HTTP/1.1 ", status_code, " ", reason, "\r\n",
      "Content-Type: text/plain\r\n", "Content-Length: ", body.size(), "\r\n",
      "Upgrade: websocket\r\n", "Connection: Upgrade\r\n", "\r\n", body);
  SliceBuffer buf;
  buf.Append(Slice::FromCopiedString(response));
  return buf;
}

}  // namespace websocket
}  // namespace grpc_core
