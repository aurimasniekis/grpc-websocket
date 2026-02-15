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
// Self-contained gRPC-over-WebSocket client for Emscripten/WebAssembly.
//
// Uses the browser's native WebSocket API via <emscripten/websocket.h>.
// Manually constructs HTTP/2 frames (SETTINGS, HEADERS with HPACK, DATA)
// and gRPC length-prefixed protobuf messages.
//
// This demonstrates that the gRPC WebSocket transport works end-to-end
// between a browser (wasm) client and the native WebSocket gRPC server.
//
// Build: emcc -std=c++17 -O2 ... emscripten_greeter_client.cc -o
// greeter_client.js Test:  Start native server, serve index.html, open in
// browser.

#include <emscripten.h>
#include <emscripten/websocket.h>

#include <cstdint>
#include <cstdio>
#include <cstring>
#include <string>
#include <vector>

// ---------------------------------------------------------------------------
// JavaScript interop
// ---------------------------------------------------------------------------

EM_JS(void, js_log, (const char* msg),
      { console.log('[gRPC-WASM] ' + UTF8ToString(msg)); });

EM_JS(void, js_report_status, (const char* msg), {
  var el = document.getElementById('status');
  if (el) el.textContent = UTF8ToString(msg);
});

EM_JS(void, js_report_result, (const char* msg), {
  var el = document.getElementById('result');
  if (el) el.textContent = UTF8ToString(msg);
  if (typeof onRpcResult == = 'function') onRpcResult(UTF8ToString(msg));
});

// ---------------------------------------------------------------------------
// HTTP/2 frame helpers
// ---------------------------------------------------------------------------

static constexpr uint8_t kFrameTypeData = 0x00;
static constexpr uint8_t kFrameTypeHeaders = 0x01;
static constexpr uint8_t kFrameTypeSettings = 0x04;
static constexpr uint8_t kFrameTypePing = 0x06;
static constexpr uint8_t kFrameTypeWindowUpdate = 0x08;

static constexpr uint8_t kFlagEndStream = 0x01;
static constexpr uint8_t kFlagAck = 0x01;
static constexpr uint8_t kFlagEndHeaders = 0x04;

static void append_frame_header(std::vector<uint8_t>& buf, uint32_t length,
                                uint8_t type, uint8_t flags,
                                uint32_t stream_id) {
  buf.push_back((length >> 16) & 0xff);
  buf.push_back((length >> 8) & 0xff);
  buf.push_back(length & 0xff);
  buf.push_back(type);
  buf.push_back(flags);
  buf.push_back((stream_id >> 24) & 0x7f);
  buf.push_back((stream_id >> 16) & 0xff);
  buf.push_back((stream_id >> 8) & 0xff);
  buf.push_back(stream_id & 0xff);
}

// ---------------------------------------------------------------------------
// HPACK encoding (minimal, no Huffman, no dynamic table)
// ---------------------------------------------------------------------------

// Indexed Header Field Representation: 1xxxxxxx
static void hpack_indexed(std::vector<uint8_t>& buf, uint8_t index) {
  buf.push_back(0x80 | index);
}

// Encode a 4-bit-prefix integer (for "Literal without Indexing" name index).
static void hpack_encode_int4(std::vector<uint8_t>& buf, uint32_t value) {
  if (value < 15) {
    buf.push_back(static_cast<uint8_t>(value));
  } else {
    buf.push_back(0x0f);
    value -= 15;
    while (value >= 128) {
      buf.push_back(static_cast<uint8_t>((value & 0x7f) | 0x80));
      value >>= 7;
    }
    buf.push_back(static_cast<uint8_t>(value));
  }
}

// Encode a 7-bit-prefix integer (for string lengths).
static void hpack_encode_int7(std::vector<uint8_t>& buf, uint32_t value) {
  if (value < 127) {
    buf.push_back(static_cast<uint8_t>(value));
  } else {
    buf.push_back(0x7f);
    value -= 127;
    while (value >= 128) {
      buf.push_back(static_cast<uint8_t>((value & 0x7f) | 0x80));
      value >>= 7;
    }
    buf.push_back(static_cast<uint8_t>(value));
  }
}

static void hpack_encode_string(std::vector<uint8_t>& buf,
                                const std::string& s) {
  hpack_encode_int7(buf, s.size());
  buf.insert(buf.end(), s.begin(), s.end());
}

// Literal Header Field without Indexing -- Indexed Name
// Format: 0000xxxx (4-bit name index) + value
static void hpack_literal_indexed_name(std::vector<uint8_t>& buf,
                                       uint32_t name_index,
                                       const std::string& value) {
  hpack_encode_int4(buf, name_index);
  hpack_encode_string(buf, value);
}

// Literal Header Field without Indexing -- New Name
// Format: 00000000 + name + value
static void hpack_literal_new_name(std::vector<uint8_t>& buf,
                                   const std::string& name,
                                   const std::string& value) {
  buf.push_back(0x00);
  hpack_encode_string(buf, name);
  hpack_encode_string(buf, value);
}

// ---------------------------------------------------------------------------
// Protobuf helpers (manual encoding for helloworld.proto)
// ---------------------------------------------------------------------------

// Encode HelloRequest { string name = 1; }
static std::vector<uint8_t> encode_hello_request(const std::string& name) {
  std::vector<uint8_t> proto;
  if (!name.empty()) {
    proto.push_back(0x0a);  // field 1, wire type 2 (length-delimited)
    // Varint-encode the length (supports up to 16383 bytes).
    uint32_t len = name.size();
    if (len < 128) {
      proto.push_back(static_cast<uint8_t>(len));
    } else {
      proto.push_back(static_cast<uint8_t>((len & 0x7f) | 0x80));
      proto.push_back(static_cast<uint8_t>(len >> 7));
    }
    proto.insert(proto.end(), name.begin(), name.end());
  }
  return proto;
}

// Decode HelloReply { string message = 1; }
static std::string decode_hello_reply(const uint8_t* data, size_t len) {
  size_t pos = 0;
  while (pos < len) {
    if (pos >= len) break;
    uint8_t tag = data[pos++];
    uint8_t field_number = tag >> 3;
    uint8_t wire_type = tag & 0x07;

    if (wire_type == 2) {  // length-delimited
      if (pos >= len) break;
      uint32_t str_len = 0;
      uint32_t shift = 0;
      while (pos < len) {
        uint8_t b = data[pos++];
        str_len |= (b & 0x7f) << shift;
        shift += 7;
        if (!(b & 0x80)) break;
      }
      if (field_number == 1 && pos + str_len <= len) {
        return std::string(reinterpret_cast<const char*>(data + pos), str_len);
      }
      pos += str_len;
    } else if (wire_type == 0) {  // varint
      while (pos < len && (data[pos++] & 0x80)) {
      }
    } else {
      break;  // Unknown wire type
    }
  }
  return "";
}

// ---------------------------------------------------------------------------
// Frame construction
// ---------------------------------------------------------------------------

static std::vector<uint8_t> make_settings_frame() {
  // Send ENABLE_PUSH=0, INITIAL_WINDOW_SIZE=65535
  std::vector<uint8_t> frame;
  // Payload: 2 settings * 6 bytes = 12 bytes
  append_frame_header(frame, 12, kFrameTypeSettings, 0, 0);
  // SETTINGS_ENABLE_PUSH (0x2) = 0
  frame.push_back(0x00);
  frame.push_back(0x02);
  frame.push_back(0x00);
  frame.push_back(0x00);
  frame.push_back(0x00);
  frame.push_back(0x00);
  // SETTINGS_INITIAL_WINDOW_SIZE (0x4) = 65535
  frame.push_back(0x00);
  frame.push_back(0x04);
  frame.push_back(0x00);
  frame.push_back(0x00);
  frame.push_back(0xff);
  frame.push_back(0xff);
  return frame;
}

static std::vector<uint8_t> make_settings_ack() {
  std::vector<uint8_t> frame;
  append_frame_header(frame, 0, kFrameTypeSettings, kFlagAck, 0);
  return frame;
}

static std::vector<uint8_t> make_ping_ack(const uint8_t* opaque_data) {
  std::vector<uint8_t> frame;
  append_frame_header(frame, 8, kFrameTypePing, kFlagAck, 0);
  frame.insert(frame.end(), opaque_data, opaque_data + 8);
  return frame;
}

static std::vector<uint8_t> make_window_update(uint32_t stream_id,
                                               uint32_t increment) {
  std::vector<uint8_t> frame;
  append_frame_header(frame, 4, kFrameTypeWindowUpdate, 0, stream_id);
  frame.push_back((increment >> 24) & 0x7f);
  frame.push_back((increment >> 16) & 0xff);
  frame.push_back((increment >> 8) & 0xff);
  frame.push_back(increment & 0xff);
  return frame;
}

static std::vector<uint8_t> make_headers_frame(const std::string& authority,
                                               const std::string& path) {
  // HPACK-encode the gRPC request headers.
  std::vector<uint8_t> hpack;

  // Pseudo-headers (must come first)
  hpack_indexed(hpack, 3);  // :method POST (static table index 3)
  hpack_indexed(hpack, 6);  // :scheme http (static table index 6)
  hpack_literal_indexed_name(hpack, 4, path);       // :path
  hpack_literal_indexed_name(hpack, 1, authority);  // :authority

  // Regular headers
  hpack_literal_indexed_name(hpack, 31, "application/grpc");  // content-type
  hpack_literal_new_name(hpack, "te", "trailers");
  hpack_literal_new_name(hpack, "grpc-encoding", "identity");

  // Build the HEADERS frame (END_HEADERS but NOT END_STREAM — DATA follows).
  std::vector<uint8_t> frame;
  append_frame_header(frame, hpack.size(), kFrameTypeHeaders, kFlagEndHeaders,
                      1);
  frame.insert(frame.end(), hpack.begin(), hpack.end());
  return frame;
}

static std::vector<uint8_t> make_data_frame(const std::string& name) {
  // Protobuf-encode HelloRequest.
  std::vector<uint8_t> proto = encode_hello_request(name);

  // gRPC length-prefixed message: 1-byte compressed flag + 4-byte length.
  std::vector<uint8_t> grpc_msg;
  grpc_msg.push_back(0x00);  // not compressed
  uint32_t msg_len = proto.size();
  grpc_msg.push_back((msg_len >> 24) & 0xff);
  grpc_msg.push_back((msg_len >> 16) & 0xff);
  grpc_msg.push_back((msg_len >> 8) & 0xff);
  grpc_msg.push_back(msg_len & 0xff);
  grpc_msg.insert(grpc_msg.end(), proto.begin(), proto.end());

  // Build the DATA frame (END_STREAM — last frame from client).
  std::vector<uint8_t> frame;
  append_frame_header(frame, grpc_msg.size(), kFrameTypeData, kFlagEndStream,
                      1);
  frame.insert(frame.end(), grpc_msg.begin(), grpc_msg.end());
  return frame;
}

// ---------------------------------------------------------------------------
// Global RPC state
// ---------------------------------------------------------------------------

struct RpcState {
  EMSCRIPTEN_WEBSOCKET_T ws = 0;
  std::string name;
  std::string authority;
  bool rpc_sent = false;
  bool rpc_done = false;
  std::string reply;
};

static RpcState g_state;

// ---------------------------------------------------------------------------
// WebSocket callbacks
// ---------------------------------------------------------------------------

static EM_BOOL on_open(int /*event_type*/,
                       const EmscriptenWebSocketOpenEvent* /*event*/,
                       void* /*user_data*/) {
  js_log("WebSocket connected, sending SETTINGS");
  js_report_status("Connected. Sending HTTP/2 SETTINGS...");

  // Send our SETTINGS frame immediately.
  auto settings = make_settings_frame();
  emscripten_websocket_send_binary(g_state.ws, settings.data(),
                                   settings.size());
  return EM_TRUE;
}

static EM_BOOL on_message(int /*event_type*/,
                          const EmscriptenWebSocketMessageEvent* event,
                          void* /*user_data*/) {
  if (event->isText || event->numBytes == 0) return EM_TRUE;

  const auto* data = static_cast<const uint8_t*>(event->data);
  size_t len = event->numBytes;
  size_t pos = 0;

  // Parse concatenated HTTP/2 frames from this WebSocket message.
  while (pos + 9 <= len) {
    uint32_t frame_len = (uint32_t(data[pos]) << 16) |
                         (uint32_t(data[pos + 1]) << 8) |
                         uint32_t(data[pos + 2]);
    uint8_t type = data[pos + 3];
    uint8_t flags = data[pos + 4];
    uint32_t stream_id = ((uint32_t(data[pos + 5]) & 0x7f) << 24) |
                         (uint32_t(data[pos + 6]) << 16) |
                         (uint32_t(data[pos + 7]) << 8) |
                         uint32_t(data[pos + 8]);
    pos += 9;

    if (pos + frame_len > len) {
      char msg[128];
      snprintf(msg, sizeof(msg), "Truncated frame: need %u bytes, have %zu",
               frame_len, len - pos);
      js_log(msg);
      break;
    }

    const uint8_t* payload = data + pos;

    switch (type) {
      case kFrameTypeSettings: {
        if (flags & kFlagAck) {
          js_log("Received SETTINGS ACK");
        } else {
          char msg[128];
          snprintf(msg, sizeof(msg), "Received SETTINGS (%u bytes payload)",
                   frame_len);
          js_log(msg);

          // ACK the server's SETTINGS.
          auto ack = make_settings_ack();
          emscripten_websocket_send_binary(g_state.ws, ack.data(), ack.size());

          // Send the RPC once we've seen the server's SETTINGS.
          if (!g_state.rpc_sent) {
            g_state.rpc_sent = true;
            js_log("Sending HEADERS + DATA (SayHello RPC)");
            js_report_status("Sending RPC...");

            auto headers = make_headers_frame(g_state.authority,
                                              "/helloworld.Greeter/SayHello");
            auto data_frame = make_data_frame(g_state.name);

            emscripten_websocket_send_binary(g_state.ws, headers.data(),
                                             headers.size());
            emscripten_websocket_send_binary(g_state.ws, data_frame.data(),
                                             data_frame.size());
          }
        }
        break;
      }

      case kFrameTypeData: {
        char msg[128];
        snprintf(msg, sizeof(msg),
                 "Received DATA (stream=%u, len=%u, flags=0x%02x)", stream_id,
                 frame_len, flags);
        js_log(msg);

        if (stream_id == 1 && frame_len >= 5) {
          // Parse gRPC length-prefixed message.
          // Skip 5-byte prefix: 1 compressed flag + 4 length bytes.
          uint32_t grpc_msg_len =
              (uint32_t(payload[1]) << 24) | (uint32_t(payload[2]) << 16) |
              (uint32_t(payload[3]) << 8) | uint32_t(payload[4]);
          if (5 + grpc_msg_len <= frame_len) {
            g_state.reply = decode_hello_reply(payload + 5, grpc_msg_len);
            char rmsg[256];
            snprintf(rmsg, sizeof(rmsg), "Decoded reply: %s",
                     g_state.reply.c_str());
            js_log(rmsg);
          }

          // Send WINDOW_UPDATE to acknowledge consumed data.
          if (frame_len > 0) {
            auto wu0 = make_window_update(0, frame_len);
            auto wu1 = make_window_update(1, frame_len);
            emscripten_websocket_send_binary(g_state.ws, wu0.data(),
                                             wu0.size());
            emscripten_websocket_send_binary(g_state.ws, wu1.data(),
                                             wu1.size());
          }
        }
        break;
      }

      case kFrameTypeHeaders: {
        char msg[128];
        snprintf(msg, sizeof(msg), "Received HEADERS (stream=%u, flags=0x%02x)",
                 stream_id, flags);
        js_log(msg);

        // If END_STREAM is set, this is trailers -> RPC is complete.
        if (stream_id == 1 && (flags & kFlagEndStream)) {
          g_state.rpc_done = true;
          js_log("RPC complete!");

          std::string result_msg;
          if (!g_state.reply.empty()) {
            result_msg = "Greeter received: " + g_state.reply;
          } else {
            result_msg = "RPC completed but no reply data received";
          }
          js_report_status("RPC complete.");
          js_report_result(result_msg.c_str());

          // Close the WebSocket gracefully.
          emscripten_websocket_close(g_state.ws, 1000, "RPC done");
        }
        break;
      }

      case kFrameTypePing: {
        if (!(flags & kFlagAck)) {
          js_log("Received PING, sending PONG");
          auto pong = make_ping_ack(payload);
          emscripten_websocket_send_binary(g_state.ws, pong.data(),
                                           pong.size());
        }
        break;
      }

      case kFrameTypeWindowUpdate:
        // Ignore flow control for this demo.
        break;

      default: {
        char msg[64];
        snprintf(msg, sizeof(msg), "Received frame type=0x%02x len=%u", type,
                 frame_len);
        js_log(msg);
        break;
      }
    }

    pos += frame_len;
  }

  return EM_TRUE;
}

static EM_BOOL on_error(int /*event_type*/,
                        const EmscriptenWebSocketErrorEvent* /*event*/,
                        void* /*user_data*/) {
  js_log("WebSocket error!");
  js_report_status("WebSocket error. Is the server running?");
  return EM_TRUE;
}

static EM_BOOL on_close(int /*event_type*/,
                        const EmscriptenWebSocketCloseEvent* event,
                        void* /*user_data*/) {
  char msg[256];
  snprintf(msg, sizeof(msg), "WebSocket closed: code=%d reason=%s", event->code,
           event->reason);
  js_log(msg);
  if (!g_state.rpc_done) {
    js_report_status("WebSocket closed before RPC completed.");
  }
  return EM_TRUE;
}

// ---------------------------------------------------------------------------
// Exported function: called from JavaScript to initiate an RPC
// ---------------------------------------------------------------------------

extern "C" {

EMSCRIPTEN_KEEPALIVE
void do_rpc(const char* ws_url, const char* name) {
  // If a previous WebSocket is still open, close it.
  if (g_state.ws > 0) {
    emscripten_websocket_close(g_state.ws, 1000, "new RPC");
    emscripten_websocket_delete(g_state.ws);
  }

  // Reset state.
  g_state = RpcState{};
  g_state.name = name;

  // Extract authority from ws://host:port URL.
  std::string url(ws_url);
  size_t scheme_end = url.find("://");
  if (scheme_end != std::string::npos) {
    g_state.authority = url.substr(scheme_end + 3);
  } else {
    g_state.authority = url;
  }
  // Remove trailing slash if any.
  if (!g_state.authority.empty() && g_state.authority.back() == '/') {
    g_state.authority.pop_back();
  }

  char msg[256];
  snprintf(msg, sizeof(msg), "Connecting to %s (authority=%s, name=%s)", ws_url,
           g_state.authority.c_str(), name);
  js_log(msg);
  js_report_status("Connecting...");

  // Create WebSocket with "grpc" subprotocol.
  EmscriptenWebSocketCreateAttributes attrs;
  attrs.url = ws_url;
  attrs.protocols = "grpc";
  attrs.createOnMainThread = EM_TRUE;

  g_state.ws = emscripten_websocket_new(&attrs);
  if (g_state.ws <= 0) {
    js_log("Failed to create WebSocket!");
    js_report_status("Failed to create WebSocket.");
    return;
  }

  emscripten_websocket_set_onopen_callback(g_state.ws, nullptr, on_open);
  emscripten_websocket_set_onmessage_callback(g_state.ws, nullptr, on_message);
  emscripten_websocket_set_onerror_callback(g_state.ws, nullptr, on_error);
  emscripten_websocket_set_onclose_callback(g_state.ws, nullptr, on_close);
}

}  // extern "C"

// ---------------------------------------------------------------------------
// main() — just prints a ready message; RPCs are triggered from JavaScript
// ---------------------------------------------------------------------------

int main() {
  printf("[gRPC-WASM] Module loaded. Call do_rpc() from JavaScript.\n");
  js_report_status("WASM module loaded. Ready.");
  return 0;
}
