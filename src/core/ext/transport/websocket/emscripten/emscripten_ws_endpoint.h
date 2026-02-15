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

#ifndef GRPC_SRC_CORE_EXT_TRANSPORT_WEBSOCKET_EMSCRIPTEN_EMSCRIPTEN_WS_ENDPOINT_H
#define GRPC_SRC_CORE_EXT_TRANSPORT_WEBSOCKET_EMSCRIPTEN_EMSCRIPTEN_WS_ENDPOINT_H

#include <grpc/support/port_platform.h>

#ifdef GPR_EMSCRIPTEN

#include <emscripten/websocket.h>
#include <grpc/event_engine/event_engine.h>
#include <grpc/event_engine/memory_allocator.h>
#include <grpc/event_engine/slice_buffer.h>
#include <pthread.h>

#include <condition_variable>
#include <deque>
#include <memory>
#include <mutex>
#include <string>

#include "absl/functional/any_invocable.h"
#include "absl/status/status.h"
#include "absl/strings/string_view.h"

namespace grpc_core {
namespace websocket {

// EventEngine::Endpoint implementation backed by the browser's native
// WebSocket API via emscripten/websocket.h.
//
// Thread safety: Read()/Write() are called from a gRPC worker pthread,
// while WebSocket callbacks (OnOpen/OnMessage/OnClose/OnError) fire on
// the browser's main thread. A mutex protects shared state; callbacks
// are invoked outside the lock to avoid deadlocks with gRPC re-entry.
class EmscriptenWsEndpoint final
    : public grpc_event_engine::experimental::EventEngine::Endpoint {
 public:
  explicit EmscriptenWsEndpoint(absl::string_view url);
  ~EmscriptenWsEndpoint() override;

  EmscriptenWsEndpoint(const EmscriptenWsEndpoint&) = delete;
  EmscriptenWsEndpoint& operator=(const EmscriptenWsEndpoint&) = delete;

  bool Read(absl::AnyInvocable<void(absl::Status)> on_read,
            grpc_event_engine::experimental::SliceBuffer* buffer,
            grpc_event_engine::experimental::EventEngine::Endpoint::ReadArgs
                args) override;
  bool Write(absl::AnyInvocable<void(absl::Status)> on_writable,
             grpc_event_engine::experimental::SliceBuffer* data,
             grpc_event_engine::experimental::EventEngine::Endpoint::WriteArgs
                 args) override;
  const grpc_event_engine::experimental::EventEngine::ResolvedAddress&
  GetPeerAddress() const override;
  const grpc_event_engine::experimental::EventEngine::ResolvedAddress&
  GetLocalAddress() const override;
  std::shared_ptr<
      grpc_event_engine::experimental::EventEngine::Endpoint::TelemetryInfo>
  GetTelemetryInfo() const override;

  bool IsConnected() const { return connected_; }

  // Blocks the calling thread until the WebSocket is connected, an error
  // occurs, or the timeout expires. Returns true if connected.
  // Safe to call from a worker pthread (the main thread processes WS events).
  bool WaitForConnection(int timeout_ms);

 private:
  static EM_BOOL OnOpen(int event_type,
                        const EmscriptenWebSocketOpenEvent* event,
                        void* user_data);
  static EM_BOOL OnMessage(int event_type,
                           const EmscriptenWebSocketMessageEvent* event,
                           void* user_data);
  static EM_BOOL OnError(int event_type,
                         const EmscriptenWebSocketErrorEvent* event,
                         void* user_data);
  static EM_BOOL OnClose(int event_type,
                         const EmscriptenWebSocketCloseEvent* event,
                         void* user_data);

  // Runs atomically on the main browser thread via emscripten_proxy_sync.
  // Creates the WebSocket AND registers all callbacks in a single event-loop
  // task, preventing the race where onopen/onmessage fire between separate
  // proxy calls for create and callback registration.
  struct CreateParams {
    const char* url;
    EmscriptenWsEndpoint* self;
    EMSCRIPTEN_WEBSOCKET_T ws;
  };
  static void CreateOnMainThread(void* arg);

  void MaybeCompleteRead();
  void FlushPendingWrites();
  bool SendBuffer(const std::vector<uint8_t>& buf);

  EMSCRIPTEN_WEBSOCKET_T ws_ = 0;

  // Mutex protecting all mutable state below.
  // Both the gRPC worker thread and the browser main thread access these.
  std::mutex mu_;
  std::condition_variable cv_;  // Notified on connected_ or closed_ change.
  bool connected_ = false;
  bool closed_ = false;

  std::deque<grpc_event_engine::experimental::Slice> recv_queue_;

  absl::AnyInvocable<void(absl::Status)> pending_on_read_;
  grpc_event_engine::experimental::SliceBuffer* pending_read_buffer_ = nullptr;

  struct PendingWrite {
    std::vector<uint8_t> data;
    absl::AnyInvocable<void(absl::Status)> callback;
  };
  std::deque<PendingWrite> pending_writes_;

  grpc_event_engine::experimental::EventEngine::ResolvedAddress peer_address_;
  grpc_event_engine::experimental::EventEngine::ResolvedAddress local_address_;
};

}  // namespace websocket
}  // namespace grpc_core

#endif  // GPR_EMSCRIPTEN

#endif  // GRPC_SRC_CORE_EXT_TRANSPORT_WEBSOCKET_EMSCRIPTEN_EMSCRIPTEN_WS_ENDPOINT_H
