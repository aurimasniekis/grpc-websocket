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

#include <grpc/support/port_platform.h>

#ifdef GPR_EMSCRIPTEN

#include <emscripten/proxying.h>
#include <emscripten/threading.h>
#include <emscripten/websocket.h>

#include <chrono>
#include <cstring>
#include <string>

#include "src/core/ext/transport/websocket/emscripten/emscripten_ws_endpoint.h"
#include "absl/log/log.h"
#include "absl/status/status.h"
#include "absl/strings/str_cat.h"

namespace grpc_core {
namespace websocket {

void EmscriptenWsEndpoint::CreateOnMainThread(void* arg) {
  auto* p = static_cast<CreateParams*>(arg);
  EmscriptenWebSocketCreateAttributes attrs;
  attrs.url = p->url;
  attrs.protocols = "grpc";
  attrs.createOnMainThread = EM_TRUE;

  p->ws = emscripten_websocket_new(&attrs);
  if (p->ws > 0) {
    emscripten_websocket_set_onopen_callback(p->ws, p->self, &OnOpen);
    emscripten_websocket_set_onmessage_callback(p->ws, p->self, &OnMessage);
    emscripten_websocket_set_onerror_callback(p->ws, p->self, &OnError);
    emscripten_websocket_set_onclose_callback(p->ws, p->self, &OnClose);
  }
}

EmscriptenWsEndpoint::EmscriptenWsEndpoint(absl::string_view url) {
  std::string url_str(url);

  CreateParams params;
  params.url = url_str.c_str();
  params.self = this;
  params.ws = 0;

  emscripten_proxy_sync(emscripten_proxy_get_system_queue(),
                        emscripten_main_runtime_thread_id(),
                        &CreateOnMainThread, &params);

  ws_ = params.ws;
  if (ws_ <= 0) {
    LOG(ERROR) << "EmscriptenWsEndpoint: failed to create WebSocket to " << url;
    std::lock_guard<std::mutex> lock(mu_);
    closed_ = true;
    return;
  }
}

bool EmscriptenWsEndpoint::WaitForConnection(int timeout_ms) {
  std::unique_lock<std::mutex> lock(mu_);
  if (connected_) return true;
  if (closed_) return false;
  cv_.wait_for(lock, std::chrono::milliseconds(timeout_ms),
               [this] { return connected_ || closed_; });
  return connected_;
}

EmscriptenWsEndpoint::~EmscriptenWsEndpoint() {
  if (ws_ > 0) {
    emscripten_websocket_close(ws_, 1000, "endpoint destroyed");
    emscripten_websocket_delete(ws_);
    ws_ = 0;
  }
}

bool EmscriptenWsEndpoint::Read(
    absl::AnyInvocable<void(absl::Status)> on_read,
    grpc_event_engine::experimental::SliceBuffer* buffer,
    grpc_event_engine::experimental::EventEngine::Endpoint::ReadArgs
    /*args*/) {
  std::unique_lock<std::mutex> lock(mu_);
  if (closed_) {
    lock.unlock();
    on_read(absl::UnavailableError("WebSocket closed"));
    return false;
  }
  if (!recv_queue_.empty()) {
    while (!recv_queue_.empty()) {
      buffer->Append(std::move(recv_queue_.front()));
      recv_queue_.pop_front();
    }
    return true;
  }
  pending_on_read_ = std::move(on_read);
  pending_read_buffer_ = buffer;
  return false;
}

bool EmscriptenWsEndpoint::SendBuffer(const std::vector<uint8_t>& buf) {
  EMSCRIPTEN_RESULT result = emscripten_websocket_send_binary(
      ws_, const_cast<uint8_t*>(buf.data()), buf.size());
  return result == EMSCRIPTEN_RESULT_SUCCESS;
}

bool EmscriptenWsEndpoint::Write(
    absl::AnyInvocable<void(absl::Status)> on_writable,
    grpc_event_engine::experimental::SliceBuffer* data,
    grpc_event_engine::experimental::EventEngine::Endpoint::WriteArgs
    /*args*/) {
  std::unique_lock<std::mutex> lock(mu_);
  if (closed_) {
    lock.unlock();
    on_writable(absl::UnavailableError("WebSocket closed"));
    return false;
  }
  size_t total = data->Length();
  std::vector<uint8_t> buf(total);
  size_t offset = 0;
  for (size_t i = 0; i < data->Count(); i++) {
    auto slice = data->RefSlice(i);
    auto view = slice.as_string_view();
    memcpy(buf.data() + offset, view.data(), view.size());
    offset += view.size();
  }
  data->Clear();

  if (!connected_) {
    pending_writes_.push_back({std::move(buf), std::move(on_writable)});
    return false;
  }

  lock.unlock();
  if (!SendBuffer(buf)) {
    on_writable(absl::InternalError("WebSocket send failed"));
    return false;
  }
  return true;
}

void EmscriptenWsEndpoint::FlushPendingWrites() {
  std::deque<PendingWrite> writes;
  bool is_closed;
  {
    std::lock_guard<std::mutex> lock(mu_);
    writes = std::move(pending_writes_);
    is_closed = closed_;
  }
  for (auto& pw : writes) {
    if (is_closed) {
      pw.callback(absl::UnavailableError("WebSocket closed"));
      continue;
    }
    if (!SendBuffer(pw.data)) {
      pw.callback(absl::InternalError("WebSocket send failed"));
      continue;
    }
    pw.callback(absl::OkStatus());
  }
}

const grpc_event_engine::experimental::EventEngine::ResolvedAddress&
EmscriptenWsEndpoint::GetPeerAddress() const {
  return peer_address_;
}

const grpc_event_engine::experimental::EventEngine::ResolvedAddress&
EmscriptenWsEndpoint::GetLocalAddress() const {
  return local_address_;
}

std::shared_ptr<
    grpc_event_engine::experimental::EventEngine::Endpoint::TelemetryInfo>
EmscriptenWsEndpoint::GetTelemetryInfo() const {
  return nullptr;
}

EM_BOOL EmscriptenWsEndpoint::OnOpen(
    int /*event_type*/, const EmscriptenWebSocketOpenEvent* /*event*/,
    void* user_data) {
  auto* self = static_cast<EmscriptenWsEndpoint*>(user_data);
  {
    std::lock_guard<std::mutex> lock(self->mu_);
    self->connected_ = true;
  }
  self->cv_.notify_all();
  self->FlushPendingWrites();
  return EM_TRUE;
}

EM_BOOL EmscriptenWsEndpoint::OnMessage(
    int /*event_type*/, const EmscriptenWebSocketMessageEvent* event,
    void* user_data) {
  auto* self = static_cast<EmscriptenWsEndpoint*>(user_data);
  if (!event->isText && event->numBytes > 0) {
    auto slice = grpc_event_engine::experimental::Slice::FromCopiedBuffer(
        reinterpret_cast<const char*>(event->data), event->numBytes);
    {
      std::lock_guard<std::mutex> lock(self->mu_);
      self->recv_queue_.push_back(std::move(slice));
    }
    self->MaybeCompleteRead();
  }
  return EM_TRUE;
}

EM_BOOL EmscriptenWsEndpoint::OnError(
    int /*event_type*/, const EmscriptenWebSocketErrorEvent* /*event*/,
    void* user_data) {
  auto* self = static_cast<EmscriptenWsEndpoint*>(user_data);
  absl::AnyInvocable<void(absl::Status)> cb;
  {
    std::lock_guard<std::mutex> lock(self->mu_);
    self->closed_ = true;
    if (self->pending_on_read_) {
      cb = std::move(self->pending_on_read_);
      self->pending_read_buffer_ = nullptr;
    }
  }
  self->cv_.notify_all();
  if (cb) {
    cb(absl::InternalError("WebSocket error"));
  }
  return EM_TRUE;
}

EM_BOOL EmscriptenWsEndpoint::OnClose(
    int /*event_type*/, const EmscriptenWebSocketCloseEvent* event,
    void* user_data) {
  auto* self = static_cast<EmscriptenWsEndpoint*>(user_data);
  absl::AnyInvocable<void(absl::Status)> cb;
  {
    std::lock_guard<std::mutex> lock(self->mu_);
    self->closed_ = true;
    self->connected_ = false;
    if (self->pending_on_read_) {
      cb = std::move(self->pending_on_read_);
      self->pending_read_buffer_ = nullptr;
    }
  }
  self->cv_.notify_all();
  if (cb) {
    cb(absl::UnavailableError(
        absl::StrCat("WebSocket closed: code=", event->code)));
  }
  return EM_TRUE;
}

void EmscriptenWsEndpoint::MaybeCompleteRead() {
  absl::AnyInvocable<void(absl::Status)> cb;
  {
    std::lock_guard<std::mutex> lock(mu_);
    if (!pending_on_read_ || recv_queue_.empty()) return;
    while (!recv_queue_.empty()) {
      pending_read_buffer_->Append(std::move(recv_queue_.front()));
      recv_queue_.pop_front();
    }
    cb = std::move(pending_on_read_);
    pending_read_buffer_ = nullptr;
  }
  cb(absl::OkStatus());
}

}  // namespace websocket
}  // namespace grpc_core

#endif  // GPR_EMSCRIPTEN
