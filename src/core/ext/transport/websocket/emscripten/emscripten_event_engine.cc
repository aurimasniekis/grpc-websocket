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

#include <arpa/inet.h>
#include <emscripten.h>
#include <emscripten/websocket.h>
#include <netinet/in.h>
#include <sys/socket.h>

#include <memory>
#include <utility>
#include <vector>

#include "src/core/ext/transport/websocket/emscripten/emscripten_event_engine.h"
#include "src/core/ext/transport/websocket/emscripten/emscripten_ws_endpoint.h"
#include "absl/log/log.h"
#include "absl/status/status.h"
#include "absl/strings/str_cat.h"

namespace grpc_core {
namespace websocket {

namespace {

// Weak pointers are impractical with Emscripten's callback model, so we use
// raw pointers to closures allocated on the heap. The Emscripten timeout
// callback takes a void* user_data and we invoke + delete the closure.
struct TimerClosure {
  absl::AnyInvocable<void()> callback;
};

void EmscriptenTimerCallback(void* user_data) {
  auto* tc = static_cast<TimerClosure*>(user_data);
  tc->callback();
  delete tc;
}

}  // namespace

EmscriptenEventEngine::~EmscriptenEventEngine() = default;

void EmscriptenEventEngine::Run(Closure* closure) {
  auto* tc = new TimerClosure{[closure]() { closure->Run(); }};
  emscripten_set_timeout(&EmscriptenTimerCallback, 0, tc);
}

void EmscriptenEventEngine::Run(absl::AnyInvocable<void()> closure) {
  auto* tc = new TimerClosure{std::move(closure)};
  emscripten_set_timeout(&EmscriptenTimerCallback, 0, tc);
}

grpc_event_engine::experimental::EventEngine::TaskHandle
EmscriptenEventEngine::RunAfter(Duration when, Closure* closure) {
  double ms = static_cast<double>(
      std::chrono::duration_cast<std::chrono::milliseconds>(when).count());
  if (ms < 0) ms = 0;
  auto* tc = new TimerClosure{[closure]() { closure->Run(); }};
  emscripten_set_timeout(&EmscriptenTimerCallback, ms, tc);
  intptr_t id = next_task_id_.fetch_add(1, std::memory_order_relaxed);
  return {id, 0};
}

grpc_event_engine::experimental::EventEngine::TaskHandle
EmscriptenEventEngine::RunAfter(Duration when,
                                absl::AnyInvocable<void()> closure) {
  double ms = static_cast<double>(
      std::chrono::duration_cast<std::chrono::milliseconds>(when).count());
  if (ms < 0) ms = 0;
  auto* tc = new TimerClosure{std::move(closure)};
  emscripten_set_timeout(&EmscriptenTimerCallback, ms, tc);
  intptr_t id = next_task_id_.fetch_add(1, std::memory_order_relaxed);
  return {id, 0};
}

bool EmscriptenEventEngine::Cancel(TaskHandle /*handle*/) {
  // Emscripten's setTimeout doesn't expose a reliable cancel mechanism
  // that maps to our TaskHandle. Return false to indicate we can't cancel.
  // The callback will fire and be a no-op if the closure has already been
  // consumed.
  return false;
}

grpc_event_engine::experimental::EventEngine::ConnectionHandle
EmscriptenEventEngine::Connect(
    OnConnectCallback on_connect, const ResolvedAddress& addr,
    const grpc_event_engine::experimental::EndpointConfig& /*args*/,
    grpc_event_engine::experimental::MemoryAllocator /*memory_allocator*/,
    Duration /*timeout*/) {
  // Build ws:// URL from the resolved address.
  // The addr typically contains a sockaddr_in with host:port from DNS
  // resolution. In the browser, we construct a ws:// URL for the WebSocket API.
  // For now, we extract IP:port from the resolved address.
  // TODO: Support wss:// (TLS) URLs.
  const struct sockaddr* sa =
      reinterpret_cast<const struct sockaddr*>(addr.address());
  std::string url;
  if (sa->sa_family == AF_INET) {
    const auto* sin = reinterpret_cast<const struct sockaddr_in*>(sa);
    char ip[INET_ADDRSTRLEN];
    inet_ntop(AF_INET, &sin->sin_addr, ip, sizeof(ip));
    url = absl::StrCat("ws://", ip, ":", ntohs(sin->sin_port));
  } else if (sa->sa_family == AF_INET6) {
    const auto* sin6 = reinterpret_cast<const struct sockaddr_in6*>(sa);
    char ip[INET6_ADDRSTRLEN];
    inet_ntop(AF_INET6, &sin6->sin6_addr, ip, sizeof(ip));
    url = absl::StrCat("ws://[", ip, "]:", ntohs(sin6->sin6_port));
  } else {
    Run([cb = std::move(on_connect)]() mutable {
      cb(absl::InvalidArgumentError("Unsupported address family"));
    });
    return {0, 0};
  }

  auto endpoint = std::make_unique<EmscriptenWsEndpoint>(url);
  // The browser WebSocket connect is async — the onopen callback will fire
  // when connected. For simplicity, we schedule the on_connect callback
  // with a small delay to allow the onopen to fire.
  // TODO: Wire this up properly via the onopen callback for real async connect.
  auto* ep_ptr = endpoint.release();
  Run([cb = std::move(on_connect), ep_ptr]() mutable {
    cb(std::unique_ptr<grpc_event_engine::experimental::EventEngine::Endpoint>(
        ep_ptr));
  });

  intptr_t id = next_task_id_.fetch_add(1, std::memory_order_relaxed);
  return {id, 0};
}

bool EmscriptenEventEngine::CancelConnect(ConnectionHandle /*handle*/) {
  return false;
}

absl::StatusOr<
    std::unique_ptr<grpc_event_engine::experimental::EventEngine::Listener>>
EmscriptenEventEngine::CreateListener(
    Listener::AcceptCallback /*on_accept*/,
    absl::AnyInvocable<void(absl::Status)> /*on_shutdown*/,
    const grpc_event_engine::experimental::EndpointConfig& /*config*/,
    std::unique_ptr<grpc_event_engine::experimental::MemoryAllocatorFactory>
    /*memory_allocator_factory*/) {
  return absl::UnimplementedError(
      "Server-side listener not supported in browser/Emscripten");
}

absl::StatusOr<
    std::unique_ptr<grpc_event_engine::experimental::EventEngine::DNSResolver>>
EmscriptenEventEngine::GetDNSResolver(
    const DNSResolver::ResolverOptions& /*options*/) {
  // Browser handles DNS resolution transparently when creating WebSocket.
  return absl::UnimplementedError(
      "DNS resolution not supported in browser/Emscripten");
}

bool EmscriptenEventEngine::IsWorkerThread() {
  // In the browser with pthreads, any thread could be a worker thread.
  // Return false since the main thread is the browser's event loop.
  return false;
}

}  // namespace websocket
}  // namespace grpc_core

#endif  // GPR_EMSCRIPTEN
