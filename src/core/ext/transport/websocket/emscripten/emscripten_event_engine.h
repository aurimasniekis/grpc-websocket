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

#ifndef GRPC_SRC_CORE_EXT_TRANSPORT_WEBSOCKET_EMSCRIPTEN_EMSCRIPTEN_EVENT_ENGINE_H
#define GRPC_SRC_CORE_EXT_TRANSPORT_WEBSOCKET_EMSCRIPTEN_EMSCRIPTEN_EVENT_ENGINE_H

#include <grpc/support/port_platform.h>

#ifdef GPR_EMSCRIPTEN

#include <grpc/event_engine/endpoint_config.h>
#include <grpc/event_engine/event_engine.h>
#include <grpc/event_engine/memory_allocator.h>

#include <atomic>
#include <memory>

#include "absl/functional/any_invocable.h"
#include "absl/status/status.h"
#include "absl/status/statusor.h"

namespace grpc_core {
namespace websocket {

// Minimal EventEngine implementation for Emscripten/WebAssembly.
//
// - Run()/RunAfter() -> emscripten_set_timeout()
// - Connect() -> creates EmscriptenWsEndpoint via browser WebSocket API
// - CreateListener() -> UNIMPLEMENTED (no server in browser)
// - GetDNSResolver() -> UNIMPLEMENTED (browser handles DNS)
class EmscriptenEventEngine final
    : public grpc_event_engine::experimental::EventEngine {
 public:
  EmscriptenEventEngine() = default;
  ~EmscriptenEventEngine() override;

  // Task execution using browser event loop.
  void Run(Closure* closure) override;
  void Run(absl::AnyInvocable<void()> closure) override;
  TaskHandle RunAfter(Duration when, Closure* closure) override;
  TaskHandle RunAfter(Duration when,
                      absl::AnyInvocable<void()> closure) override;
  bool Cancel(TaskHandle handle) override;

  // Connection: creates EmscriptenWsEndpoint.
  ConnectionHandle Connect(
      OnConnectCallback on_connect, const ResolvedAddress& addr,
      const grpc_event_engine::experimental::EndpointConfig& args,
      grpc_event_engine::experimental::MemoryAllocator memory_allocator,
      Duration timeout) override;
  bool CancelConnect(ConnectionHandle handle) override;

  // Not supported in browser.
  absl::StatusOr<std::unique_ptr<Listener>> CreateListener(
      Listener::AcceptCallback on_accept,
      absl::AnyInvocable<void(absl::Status)> on_shutdown,
      const grpc_event_engine::experimental::EndpointConfig& config,
      std::unique_ptr<grpc_event_engine::experimental::MemoryAllocatorFactory>
          memory_allocator_factory) override;

  absl::StatusOr<std::unique_ptr<DNSResolver>> GetDNSResolver(
      const DNSResolver::ResolverOptions& options) override;

  bool IsWorkerThread() override;

 private:
  std::atomic<intptr_t> next_task_id_{1};
};

}  // namespace websocket
}  // namespace grpc_core

#endif  // GPR_EMSCRIPTEN

#endif  // GRPC_SRC_CORE_EXT_TRANSPORT_WEBSOCKET_EMSCRIPTEN_EMSCRIPTEN_EVENT_ENGINE_H
