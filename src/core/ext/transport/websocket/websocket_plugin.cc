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

#include "src/core/config/core_configuration.h"
#include "src/core/ext/transport/websocket/client/websocket_connector.h"
#ifndef GPR_EMSCRIPTEN
#include "src/core/ext/transport/websocket/server/websocket_server.h"
#endif
#include "src/core/transport/endpoint_transport.h"

namespace grpc_core {
namespace {
class WebSocketTransport final : public EndpointTransport {
 public:
  absl::StatusOr<grpc_channel*> ChannelCreate(
      std::string target, const ChannelArgs& args) override {
    return CreateWebSocketChannel(target, args);
  }

  absl::StatusOr<int> AddPort(Server* server, std::string addr,
                              const ChannelArgs& args) override {
#ifdef GPR_EMSCRIPTEN
    // Server-side is not supported in browser/Emscripten.
    (void)server;
    (void)addr;
    (void)args;
    return absl::UnimplementedError(
        "WebSocket server not supported in browser/Emscripten");
#else
    return WebSocketServerAddPort(server, addr.c_str(), args);
#endif
  }
};
}  // namespace

void RegisterWebSocketTransport(CoreConfiguration::Builder* builder) {
  builder->endpoint_transport_registry()->RegisterTransport(
      "websocket", std::make_unique<WebSocketTransport>());
}
}  // namespace grpc_core
