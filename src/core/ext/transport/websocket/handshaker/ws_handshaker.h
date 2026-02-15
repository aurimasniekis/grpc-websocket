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

#ifndef GRPC_SRC_CORE_EXT_TRANSPORT_WEBSOCKET_HANDSHAKER_WS_HANDSHAKER_H
#define GRPC_SRC_CORE_EXT_TRANSPORT_WEBSOCKET_HANDSHAKER_WS_HANDSHAKER_H

#include <grpc/support/port_platform.h>

#include "src/core/config/core_configuration.h"

// Channel arg that indicates WebSocket transport should be used.
#define GRPC_ARG_WEBSOCKET_TRANSPORT "grpc.websocket_transport"

namespace grpc_core {

// Registers WebSocket client and server handshaker factories.
// The handshakers perform the HTTP/1.1 Upgrade to WebSocket after TCP
// (and optionally TLS) is established.
// Only active when GRPC_ARG_WEBSOCKET_TRANSPORT channel arg is set.
void RegisterWebSocketHandshakers(CoreConfiguration::Builder* builder);

}  // namespace grpc_core

#endif  // GRPC_SRC_CORE_EXT_TRANSPORT_WEBSOCKET_HANDSHAKER_WS_HANDSHAKER_H
