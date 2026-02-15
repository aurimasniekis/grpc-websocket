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

#include "src/core/ext/transport/websocket/client/websocket_connector.h"

#include <grpc/event_engine/event_engine.h>
#include <grpc/grpc.h>
#include <grpc/grpc_posix.h>
#include <grpc/impl/channel_arg_names.h>
#include <grpc/slice_buffer.h>
#include <grpc/status.h>
#include <grpc/support/alloc.h>
#include <grpc/support/port_platform.h>
#include <grpc/support/sync.h>
#include <stdint.h>

#include <memory>
#include <string>
#include <type_traits>
#include <utility>

#include "src/core/channelz/channelz.h"
#include "src/core/client_channel/client_channel_args.h"
#include "src/core/client_channel/client_channel_factory.h"
#include "src/core/client_channel/client_channel_filter.h"
#include "src/core/client_channel/connector.h"
#include "src/core/client_channel/subchannel.h"
#include "src/core/config/core_configuration.h"
#include "src/core/credentials/transport/insecure/insecure_credentials.h"
#include "src/core/credentials/transport/security_connector.h"
#include "src/core/credentials/transport/transport_credentials.h"
#include "src/core/ext/transport/websocket/handshaker/ws_handshaker.h"
#include "src/core/ext/transport/websocket/transport/internal.h"
#include "src/core/ext/transport/websocket/transport/websocket_client_transport.h"
#include "src/core/ext/transport/websocket/transport/websocket_transport.h"
#ifdef GPR_EMSCRIPTEN
#include "src/core/ext/transport/websocket/emscripten/emscripten_ws_endpoint.h"
#endif
#include <grpc/grpc_security_constants.h>
#include <string.h>

#include "src/core/credentials/transport/insecure/insecure_security_connector.h"
#include "src/core/handshaker/handshaker.h"
#include "src/core/handshaker/handshaker_registry.h"
#include "src/core/handshaker/tcp_connect/tcp_connect_handshaker.h"
#include "src/core/lib/address_utils/sockaddr_utils.h"
#include "src/core/lib/channel/channel_args.h"
#include "src/core/lib/channel/channel_args_preconditioning.h"
#include "src/core/lib/debug/trace.h"
#include "src/core/lib/event_engine/channel_args_endpoint_config.h"
#include "src/core/lib/event_engine/endpoint_channel_arg_wrapper.h"
#include "src/core/lib/iomgr/endpoint.h"
#include "src/core/lib/iomgr/event_engine_shims/endpoint.h"
#include "src/core/lib/iomgr/exec_ctx.h"
#include "src/core/lib/surface/channel.h"
#include "src/core/lib/surface/channel_create.h"
#include "src/core/lib/surface/channel_stack_type.h"
#include "src/core/lib/transport/error_utils.h"
#include "src/core/lib/transport/promise_endpoint.h"
#include "src/core/lib/transport/transport.h"
#include "src/core/resolver/resolver_registry.h"
#include "src/core/transport/auth_context.h"
#include "src/core/transport/endpoint_transport_client_channel_factory.h"
#include "src/core/tsi/transport_security_interface.h"
#include "src/core/util/debug_location.h"
#include "src/core/util/grpc_check.h"
#include "src/core/util/orphanable.h"
#include "src/core/util/ref_counted_ptr.h"
#include "src/core/util/status_helper.h"
#include "src/core/util/time.h"
#include "src/core/util/unique_type_name.h"
#include "absl/log/log.h"
#include "absl/status/status.h"
#include "absl/status/statusor.h"
#include "absl/strings/str_format.h"

namespace grpc_core {

#define GRPC_WEBSOCKET_CONNECTOR_DLOG \
  DLOG_IF(INFO, GRPC_TRACE_FLAG_ENABLED(websocket_transport))

using ::grpc_event_engine::experimental::EventEngine;

namespace {
void NullThenSchedClosure(const DebugLocation& location, grpc_closure** closure,
                          grpc_error_handle error) {
  grpc_closure* c = *closure;
  *closure = nullptr;
  ExecCtx::Run(location, c, error);
}
}  // namespace

void WebSocketConnector::Connect(const Args& args, Result* result,
                                 grpc_closure* notify) {
  {
    MutexLock lock(&mu_);
    GRPC_CHECK_EQ(notify_, nullptr);
    args_ = args;
    result_ = result;
    notify_ = notify;
    event_engine_ = args_.channel_args.GetObject<EventEngine>();
  }
  // Check if there is an endpoint in channel args.
  OrphanablePtr<grpc_endpoint> endpoint;
  auto endpoint_wrapper = args_.channel_args.GetObject<
      grpc_event_engine::experimental::EndpointChannelArgWrapper>();
  if (endpoint_wrapper != nullptr) {
    auto ee_endpoint = endpoint_wrapper->TakeEndpoint();
    if (ee_endpoint != nullptr) {
      endpoint.reset(grpc_event_engine_endpoint_create(std::move(ee_endpoint)));
    }
  }
  // Always enable the WebSocket handshaker for WebSocket connectors.
  ChannelArgs channel_args =
      args_.channel_args.Set(GRPC_ARG_WEBSOCKET_TRANSPORT, true);

#ifdef GPR_EMSCRIPTEN
  // Emscripten/browser path: the browser's WebSocket API handles TCP connect,
  // TLS, and WS handshake. We create an EmscriptenWsEndpoint directly and
  // set native_ws_framing=true so the transport skips WS frame encode/decode.
  (void)endpoint;  // Not used in Emscripten path.
  // Use the original server URI from channel args to build the WebSocket URL.
  // The browser handles DNS resolution natively, so we preserve the hostname
  // (e.g. "localhost") rather than using the resolved IP address.
  std::string server_uri(
      args.channel_args.GetString(GRPC_ARG_SERVER_URI).value_or(""));
  // Strip any scheme prefix (e.g. "dns:///localhost:50051" ->
  // "localhost:50051")
  auto pos = server_uri.find("///");
  if (pos != std::string::npos) {
    server_uri = server_uri.substr(pos + 3);
  }
  if (server_uri.empty()) {
    // Fallback: extract host:port from the resolved address.
    auto addr_str = grpc_sockaddr_to_string(args.address, true);
    server_uri = addr_str.ok() ? *addr_str : "127.0.0.1:50051";
  }
  std::string ws_url = absl::StrCat("ws://", server_uri);
  auto em_endpoint =
      std::make_unique<grpc_core::websocket::EmscriptenWsEndpoint>(ws_url);
  // Wait for the WebSocket to connect before starting the transport.
  // The worker thread blocks here; the browser main thread processes
  // WebSocket events and wakes us via condition variable.
  if (!em_endpoint->WaitForConnection(10000)) {
    NullThenSchedClosure(DEBUG_LOCATION, &notify_,
                         GRPC_ERROR_CREATE("WebSocket failed to connect"));
    return;
  }
  endpoint.reset(grpc_event_engine_endpoint_create(std::move(em_endpoint)));
  channel_args = channel_args.Set(GRPC_ARG_NATIVE_WS_FRAMING, true);

  // Create an insecure auth context — normally the security handshaker does
  // this, but we skip the handshake chain in the Emscripten path.
  auto auth_context = MakeRefCounted<grpc_auth_context>(nullptr);
  grpc_auth_context_add_cstring_property(
      auth_context.get(), GRPC_TRANSPORT_SECURITY_TYPE_PROPERTY_NAME,
      kInsecureTransportSecurityType);
  const char* security_level = tsi_security_level_to_string(TSI_SECURITY_NONE);
  grpc_auth_context_add_property(auth_context.get(),
                                 GRPC_TRANSPORT_SECURITY_LEVEL_PROPERTY_NAME,
                                 security_level, strlen(security_level));
  channel_args = channel_args.SetObject(auth_context);

  // Simulate handshake completion — construct HandshakerArgs and call
  // OnHandshakeDone directly. Use `new` (not unique_ptr) because
  // OnHandshakeDone moves the endpoint out but doesn't free the args
  // (the handshake manager normally owns them).
  auto* handshaker_args = new HandshakerArgs();
  handshaker_args->endpoint = std::move(endpoint);
  handshaker_args->args = std::move(channel_args);
  handshaker_args->deadline = args.deadline;
  OnHandshakeDone(handshaker_args);
#else
  // Native path: TCP connect + WS handshake via handshaker chain.
  if (endpoint == nullptr) {
    absl::StatusOr<std::string> address = grpc_sockaddr_to_uri(args.address);
    if (!address.ok()) {
      grpc_error_handle error = GRPC_ERROR_CREATE(address.status().ToString());
      NullThenSchedClosure(DEBUG_LOCATION, &notify_, error);
      return;
    }
    channel_args =
        channel_args
            .Set(GRPC_ARG_TCP_HANDSHAKER_RESOLVED_ADDRESS, address.value())
            .Set(GRPC_ARG_TCP_HANDSHAKER_BIND_ENDPOINT_TO_POLLSET, 1);
  }
  handshake_mgr_ = MakeRefCounted<HandshakeManager>();
  CoreConfiguration::Get().handshaker_registry().AddHandshakers(
      HANDSHAKER_CLIENT, channel_args, args_.interested_parties,
      handshake_mgr_.get());
  handshake_mgr_->DoHandshake(std::move(endpoint), channel_args, args.deadline,
                              /*acceptor=*/nullptr,
                              [self = RefAsSubclass<WebSocketConnector>()](
                                  absl::StatusOr<HandshakerArgs*> result) {
                                self->OnHandshakeDone(std::move(result));
                              });
#endif
}

void WebSocketConnector::Shutdown(grpc_error_handle error) {
  MutexLock lock(&mu_);
  shutdown_ = true;
  if (handshake_mgr_ != nullptr) {
    // Handshaker will also shutdown the endpoint if it exists
    handshake_mgr_->Shutdown(error);
  }
}

void WebSocketConnector::OnHandshakeDone(
    absl::StatusOr<HandshakerArgs*> result) {
  MutexLock lock(&mu_);
  if (!result.ok() || shutdown_) {
    if (result.ok()) {
      result = GRPC_ERROR_CREATE("connector shutdown");
    }
    result_->Reset();
    NullThenSchedClosure(DEBUG_LOCATION, &notify_, result.status());
  } else if ((*result)->endpoint != nullptr) {
    GRPC_WEBSOCKET_CONNECTOR_DLOG << "WebSocketConnector::OnHandshakeDone "
                                     "handshake succeeded with endpoint";
    const bool is_callv1 =
        !((*result)->args.GetBool(GRPC_ARG_USE_V3_STACK).value_or(false));
    if (is_callv1) {
      GRPC_WEBSOCKET_CONNECTOR_DLOG
          << "WebSocketConnector::OnHandshakeDone creating FilterStack "
             "websocket transport";
      result_->transport = grpc_create_websocket_transport(
          (*result)->args, std::move((*result)->endpoint), true);
      GRPC_CHECK_NE(result_->transport, nullptr);
      result_->channel_args = std::move((*result)->args);
      grpc_websocket_transport_start_reading(
          result_->transport, (*result)->read_buffer.c_slice_buffer(),
          [self = RefAsSubclass<WebSocketConnector>()](
              absl::StatusOr<uint32_t> max_concurrent_streams) {
            self->OnReceiveSettings(max_concurrent_streams);
          },
          args_.interested_parties, nullptr);
      timer_handle_ = event_engine_->RunAfter(
          args_.deadline - Timestamp::Now(),
          [self = RefAsSubclass<WebSocketConnector>()]() mutable {
            ExecCtx exec_ctx;
            self->OnTimeout();
            // Ensure the WebSocketConnector is deleted under an ExecCtx.
            self.reset();
          });
    } else {
      GRPC_WEBSOCKET_CONNECTOR_DLOG
          << "WebSocketConnector::OnHandshakeDone creating PH2 transport";
      std::unique_ptr<grpc_event_engine::experimental::EventEngine::Endpoint>
          event_engine_endpoint = grpc_event_engine::experimental::
              grpc_take_wrapped_event_engine_endpoint(
                  (*result)->endpoint.release());
      if (event_engine_endpoint == nullptr) {
        LOG(ERROR) << "Failed to take endpoint.";
        result = GRPC_ERROR_CREATE("Failed to take endpoint.");
      }
      // Create the PromiseEndpoint
      PromiseEndpoint promise_endpoint(std::move(event_engine_endpoint),
                                       std::move((*result)->read_buffer));
      std::shared_ptr<grpc_event_engine::experimental::EventEngine>
          event_engine_ptr =
              (*result)
                  ->args
                  .GetObjectRef<grpc_event_engine::experimental::EventEngine>();
      // WebSocketClientTransport does not take ownership of the channel args.
      websocket::WebSocketClientTransport* client_transport =
          new websocket::WebSocketClientTransport(
              std::move(promise_endpoint), (*result)->args, event_engine_ptr,
              [self = RefAsSubclass<WebSocketConnector>()](
                  absl::StatusOr<uint32_t> max_concurrent_streams) {
                self->OnReceiveSettings(max_concurrent_streams);
              });
      GRPC_DCHECK_NE(client_transport, nullptr);
      result_->transport = client_transport;
      result_->channel_args = std::move((*result)->args);
      client_transport->SpawnTransportLoops();
      timer_handle_ = event_engine_->RunAfter(
          args_.deadline - Timestamp::Now(),
          [self = RefAsSubclass<WebSocketConnector>()]() mutable {
            ExecCtx exec_ctx;
            self->OnTimeout();
            // Ensure the WebSocketConnector is deleted under an ExecCtx.
            self.reset();
          });
    }
  } else {
    // If the handshaking succeeded but there is no endpoint, then the
    // handshaker may have handed off the connection to some external
    // code. Just verify that exit_early flag is set.
    GRPC_DCHECK((*result)->exit_early);
    NullThenSchedClosure(DEBUG_LOCATION, &notify_, result.status());
  }
  handshake_mgr_.reset();
}

void WebSocketConnector::OnReceiveSettings(
    absl::StatusOr<uint32_t> max_concurrent_streams) {
  MutexLock lock(&mu_);
  if (max_concurrent_streams.ok()) {
    result_->max_concurrent_streams = *max_concurrent_streams;
  }
  if (!notify_error_.has_value()) {
    if (!max_concurrent_streams.ok()) {
      // Transport got an error while waiting on SETTINGS frame.
      result_->Reset();
    }
    MaybeNotify(max_concurrent_streams.status());
    if (timer_handle_.has_value()) {
      if (event_engine_->Cancel(*timer_handle_)) {
        // If we have cancelled the timer successfully, call Notify() again
        // since the timer callback will not be called now.
        MaybeNotify(absl::OkStatus());
      }
      timer_handle_.reset();
    }
  } else {
    // OnTimeout() was already invoked. Call Notify() again so that notify_
    // can be invoked.
    MaybeNotify(absl::OkStatus());
  }
}

void WebSocketConnector::OnTimeout() {
  MutexLock lock(&mu_);
  timer_handle_.reset();
  if (!notify_error_.has_value()) {
    // The transport did not receive the settings frame in time. Destroy the
    // transport.
    result_->Reset();
    MaybeNotify(GRPC_ERROR_CREATE(
        "connection attempt timed out before receiving SETTINGS frame"));
  } else {
    // OnReceiveSettings() was already invoked. Call Notify() again so that
    // notify_ can be invoked.
    MaybeNotify(absl::OkStatus());
  }
}

void WebSocketConnector::MaybeNotify(grpc_error_handle error) {
  if (notify_error_.has_value()) {
    NullThenSchedClosure(DEBUG_LOCATION, &notify_, notify_error_.value());
    // Clear state for a new Connect().
    notify_error_.reset();
  } else {
    notify_error_ = error;
  }
}

absl::StatusOr<grpc_channel*> CreateWebSocketChannel(std::string target,
                                                     const ChannelArgs& args) {
  const bool is_v3 = IsPromiseBasedHttp2ClientTransportEnabled();
  auto r = ChannelCreate(
      target,
      args.SetObject(
              EndpointTransportClientChannelFactory<WebSocketConnector>())
          .Set(GRPC_ARG_USE_V3_STACK, is_v3),
      GRPC_CLIENT_CHANNEL, nullptr);
  if (r.ok()) {
    return r->release()->c_ptr();
  } else {
    return r.status();
  }
}

}  // namespace grpc_core
