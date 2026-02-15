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

#include "src/core/ext/transport/websocket/handshaker/ws_handshaker.h"

#include <cstring>
#include <memory>
#include <string>
#include <utility>

#include "src/core/ext/transport/websocket/transport/ws_handshake.h"
#include "src/core/handshaker/handshaker.h"
#include "src/core/handshaker/handshaker_factory.h"
#include "src/core/handshaker/handshaker_registry.h"
#include "src/core/lib/channel/channel_args.h"
#include "src/core/lib/iomgr/closure.h"
#include "src/core/lib/iomgr/endpoint.h"
#include "src/core/lib/iomgr/exec_ctx.h"
#include "src/core/lib/slice/slice.h"
#include "src/core/lib/slice/slice_buffer.h"
#include "src/core/util/http_client/parser.h"
#include "src/core/util/sync.h"
#include "absl/functional/any_invocable.h"
#include "absl/log/log.h"
#include "absl/status/status.h"
#include "absl/strings/str_cat.h"
#include "absl/strings/string_view.h"

namespace grpc_core {

namespace {

// Maximum size of an HTTP upgrade request/response we're willing to buffer.
constexpr size_t kMaxUpgradeResponseSize = 4096;

//
// WebSocketClientHandshaker
//
class WebSocketClientHandshaker : public Handshaker {
 public:
  WebSocketClientHandshaker() { grpc_slice_buffer_init(&write_buffer_); }

  absl::string_view name() const override { return "websocket_client_upgrade"; }

  void DoHandshake(
      HandshakerArgs* args,
      absl::AnyInvocable<void(absl::Status)> on_handshake_done) override {
    grpc_endpoint* endpoint;
    {
      MutexLock lock(&mu_);
      args_ = args;
      on_handshake_done_ = std::move(on_handshake_done);

      // Generate WebSocket key and compute expected accept.
      ws_key_ = websocket::GenerateWebSocketKey();
      expected_accept_ = websocket::ComputeWebSocketAccept(ws_key_);

      // Determine host from channel args.
      std::string host(args_->args.GetString(GRPC_ARG_DEFAULT_AUTHORITY)
                           .value_or("localhost"));

      // Format and send the upgrade request.
      SliceBuffer upgrade_request =
          websocket::FormatClientUpgradeRequest(host, "/", ws_key_);
      grpc_slice_buffer_move_into(upgrade_request.c_slice_buffer(),
                                  &write_buffer_);

      // Set up write callback.
      GRPC_CLOSURE_INIT(&on_write_done_scheduler_,
                        &WebSocketClientHandshaker::OnWriteDoneScheduler, this,
                        grpc_schedule_on_exec_ctx);
      endpoint = args_->endpoint.get();
    }
    // Take a ref to prevent destruction while I/O is pending.
    Ref().release();
    // Write outside the lock to avoid deadlock if callback is inline.
    grpc_endpoint_write(endpoint, &write_buffer_, &on_write_done_scheduler_,
                        /*arg=*/{});
  }

  void Shutdown(absl::Status error) override {
    MutexLock lock(&mu_);
    if (on_handshake_done_ != nullptr) {
      InvokeOnHandshakeDone(args_, std::move(on_handshake_done_),
                            std::move(error));
    }
  }

 private:
  ~WebSocketClientHandshaker() override {
    grpc_slice_buffer_destroy(&write_buffer_);
  }

  static void OnWriteDoneScheduler(void* arg, grpc_error_handle error) {
    auto* self = static_cast<WebSocketClientHandshaker*>(arg);
    self->OnWriteDone(error);
  }

  void OnWriteDone(absl::Status error) {
    grpc_endpoint* endpoint;
    {
      MutexLock lock(&mu_);
      if (!error.ok()) {
        if (on_handshake_done_ != nullptr) {
          InvokeOnHandshakeDone(
              args_, std::move(on_handshake_done_),
              absl::InternalError(absl::StrCat(
                  "WebSocket upgrade write failed: ", error.ToString())));
        }
        Unref();
        return;
      }
      if (on_handshake_done_ == nullptr) {
        // Shutdown was called while write was pending.
        Unref();
        return;
      }
      // Read the server's response.
      GRPC_CLOSURE_INIT(&on_read_done_scheduler_,
                        &WebSocketClientHandshaker::OnReadDoneScheduler, this,
                        grpc_schedule_on_exec_ctx);
      endpoint = args_->endpoint.get();
    }
    // Ref carries over from write to read callback.
    grpc_endpoint_read(endpoint, args_->read_buffer.c_slice_buffer(),
                       &on_read_done_scheduler_, /*urgent=*/true,
                       /*min_progress_size=*/1);
  }

  static void OnReadDoneScheduler(void* arg, grpc_error_handle error) {
    auto* self = static_cast<WebSocketClientHandshaker*>(arg);
    self->OnReadDone(error);
  }

  void OnReadDone(absl::Status error) {
    enum class Action { kError, kDone, kReadMore, kFail };
    Action action = Action::kError;
    absl::Status result_status;
    grpc_endpoint* endpoint = nullptr;

    {
      MutexLock lock(&mu_);
      if (on_handshake_done_ == nullptr) {
        // Shutdown was called while read was pending.
        Unref();
        return;
      }
      if (!error.ok()) {
        result_status = absl::InternalError(
            absl::StrCat("WebSocket upgrade read failed: ", error.ToString()));
        action = Action::kError;
      } else {
        // Try to parse the response.
        Slice response_slice = args_->read_buffer.JoinIntoSlice();
        absl::string_view response(
            reinterpret_cast<const char*>(response_slice.begin()),
            response_slice.size());

        size_t bytes_consumed = 0;
        absl::Status validate_status = websocket::ValidateServerUpgradeResponse(
            response, expected_accept_, &bytes_consumed);

        if (validate_status.ok()) {
          args_->read_buffer.Clear();
          if (bytes_consumed < response_slice.size()) {
            args_->read_buffer.Append(Slice::FromCopiedBuffer(
                reinterpret_cast<const char*>(response_slice.begin()) +
                    bytes_consumed,
                response_slice.size() - bytes_consumed));
          }
          action = Action::kDone;
        } else if (response.find("\r\n\r\n") == absl::string_view::npos &&
                   response.size() < kMaxUpgradeResponseSize) {
          args_->read_buffer.Clear();
          args_->read_buffer.Append(std::move(response_slice));
          endpoint = args_->endpoint.get();
          action = Action::kReadMore;
        } else {
          result_status = std::move(validate_status);
          action = Action::kFail;
        }
      }
    }  // Release lock.

    switch (action) {
      case Action::kError:
      case Action::kFail: {
        MutexLock lock(&mu_);
        if (on_handshake_done_ != nullptr) {
          InvokeOnHandshakeDone(args_, std::move(on_handshake_done_),
                                std::move(result_status));
        }
      }
        Unref();
        break;
      case Action::kDone: {
        MutexLock lock(&mu_);
        if (on_handshake_done_ != nullptr) {
          InvokeOnHandshakeDone(args_, std::move(on_handshake_done_),
                                absl::OkStatus());
        }
      }
        Unref();
        break;
      case Action::kReadMore: {
        MutexLock lock(&mu_);
        if (on_handshake_done_ == nullptr) {
          // Shutdown was called between releasing and re-acquiring lock.
          Unref();
          break;
        }
        // Ref carries over to next read callback.
        grpc_endpoint_read(endpoint, args_->read_buffer.c_slice_buffer(),
                           &on_read_done_scheduler_, /*urgent=*/true,
                           /*min_progress_size=*/1);
      } break;
    }
  }

  Mutex mu_;
  HandshakerArgs* args_ ABSL_GUARDED_BY(mu_) = nullptr;
  absl::AnyInvocable<void(absl::Status)> on_handshake_done_
      ABSL_GUARDED_BY(mu_);
  grpc_slice_buffer write_buffer_ ABSL_GUARDED_BY(mu_);
  grpc_closure on_write_done_scheduler_ ABSL_GUARDED_BY(mu_);
  grpc_closure on_read_done_scheduler_ ABSL_GUARDED_BY(mu_);
  std::string ws_key_;
  std::string expected_accept_;
};

//
// WebSocketServerHandshaker
//
class WebSocketServerHandshaker : public Handshaker {
 public:
  WebSocketServerHandshaker() { grpc_slice_buffer_init(&write_buffer_); }

  absl::string_view name() const override { return "websocket_server_upgrade"; }

  void DoHandshake(
      HandshakerArgs* args,
      absl::AnyInvocable<void(absl::Status)> on_handshake_done) override {
    MutexLock lock(&mu_);
    args_ = args;
    on_handshake_done_ = std::move(on_handshake_done);

    // Read the client's upgrade request.
    GRPC_CLOSURE_INIT(&on_read_done_scheduler_,
                      &WebSocketServerHandshaker::OnReadDoneScheduler, this,
                      grpc_schedule_on_exec_ctx);
    // Take a ref to prevent destruction while I/O is pending.
    Ref().release();
    grpc_endpoint_read(args_->endpoint.get(),
                       args_->read_buffer.c_slice_buffer(),
                       &on_read_done_scheduler_, /*urgent=*/true,
                       /*min_progress_size=*/1);
  }

  void Shutdown(absl::Status error) override {
    MutexLock lock(&mu_);
    if (on_handshake_done_ != nullptr) {
      InvokeOnHandshakeDone(args_, std::move(on_handshake_done_),
                            std::move(error));
    }
  }

 private:
  ~WebSocketServerHandshaker() override {
    grpc_slice_buffer_destroy(&write_buffer_);
  }

  static void OnReadDoneScheduler(void* arg, grpc_error_handle error) {
    auto* self = static_cast<WebSocketServerHandshaker*>(arg);
    self->OnReadDone(error);
  }

  void OnReadDone(absl::Status error) {
    // Determine action under the lock, then perform I/O outside to avoid
    // deadlock (grpc_endpoint_write can invoke callbacks synchronously).
    enum class Action {
      kError,
      kWriteResponse,
      kReadMore,
      kWriteErrorResponse
    };
    Action action = Action::kError;
    absl::Status invoke_error;
    grpc_endpoint* endpoint = nullptr;

    {
      MutexLock lock(&mu_);
      if (on_handshake_done_ == nullptr) {
        // Shutdown was called while read was pending.
        Unref();
        return;
      }
      if (!error.ok()) {
        invoke_error = absl::InternalError(
            absl::StrCat("WebSocket upgrade read failed: ", error.ToString()));
        action = Action::kError;
      } else {
        // Try to parse the client's request.
        Slice request_slice = args_->read_buffer.JoinIntoSlice();
        absl::string_view request(
            reinterpret_cast<const char*>(request_slice.begin()),
            request_slice.size());

        std::string accept_key;
        size_t bytes_consumed = 0;
        absl::Status parse_status = websocket::ParseClientUpgradeRequest(
            request, &accept_key, &bytes_consumed);

        if (parse_status.ok()) {
          SliceBuffer response =
              websocket::FormatServerUpgradeResponse(accept_key);
          grpc_slice_buffer_move_into(response.c_slice_buffer(),
                                      &write_buffer_);
          args_->read_buffer.Clear();
          if (bytes_consumed < request_slice.size()) {
            args_->read_buffer.Append(Slice::FromCopiedBuffer(
                reinterpret_cast<const char*>(request_slice.begin()) +
                    bytes_consumed,
                request_slice.size() - bytes_consumed));
          }
          GRPC_CLOSURE_INIT(&on_write_done_scheduler_,
                            &WebSocketServerHandshaker::OnWriteDoneScheduler,
                            this, grpc_schedule_on_exec_ctx);
          endpoint = args_->endpoint.get();
          action = Action::kWriteResponse;
        } else if (request.find("\r\n\r\n") == absl::string_view::npos &&
                   request.size() < kMaxUpgradeResponseSize) {
          args_->read_buffer.Clear();
          args_->read_buffer.Append(std::move(request_slice));
          endpoint = args_->endpoint.get();
          action = Action::kReadMore;
        } else {
          parse_error_ = std::move(parse_status);
          SliceBuffer response = websocket::FormatHttpErrorResponse(
              426, "Upgrade Required",
              "This is a gRPC server. Connect using a WebSocket client with "
              "the gRPC-WebSocket protocol.\r\n");
          grpc_slice_buffer_move_into(response.c_slice_buffer(),
                                      &write_buffer_);
          GRPC_CLOSURE_INIT(
              &on_error_write_done_scheduler_,
              &WebSocketServerHandshaker::OnErrorWriteDoneScheduler, this,
              grpc_schedule_on_exec_ctx);
          endpoint = args_->endpoint.get();
          action = Action::kWriteErrorResponse;
        }
      }
    }  // Release lock before I/O.

    switch (action) {
      case Action::kError: {
        MutexLock lock(&mu_);
        if (on_handshake_done_ != nullptr) {
          InvokeOnHandshakeDone(args_, std::move(on_handshake_done_),
                                std::move(invoke_error));
        }
      }
        Unref();
        break;
      case Action::kWriteResponse:
        // Ref carries over to write callback.
        grpc_endpoint_write(endpoint, &write_buffer_, &on_write_done_scheduler_,
                            /*arg=*/{});
        break;
      case Action::kReadMore: {
        MutexLock lock(&mu_);
        if (on_handshake_done_ == nullptr) {
          // Shutdown was called between releasing and re-acquiring lock.
          Unref();
          break;
        }
        // Ref carries over to next read callback.
        grpc_endpoint_read(endpoint, args_->read_buffer.c_slice_buffer(),
                           &on_read_done_scheduler_, /*urgent=*/true,
                           /*min_progress_size=*/1);
      } break;
      case Action::kWriteErrorResponse:
        // Ref carries over to error write callback.
        grpc_endpoint_write(endpoint, &write_buffer_,
                            &on_error_write_done_scheduler_, /*arg=*/{});
        break;
    }
  }

  static void OnErrorWriteDoneScheduler(void* arg,
                                        grpc_error_handle /*error*/) {
    auto* self = static_cast<WebSocketServerHandshaker*>(arg);
    self->OnErrorWriteDone();
  }

  void OnErrorWriteDone() {
    {
      MutexLock lock(&mu_);
      // The HTTP error response has been sent. Now close with the parse error.
      if (on_handshake_done_ != nullptr) {
        InvokeOnHandshakeDone(args_, std::move(on_handshake_done_),
                              std::move(parse_error_));
      }
    }
    Unref();
  }

  static void OnWriteDoneScheduler(void* arg, grpc_error_handle error) {
    auto* self = static_cast<WebSocketServerHandshaker*>(arg);
    self->OnWriteDone(error);
  }

  void OnWriteDone(absl::Status error) {
    {
      MutexLock lock(&mu_);
      if (on_handshake_done_ != nullptr) {
        if (!error.ok()) {
          InvokeOnHandshakeDone(args_, std::move(on_handshake_done_),
                                absl::InternalError(absl::StrCat(
                                    "WebSocket upgrade response write failed: ",
                                    error.ToString())));
        } else {
          InvokeOnHandshakeDone(args_, std::move(on_handshake_done_),
                                absl::OkStatus());
        }
      }
    }
    Unref();
  }

  Mutex mu_;
  HandshakerArgs* args_ ABSL_GUARDED_BY(mu_) = nullptr;
  absl::AnyInvocable<void(absl::Status)> on_handshake_done_
      ABSL_GUARDED_BY(mu_);
  grpc_slice_buffer write_buffer_ ABSL_GUARDED_BY(mu_);
  grpc_closure on_write_done_scheduler_ ABSL_GUARDED_BY(mu_);
  grpc_closure on_read_done_scheduler_ ABSL_GUARDED_BY(mu_);
  grpc_closure on_error_write_done_scheduler_ ABSL_GUARDED_BY(mu_);
  absl::Status parse_error_ ABSL_GUARDED_BY(mu_);
};

//
// Handshaker Factories
//
class WebSocketClientHandshakerFactory : public HandshakerFactory {
 public:
  void AddHandshakers(const ChannelArgs& args,
                      grpc_pollset_set* /*interested_parties*/,
                      HandshakeManager* handshake_mgr) override {
    // Only add if WebSocket transport is enabled.
    if (!args.GetBool(GRPC_ARG_WEBSOCKET_TRANSPORT).value_or(false)) {
      return;
    }
    handshake_mgr->Add(MakeRefCounted<WebSocketClientHandshaker>());
  }

  HandshakerPriority Priority() override {
    // Run after HTTP CONNECT (if present) and before security handshakers.
    return HandshakerPriority::kHTTPConnectHandshakers;
  }
};

class WebSocketServerHandshakerFactory : public HandshakerFactory {
 public:
  void AddHandshakers(const ChannelArgs& args,
                      grpc_pollset_set* /*interested_parties*/,
                      HandshakeManager* handshake_mgr) override {
    if (!args.GetBool(GRPC_ARG_WEBSOCKET_TRANSPORT).value_or(false)) {
      return;
    }
    handshake_mgr->Add(MakeRefCounted<WebSocketServerHandshaker>());
  }

  HandshakerPriority Priority() override {
    return HandshakerPriority::kReadAheadSecurityHandshakers;
  }
};

}  // namespace

void RegisterWebSocketHandshakers(CoreConfiguration::Builder* builder) {
  builder->handshaker_registry()->RegisterHandshakerFactory(
      HANDSHAKER_CLIENT, std::make_unique<WebSocketClientHandshakerFactory>());
  builder->handshaker_registry()->RegisterHandshakerFactory(
      HANDSHAKER_SERVER, std::make_unique<WebSocketServerHandshakerFactory>());
}

}  // namespace grpc_core
