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

#include <grpcpp/channel.h>
#include <grpcpp/client_context.h>
#include <grpcpp/create_channel.h>
#include <grpcpp/security/credentials.h>
#include <grpcpp/server.h>
#include <grpcpp/server_builder.h>

#include <string>
#include <thread>

#include "src/proto/grpc/testing/echo.grpc.pb.h"
#include "test/core/test_util/port.h"
#include "test/core/test_util/test_config.h"
#include "test/cpp/end2end/test_service_impl.h"
#include "gtest/gtest.h"

namespace grpc {
namespace testing {
namespace {

class WebSocketGracefulShutdownTest : public ::testing::Test {
 protected:
  void SetUp() override {
    port_ = grpc_pick_unused_port_or_die();
    server_address_ = "localhost:" + std::to_string(port_);
  }

  void StartServer() {
    ServerBuilder builder;
    builder.AddListeningPort(server_address_, InsecureServerCredentials());
    builder.RegisterService(&service_);
    builder.AddChannelArgument("grpc.preferred_transport_protocols",
                               std::string("websocket"));
    server_ = builder.BuildAndStart();
    ASSERT_NE(server_, nullptr);
  }

  std::unique_ptr<EchoTestService::Stub> NewStub() {
    ChannelArguments args;
    args.SetString("grpc.preferred_transport_protocols", "websocket");
    auto channel = CreateCustomChannel(server_address_,
                                       InsecureChannelCredentials(), args);
    return EchoTestService::NewStub(channel);
  }

  int port_;
  std::string server_address_;
  TestServiceImpl service_;
  std::unique_ptr<Server> server_;
};

TEST_F(WebSocketGracefulShutdownTest, ShutdownWithNoActiveRpcs) {
  StartServer();

  // Do a quick RPC to ensure the server is fully started.
  auto stub = NewStub();
  EchoRequest request;
  EchoResponse response;
  request.set_message("warmup");
  ClientContext context;
  Status s = stub->Echo(&context, request, &response);
  EXPECT_TRUE(s.ok()) << s.error_message();

  // Now shut down with no active RPCs.
  server_->Shutdown();
  server_.reset();
}

TEST_F(WebSocketGracefulShutdownTest, ShutdownWithActiveRpc) {
  StartServer();
  auto stub = NewStub();

  EchoRequest request;
  EchoResponse response;
  request.set_message("active_rpc_shutdown");
  request.mutable_param()->set_server_sleep_us(5000000);  // 5 seconds
  request.mutable_param()->set_skip_cancelled_check(true);

  ClientContext context;
  context.set_deadline(std::chrono::system_clock::now() +
                       std::chrono::seconds(10));

  Status rpc_status;
  std::thread rpc_thread(
      [&]() { rpc_status = stub->Echo(&context, request, &response); });

  // Let the RPC start, then shut down the server.
  std::this_thread::sleep_for(std::chrono::milliseconds(200));

  // Graceful shutdown with a deadline — gives RPCs time to complete.
  auto deadline =
      std::chrono::system_clock::now() + std::chrono::milliseconds(500);
  server_->Shutdown(deadline);

  rpc_thread.join();

  // The RPC should fail since server shuts down before the 5s sleep completes.
  EXPECT_FALSE(rpc_status.ok());
}

TEST_F(WebSocketGracefulShutdownTest, ClientDisconnect) {
  StartServer();

  {
    // Create a scoped stub+channel that will be destroyed (disconnected).
    auto stub = NewStub();
    EchoRequest request;
    EchoResponse response;
    request.set_message("disconnect_test");
    ClientContext context;
    Status s = stub->Echo(&context, request, &response);
    EXPECT_TRUE(s.ok()) << s.error_message();
  }
  // Channel and stub are destroyed here — server should handle cleanup.

  // Server should still be healthy — verify with another RPC.
  auto stub2 = NewStub();
  EchoRequest request;
  EchoResponse response;
  request.set_message("after_disconnect");
  ClientContext context;
  Status s = stub2->Echo(&context, request, &response);
  EXPECT_TRUE(s.ok()) << s.error_message();
  EXPECT_EQ(response.message(), "after_disconnect");

  server_->Shutdown();
}

TEST_F(WebSocketGracefulShutdownTest, ServerDisconnect) {
  StartServer();
  auto stub = NewStub();

  // Verify server works.
  {
    EchoRequest request;
    EchoResponse response;
    request.set_message("before_kill");
    ClientContext context;
    Status s = stub->Echo(&context, request, &response);
    EXPECT_TRUE(s.ok()) << s.error_message();
  }

  // Kill the server abruptly.
  server_->Shutdown();
  server_.reset();

  // Next RPC should fail with UNAVAILABLE.
  {
    EchoRequest request;
    EchoResponse response;
    request.set_message("after_kill");
    ClientContext context;
    context.set_deadline(std::chrono::system_clock::now() +
                         std::chrono::seconds(2));
    Status s = stub->Echo(&context, request, &response);
    EXPECT_FALSE(s.ok());
    // Expect UNAVAILABLE or DEADLINE_EXCEEDED.
    EXPECT_TRUE(s.error_code() == StatusCode::UNAVAILABLE ||
                s.error_code() == StatusCode::DEADLINE_EXCEEDED)
        << "Expected UNAVAILABLE or DEADLINE_EXCEEDED, got " << s.error_code()
        << ": " << s.error_message();
  }
}

TEST_F(WebSocketGracefulShutdownTest, MultipleShutdownsAreSafe) {
  StartServer();

  auto stub = NewStub();
  EchoRequest request;
  EchoResponse response;
  request.set_message("multi_shutdown");
  ClientContext context;
  Status s = stub->Echo(&context, request, &response);
  EXPECT_TRUE(s.ok()) << s.error_message();

  // Multiple shutdowns should not crash.
  server_->Shutdown();
  server_->Shutdown();
  server_.reset();
}

}  // namespace
}  // namespace testing
}  // namespace grpc

int main(int argc, char** argv) {
  grpc::testing::TestEnvironment env(&argc, argv);
  ::testing::InitGoogleTest(&argc, argv);
  return RUN_ALL_TESTS();
}
