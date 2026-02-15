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

#include "src/proto/grpc/testing/echo.grpc.pb.h"
#include "test/core/test_util/port.h"
#include "test/core/test_util/test_config.h"
#include "test/cpp/end2end/test_service_impl.h"
#include "gtest/gtest.h"

namespace grpc {
namespace testing {
namespace {

class WebSocketErrorHandlingTest : public ::testing::Test {
 protected:
  void SetUp() override {
    int port = grpc_pick_unused_port_or_die();
    server_address_ = "localhost:" + std::to_string(port);

    ServerBuilder builder;
    builder.AddListeningPort(server_address_, InsecureServerCredentials());
    builder.RegisterService(&service_);
    builder.AddChannelArgument("grpc.preferred_transport_protocols",
                               std::string("websocket"));
    server_ = builder.BuildAndStart();
    ASSERT_NE(server_, nullptr);
  }

  void TearDown() override {
    if (server_) {
      server_->Shutdown();
    }
  }

  std::unique_ptr<EchoTestService::Stub> NewStub() {
    ChannelArguments args;
    args.SetString("grpc.preferred_transport_protocols", "websocket");
    auto channel = CreateCustomChannel(server_address_,
                                       InsecureChannelCredentials(), args);
    return EchoTestService::NewStub(channel);
  }

  std::string server_address_;
  TestServiceImpl service_;
  std::unique_ptr<Server> server_;
};

TEST_F(WebSocketErrorHandlingTest, ServerReturnsError) {
  auto stub = NewStub();
  EchoRequest request;
  EchoResponse response;
  request.set_message("error_test");
  // Ask the server to return a specific error code.
  request.mutable_param()->mutable_expected_error()->set_code(
      GRPC_STATUS_INTERNAL);
  request.mutable_param()->mutable_expected_error()->set_error_message(
      "test error");

  ClientContext context;
  Status s = stub->Echo(&context, request, &response);
  EXPECT_FALSE(s.ok());
  EXPECT_EQ(s.error_code(), StatusCode::INTERNAL);
  EXPECT_NE(s.error_message().find("test error"), std::string::npos);
}

TEST_F(WebSocketErrorHandlingTest, UnimplementedMethod) {
  auto stub = NewStub();
  EchoRequest request;
  EchoResponse response;
  request.set_message("unimplemented_test");

  ClientContext context;
  Status s = stub->Unimplemented(&context, request, &response);
  EXPECT_FALSE(s.ok());
  EXPECT_EQ(s.error_code(), StatusCode::UNIMPLEMENTED);
}

TEST_F(WebSocketErrorHandlingTest, TransportShutdownDuringRpc) {
  auto stub = NewStub();
  EchoRequest request;
  EchoResponse response;
  request.set_message("shutdown_test");
  // Ask the server to sleep, then shut down the server while RPC is in flight.
  request.mutable_param()->set_server_sleep_us(2000000);  // 2 seconds
  request.mutable_param()->set_skip_cancelled_check(true);

  ClientContext context;
  context.set_deadline(std::chrono::system_clock::now() +
                       std::chrono::seconds(10));

  // Start RPC in a thread.
  Status rpc_status;
  std::thread rpc_thread(
      [&]() { rpc_status = stub->Echo(&context, request, &response); });

  // Give the RPC time to start, then shut down the server with a deadline.
  std::this_thread::sleep_for(std::chrono::milliseconds(200));
  server_->Shutdown(std::chrono::system_clock::now() +
                    std::chrono::milliseconds(500));

  rpc_thread.join();

  // The RPC should fail (UNAVAILABLE, CANCELLED, or INTERNAL).
  EXPECT_FALSE(rpc_status.ok());
}

TEST_F(WebSocketErrorHandlingTest, MaxMessageSizeExceeded) {
  // Create a channel with a small max receive message size.
  ChannelArguments args;
  args.SetString("grpc.preferred_transport_protocols", "websocket");
  args.SetInt(GRPC_ARG_MAX_RECEIVE_MESSAGE_LENGTH, 1024);  // 1KB max
  auto channel =
      CreateCustomChannel(server_address_, InsecureChannelCredentials(), args);
  auto stub = EchoTestService::NewStub(channel);

  EchoRequest request;
  EchoResponse response;
  // Send a message that will produce a response larger than the limit.
  std::string large_message(2048, 'z');
  request.set_message(large_message);

  ClientContext context;
  Status s = stub->Echo(&context, request, &response);
  EXPECT_FALSE(s.ok());
  // Should get RESOURCE_EXHAUSTED or INTERNAL.
  EXPECT_TRUE(s.error_code() == StatusCode::RESOURCE_EXHAUSTED ||
              s.error_code() == StatusCode::INTERNAL)
      << "Expected RESOURCE_EXHAUSTED or INTERNAL, got " << s.error_code()
      << ": " << s.error_message();
}

TEST_F(WebSocketErrorHandlingTest, ServerReturnsVariousErrorCodes) {
  // Test several gRPC error codes are correctly propagated.
  struct TestCase {
    int grpc_code;
    StatusCode expected;
  };
  std::vector<TestCase> test_cases = {
      {GRPC_STATUS_INVALID_ARGUMENT, StatusCode::INVALID_ARGUMENT},
      {GRPC_STATUS_NOT_FOUND, StatusCode::NOT_FOUND},
      {GRPC_STATUS_PERMISSION_DENIED, StatusCode::PERMISSION_DENIED},
      {GRPC_STATUS_UNAUTHENTICATED, StatusCode::UNAUTHENTICATED},
  };

  for (const auto& tc : test_cases) {
    auto stub = NewStub();
    EchoRequest request;
    EchoResponse response;
    request.set_message("error_code_test");
    request.mutable_param()->mutable_expected_error()->set_code(tc.grpc_code);

    ClientContext context;
    Status s = stub->Echo(&context, request, &response);
    EXPECT_FALSE(s.ok()) << "Expected error for code " << tc.grpc_code;
    EXPECT_EQ(s.error_code(), tc.expected)
        << "Expected " << static_cast<int>(tc.expected) << " got "
        << static_cast<int>(s.error_code());
  }
}

}  // namespace
}  // namespace testing
}  // namespace grpc

int main(int argc, char** argv) {
  grpc::testing::TestEnvironment env(&argc, argv);
  ::testing::InitGoogleTest(&argc, argv);
  return RUN_ALL_TESTS();
}
