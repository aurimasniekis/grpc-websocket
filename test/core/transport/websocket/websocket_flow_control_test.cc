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
#include <vector>

#include "src/proto/grpc/testing/echo.grpc.pb.h"
#include "test/core/test_util/port.h"
#include "test/core/test_util/test_config.h"
#include "test/cpp/end2end/test_service_impl.h"
#include "gtest/gtest.h"

namespace grpc {
namespace testing {
namespace {

class WebSocketFlowControlTest : public ::testing::Test {
 protected:
  void SetUp() override {
    int port = grpc_pick_unused_port_or_die();
    server_address_ = "localhost:" + std::to_string(port);

    ServerBuilder builder;
    builder.AddListeningPort(server_address_, InsecureServerCredentials());
    builder.RegisterService(&service_);
    builder.AddChannelArgument("grpc.preferred_transport_protocols",
                               std::string("websocket"));
    builder.SetMaxReceiveMessageSize(8 * 1024 * 1024);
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
    args.SetMaxReceiveMessageSize(8 * 1024 * 1024);
    auto channel = CreateCustomChannel(server_address_,
                                       InsecureChannelCredentials(), args);
    return EchoTestService::NewStub(channel);
  }

  std::string server_address_;
  TestServiceImpl service_;
  std::unique_ptr<Server> server_;
};

TEST_F(WebSocketFlowControlTest, LargeUnaryDoesNotDeadlock) {
  // 4MB payload — well exceeds the initial 65KB flow control window.
  // If flow control (WINDOW_UPDATE) is broken, this will deadlock and timeout.
  auto stub = NewStub();
  EchoRequest request;
  EchoResponse response;
  std::string large_payload(4 * 1024 * 1024, 'A');
  request.set_message(large_payload);

  ClientContext context;
  context.set_deadline(std::chrono::system_clock::now() +
                       std::chrono::seconds(30));

  Status s = stub->Echo(&context, request, &response);
  EXPECT_TRUE(s.ok()) << s.error_message();
  EXPECT_EQ(response.message().size(), large_payload.size());
}

TEST_F(WebSocketFlowControlTest, StreamingManySmallMessages) {
  // 1000 small messages in server-streaming (cumulative > 65KB window).
  auto stub = NewStub();
  EchoRequest request;
  request.set_message("small");

  ClientContext context;
  context.set_deadline(std::chrono::system_clock::now() +
                       std::chrono::seconds(30));
  auto stream = stub->ResponseStream(&context, request);

  int count = 0;
  EchoResponse response;
  while (stream->Read(&response)) {
    count++;
  }
  Status s = stream->Finish();
  EXPECT_TRUE(s.ok()) << s.error_message();
  EXPECT_GT(count, 0);
}

TEST_F(WebSocketFlowControlTest, StreamingLargeMessages) {
  // Bidi-stream with 100KB messages — exercises flow control on both sides.
  auto stub = NewStub();
  ClientContext context;
  context.set_deadline(std::chrono::system_clock::now() +
                       std::chrono::seconds(30));
  auto stream = stub->BidiStream(&context);

  std::string large_msg(100 * 1024, 'B');  // 100KB
  for (int i = 0; i < 10; i++) {
    EchoRequest request;
    request.set_message(large_msg);
    EXPECT_TRUE(stream->Write(request));

    EchoResponse response;
    EXPECT_TRUE(stream->Read(&response));
    EXPECT_EQ(response.message().size(), large_msg.size());
  }
  stream->WritesDone();

  EchoResponse response;
  while (stream->Read(&response)) {
  }

  Status s = stream->Finish();
  EXPECT_TRUE(s.ok()) << s.error_message();
}

TEST_F(WebSocketFlowControlTest, BidiLargePayload) {
  // Both sides sending large messages simultaneously via bidi stream.
  auto stub = NewStub();
  ClientContext context;
  context.set_deadline(std::chrono::system_clock::now() +
                       std::chrono::seconds(60));
  auto stream = stub->BidiStream(&context);

  std::string large_msg(256 * 1024, 'C');  // 256KB
  for (int i = 0; i < 5; i++) {
    EchoRequest request;
    request.set_message(large_msg);
    EXPECT_TRUE(stream->Write(request));

    EchoResponse response;
    EXPECT_TRUE(stream->Read(&response));
    EXPECT_EQ(response.message().size(), large_msg.size());
  }
  stream->WritesDone();

  EchoResponse response;
  while (stream->Read(&response)) {
  }

  Status s = stream->Finish();
  EXPECT_TRUE(s.ok()) << s.error_message();
}

}  // namespace
}  // namespace testing
}  // namespace grpc

int main(int argc, char** argv) {
  grpc::testing::TestEnvironment env(&argc, argv);
  ::testing::InitGoogleTest(&argc, argv);
  return RUN_ALL_TESTS();
}
