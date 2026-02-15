/*
 *
 * Copyright 2024 gRPC authors.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 *
 */

#include <grpcpp/grpcpp.h>

#include <iostream>
#include <memory>
#include <string>
#include <vector>

#include "absl/flags/flag.h"
#include "absl/flags/parse.h"
#include "absl/log/initialize.h"

#ifdef BAZEL_BUILD
#include "examples/protos/helloworld.grpc.pb.h"
#else
#include "helloworld.grpc.pb.h"
#endif

ABSL_FLAG(std::string, target, "localhost:50051", "Server address");

using grpc::Channel;
using grpc::ClientContext;
using grpc::ClientReaderWriter;
using grpc::Status;
using helloworld::Greeter;
using helloworld::HelloReply;
using helloworld::HelloRequest;

class GreeterClient {
 public:
  GreeterClient(std::shared_ptr<Channel> channel)
      : stub_(Greeter::NewStub(channel)) {}

  void SayHelloBidiStream() {
    ClientContext context;

    std::shared_ptr<ClientReaderWriter<HelloRequest, HelloReply>> stream(
        stub_->SayHelloBidiStream(&context));

    // Send 3 requests.
    std::vector<std::string> names = {"Alice", "Bob", "Carol"};
    for (const auto& name : names) {
      HelloRequest request;
      request.set_name(name);
      stream->Write(request);
      std::cout << "Sent: " << name << std::endl;
    }
    stream->WritesDone();

    // Read all replies.
    HelloReply reply;
    int count = 0;
    while (stream->Read(&reply)) {
      std::cout << "Received: " << reply.message() << std::endl;
      count++;
    }

    Status status = stream->Finish();
    if (status.ok()) {
      std::cout << "Bidi stream completed successfully. Received " << count
                << " messages." << std::endl;
    } else {
      std::cout << "RPC failed: " << status.error_code() << ": "
                << status.error_message() << std::endl;
    }
  }

 private:
  std::unique_ptr<Greeter::Stub> stub_;
};

int main(int argc, char** argv) {
  absl::ParseCommandLine(argc, argv);
  absl::InitializeLog();
  std::string target_str = absl::GetFlag(FLAGS_target);

  grpc::ChannelArguments args;
  args.SetString("grpc.preferred_transport_protocols", "websocket");
  GreeterClient greeter(grpc::CreateCustomChannel(
      target_str, grpc::InsecureChannelCredentials(), args));

  greeter.SayHelloBidiStream();

  return 0;
}
