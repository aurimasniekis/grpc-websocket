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

// gRPC server-streaming client compiled for Emscripten/WebAssembly.
//
// Build:  bazel build //examples/cpp/websocket/emscripten:streaming_client_wasm
// --config=wasm Server: bazel run //examples/cpp/websocket:streaming_server

#include <grpcpp/grpcpp.h>

#include <iostream>
#include <memory>
#include <string>

#ifdef BAZEL_BUILD
#include "examples/protos/helloworld.grpc.pb.h"
#else
#include "helloworld.grpc.pb.h"
#endif

using grpc::Channel;
using grpc::ClientContext;
using grpc::ClientReader;
using grpc::Status;
using helloworld::Greeter;
using helloworld::HelloReply;
using helloworld::HelloRequest;

class GreeterClient {
 public:
  GreeterClient(std::shared_ptr<Channel> channel)
      : stub_(Greeter::NewStub(channel)) {}

  void SayHelloStreamReply(const std::string& user) {
    HelloRequest request;
    request.set_name(user);

    ClientContext context;
    HelloReply reply;

    std::unique_ptr<ClientReader<HelloReply>> reader(
        stub_->SayHelloStreamReply(&context, request));

    int count = 0;
    while (reader->Read(&reply)) {
      std::cout << "Received: " << reply.message() << std::endl;
      count++;
    }

    Status status = reader->Finish();
    if (status.ok()) {
      std::cout << "Stream completed successfully. Received " << count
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
  std::string target = "localhost:50051";
  if (argc > 1) {
    target = argv[1];
  }

  grpc::ChannelArguments args;
  args.SetString("grpc.preferred_transport_protocols", "websocket");
  args.SetInt("grpc.native_ws_framing", 1);

  GreeterClient greeter(grpc::CreateCustomChannel(
      target, grpc::InsecureChannelCredentials(), args));

  greeter.SayHelloStreamReply("world");

  return 0;
}
