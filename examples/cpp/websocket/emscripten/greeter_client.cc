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

// gRPC greeter client compiled for Emscripten/WebAssembly.
//
// Uses the standard gRPC C++ API (grpc::CreateCustomChannel, proto stubs)
// with the WebSocket transport in native_ws_framing mode. The browser's
// native WebSocket API handles WS framing; the transport sends/receives
// raw HTTP/2 frames over the WebSocket binary channel.
//
// Build:  bazel build //examples/cpp/websocket/emscripten:greeter_client_wasm
// Server: bazel run //examples/cpp/websocket:greeter_server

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
using grpc::Status;
using helloworld::Greeter;
using helloworld::HelloReply;
using helloworld::HelloRequest;

class GreeterClient {
 public:
  GreeterClient(std::shared_ptr<Channel> channel)
      : stub_(Greeter::NewStub(channel)) {}

  std::string SayHello(const std::string& user) {
    HelloRequest request;
    request.set_name(user);

    HelloReply reply;
    ClientContext context;

    Status status = stub_->SayHello(&context, request, &reply);
    if (status.ok()) {
      return reply.message();
    } else {
      std::cout << status.error_code() << ": " << status.error_message()
                << std::endl;
      return "RPC failed";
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

  // Use WebSocket transport with native WS framing (browser handles framing).
  grpc::ChannelArguments args;
  args.SetString("grpc.preferred_transport_protocols", "websocket");
  args.SetInt("grpc.native_ws_framing", 1);

  GreeterClient greeter(grpc::CreateCustomChannel(
      target, grpc::InsecureChannelCredentials(), args));

  std::string user("world");
  std::string reply = greeter.SayHello(user);
  std::cout << "Greeter received: " << reply << std::endl;

  return 0;
}
