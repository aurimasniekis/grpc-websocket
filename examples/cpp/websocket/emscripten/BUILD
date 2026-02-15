# Copyright 2024 the gRPC authors.
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

load("@emsdk//emscripten_toolchain:wasm_rules.bzl", "wasm_cc_binary")
load(":wasm_site.bzl", "wasm_site")

licenses(["notice"])

cc_binary(
    name = "greeter_client",
    srcs = ["greeter_client.cc"],
    defines = ["BAZEL_BUILD"],
    deps = [
        "//:grpc++",
        "//examples/protos:helloworld_cc_grpc",
    ],
)

wasm_cc_binary(
    name = "greeter_client_wasm",
    cc_target = ":greeter_client",
    threads = "emscripten",
)

cc_binary(
    name = "streaming_client",
    srcs = ["streaming_client.cc"],
    defines = ["BAZEL_BUILD"],
    deps = [
        "//:grpc++",
        "//examples/protos:helloworld_cc_grpc",
    ],
)

wasm_cc_binary(
    name = "streaming_client_wasm",
    cc_target = ":streaming_client",
    threads = "emscripten",
)

cc_binary(
    name = "bidi_client",
    srcs = ["bidi_client.cc"],
    defines = ["BAZEL_BUILD"],
    deps = [
        "//:grpc++",
        "//examples/protos:helloworld_cc_grpc",
    ],
)

wasm_cc_binary(
    name = "bidi_client_wasm",
    cc_target = ":bidi_client",
    threads = "emscripten",
)

wasm_site(
    name = "wasm_site",
    htmls = [
        "index.html",
        "streaming.html",
        "bidi.html",
    ],
    server = ["local_server.py"],
    wasm_bins = [
        ":greeter_client_wasm",
        ":streaming_client_wasm",
        ":bidi_client_wasm",
    ],
)
