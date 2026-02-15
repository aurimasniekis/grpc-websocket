# Copyright 2024 gRPC authors.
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

load("//bazel:grpc_build_system.bzl", "grpc_cc_library", "grpc_cc_test", "grpc_package")

licenses(["notice"])

grpc_package(
    name = "test/core/transport/websocket",
    features = [
        "layering_check",
        "parse_headers",
    ],
)

grpc_cc_test(
    name = "ws_frame_codec_test",
    srcs = ["ws_frame_codec_test.cc"],
    external_deps = [
        "gtest",
    ],
    uses_event_engine = False,
    uses_polling = False,
    deps = [
        "//:ws_frame_codec",
    ],
)

grpc_cc_test(
    name = "ws_handshake_test",
    srcs = ["ws_handshake_test.cc"],
    external_deps = [
        "gtest",
        "absl/status",
    ],
    uses_event_engine = False,
    uses_polling = False,
    deps = [
        "//:gpr",
        "//src/core:slice_buffer",
        "//src/core:ws_handshake",
    ],
)

grpc_cc_test(
    name = "ws_endpoint_test",
    srcs = ["ws_endpoint_test.cc"],
    external_deps = [
        "gtest",
        "absl/status",
        "absl/status:statusor",
    ],
    uses_event_engine = False,
    uses_polling = False,
    deps = [
        "//:ws_frame_codec",
        "//src/core:slice",
        "//src/core:slice_buffer",
        "//src/core:ws_endpoint",
    ],
)

grpc_cc_test(
    name = "websocket_end2end_test",
    srcs = ["websocket_end2end_test.cc"],
    external_deps = [
        "gtest",
    ],
    tags = [
        "no_windows",
    ],
    deps = [
        "//:gpr",
        "//:grpc",
        "//:grpc++",
        "//src/proto/grpc/testing:echo_cc_grpc",
        "//src/proto/grpc/testing:echo_messages_cc_proto",
        "//test/core/test_util:grpc_test_util",
        "//test/cpp/end2end:test_service_impl",
        "//test/cpp/util:test_util",
    ],
)

grpc_cc_test(
    name = "websocket_flow_control_test",
    srcs = ["websocket_flow_control_test.cc"],
    external_deps = [
        "gtest",
    ],
    tags = [
        "no_windows",
    ],
    deps = [
        "//:gpr",
        "//:grpc",
        "//:grpc++",
        "//src/proto/grpc/testing:echo_cc_grpc",
        "//src/proto/grpc/testing:echo_messages_cc_proto",
        "//test/core/test_util:grpc_test_util",
        "//test/cpp/end2end:test_service_impl",
        "//test/cpp/util:test_util",
    ],
)

grpc_cc_test(
    name = "websocket_error_handling_test",
    srcs = ["websocket_error_handling_test.cc"],
    external_deps = [
        "gtest",
    ],
    tags = [
        "no_windows",
    ],
    deps = [
        "//:gpr",
        "//:grpc",
        "//:grpc++",
        "//src/proto/grpc/testing:echo_cc_grpc",
        "//src/proto/grpc/testing:echo_messages_cc_proto",
        "//test/core/test_util:grpc_test_util",
        "//test/cpp/end2end:test_service_impl",
        "//test/cpp/util:test_util",
    ],
)

grpc_cc_test(
    name = "websocket_parsing_test",
    srcs = ["websocket_parsing_test.cc"],
    external_deps = [
        "gtest",
    ],
    uses_event_engine = False,
    uses_polling = False,
    deps = [
        "//:ws_frame_codec",
    ],
)

grpc_cc_test(
    name = "websocket_subprotocol_test",
    srcs = ["websocket_subprotocol_test.cc"],
    external_deps = [
        "gtest",
        "absl/status",
    ],
    uses_event_engine = False,
    uses_polling = False,
    deps = [
        "//:gpr",
        "//src/core:slice_buffer",
        "//src/core:ws_handshake",
    ],
)

grpc_cc_test(
    name = "websocket_close_handshake_test",
    srcs = ["websocket_close_handshake_test.cc"],
    external_deps = [
        "gtest",
    ],
    tags = [
        "no_windows",
    ],
    deps = [
        "//:gpr",
        "//:grpc",
        "//:grpc++",
        "//:ws_frame_codec",
        "//src/core:ws_handshake",
        "//src/proto/grpc/testing:echo_cc_grpc",
        "//src/proto/grpc/testing:echo_messages_cc_proto",
        "//test/core/test_util:grpc_test_util",
        "//test/cpp/end2end:test_service_impl",
        "//test/cpp/util:test_util",
    ],
)

grpc_cc_test(
    name = "websocket_ws_ping_pong_test",
    srcs = ["websocket_ws_ping_pong_test.cc"],
    external_deps = [
        "gtest",
    ],
    tags = [
        "no_windows",
    ],
    deps = [
        "//:gpr",
        "//:grpc",
        "//:grpc++",
        "//:ws_frame_codec",
        "//src/core:ws_handshake",
        "//src/proto/grpc/testing:echo_cc_grpc",
        "//src/proto/grpc/testing:echo_messages_cc_proto",
        "//test/core/test_util:grpc_test_util",
        "//test/cpp/end2end:test_service_impl",
        "//test/cpp/util:test_util",
    ],
)

grpc_cc_test(
    name = "websocket_graceful_shutdown_test",
    srcs = ["websocket_graceful_shutdown_test.cc"],
    external_deps = [
        "gtest",
    ],
    tags = [
        "no_windows",
    ],
    deps = [
        "//:gpr",
        "//:grpc",
        "//:grpc++",
        "//src/proto/grpc/testing:echo_cc_grpc",
        "//src/proto/grpc/testing:echo_messages_cc_proto",
        "//test/core/test_util:grpc_test_util",
        "//test/cpp/end2end:test_service_impl",
        "//test/cpp/util:test_util",
    ],
)
