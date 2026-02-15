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

#ifndef GRPC_SRC_CORE_EXT_TRANSPORT_WEBSOCKET_TRANSPORT_STREAM_LISTS_H
#define GRPC_SRC_CORE_EXT_TRANSPORT_WEBSOCKET_TRANSPORT_STREAM_LISTS_H

#include "src/core/ext/transport/websocket/transport/internal.h"

bool grpc_websocket_list_add_writable_stream(grpc_websocket_transport* t,
                                             grpc_websocket_stream* s);
bool grpc_websocket_list_pop_writable_stream(grpc_websocket_transport* t,
                                             grpc_websocket_stream** s);
bool grpc_websocket_list_remove_writable_stream(grpc_websocket_transport* t,
                                                grpc_websocket_stream* s);

bool grpc_websocket_list_add_writing_stream(grpc_websocket_transport* t,
                                            grpc_websocket_stream* s);
bool grpc_websocket_list_have_writing_streams(grpc_websocket_transport* t);
bool grpc_websocket_list_pop_writing_stream(grpc_websocket_transport* t,
                                            grpc_websocket_stream** s);

void grpc_websocket_list_add_waiting_for_concurrency(
    grpc_websocket_transport* t, grpc_websocket_stream* s);
bool grpc_websocket_list_pop_waiting_for_concurrency(
    grpc_websocket_transport* t, grpc_websocket_stream** s);
void grpc_websocket_list_remove_waiting_for_concurrency(
    grpc_websocket_transport* t, grpc_websocket_stream* s);

void grpc_websocket_list_add_stalled_by_transport(grpc_websocket_transport* t,
                                                  grpc_websocket_stream* s);
bool grpc_websocket_list_pop_stalled_by_transport(grpc_websocket_transport* t,
                                                  grpc_websocket_stream** s);
void grpc_websocket_list_remove_stalled_by_transport(
    grpc_websocket_transport* t, grpc_websocket_stream* s);

void grpc_websocket_list_add_stalled_by_stream(grpc_websocket_transport* t,
                                               grpc_websocket_stream* s);
bool grpc_websocket_list_pop_stalled_by_stream(grpc_websocket_transport* t,
                                               grpc_websocket_stream** s);
bool grpc_websocket_list_remove_stalled_by_stream(grpc_websocket_transport* t,
                                                  grpc_websocket_stream* s);

#endif  // GRPC_SRC_CORE_EXT_TRANSPORT_WEBSOCKET_TRANSPORT_STREAM_LISTS_H
