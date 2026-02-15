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

#include "src/core/ext/transport/websocket/transport/stream_lists.h"

#include <grpc/support/port_platform.h>

#include "src/core/ext/transport/websocket/transport/internal.h"
#include "src/core/ext/transport/websocket/transport/legacy_frame.h"
#include "src/core/lib/debug/trace.h"
#include "src/core/util/bitset.h"
#include "src/core/util/grpc_check.h"
#include "absl/log/log.h"

static const char* stream_list_id_string(grpc_websocket_stream_list_id id) {
  switch (id) {
    case GRPC_WEBSOCKET_LIST_WRITABLE:
      return "writable";
    case GRPC_WEBSOCKET_LIST_WRITING:
      return "writing";
    case GRPC_WEBSOCKET_LIST_STALLED_BY_TRANSPORT:
      return "stalled_by_transport";
    case GRPC_WEBSOCKET_LIST_STALLED_BY_STREAM:
      return "stalled_by_stream";
    case GRPC_WEBSOCKET_LIST_WAITING_FOR_CONCURRENCY:
      return "waiting_for_concurrency";
    case STREAM_LIST_COUNT:
      GPR_UNREACHABLE_CODE(return "unknown");
  }
  GPR_UNREACHABLE_CODE(return "unknown");
}

// Core list management.

static bool stream_list_empty(grpc_websocket_transport* t,
                              grpc_websocket_stream_list_id id) {
  return t->lists[id].head == nullptr;
}

static bool stream_list_pop(grpc_websocket_transport* t,
                            grpc_websocket_stream** stream,
                            grpc_websocket_stream_list_id id) {
  grpc_websocket_stream* s = t->lists[id].head;
  if (s) {
    grpc_websocket_stream* new_head = s->links[id].next;
    GRPC_CHECK(s->included.is_set(id));
    if (new_head) {
      t->lists[id].head = new_head;
      new_head->links[id].prev = nullptr;
    } else {
      t->lists[id].head = nullptr;
      t->lists[id].tail = nullptr;
    }
    s->included.clear(id);
  }
  *stream = s;
  if (s && GRPC_TRACE_FLAG_ENABLED(http)) {
    LOG(INFO) << t << "[" << s->id << "][" << (t->is_client ? "cli" : "svr")
              << "]: pop from " << stream_list_id_string(id);
  }
  return s != nullptr;
}

static void stream_list_remove(grpc_websocket_transport* t,
                               grpc_websocket_stream* s,
                               grpc_websocket_stream_list_id id) {
  GRPC_CHECK(s->included.is_set(id));
  s->included.clear(id);
  if (s->links[id].prev) {
    s->links[id].prev->links[id].next = s->links[id].next;
  } else {
    GRPC_CHECK(t->lists[id].head == s);
    t->lists[id].head = s->links[id].next;
  }
  if (s->links[id].next) {
    s->links[id].next->links[id].prev = s->links[id].prev;
  } else {
    t->lists[id].tail = s->links[id].prev;
  }
  GRPC_TRACE_LOG(http, INFO)
      << t << "[" << s->id << "][" << (t->is_client ? "cli" : "svr")
      << "]: remove from " << stream_list_id_string(id);
}

static bool stream_list_maybe_remove(grpc_websocket_transport* t,
                                     grpc_websocket_stream* s,
                                     grpc_websocket_stream_list_id id) {
  if (s->included.is_set(id)) {
    stream_list_remove(t, s, id);
    return true;
  } else {
    return false;
  }
}

static void stream_list_add_tail(grpc_websocket_transport* t,
                                 grpc_websocket_stream* s,
                                 grpc_websocket_stream_list_id id) {
  grpc_websocket_stream* old_tail;
  GRPC_CHECK(!s->included.is_set(id));
  old_tail = t->lists[id].tail;
  s->links[id].next = nullptr;
  s->links[id].prev = old_tail;
  if (old_tail) {
    old_tail->links[id].next = s;
  } else {
    t->lists[id].head = s;
  }
  t->lists[id].tail = s;
  s->included.set(id);
  GRPC_TRACE_LOG(http, INFO)
      << t << "[" << s->id << "][" << (t->is_client ? "cli" : "svr")
      << "]: add to " << stream_list_id_string(id);
}

static void stream_list_add_head(grpc_websocket_transport* t,
                                 grpc_websocket_stream* s,
                                 grpc_websocket_stream_list_id id) {
  grpc_websocket_stream* old_head;
  GRPC_CHECK(!s->included.is_set(id));
  old_head = t->lists[id].head;
  s->links[id].next = old_head;
  s->links[id].prev = nullptr;
  if (old_head) {
    old_head->links[id].prev = s;
  } else {
    t->lists[id].tail = s;
  }
  t->lists[id].head = s;
  s->included.set(id);
  GRPC_TRACE_LOG(http, INFO)
      << t << "[" << s->id << "][" << (t->is_client ? "cli" : "svr")
      << "]: add to " << stream_list_id_string(id);
}

static bool stream_list_add(grpc_websocket_transport* t,
                            grpc_websocket_stream* s,
                            grpc_websocket_stream_list_id id) {
  if (s->included.is_set(id)) {
    return false;
  }
  stream_list_add_tail(t, s, id);
  return true;
}

static bool stream_list_prepend(grpc_websocket_transport* t,
                                grpc_websocket_stream* s,
                                grpc_websocket_stream_list_id id) {
  if (s->included.is_set(id)) {
    return false;
  }
  stream_list_add_head(t, s, id);
  return true;
}

// Wrappers for specializations.

bool grpc_websocket_list_add_writable_stream(grpc_websocket_transport* t,
                                             grpc_websocket_stream* s) {
  GRPC_CHECK_NE(s->id, 0u);
  if (s->send_trailing_metadata != nullptr) {
    return stream_list_prepend(t, s, GRPC_WEBSOCKET_LIST_WRITABLE);
  }
  return stream_list_add(t, s, GRPC_WEBSOCKET_LIST_WRITABLE);
}

bool grpc_websocket_list_pop_writable_stream(grpc_websocket_transport* t,
                                             grpc_websocket_stream** s) {
  return stream_list_pop(t, s, GRPC_WEBSOCKET_LIST_WRITABLE);
}

bool grpc_websocket_list_remove_writable_stream(grpc_websocket_transport* t,
                                                grpc_websocket_stream* s) {
  return stream_list_maybe_remove(t, s, GRPC_WEBSOCKET_LIST_WRITABLE);
}

bool grpc_websocket_list_add_writing_stream(grpc_websocket_transport* t,
                                            grpc_websocket_stream* s) {
  return stream_list_add(t, s, GRPC_WEBSOCKET_LIST_WRITING);
}

bool grpc_websocket_list_have_writing_streams(grpc_websocket_transport* t) {
  return !stream_list_empty(t, GRPC_WEBSOCKET_LIST_WRITING);
}

bool grpc_websocket_list_pop_writing_stream(grpc_websocket_transport* t,
                                            grpc_websocket_stream** s) {
  return stream_list_pop(t, s, GRPC_WEBSOCKET_LIST_WRITING);
}

void grpc_websocket_list_add_waiting_for_concurrency(
    grpc_websocket_transport* t, grpc_websocket_stream* s) {
  stream_list_add(t, s, GRPC_WEBSOCKET_LIST_WAITING_FOR_CONCURRENCY);
}

bool grpc_websocket_list_pop_waiting_for_concurrency(
    grpc_websocket_transport* t, grpc_websocket_stream** s) {
  return stream_list_pop(t, s, GRPC_WEBSOCKET_LIST_WAITING_FOR_CONCURRENCY);
}

void grpc_websocket_list_remove_waiting_for_concurrency(
    grpc_websocket_transport* t, grpc_websocket_stream* s) {
  stream_list_maybe_remove(t, s, GRPC_WEBSOCKET_LIST_WAITING_FOR_CONCURRENCY);
}

void grpc_websocket_list_add_stalled_by_transport(grpc_websocket_transport* t,
                                                  grpc_websocket_stream* s) {
  if (s->send_trailing_metadata != nullptr) {
    stream_list_prepend(t, s, GRPC_WEBSOCKET_LIST_STALLED_BY_TRANSPORT);
  } else {
    stream_list_add(t, s, GRPC_WEBSOCKET_LIST_STALLED_BY_TRANSPORT);
  }
}

bool grpc_websocket_list_pop_stalled_by_transport(grpc_websocket_transport* t,
                                                  grpc_websocket_stream** s) {
  return stream_list_pop(t, s, GRPC_WEBSOCKET_LIST_STALLED_BY_TRANSPORT);
}

void grpc_websocket_list_remove_stalled_by_transport(
    grpc_websocket_transport* t, grpc_websocket_stream* s) {
  stream_list_maybe_remove(t, s, GRPC_WEBSOCKET_LIST_STALLED_BY_TRANSPORT);
}

void grpc_websocket_list_add_stalled_by_stream(grpc_websocket_transport* t,
                                               grpc_websocket_stream* s) {
  stream_list_add(t, s, GRPC_WEBSOCKET_LIST_STALLED_BY_STREAM);
}

bool grpc_websocket_list_pop_stalled_by_stream(grpc_websocket_transport* t,
                                               grpc_websocket_stream** s) {
  return stream_list_pop(t, s, GRPC_WEBSOCKET_LIST_STALLED_BY_STREAM);
}

bool grpc_websocket_list_remove_stalled_by_stream(grpc_websocket_transport* t,
                                                  grpc_websocket_stream* s) {
  return stream_list_maybe_remove(t, s, GRPC_WEBSOCKET_LIST_STALLED_BY_STREAM);
}
