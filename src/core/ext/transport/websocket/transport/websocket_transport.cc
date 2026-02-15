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

#include "src/core/ext/transport/websocket/transport/websocket_transport.h"

#include <grpc/event_engine/event_engine.h>
#include <grpc/grpc.h>
#include <grpc/impl/channel_arg_names.h>
#include <grpc/impl/connectivity_state.h>
#include <grpc/slice_buffer.h>
#include <grpc/status.h>
#include <grpc/support/alloc.h>
#include <grpc/support/port_platform.h>
#include <grpc/support/time.h>
#include <inttypes.h>
#include <limits.h>
#include <string.h>
#include <unistd.h>

#include <algorithm>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <limits>
#include <memory>
#include <mutex>
#include <new>
#include <optional>
#include <string>
#include <utility>
#include <variant>
#include <vector>

#include "src/core/call/metadata.h"
#include "src/core/call/metadata_batch.h"
#include "src/core/call/metadata_info.h"
#include "src/core/ext/transport/chttp2/transport/flow_control.h"
#include "src/core/ext/transport/chttp2/transport/frame_goaway.h"
#include "src/core/ext/transport/chttp2/transport/frame_ping.h"
#include "src/core/ext/transport/chttp2/transport/frame_rst_stream.h"
#include "src/core/ext/transport/chttp2/transport/frame_settings.h"
#include "src/core/ext/transport/chttp2/transport/frame_window_update.h"
#include "src/core/ext/transport/chttp2/transport/hpack_encoder.h"
#include "src/core/ext/transport/chttp2/transport/http2_settings.h"
#include "src/core/ext/transport/chttp2/transport/http2_settings_manager.h"
#include "src/core/ext/transport/chttp2/transport/http2_status.h"
#include "src/core/ext/transport/chttp2/transport/ping_abuse_policy.h"
#include "src/core/ext/transport/chttp2/transport/ping_callbacks.h"
#include "src/core/ext/transport/chttp2/transport/ping_rate_policy.h"
#include "src/core/ext/transport/chttp2/transport/write_size_policy.h"
#include "src/core/ext/transport/websocket/transport/internal.h"
#include "src/core/ext/transport/websocket/transport/legacy_frame.h"
#include "src/core/ext/transport/websocket/transport/stream_lists.h"
#include "src/core/ext/transport/websocket/transport/ws_endpoint.h"
#include "src/core/ext/transport/websocket/transport/ws_frame_codec.h"
#include "src/core/lib/channel/channel_args.h"
#include "src/core/lib/iomgr/combiner.h"
#include "src/core/lib/iomgr/endpoint.h"
#include "src/core/lib/iomgr/error.h"
#include "src/core/lib/iomgr/ev_posix.h"
#include "src/core/lib/iomgr/exec_ctx.h"
#include "src/core/lib/resource_quota/arena.h"
#include "src/core/lib/resource_quota/memory_quota.h"
#include "src/core/lib/resource_quota/resource_quota.h"
#include "src/core/lib/slice/slice.h"
#include "src/core/lib/slice/slice_buffer.h"
#include "src/core/lib/slice/slice_internal.h"
#include "src/core/lib/transport/connectivity_state.h"
#include "src/core/lib/transport/error_utils.h"
#include "src/core/lib/transport/transport.h"
#include "src/core/telemetry/call_tracer.h"
#include "src/core/util/bitset.h"
#include "src/core/util/debug_location.h"
#include "src/core/util/grpc_check.h"
#include "src/core/util/ref_counted.h"
#include "src/core/util/status_helper.h"
#include "src/core/util/time.h"
#include "absl/container/flat_hash_map.h"
#include "absl/log/log.h"
#include "absl/status/status.h"
#include "absl/strings/str_cat.h"
#include "absl/strings/string_view.h"

#define DEFAULT_CONNECTION_WINDOW_TARGET (1024 * 1024)
#define MAX_WINDOW 0x7fffffffu
#define MAX_WRITE_BUFFER_SIZE (64 * 1024 * 1024)
#define DEFAULT_MAX_HEADER_LIST_SIZE (16 * 1024)
#define DEFAULT_MAX_PENDING_INDUCED_FRAMES 10000

using EventEngine = ::grpc_event_engine::experimental::EventEngine;
using TaskHandle = ::grpc_event_engine::experimental::EventEngine::TaskHandle;

//
// Global registry + atexit handler for sending WS CLOSE(1000) to peers when
// the process exits without properly cleaning up transports.  This is needed
// because gRPC C++ doesn't guarantee transport Orphan()/destructor is called
// before process exit — internal refs keep the transport alive until the event
// loop drains, which never happens after main() returns.
//
// We store the raw fd and write the CLOSE frame directly with write(),
// bypassing gRPC endpoint abstractions that may be partially torn down.
//
namespace {

struct WsAtExitEntry {
  int fd;
  bool is_client;
};

std::mutex g_ws_atexit_mu;
std::vector<WsAtExitEntry>* g_ws_atexit_fds = nullptr;

void WsSendCloseAtExit() {
  std::lock_guard<std::mutex> lock(g_ws_atexit_mu);
  if (g_ws_atexit_fds == nullptr) return;
  for (const auto& entry : *g_ws_atexit_fds) {
    if (entry.fd < 0) continue;
    if (entry.is_client) {
      // Masked CLOSE frame: FIN+CLOSE, MASK+len=2, mask_key, masked 1000.
      uint8_t frame[8] = {
          0x88,
          0x82,
          0x12,
          0x34,
          0x56,
          0x78,
          static_cast<uint8_t>(0x03 ^ 0x12),
          static_cast<uint8_t>(0xE8 ^ 0x34),
      };
      (void)write(entry.fd, frame, sizeof(frame));
    } else {
      // Unmasked CLOSE frame: FIN+CLOSE, len=2, code 1000.
      uint8_t frame[4] = {0x88, 0x02, 0x03, 0xE8};
      (void)write(entry.fd, frame, sizeof(frame));
    }
  }
  delete g_ws_atexit_fds;
  g_ws_atexit_fds = nullptr;
}

void RegisterWsTransportForAtExit(int fd, bool is_client) {
  std::lock_guard<std::mutex> lock(g_ws_atexit_mu);
  if (g_ws_atexit_fds == nullptr) {
    g_ws_atexit_fds = new std::vector<WsAtExitEntry>();
    std::atexit(WsSendCloseAtExit);
  }
  g_ws_atexit_fds->push_back({fd, is_client});
}

void UnregisterWsTransportForAtExit(int fd) {
  std::lock_guard<std::mutex> lock(g_ws_atexit_mu);
  if (g_ws_atexit_fds == nullptr) return;
  g_ws_atexit_fds->erase(
      std::remove_if(g_ws_atexit_fds->begin(), g_ws_atexit_fds->end(),
                     [fd](const WsAtExitEntry& e) { return e.fd == fd; }),
      g_ws_atexit_fds->end());
}

}  // namespace

namespace grpc_core {

void WsCallTracerWrapper::RecordIncomingBytes(
    const CallTracerInterface::TransportByteSize& transport_byte_size) {
  stream_->stats.incoming.framing_bytes += transport_byte_size.framing_bytes;
  stream_->stats.incoming.data_bytes += transport_byte_size.data_bytes;
  stream_->stats.incoming.header_bytes += transport_byte_size.header_bytes;
}

void WsCallTracerWrapper::RecordOutgoingBytes(
    const CallTracerInterface::TransportByteSize& transport_byte_size) {
  stream_->stats.outgoing.framing_bytes += transport_byte_size.framing_bytes;
  stream_->stats.outgoing.data_bytes += transport_byte_size.data_bytes;
  stream_->stats.outgoing.header_bytes += transport_byte_size.header_bytes;
}

namespace {

// Initialize a grpc_closure to call Fn with t and error.
template <void (*Fn)(RefCountedPtr<grpc_websocket_transport>,
                     grpc_error_handle)>
grpc_closure* InitTransportClosure(RefCountedPtr<grpc_websocket_transport> t,
                                   grpc_closure* c) {
  GRPC_CLOSURE_INIT(
      c,
      [](void* tp, grpc_error_handle error) {
        Fn(RefCountedPtr<grpc_websocket_transport>(
               static_cast<grpc_websocket_transport*>(tp)),
           std::move(error));
      },
      t.release(), nullptr);
  return c;
}

TestOnlyGlobalWebSocketTransportInitCallback test_only_init_callback = nullptr;
TestOnlyGlobalWebSocketTransportDestructCallback test_only_destruct_callback =
    nullptr;
bool test_only_disable_transient_failure_state_notification = false;

}  // namespace

void TestOnlySetGlobalWebSocketTransportInitCallback(
    TestOnlyGlobalWebSocketTransportInitCallback callback) {
  test_only_init_callback = callback;
}

void TestOnlySetGlobalWebSocketTransportDestructCallback(
    TestOnlyGlobalWebSocketTransportDestructCallback callback) {
  test_only_destruct_callback = callback;
}

void TestOnlyGlobalWebSocketTransportDisableTransientFailureStateNotification(
    bool disable) {
  test_only_disable_transient_failure_state_notification = disable;
}

}  // namespace grpc_core

// Forward declarations.
static void write_action_begin_locked(
    grpc_core::RefCountedPtr<grpc_websocket_transport>,
    grpc_error_handle error);
static void write_action(grpc_websocket_transport* t);
static void write_action_end(grpc_core::RefCountedPtr<grpc_websocket_transport>,
                             grpc_error_handle error);
static void write_action_end_locked(
    grpc_core::RefCountedPtr<grpc_websocket_transport>,
    grpc_error_handle error);

static void read_action(grpc_core::RefCountedPtr<grpc_websocket_transport>,
                        grpc_error_handle error);
static void read_action_locked(
    grpc_core::RefCountedPtr<grpc_websocket_transport>,
    grpc_error_handle error);
static void continue_read_action_locked(
    grpc_core::RefCountedPtr<grpc_websocket_transport> t);

static void close_transport_locked(grpc_websocket_transport* t,
                                   grpc_error_handle error);
static void end_all_the_calls(grpc_websocket_transport* t,
                              grpc_error_handle error);
static void maybe_start_some_streams(grpc_websocket_transport* t);
static void connectivity_state_set(grpc_websocket_transport* t,
                                   grpc_connectivity_state state,
                                   const absl::Status& status,
                                   const char* reason);
static void perform_stream_op_locked(void* stream_op,
                                     grpc_error_handle error_ignored);
static void send_ping_locked(grpc_websocket_transport* t,
                             grpc_closure* on_initiate, grpc_closure* on_ack);
static void send_goaway(grpc_websocket_transport* t, grpc_error_handle error,
                        bool immediate_disconnect_hint);

static grpc_closure* add_closure_barrier(grpc_closure* closure) {
  closure->next_data.scratch += CLOSURE_BARRIER_FIRST_REF_BIT;
  return closure;
}

static void send_initial_metadata_locked(
    grpc_transport_stream_op_batch* op, grpc_websocket_stream* s,
    grpc_transport_stream_op_batch_payload* op_payload,
    grpc_websocket_transport* t, grpc_closure* on_complete);
static void send_message_locked(
    grpc_transport_stream_op_batch* op, grpc_websocket_stream* s,
    grpc_transport_stream_op_batch_payload* op_payload,
    grpc_websocket_transport* t, grpc_closure* on_complete);
static void send_trailing_metadata_locked(
    grpc_transport_stream_op_batch* op, grpc_websocket_stream* s,
    grpc_transport_stream_op_batch_payload* op_payload,
    grpc_websocket_transport* t, grpc_closure* on_complete);
static void recv_initial_metadata_locked(
    grpc_websocket_stream* s,
    grpc_transport_stream_op_batch_payload* op_payload,
    grpc_websocket_transport* t);
static void recv_message_locked(
    grpc_websocket_stream* s,
    grpc_transport_stream_op_batch_payload* op_payload,
    grpc_websocket_transport* t);
static void recv_trailing_metadata_locked(
    grpc_websocket_stream* s,
    grpc_transport_stream_op_batch_payload* op_payload,
    grpc_websocket_transport* t);

static const char* get_write_state_name(grpc_websocket_write_state st) {
  switch (st) {
    case GRPC_WEBSOCKET_WRITE_STATE_IDLE:
      return "IDLE";
    case GRPC_WEBSOCKET_WRITE_STATE_WRITING:
      return "WRITING";
    case GRPC_WEBSOCKET_WRITE_STATE_WRITING_WITH_MORE:
      return "WRITING+MORE";
  }
  GPR_UNREACHABLE_CODE(return "UNKNOWN");
}

static void set_write_state(grpc_websocket_transport* t,
                            grpc_websocket_write_state st, const char* reason) {
  GRPC_TRACE_LOG(http, INFO)
      << "W:" << t << " " << (t->is_client ? "CLIENT" : "SERVER") << " ["
      << t->peer_string.as_string_view() << "] state "
      << get_write_state_name(t->write_state) << " -> "
      << get_write_state_name(st) << " [" << reason << "]";
  t->write_state = st;
  if (st == GRPC_WEBSOCKET_WRITE_STATE_IDLE) {
    grpc_core::ExecCtx::RunList(DEBUG_LOCATION, &t->run_after_write);
    if (!t->close_transport_on_writes_finished.ok()) {
      grpc_error_handle err = t->close_transport_on_writes_finished;
      t->close_transport_on_writes_finished = absl::OkStatus();
      close_transport_locked(t, err);
    }
  }
}

//
// TRANSPORT CONSTRUCTOR / DESTRUCTOR
//

grpc_websocket_transport::grpc_websocket_transport(
    const grpc_core::ChannelArgs& channel_args,
    grpc_core::OrphanablePtr<grpc_endpoint> endpoint, const bool is_client)
    : ep(std::move(endpoint)),
      peer_string(
          grpc_core::Slice::FromCopiedString(grpc_endpoint_get_peer(ep.get()))),
      memory_owner(channel_args.GetObject<grpc_core::ResourceQuota>()
                       ->memory_quota()
                       ->CreateMemoryOwner()),
      stream_quota(
          channel_args.GetObject<grpc_core::ResourceQuota>()->stream_quota()),
      self_reservation(
          memory_owner.MakeReservation(sizeof(grpc_websocket_transport))),
      event_engine(
          channel_args
              .GetObjectRef<grpc_event_engine::experimental::EventEngine>()),
      combiner(grpc_combiner_create(event_engine)),
      state_tracker(is_client ? "ws_client_transport" : "ws_server_transport",
                    GRPC_CHANNEL_READY),
      next_stream_id(is_client ? 1 : 2),
      ping_abuse_policy(channel_args),
      ping_rate_policy(channel_args, is_client),
      flow_control(
          peer_string.as_string_view(),
          channel_args.GetBool(GRPC_ARG_HTTP2_BDP_PROBE).value_or(true),
          &memory_owner),
      // WebSocket transport starts in WS_HEADER state (no HTTP/2 preface).
      // When native_ws_framing is enabled, start directly in gRPC frame state.
      deframe_state(
          channel_args.GetBool(GRPC_ARG_NATIVE_WS_FRAMING).value_or(false)
              ? GRPC_WS_DTS_READING_GRPC_FRAME_HEADER
              : GRPC_WS_DTS_READING_WS_HEADER),
      is_client(is_client),
      native_ws_framing(
          channel_args.GetBool(GRPC_ARG_NATIVE_WS_FRAMING).value_or(false)) {
  context_list = new grpc_core::ContextList();

  grpc_slice_buffer_init(&read_buffer);
  // NOTE: No HTTP/2 connection preface string for WebSocket transport.
  // The WebSocket handshake replaces it.
  grpc_slice_buffer_init(&qbuf);
  grpc_slice_buffer_init(&ws_control_qbuf);
  grpc_chttp2_goaway_parser_init(&goaway_parser);

  if (is_client) {
    settings.mutable_local().SetEnablePush(false);
    settings.mutable_local().SetMaxConcurrentStreams(0);
  }
  settings.mutable_local().SetMaxHeaderListSize(DEFAULT_MAX_HEADER_LIST_SIZE);
  settings.mutable_local().SetAllowTrueBinaryMetadata(true);

  max_header_list_size_soft_limit =
      grpc_core::GetSoftLimitFromChannelArgs(channel_args);

  // Read keepalive and other channel args.
  keepalive_time =
      channel_args.GetDurationFromIntMillis(GRPC_ARG_KEEPALIVE_TIME_MS)
          .value_or(grpc_core::Duration::Infinity());
  keepalive_timeout =
      channel_args.GetDurationFromIntMillis(GRPC_ARG_KEEPALIVE_TIMEOUT_MS)
          .value_or(grpc_core::Duration::Seconds(20));
  keepalive_permit_without_calls =
      channel_args.GetBool(GRPC_ARG_KEEPALIVE_PERMIT_WITHOUT_CALLS)
          .value_or(false);

  max_requests_per_read =
      channel_args.GetInt("grpc.http2.max_requests_per_read").value_or(1000);

  ping_timeout =
      channel_args.GetDurationFromIntMillis(GRPC_ARG_KEEPALIVE_TIMEOUT_MS)
          .value_or(grpc_core::Duration::Seconds(20));
  settings_timeout = grpc_core::Duration::Seconds(
      channel_args.GetInt("grpc.http2.settings_timeout").value_or(60));

  next_adjusted_keepalive_timestamp = grpc_core::Timestamp::InfPast();
  num_incoming_streams_before_settings_ack =
      settings.local().max_concurrent_streams();

  keepalive_state = GRPC_WEBSOCKET_KEEPALIVE_STATE_WAITING;

  GRPC_TRACE_LOG(http, INFO)
      << "WS_TRANSPORT: constructor is_client=" << is_client
      << " peer=" << peer_string.as_string_view();

  // Register raw fd for atexit WS CLOSE cleanup in case the transport is
  // never properly cleaned up before process exit (common for client
  // transports where Orphan() never fires because internal refs prevent the
  // channel stack from being destroyed before main() returns).
  {
    int atexit_fd = grpc_endpoint_get_fd(ep.get());
    if (atexit_fd >= 0) {
      RegisterWsTransportForAtExit(atexit_fd, is_client);
    }
  }

  grpc_websocket_initiate_write(this,
                                GRPC_WEBSOCKET_INITIATE_WRITE_INITIAL_WRITE);

  if (grpc_core::test_only_init_callback != nullptr) {
    grpc_core::test_only_init_callback();
  }

  if (channel_args.GetBool(GRPC_ARG_ENABLE_CHANNELZ)
          .value_or(GRPC_ENABLE_CHANNELZ_DEFAULT)) {
    channelz_socket =
        grpc_core::MakeRefCounted<grpc_core::channelz::SocketNode>(
            std::string(grpc_endpoint_get_local_address(ep.get())),
            std::string(peer_string.as_string_view()),
            absl::StrCat(GetTransportName(), " ", peer_string.as_string_view()),
            channel_args
                .GetObjectRef<grpc_core::channelz::SocketNode::Security>());
    channelz_data_source =
        std::make_unique<grpc_websocket_transport::ChannelzDataSource>(this);
  }
}

grpc_websocket_transport::~grpc_websocket_transport() {
  // Unregister from atexit handler (prevents double-send if destructor runs
  // normally during gRPC shutdown).
  if (ep != nullptr) {
    int atexit_fd = grpc_endpoint_get_fd(ep.get());
    if (atexit_fd >= 0) {
      UnregisterWsTransportForAtExit(atexit_fd);
    }
  }
  // If the endpoint is still alive (close_transport_locked was never called,
  // e.g., process exit without explicit shutdown), send a WS CLOSE frame
  // synchronously so the peer sees a clean disconnect (code 1000) rather
  // than abnormal closure (code 1006).
  if (!ws_close_sent && ep != nullptr) {
    ws_close_sent = true;
    uint8_t code_buf[2] = {0x03, 0xE8};  // 1000 = Normal Closure
    grpc_core::SliceBuffer close_payload;
    close_payload.Append(grpc_core::Slice::FromCopiedBuffer(
        reinterpret_cast<const char*>(code_buf), 2));
    grpc_core::SliceBuffer close_frame;
    grpc_core::websocket::WsEndpoint::EncodeFrame(
        grpc_core::websocket::WsOpcode::kClose, close_payload, is_client, 0,
        &close_frame);
    grpc_endpoint_write(ep.get(), close_frame.c_slice_buffer(), nullptr,
                        /*arg=*/{});
  }
  grpc_slice_buffer_destroy(&read_buffer);
  grpc_slice_buffer_destroy(&qbuf);
  grpc_slice_buffer_destroy(&ws_control_qbuf);
  grpc_chttp2_goaway_parser_destroy(&goaway_parser);
  gpr_free(ping_acks);
  GRPC_COMBINER_UNREF(combiner, "websocket_transport");
  delete context_list;

  if (grpc_core::test_only_destruct_callback != nullptr) {
    grpc_core::test_only_destruct_callback();
  }
}

absl::string_view grpc_websocket_transport::GetTransportName() const {
  return "websocket";
}

size_t grpc_websocket_transport::SizeOfStream() const {
  return sizeof(grpc_websocket_stream);
}

bool grpc_websocket_transport::
    HackyDisableStreamOpBatchCoalescingInConnectedChannel() const {
  return false;
}

static void destroy_transport_locked(void* tp, grpc_error_handle) {
  grpc_core::RefCountedPtr<grpc_websocket_transport> t(
      static_cast<grpc_websocket_transport*>(tp));
  t->destroying = 1;
  close_transport_locked(t.get(), GRPC_ERROR_CREATE("Transport destroyed"));
  t->memory_owner.Reset();
}

void grpc_websocket_transport::Orphan() {
  channelz_data_source.reset();
  combiner->Run(GRPC_CLOSURE_CREATE(destroy_transport_locked, this, nullptr),
                absl::OkStatus());
}

//
// STREAM MANAGEMENT
//

grpc_websocket_stream::grpc_websocket_stream(grpc_websocket_transport* t,
                                             grpc_stream_refcount* refcount,
                                             const void* server_data,
                                             grpc_core::Arena* arena)
    : t(t->Ref()),
      refcount(refcount),
      arena(arena),
      flow_control(&t->flow_control),
      call_tracer_wrapper(this) {
  if (server_data != nullptr) {
    id = static_cast<uint32_t>(reinterpret_cast<uintptr_t>(server_data));
    *t->accepting_stream = this;
    t->stream_map.emplace(id, this);
  }
  grpc_slice_buffer_init(&frame_storage);
  grpc_slice_buffer_init(&flow_controlled_buffer);
  GRPC_CLOSURE_INIT(
      &destroy_stream, [](void*, grpc_error_handle) {}, nullptr, nullptr);
}

grpc_websocket_stream::~grpc_websocket_stream() {
  grpc_slice_buffer_destroy(&frame_storage);
  grpc_slice_buffer_destroy(&flow_controlled_buffer);
  if (destroy_stream_arg != nullptr) {
    grpc_core::ExecCtx::Run(DEBUG_LOCATION, destroy_stream_arg,
                            absl::OkStatus());
  }
}

void grpc_websocket_transport::InitStream(grpc_stream* gs,
                                          grpc_stream_refcount* refcount,
                                          const void* server_data,
                                          grpc_core::Arena* arena) {
  new (gs) grpc_websocket_stream(this, refcount, server_data, arena);
}

static void destroy_stream_locked(void* sp, grpc_error_handle) {
  grpc_websocket_stream* s = static_cast<grpc_websocket_stream*>(sp);
  s->~grpc_websocket_stream();
}

void grpc_websocket_transport::DestroyStream(
    grpc_stream* gs, grpc_closure* then_schedule_closure) {
  grpc_websocket_stream* s = reinterpret_cast<grpc_websocket_stream*>(gs);
  s->destroy_stream_arg = then_schedule_closure;
  combiner->Run(
      GRPC_CLOSURE_INIT(&s->destroy_stream, destroy_stream_locked, s, nullptr),
      absl::OkStatus());
}

//
// INITIATE WRITE
//

void grpc_websocket_initiate_write(
    grpc_websocket_transport* t, grpc_websocket_initiate_write_reason reason) {
  switch (t->write_state) {
    case GRPC_WEBSOCKET_WRITE_STATE_IDLE:
      set_write_state(t, GRPC_WEBSOCKET_WRITE_STATE_WRITING,
                      grpc_websocket_initiate_write_reason_string(reason));
      t->combiner->FinallyRun(
          grpc_core::InitTransportClosure<write_action_begin_locked>(
              t->Ref(), &t->write_action_begin_locked),
          absl::OkStatus());
      break;
    case GRPC_WEBSOCKET_WRITE_STATE_WRITING:
      set_write_state(t, GRPC_WEBSOCKET_WRITE_STATE_WRITING_WITH_MORE,
                      grpc_websocket_initiate_write_reason_string(reason));
      break;
    case GRPC_WEBSOCKET_WRITE_STATE_WRITING_WITH_MORE:
      break;
  }
}

//
// WRITE CALLBACKS
//

static void write_action_begin_locked(
    grpc_core::RefCountedPtr<grpc_websocket_transport> t, grpc_error_handle) {
  GRPC_TRACE_LOG(http, INFO)
      << "WS_TRANSPORT: write_action_begin_locked is_client=" << t->is_client;
  GRPC_CHECK(t->write_state != GRPC_WEBSOCKET_WRITE_STATE_IDLE);
  grpc_websocket_begin_write_result r;
  if (!t->closed_with_error.ok()) {
    r.writing = false;
  } else {
    r = grpc_websocket_begin_write(t.get());
  }
  if (r.writing) {
    set_write_state(t.get(),
                    r.partial ? GRPC_WEBSOCKET_WRITE_STATE_WRITING_WITH_MORE
                              : GRPC_WEBSOCKET_WRITE_STATE_WRITING,
                    r.partial ? "begin writing (partial)" : "begin writing");
    write_action(t.get());
    if (t->reading_paused_on_pending_induced_frames) {
      GRPC_CHECK_EQ(t->num_pending_induced_frames, 0u);
      t->reading_paused_on_pending_induced_frames = false;
      continue_read_action_locked(std::move(t));
    }
  } else {
    set_write_state(t.get(), GRPC_WEBSOCKET_WRITE_STATE_IDLE,
                    "begin writing nothing");
  }
}

static void write_action(grpc_websocket_transport* t) {
  GRPC_TRACE_LOG(http, INFO) << "WS_TRANSPORT: write_action outbuf_count="
                             << t->outbuf.c_slice_buffer()->count
                             << " outbuf_length=" << t->outbuf.Length()
                             << " is_client=" << t->is_client;
  // The outbuf has already been wrapped in WebSocket frames by
  // grpc_websocket_begin_write. Just write to the endpoint.
  grpc_endpoint_write(t->ep.get(), t->outbuf.c_slice_buffer(),
                      grpc_core::InitTransportClosure<write_action_end>(
                          t->Ref(), &t->write_action_end_locked),
                      /*args=*/{});
}

static void write_action_end(
    grpc_core::RefCountedPtr<grpc_websocket_transport> t,
    grpc_error_handle error) {
  auto* tp = t.get();
  tp->combiner->Run(grpc_core::InitTransportClosure<write_action_end_locked>(
                        std::move(t), &tp->write_action_end_locked),
                    std::move(error));
}

static void write_action_end_locked(
    grpc_core::RefCountedPtr<grpc_websocket_transport> t,
    grpc_error_handle error) {
  GRPC_TRACE_LOG(http, INFO)
      << "WS_TRANSPORT: write_action_end_locked is_client=" << t->is_client
      << " error=" << error.ToString();
  t->write_size_policy.EndWrite(error.ok());

  bool closed = false;
  if (!error.ok()) {
    close_transport_locked(t.get(), error);
    closed = true;
  }

  if (t->sent_goaway_state == GRPC_WEBSOCKET_FINAL_GOAWAY_SEND_SCHEDULED) {
    t->sent_goaway_state = GRPC_WEBSOCKET_FINAL_GOAWAY_SENT;
    closed = true;
    if (t->stream_map.empty()) {
      close_transport_locked(t.get(), GRPC_ERROR_CREATE("goaway sent"));
    }
  }

  switch (t->write_state) {
    case GRPC_WEBSOCKET_WRITE_STATE_IDLE:
      GPR_UNREACHABLE_CODE(break);
    case GRPC_WEBSOCKET_WRITE_STATE_WRITING:
      set_write_state(t.get(), GRPC_WEBSOCKET_WRITE_STATE_IDLE,
                      "finish writing");
      break;
    case GRPC_WEBSOCKET_WRITE_STATE_WRITING_WITH_MORE:
      set_write_state(t.get(), GRPC_WEBSOCKET_WRITE_STATE_WRITING,
                      "continue writing");
      // If the transport is closed, we will retry writing on the endpoint
      // and next write may contain part of the currently serialized frames.
      // So, we should only call the run_after_write callbacks when the next
      // write finishes, or the callbacks will be invoked when the stream is
      // closed.
      if (!closed) {
        grpc_core::ExecCtx::RunList(DEBUG_LOCATION, &t->run_after_write);
      }
      // Always schedule the next write cycle via FinallyRun, even when
      // closed. write_action_begin_locked will check closed_with_error and
      // short-circuit to set_write_state(IDLE), which triggers the deferred
      // close_transport_on_writes_finished cleanup.
      t->combiner->FinallyRun(
          grpc_core::InitTransportClosure<write_action_begin_locked>(
              t, &t->write_action_begin_locked),
          absl::OkStatus());
      break;
  }

  grpc_websocket_end_write(t.get(), error);
}

//
// READ CALLBACKS
//

static void read_action(grpc_core::RefCountedPtr<grpc_websocket_transport> t,
                        grpc_error_handle error) {
  auto* tp = t.get();
  tp->combiner->Run(grpc_core::InitTransportClosure<read_action_locked>(
                        std::move(t), &tp->read_action_locked),
                    std::move(error));
}

static void read_action_parse_loop_locked(
    grpc_core::RefCountedPtr<grpc_websocket_transport> t,
    grpc_error_handle error) {
  if (!error.ok()) {
    close_transport_locked(t.get(), error);
    return;
  }

  for (size_t i = 0; i < t->read_buffer.count && error.ok(); i++) {
    size_t requests_started = 0;
    auto result = grpc_websocket_perform_read(t.get(), t->read_buffer.slices[i],
                                              requests_started);
    if (auto* partial_read_size = std::get_if<size_t>(&result)) {
      // Partial consumption: preserve unconsumed data for next parse cycle.
      // Remove fully consumed slices [0, i).
      for (size_t j = 0; j < i; j++) {
        grpc_core::CSliceUnref(grpc_slice_buffer_take_first(&t->read_buffer));
      }
      // Trim the partially consumed slice.
      grpc_slice_buffer_sub_first(&t->read_buffer, *partial_read_size,
                                  GRPC_SLICE_LENGTH(t->read_buffer.slices[0]));
      // Force offload and re-schedule parse to avoid starvation.
      t->combiner->ForceOffload();
      auto* tp = t.get();
      tp->combiner->Run(
          grpc_core::InitTransportClosure<read_action_parse_loop_locked>(
              std::move(t), &tp->read_action_locked),
          std::move(error));
      return;
    } else {
      error = std::get<absl::Status>(result);
    }
  }

  bool keep_reading = false;
  // Check if transport was closed during parsing (matches chttp2 pattern).
  if (error.ok() && !t->closed_with_error.ok()) {
    error = GRPC_ERROR_CREATE_REFERENCING("Transport closed",
                                          &t->closed_with_error, 1);
  }
  if (!error.ok()) {
    close_transport_locked(t.get(), error);
  } else if (t->closed_with_error.ok()) {
    keep_reading = true;
  }
  grpc_slice_buffer_reset_and_unref(&t->read_buffer);

  if (keep_reading) {
    if (t->num_pending_induced_frames >= DEFAULT_MAX_PENDING_INDUCED_FRAMES) {
      t->reading_paused_on_pending_induced_frames = true;
    } else {
      continue_read_action_locked(std::move(t));
    }
  }
}

static void read_action_locked(
    grpc_core::RefCountedPtr<grpc_websocket_transport> t,
    grpc_error_handle error) {
  GRPC_TRACE_LOG(http, INFO)
      << "WS_TRANSPORT: read_action_locked is_client=" << t->is_client
      << " read_buffer_count=" << t->read_buffer.count
      << " error=" << error.ToString();
  t->keepalive_incoming_data_wanted = false;
  if (t->keepalive_ping_timeout_handle != TaskHandle::kInvalid) {
    t->event_engine->Cancel(
        std::exchange(t->keepalive_ping_timeout_handle, TaskHandle::kInvalid));
  }
  grpc_error_handle err = error;
  if (!err.ok()) {
    err = GRPC_ERROR_CREATE_REFERENCING("Endpoint read failed", &err, 1);
  }
  std::swap(err, error);
  read_action_parse_loop_locked(std::move(t), std::move(err));
}

static void continue_read_action_locked(
    grpc_core::RefCountedPtr<grpc_websocket_transport> t) {
  const bool urgent = !t->goaway_error.ok();
  auto* tp = t.get();
  grpc_endpoint_read(tp->ep.get(), &tp->read_buffer,
                     grpc_core::InitTransportClosure<read_action>(
                         std::move(t), &tp->read_action_locked),
                     urgent, grpc_websocket_min_read_progress_size(tp));
}

//
// PERFORM STREAM OP
//

#define MAX_CLIENT_STREAM_ID 0x7fffffffu

static void maybe_start_some_streams(grpc_websocket_transport* t) {
  grpc_websocket_stream* s;
  // Cancel out streams that haven't yet started if we have received a GOAWAY.
  if (!t->goaway_error.ok()) {
    while (grpc_websocket_list_pop_waiting_for_concurrency(t, &s)) {
      grpc_websocket_cancel_stream(t, s, t->goaway_error, false,
                                   grpc_core::ServerMetadataHandle());
    }
    return;
  }
  // Start streams where we have free stream ids and free concurrency.
  while (t->next_stream_id <= MAX_CLIENT_STREAM_ID &&
         t->stream_map.size() < t->settings.peer().max_concurrent_streams() &&
         grpc_websocket_list_pop_waiting_for_concurrency(t, &s)) {
    GRPC_CHECK_EQ(s->id, 0u);
    s->id = t->next_stream_id;
    t->next_stream_id += 2;

    if (t->next_stream_id >= MAX_CLIENT_STREAM_ID) {
      connectivity_state_set(t, GRPC_CHANNEL_TRANSIENT_FAILURE,
                             absl::UnavailableError("Stream IDs exhausted"),
                             "no_more_stream_ids");
    }

    t->stream_map.emplace(s->id, s);
    grpc_websocket_mark_stream_writable(t, s);
    grpc_websocket_initiate_write(
        t, GRPC_WEBSOCKET_INITIATE_WRITE_START_NEW_STREAM);
  }
  // Cancel out streams that will never be started.
  if (t->next_stream_id >= MAX_CLIENT_STREAM_ID) {
    while (grpc_websocket_list_pop_waiting_for_concurrency(t, &s)) {
      grpc_websocket_cancel_stream(
          t, s,
          grpc_error_set_int(GRPC_ERROR_CREATE("Stream IDs exhausted"),
                             grpc_core::StatusIntProperty::kRpcStatus,
                             GRPC_STATUS_UNAVAILABLE),
          false, grpc_core::ServerMetadataHandle());
    }
  }
}

static void send_initial_metadata_locked(
    grpc_transport_stream_op_batch* op, grpc_websocket_stream* s,
    grpc_transport_stream_op_batch_payload* op_payload,
    grpc_websocket_transport* t, grpc_closure* on_complete) {
  GRPC_CHECK_EQ(s->send_initial_metadata_finished, nullptr);
  on_complete->next_data.scratch |= CLOSURE_BARRIER_MAY_COVER_WRITE;

  s->send_initial_metadata_finished = add_closure_barrier(on_complete);
  s->send_initial_metadata =
      op_payload->send_initial_metadata.send_initial_metadata;

  if (!s->write_closed) {
    if (t->is_client) {
      if (t->closed_with_error.ok()) {
        GRPC_CHECK_EQ(s->id, 0u);
        grpc_websocket_list_add_waiting_for_concurrency(t, s);
        maybe_start_some_streams(t);
      } else {
        grpc_websocket_cancel_stream(
            t, s,
            grpc_error_set_int(
                GRPC_ERROR_CREATE_REFERENCING("Transport closed",
                                              &t->closed_with_error, 1),
                grpc_core::StatusIntProperty::kRpcStatus,
                GRPC_STATUS_UNAVAILABLE),
            false, grpc_core::ServerMetadataHandle());
      }
    } else {
      GRPC_CHECK_NE(s->id, 0u);
      grpc_websocket_mark_stream_writable(t, s);
      grpc_websocket_initiate_write(
          t, GRPC_WEBSOCKET_INITIATE_WRITE_SEND_INITIAL_METADATA);
    }
  } else {
    s->send_initial_metadata = nullptr;
    grpc_websocket_complete_closure_step(
        t, &s->send_initial_metadata_finished,
        GRPC_ERROR_CREATE(
            "Attempt to send initial metadata after stream was closed"),
        "send_initial_metadata_finished");
  }
}

static void send_message_locked(
    grpc_transport_stream_op_batch* op, grpc_websocket_stream* s,
    grpc_transport_stream_op_batch_payload* op_payload,
    grpc_websocket_transport* t, grpc_closure* on_complete) {
  if (s->write_closed) {
    // Stream already closed (e.g., cancel_stream ran from
    // send_initial_metadata_locked before we got here).
    // Must use proper barrier pattern: add a barrier then immediately
    // complete it. Directly completing on_complete (passed by value) would
    // cause a double-run because the caller's copy isn't nullified.
    on_complete->next_data.scratch |= CLOSURE_BARRIER_MAY_COVER_WRITE;
    s->send_message_finished = add_closure_barrier(on_complete);
    grpc_websocket_complete_closure_step(
        t, &s->send_message_finished,
        GRPC_ERROR_CREATE("Attempt to send message after stream was closed"),
        "send_message_finished");
    return;
  }
  // Serialize the message into the flow-controlled buffer.
  auto& msg = op_payload->send_message.send_message;
  // Append length-prefixed gRPC message to the flow-controlled buffer.
  uint8_t header[5];
  header[0] = 0;  // No compression.
  uint32_t len = static_cast<uint32_t>(msg->Length());
  header[1] = static_cast<uint8_t>(len >> 24);
  header[2] = static_cast<uint8_t>(len >> 16);
  header[3] = static_cast<uint8_t>(len >> 8);
  header[4] = static_cast<uint8_t>(len);
  grpc_slice hdr =
      grpc_slice_from_copied_buffer(reinterpret_cast<const char*>(header), 5);
  grpc_slice_buffer_add(&s->flow_controlled_buffer, hdr);
  {
    grpc_core::SliceBuffer tmp;
    msg->MoveFirstNBytesIntoSliceBuffer(msg->Length(), tmp);
    grpc_slice_buffer_move_into(tmp.c_slice_buffer(),
                                &s->flow_controlled_buffer);
  }

  on_complete->next_data.scratch |= CLOSURE_BARRIER_MAY_COVER_WRITE;
  s->send_message_finished = add_closure_barrier(on_complete);

  grpc_websocket_mark_stream_writable(t, s);
  grpc_websocket_initiate_write(t, GRPC_WEBSOCKET_INITIATE_WRITE_SEND_MESSAGE);
}

static void send_trailing_metadata_locked(
    grpc_transport_stream_op_batch* op, grpc_websocket_stream* s,
    grpc_transport_stream_op_batch_payload* op_payload,
    grpc_websocket_transport* t, grpc_closure* on_complete) {
  if (s->id == 0 || s->write_closed) {
    // Stream never started or already closed (e.g., transport closed before
    // stream got an ID, or cancel_stream ran earlier in this batch).
    // Don't add a barrier that will never be released.
    return;
  }
  s->send_trailing_metadata =
      op_payload->send_trailing_metadata.send_trailing_metadata;
  s->sent_trailing_metadata_op = op_payload->send_trailing_metadata.sent;
  on_complete->next_data.scratch |= CLOSURE_BARRIER_MAY_COVER_WRITE;
  s->send_trailing_metadata_finished = add_closure_barrier(on_complete);

  grpc_websocket_mark_stream_writable(t, s);
  grpc_websocket_initiate_write(
      t, GRPC_WEBSOCKET_INITIATE_WRITE_SEND_TRAILING_METADATA);
}

static void recv_initial_metadata_locked(
    grpc_websocket_stream* s,
    grpc_transport_stream_op_batch_payload* op_payload,
    grpc_websocket_transport* t) {
  s->recv_initial_metadata =
      op_payload->recv_initial_metadata.recv_initial_metadata;
  s->recv_initial_metadata_ready =
      op_payload->recv_initial_metadata.recv_initial_metadata_ready;
  s->trailing_metadata_available =
      op_payload->recv_initial_metadata.trailing_metadata_available;
  grpc_websocket_maybe_complete_recv_initial_metadata(t, s);
}

static void recv_message_locked(
    grpc_websocket_stream* s,
    grpc_transport_stream_op_batch_payload* op_payload,
    grpc_websocket_transport* t) {
  s->recv_message = op_payload->recv_message.recv_message;
  s->recv_message_flags = op_payload->recv_message.flags;
  s->call_failed_before_recv_message =
      op_payload->recv_message.call_failed_before_recv_message;
  s->recv_message_ready = op_payload->recv_message.recv_message_ready;
  grpc_websocket_maybe_complete_recv_message(t, s);
}

static void recv_trailing_metadata_locked(
    grpc_websocket_stream* s,
    grpc_transport_stream_op_batch_payload* op_payload,
    grpc_websocket_transport* t) {
  s->recv_trailing_metadata =
      op_payload->recv_trailing_metadata.recv_trailing_metadata;
  s->recv_trailing_metadata_finished =
      op_payload->recv_trailing_metadata.recv_trailing_metadata_ready;
  s->collecting_stats = op_payload->recv_trailing_metadata.collect_stats;
  grpc_websocket_maybe_complete_recv_trailing_metadata(t, s);
}

static void perform_stream_op_locked(void* stream_op, grpc_error_handle) {
  grpc_transport_stream_op_batch* op =
      static_cast<grpc_transport_stream_op_batch*>(stream_op);
  grpc_websocket_stream* s =
      static_cast<grpc_websocket_stream*>(op->handler_private.extra_arg);
  grpc_transport_stream_op_batch_payload* op_payload = op->payload;
  grpc_websocket_transport* t = s->t.get();

  GRPC_TRACE_LOG(http, INFO)
      << "perform_stream_op_locked[s=" << s << "; op=" << op
      << "]: " << grpc_transport_stream_op_batch_string(op, false);

  GRPC_TRACE_LOG(http, INFO)
      << "WS_TRANSPORT: perform_stream_op_locked is_client=" << t->is_client
      << " stream_id=" << s->id
      << " send_initial_metadata=" << op->send_initial_metadata
      << " send_message=" << op->send_message
      << " send_trailing_metadata=" << op->send_trailing_metadata
      << " recv_initial_metadata=" << op->recv_initial_metadata
      << " recv_message=" << op->recv_message
      << " recv_trailing_metadata=" << op->recv_trailing_metadata
      << " cancel_stream=" << op->cancel_stream;

  grpc_closure* on_complete = op->on_complete;
  if (on_complete != nullptr) {
    on_complete->next_data.scratch = CLOSURE_BARRIER_FIRST_REF_BIT;
    on_complete->error_data.error = 0;
  }

  if (op->cancel_stream) {
    grpc_websocket_cancel_stream(
        t, s, op_payload->cancel_stream.cancel_error,
        op_payload->cancel_stream.tarpit,
        std::move(op_payload->cancel_stream.send_trailing_metadata));
  }

  if (op->send_initial_metadata) {
    send_initial_metadata_locked(op, s, op_payload, t, on_complete);
  }

  if (op->send_message) {
    send_message_locked(op, s, op_payload, t, on_complete);
  }

  if (op->send_trailing_metadata) {
    send_trailing_metadata_locked(op, s, op_payload, t, on_complete);
  }

  if (op->recv_initial_metadata) {
    recv_initial_metadata_locked(s, op_payload, t);
  }

  if (op->recv_message) {
    recv_message_locked(s, op_payload, t);
  }

  if (op->recv_trailing_metadata) {
    recv_trailing_metadata_locked(s, op_payload, t);
  }

  if (on_complete != nullptr) {
    grpc_websocket_complete_closure_step(t, &on_complete, absl::OkStatus(),
                                         "op->on_complete");
  }

  GRPC_WEBSOCKET_STREAM_UNREF(s, "perform_stream_op");
}

void grpc_websocket_transport::PerformStreamOp(
    grpc_stream* gs, grpc_transport_stream_op_batch* op) {
  grpc_websocket_stream* s = reinterpret_cast<grpc_websocket_stream*>(gs);

  GRPC_TRACE_LOG(http, INFO)
      << "perform_stream_op[s=" << s << "; op=" << op
      << "]: " << grpc_transport_stream_op_batch_string(op, false);

  GRPC_WEBSOCKET_STREAM_REF(s, "perform_stream_op");
  op->handler_private.extra_arg = gs;
  combiner->Run(GRPC_CLOSURE_INIT(&op->handler_private.closure,
                                  perform_stream_op_locked, op, nullptr),
                absl::OkStatus());
}

//
// PING AND GOAWAY
//

namespace {

// Wrapper to run a grpc_closure* as a callable, cancelling on destruction.
class PingClosureWrapper {
 public:
  explicit PingClosureWrapper(grpc_closure* closure) : closure_(closure) {}
  PingClosureWrapper(const PingClosureWrapper&) = delete;
  PingClosureWrapper& operator=(const PingClosureWrapper&) = delete;
  PingClosureWrapper(PingClosureWrapper&& other) noexcept
      : closure_(std::exchange(other.closure_, nullptr)) {}
  PingClosureWrapper& operator=(PingClosureWrapper&& other) noexcept {
    std::swap(closure_, other.closure_);
    return *this;
  }
  ~PingClosureWrapper() {
    if (closure_ != nullptr) {
      grpc_core::ExecCtx::Run(DEBUG_LOCATION, closure_, absl::CancelledError());
    }
  }

  void operator()() {
    grpc_core::ExecCtx::Run(DEBUG_LOCATION, Take(), absl::OkStatus());
  }

 private:
  grpc_closure* Take() { return std::exchange(closure_, nullptr); }

  grpc_closure* closure_ = nullptr;
};

// Fire and forget (deletes itself on completion). Does a graceful shutdown by
// sending a GOAWAY frame with the last stream id set to 2^31-1, sending a ping
// and waiting for an ack (effectively waiting for an RTT) and then sending a
// final GOAWAY frame with an updated last stream identifier. This helps ensure
// that a connection can be cleanly shut down without losing requests.
// In the event that the client does not respond to the ping for some reason,
// we add a 20 second deadline, after which we send the second goaway.
class GracefulGoaway : public grpc_core::RefCounted<GracefulGoaway> {
 public:
  static void Start(grpc_websocket_transport* t, std::string message) {
    new GracefulGoaway(t, std::move(message));
  }

 private:
  explicit GracefulGoaway(grpc_websocket_transport* t, std::string message)
      : t_(t->Ref()), message_(std::move(message)) {
    GRPC_TRACE_LOG(http, INFO) << "transport:" << t_.get() << " "
                               << (t_->is_client ? "CLIENT" : "SERVER")
                               << " peer:" << t_->peer_string.as_string_view()
                               << " Graceful shutdown: Sending initial GOAWAY.";
    t->sent_goaway_state = GRPC_WEBSOCKET_GRACEFUL_GOAWAY;
    // Graceful GOAWAYs require a NO_ERROR error code
    grpc_chttp2_goaway_append(
        (1u << 31) - 1, 0 /*NO_ERROR*/,
        grpc_core::Slice::FromCopiedString(message_).TakeCSlice(), &t->qbuf,
        &t->http2_ztrace_collector);
    t->keepalive_timeout =
        std::min(t->keepalive_timeout, grpc_core::Duration::Seconds(20));
    t->ping_timeout =
        std::min(t->ping_timeout, grpc_core::Duration::Seconds(20));
    send_ping_locked(
        t, nullptr, GRPC_CLOSURE_INIT(&on_ping_ack_, OnPingAck, this, nullptr));
    grpc_websocket_initiate_write(t, GRPC_WEBSOCKET_INITIATE_WRITE_GOAWAY_SENT);
  }

  void MaybeSendFinalGoawayLocked() {
    if (t_->sent_goaway_state != GRPC_WEBSOCKET_GRACEFUL_GOAWAY) {
      // We already sent the final GOAWAY.
      return;
    }
    if (t_->destroying || !t_->closed_with_error.ok()) {
      GRPC_TRACE_LOG(http, INFO) << "transport:" << t_.get() << " "
                                 << (t_->is_client ? "CLIENT" : "SERVER")
                                 << " peer:" << t_->peer_string.as_string_view()
                                 << " Transport already shutting down. "
                                    "Graceful GOAWAY abandoned.";
      return;
    }
    // Ping completed. Send final goaway.
    GRPC_TRACE_LOG(http, INFO)
        << "transport:" << t_.get() << " "
        << (t_->is_client ? "CLIENT" : "SERVER")
        << " peer:" << std::string(t_->peer_string.as_string_view())
        << " Graceful shutdown: Ping received. "
           "Sending final GOAWAY with stream_id:"
        << t_->last_new_stream_id;
    t_->sent_goaway_state = GRPC_WEBSOCKET_FINAL_GOAWAY_SEND_SCHEDULED;
    grpc_chttp2_goaway_append(
        t_->last_new_stream_id, 0 /*NO_ERROR*/,
        grpc_core::Slice::FromCopiedString(message_).TakeCSlice(), &t_->qbuf,
        &t_->http2_ztrace_collector);
    grpc_websocket_initiate_write(t_.get(),
                                  GRPC_WEBSOCKET_INITIATE_WRITE_GOAWAY_SENT);
  }

  static void OnPingAck(void* arg, grpc_error_handle /* error */) {
    auto* self = static_cast<GracefulGoaway*>(arg);
    self->t_->combiner->Run(
        GRPC_CLOSURE_INIT(&self->on_ping_ack_, OnPingAckLocked, self, nullptr),
        absl::OkStatus());
  }

  static void OnPingAckLocked(void* arg, grpc_error_handle /* error */) {
    auto* self = static_cast<GracefulGoaway*>(arg);
    self->MaybeSendFinalGoawayLocked();
    self->Unref();
  }

  const grpc_core::RefCountedPtr<grpc_websocket_transport> t_;
  grpc_closure on_ping_ack_;
  std::string message_;
};

}  // namespace

static void send_ping_locked(grpc_websocket_transport* t,
                             grpc_closure* on_initiate, grpc_closure* on_ack) {
  if (!t->closed_with_error.ok()) {
    grpc_core::ExecCtx::Run(DEBUG_LOCATION, on_initiate, t->closed_with_error);
    grpc_core::ExecCtx::Run(DEBUG_LOCATION, on_ack, t->closed_with_error);
    return;
  }
  t->ping_callbacks.OnPing(PingClosureWrapper(on_initiate),
                           PingClosureWrapper(on_ack));
}

static void send_goaway(grpc_websocket_transport* t, grpc_error_handle error,
                        const bool immediate_disconnect_hint) {
  grpc_core::http2::Http2ErrorCode http_error;
  std::string message;
  grpc_error_get_status(error, grpc_core::Timestamp::InfFuture(), nullptr,
                        &message, &http_error, nullptr);
  if (!t->is_client && !immediate_disconnect_hint) {
    // Do a graceful shutdown.
    if (t->sent_goaway_state == GRPC_WEBSOCKET_NO_GOAWAY_SEND) {
      GracefulGoaway::Start(t, std::move(message));
    } else {
      // Graceful GOAWAY is already in progress.
    }
  } else if (t->sent_goaway_state == GRPC_WEBSOCKET_NO_GOAWAY_SEND ||
             t->sent_goaway_state == GRPC_WEBSOCKET_GRACEFUL_GOAWAY) {
    VLOG(2) << t->peer_string.as_string_view() << " "
            << (t->is_client ? "CLIENT" : "SERVER")
            << ": Sending goaway last_new_stream_id=" << t->last_new_stream_id
            << " err=" << grpc_core::StatusToString(error);
    t->sent_goaway_state = GRPC_WEBSOCKET_FINAL_GOAWAY_SEND_SCHEDULED;
    grpc_chttp2_goaway_append(t->last_new_stream_id,
                              static_cast<uint32_t>(http_error),
                              grpc_slice_from_cpp_string(std::move(message)),
                              &t->qbuf, &t->http2_ztrace_collector);
  } else {
    // Final GOAWAY has already been sent.
  }
  grpc_websocket_initiate_write(t, GRPC_WEBSOCKET_INITIATE_WRITE_GOAWAY_SENT);
}

//
// PERFORM TRANSPORT OP
//

static void perform_transport_op_locked(void* stream_op, grpc_error_handle) {
  grpc_transport_op* op = static_cast<grpc_transport_op*>(stream_op);
  grpc_core::RefCountedPtr<grpc_websocket_transport> t_ref(
      static_cast<grpc_websocket_transport*>(op->handler_private.extra_arg));
  grpc_websocket_transport* t = t_ref.get();

  if (!op->goaway_error.ok()) {
    send_goaway(t, op->goaway_error, /*immediate_disconnect_hint=*/false);
  }

  if (op->set_accept_stream) {
    t->accepting_stream = nullptr;
    t->accept_stream_cb = op->set_accept_stream_fn;
    t->registered_method_matcher_cb = op->set_registered_method_matcher_fn;
    t->accept_stream_cb_user_data = op->set_accept_stream_user_data;
  }

  if (op->bind_pollset) {
    if (t->ep != nullptr) {
      grpc_endpoint_add_to_pollset(t->ep.get(), op->bind_pollset);
    }
  }

  if (op->bind_pollset_set) {
    if (t->ep != nullptr) {
      grpc_endpoint_add_to_pollset_set(t->ep.get(), op->bind_pollset_set);
    }
  }

  if (op->send_ping.on_initiate != nullptr || op->send_ping.on_ack != nullptr) {
    send_ping_locked(t, op->send_ping.on_initiate, op->send_ping.on_ack);
    grpc_websocket_initiate_write(
        t, GRPC_WEBSOCKET_INITIATE_WRITE_APPLICATION_PING);
  }

  if (op->start_connectivity_watch != nullptr) {
    t->state_tracker.AddWatcher(op->start_connectivity_watch_state,
                                std::move(op->start_connectivity_watch));
  }
  if (op->stop_connectivity_watch != nullptr) {
    t->state_tracker.RemoveWatcher(op->stop_connectivity_watch);
  }

  if (!op->disconnect_with_error.ok()) {
    send_goaway(t, op->disconnect_with_error,
                /*immediate_disconnect_hint=*/true);
    close_transport_locked(t, op->disconnect_with_error);
  }

  grpc_core::ExecCtx::Run(DEBUG_LOCATION, op->on_consumed, absl::OkStatus());
}

void grpc_websocket_transport::PerformOp(grpc_transport_op* op) {
  op->handler_private.extra_arg = this;
  Ref().release()->combiner->Run(
      GRPC_CLOSURE_INIT(&op->handler_private.closure,
                        perform_transport_op_locked, op, nullptr),
      absl::OkStatus());
}

//
// CLOSE TRANSPORT
//

static void cancel_unstarted_streams(grpc_websocket_transport* t,
                                     grpc_error_handle error) {
  grpc_websocket_stream* s;
  while (grpc_websocket_list_pop_waiting_for_concurrency(t, &s)) {
    s->trailing_metadata_buffer.Set(
        grpc_core::GrpcStreamNetworkState(),
        grpc_core::GrpcStreamNetworkState::kNotSentOnWire);
    grpc_websocket_cancel_stream(t, s, error, false,
                                 grpc_core::ServerMetadataHandle());
  }
}

static void end_all_the_calls(grpc_websocket_transport* t,
                              grpc_error_handle error) {
  cancel_unstarted_streams(t, error);
  std::vector<grpc_websocket_stream*> to_cancel;
  for (auto& [stream_id, stream] : t->stream_map) {
    to_cancel.push_back(stream);
  }
  for (auto* s : to_cancel) {
    grpc_websocket_cancel_stream(t, s, error, false);
  }
}

static void close_transport_locked(grpc_websocket_transport* t,
                                   grpc_error_handle error) {
  GRPC_TRACE_LOG(http, INFO)
      << "WS_TRANSPORT: close_transport_locked is_client=" << t->is_client
      << " write_state=" << t->write_state
      << " closed_with_error_ok=" << t->closed_with_error.ok()
      << " error=" << error.ToString();
  end_all_the_calls(t, error);
  t->ping_callbacks.CancelAll(t->event_engine.get());
  if (t->closed_with_error.ok()) {
    if (!grpc_error_has_clear_grpc_status(error)) {
      error =
          grpc_error_set_int(error, grpc_core::StatusIntProperty::kRpcStatus,
                             GRPC_STATUS_UNAVAILABLE);
    }
    if (t->write_state != GRPC_WEBSOCKET_WRITE_STATE_IDLE) {
      if (t->close_transport_on_writes_finished.ok()) {
        t->close_transport_on_writes_finished =
            GRPC_ERROR_CREATE("Delayed close due to in-progress write");
      }
      t->close_transport_on_writes_finished =
          grpc_error_add_child(t->close_transport_on_writes_finished, error);
      return;
    }
    GRPC_CHECK(!error.ok());
    t->closed_with_error = error;
    connectivity_state_set(t, GRPC_CHANNEL_SHUTDOWN, absl::Status(),
                           "close_transport");
    t->NotifyStateWatcherOnDisconnectLocked(t->closed_with_error, {});
    if (t->keepalive_ping_timeout_handle != TaskHandle::kInvalid) {
      t->event_engine->Cancel(std::exchange(t->keepalive_ping_timeout_handle,
                                            TaskHandle::kInvalid));
    }
    if (t->settings_ack_watchdog != TaskHandle::kInvalid) {
      t->event_engine->Cancel(
          std::exchange(t->settings_ack_watchdog, TaskHandle::kInvalid));
    }
    if (t->delayed_ping_timer_handle != TaskHandle::kInvalid &&
        t->event_engine->Cancel(t->delayed_ping_timer_handle)) {
      t->delayed_ping_timer_handle = TaskHandle::kInvalid;
    }
    if (t->next_bdp_ping_timer_handle != TaskHandle::kInvalid &&
        t->event_engine->Cancel(t->next_bdp_ping_timer_handle)) {
      t->next_bdp_ping_timer_handle = TaskHandle::kInvalid;
    }
    switch (t->keepalive_state) {
      case GRPC_WEBSOCKET_KEEPALIVE_STATE_WAITING:
        if (t->keepalive_ping_timer_handle != TaskHandle::kInvalid &&
            t->event_engine->Cancel(t->keepalive_ping_timer_handle)) {
          t->keepalive_ping_timer_handle = TaskHandle::kInvalid;
        }
        break;
      case GRPC_WEBSOCKET_KEEPALIVE_STATE_PINGING:
        if (t->keepalive_ping_timer_handle != TaskHandle::kInvalid &&
            t->event_engine->Cancel(t->keepalive_ping_timer_handle)) {
          t->keepalive_ping_timer_handle = TaskHandle::kInvalid;
        }
        break;
      case GRPC_WEBSOCKET_KEEPALIVE_STATE_DYING:
      case GRPC_WEBSOCKET_KEEPALIVE_STATE_DISABLED:
        break;
    }
    // Clean up writable stream list (matches chttp2 close_transport_locked).
    {
      grpc_websocket_stream* s;
      while (grpc_websocket_list_pop_writable_stream(t, &s)) {
        GRPC_WEBSOCKET_STREAM_UNREF(s, "ws_writing:close");
      }
    }
    // Unregister from atexit handler since we're handling CLOSE here.
    {
      int atexit_fd = grpc_endpoint_get_fd(t->ep.get());
      if (atexit_fd >= 0) {
        UnregisterWsTransportForAtExit(atexit_fd);
      }
    }
    // RFC 6455 Section 7.1.1: Send a WS CLOSE frame before closing the
    // TCP connection so the peer sees a clean disconnect (code 1000) rather
    // than an abnormal closure (code 1006).  Write synchronously to ensure
    // the frame reaches the wire even if the event loop won't run again
    // (e.g., process exit).
    if (!t->ws_close_sent && t->ep != nullptr) {
      t->ws_close_sent = true;
      uint8_t code_buf[2] = {0x03, 0xE8};  // 1000 = Normal Closure
      grpc_core::SliceBuffer close_payload;
      close_payload.Append(grpc_core::Slice::FromCopiedBuffer(
          reinterpret_cast<const char*>(code_buf), 2));
      grpc_core::SliceBuffer close_frame;
      grpc_core::websocket::WsEndpoint::EncodeFrame(
          grpc_core::websocket::WsOpcode::kClose, close_payload, t->is_client,
          0, &close_frame);
      grpc_endpoint_write(t->ep.get(), close_frame.c_slice_buffer(), nullptr,
                          /*arg=*/{});
    }
    {
      grpc_core::MutexLock lock(&t->ep_destroy_mu);
      t->ep.reset();
    }
    t->MaybeNotifyOnReceiveSettingsLocked(error);
    if (t->notify_on_close != nullptr) {
      grpc_core::ExecCtx::Run(DEBUG_LOCATION, t->notify_on_close,
                              t->closed_with_error);
      t->notify_on_close = nullptr;
    }
  }
}

static void connectivity_state_set(grpc_websocket_transport* t,
                                   grpc_connectivity_state state,
                                   const absl::Status& status,
                                   const char* reason) {
  t->state_tracker.SetState(state, status, reason);
}

//
// COMPLETION HELPERS
//

void grpc_websocket_complete_closure_step(grpc_websocket_transport* t,
                                          grpc_closure** pclosure,
                                          grpc_error_handle error,
                                          const char* desc,
                                          grpc_core::DebugLocation whence) {
  grpc_closure* closure = *pclosure;
  *pclosure = nullptr;
  if (closure == nullptr) {
    return;
  }
  closure->error_data.error |= static_cast<intptr_t>(!error.ok());
  if (closure->next_data.scratch < CLOSURE_BARRIER_FIRST_REF_BIT) {
    if (closure->error_data.error != 0) {
      grpc_core::ExecCtx::Run(whence, closure, error);
    } else {
      grpc_core::ExecCtx::Run(whence, closure, absl::OkStatus());
    }
    return;
  }
  closure->next_data.scratch -= CLOSURE_BARRIER_FIRST_REF_BIT;
  if (closure->next_data.scratch < CLOSURE_BARRIER_FIRST_REF_BIT) {
    if ((closure->next_data.scratch & CLOSURE_BARRIER_MAY_COVER_WRITE) &&
        t->write_state != GRPC_WEBSOCKET_WRITE_STATE_IDLE) {
      grpc_closure_list_append(&t->run_after_write, closure,
                               error.ok() ? absl::OkStatus() : error);
    } else {
      grpc_core::ExecCtx::Run(
          whence, closure,
          closure->error_data.error != 0 ? error : absl::OkStatus());
    }
  }
}

void grpc_websocket_maybe_complete_recv_initial_metadata(
    grpc_websocket_transport* t, grpc_websocket_stream* s) {
  GRPC_TRACE_LOG(http, INFO)
      << "WS_TRANSPORT: maybe_complete_recv_initial_metadata is_client="
      << t->is_client << " stream_id=" << s->id
      << " recv_initial_metadata_ready="
      << (s->recv_initial_metadata_ready != nullptr ? "SET" : "NULL")
      << " published_metadata[0]="
      << static_cast<int>(s->published_metadata[0]);
  if (s->recv_initial_metadata_ready == nullptr) return;
  if (s->published_metadata[0] == GRPC_METADATA_NOT_PUBLISHED) return;

  GRPC_TRACE_LOG(http, INFO)
      << "WS_TRANSPORT: completing recv_initial_metadata is_client="
      << t->is_client << " stream_id=" << s->id;
  if (s->seen_error) {
    grpc_slice_buffer_reset_and_unref(&s->frame_storage);
  }
  *s->recv_initial_metadata = std::move(s->initial_metadata_buffer);
  s->initial_metadata_buffer.Clear();
  s->recv_initial_metadata->Set(grpc_core::PeerString(), t->peer_string.Ref());
  // If we didn't receive initial metadata from the wire and instead faked a
  // status (due to stream cancellations for example), let upper layers know
  // that trailing metadata is immediately available.
  if (s->trailing_metadata_available != nullptr &&
      s->published_metadata[0] != GRPC_METADATA_PUBLISHED_FROM_WIRE &&
      s->published_metadata[1] == GRPC_METADATA_SYNTHESIZED_FROM_FAKE) {
    *s->trailing_metadata_available = true;
    s->trailing_metadata_available = nullptr;
  }
  if (t->registered_method_matcher_cb != nullptr) {
    t->registered_method_matcher_cb(t->accept_stream_cb_user_data,
                                    s->recv_initial_metadata);
  }
  grpc_closure* c = s->recv_initial_metadata_ready;
  s->recv_initial_metadata_ready = nullptr;
  grpc_core::ExecCtx::Run(DEBUG_LOCATION, c, absl::OkStatus());
}

void grpc_websocket_maybe_complete_recv_message(grpc_websocket_transport* t,
                                                grpc_websocket_stream* s) {
  GRPC_TRACE_LOG(http, INFO)
      << "WS_TRANSPORT: maybe_complete_recv_message is_client=" << t->is_client
      << " stream_id=" << s->id << " recv_message_ready="
      << (s->recv_message_ready != nullptr ? "SET" : "NULL")
      << " frame_storage_len=" << s->frame_storage.length
      << " eos_received=" << s->eos_received
      << " read_closed=" << s->read_closed << " seen_error=" << s->seen_error;

  // Always create IncomingUpdateContext so SetPendingSize/MakeAction are called
  // even when recv_message_ready is null. This keeps flow control state
  // consistent and ensures WINDOW_UPDATE frames are generated when needed.
  grpc_core::chttp2::StreamFlowControl::IncomingUpdateContext upd(
      &s->flow_control);

  if (s->recv_message_ready != nullptr) {
    // Use a lambda so MakeAction() is always called regardless of exit path.
    [&]() {
      if (s->final_metadata_requested && s->seen_error) {
        grpc_slice_buffer_reset_and_unref(&s->frame_storage);
        s->recv_message->reset();
      } else if (s->frame_storage.length >= GRPC_HEADER_SIZE_IN_BYTES) {
        // Deframe the gRPC 5-byte header from frame_storage.
        uint8_t header[GRPC_HEADER_SIZE_IN_BYTES];
        grpc_slice_buffer_copy_first_into_buffer(
            &s->frame_storage, GRPC_HEADER_SIZE_IN_BYTES, header);
        uint32_t message_flags = 0;
        if (header[0] == 1) {
          message_flags = GRPC_WRITE_INTERNAL_COMPRESS;
        }
        size_t length = (static_cast<uint32_t>(header[1]) << 24) |
                        (static_cast<uint32_t>(header[2]) << 16) |
                        (static_cast<uint32_t>(header[3]) << 8) |
                        static_cast<uint32_t>(header[4]);
        if (s->frame_storage.length < length + GRPC_HEADER_SIZE_IN_BYTES) {
          // Not enough data yet — tell flow control how much more we need so
          // it sends WINDOW_UPDATE to the peer (matches chttp2 pattern).
          upd.SetMinProgressSize(
              static_cast<int64_t>(length + GRPC_HEADER_SIZE_IN_BYTES) -
              static_cast<int64_t>(s->frame_storage.length));
          return;
        }
        s->call_tracer_wrapper.RecordIncomingBytes(
            {GRPC_HEADER_SIZE_IN_BYTES, length, 0});
        // Skip the 5-byte header.
        grpc_slice_buffer_move_first_into_buffer(
            &s->frame_storage, GRPC_HEADER_SIZE_IN_BYTES, header);
        // Move the message body.
        grpc_core::SliceBuffer buf;
        grpc_slice_buffer_move_first(&s->frame_storage, length,
                                     buf.c_slice_buffer());
        if (s->recv_message_flags != nullptr) {
          *s->recv_message_flags = message_flags;
        }
        *s->recv_message = std::move(buf);
      } else if (s->frame_storage.length == 0 &&
                 (s->eos_received || s->read_closed)) {
        s->recv_message->reset();
      } else {
        // Not enough data for gRPC header yet.
        upd.SetMinProgressSize(GRPC_HEADER_SIZE_IN_BYTES);
        return;
      }

      GRPC_TRACE_LOG(http, INFO)
          << "WS_TRANSPORT: delivering recv_message is_client=" << t->is_client
          << " stream_id=" << s->id << " has_message="
          << (s->recv_message && s->recv_message->has_value());
      grpc_closure* c = s->recv_message_ready;
      s->recv_message_ready = nullptr;
      grpc_core::ExecCtx::Run(DEBUG_LOCATION, c, absl::OkStatus());
    }();
  }

  upd.SetPendingSize(s->frame_storage.length);
  grpc_websocket_act_on_flowctl_action(upd.MakeAction(), t, s);
}

void grpc_websocket_maybe_complete_recv_trailing_metadata(
    grpc_websocket_transport* t, grpc_websocket_stream* s) {
  grpc_websocket_maybe_complete_recv_message(t, s);
  GRPC_TRACE_LOG(http, INFO)
      << "WS_TRANSPORT: maybe_complete_recv_trailing_metadata is_client="
      << t->is_client << " stream_id=" << s->id
      << " recv_trailing_metadata_finished="
      << (s->recv_trailing_metadata_finished != nullptr ? "SET" : "NULL")
      << " read_closed=" << s->read_closed
      << " write_closed=" << s->write_closed
      << " frame_storage_len=" << s->frame_storage.length;
  if (s->recv_trailing_metadata_finished != nullptr && s->read_closed &&
      s->write_closed) {
    if (s->seen_error || !t->is_client) {
      grpc_slice_buffer_reset_and_unref(&s->frame_storage);
    }
    if (s->read_closed && s->frame_storage.length == 0 &&
        s->recv_trailing_metadata_finished != nullptr) {
      grpc_transport_move_stats(&s->stats, s->collecting_stats);
      s->collecting_stats = nullptr;
      *s->recv_trailing_metadata = std::move(s->trailing_metadata_buffer);
      s->trailing_metadata_buffer.Clear();
      grpc_closure* c = s->recv_trailing_metadata_finished;
      s->recv_trailing_metadata_finished = nullptr;
      grpc_core::ExecCtx::Run(DEBUG_LOCATION, c, absl::OkStatus());
    }
  }
}

void grpc_websocket_cancel_stream(
    grpc_websocket_transport* t, grpc_websocket_stream* s,
    grpc_error_handle due_to_error, bool tarpit,
    grpc_core::ServerMetadataHandle send_trailing_metadata) {
  if (s->read_closed && s->write_closed) return;

  if (!due_to_error.ok() && !s->seen_error) {
    s->seen_error = true;
  }

  auto removed = grpc_websocket_mark_stream_closed(t, s, 1, 1, due_to_error);

  if (s->id != 0 && (!t->is_client || s->sent_initial_metadata)) {
    // Send RST_STREAM. On client side, only send if we already sent
    // initial metadata (i.e., the stream is known to the server).
    // This matches chttp2's guard for unsent client streams.
    grpc_slice rst = grpc_chttp2_rst_stream_create(
        s->id,
        static_cast<uint32_t>(grpc_core::http2::Http2ErrorCode::kNoError),
        nullptr, &t->http2_ztrace_collector);
    grpc_slice_buffer_add(&t->qbuf, rst);
    grpc_websocket_initiate_write(t, GRPC_WEBSOCKET_INITIATE_WRITE_RST_STREAM);
  }
}

grpc_websocket_transport::RemovedStreamHandle grpc_websocket_mark_stream_closed(
    grpc_websocket_transport* t, grpc_websocket_stream* s, int close_reads,
    int close_writes, grpc_error_handle error) {
  GRPC_TRACE_LOG(http, INFO)
      << "WS_TRANSPORT: mark_stream_closed is_client=" << t->is_client
      << " stream_id=" << s->id << " close_reads=" << close_reads
      << " close_writes=" << close_writes << " read_closed=" << s->read_closed
      << " write_closed=" << s->write_closed;
  grpc_websocket_transport::RemovedStreamHandle handle;
  bool closed_read = false;
  bool became_closed = false;
  if (close_reads && !s->read_closed) {
    s->read_closed = true;
    s->read_closed_error = error;
    closed_read = true;
  }
  if (close_writes && !s->write_closed) {
    s->write_closed = true;
    s->write_closed_error = error;
    grpc_websocket_fail_pending_writes(t, s, error);
  }
  if (s->read_closed && s->write_closed) {
    became_closed = true;
    if (s->id != 0) {
      handle = grpc_websocket_transport::RemovedStreamHandle(t->Ref());
      t->stream_map.erase(s->id);
    }
    // If this stream was the current incoming_stream being parsed,
    // clear it and switch to skip parser (matches chttp2 remove_stream).
    if (t->incoming_stream == s) {
      t->incoming_stream = nullptr;
      grpc_websocket_parsing_become_skip_parser(t);
    }
    grpc_websocket_list_remove_writable_stream(t, s);
    // Synthesize trailing metadata with the error status (matches chttp2).
    if (!error.ok()) {
      grpc_websocket_fake_status(t, s, error);
    }
  }
  if (closed_read) {
    // Set published_metadata for any metadata that was never received from
    // the wire (e.g., cancelled before headers arrived). This unblocks
    // maybe_complete_recv_initial_metadata (matches chttp2 pattern).
    for (int i = 0; i < 2; i++) {
      if (s->published_metadata[i] == GRPC_METADATA_NOT_PUBLISHED) {
        s->published_metadata[i] = GRPC_METADATA_PUBLISHED_AT_CLOSE;
      }
    }
    grpc_websocket_maybe_complete_recv_initial_metadata(t, s);
    grpc_websocket_maybe_complete_recv_message(t, s);
  }
  if (became_closed) {
    grpc_websocket_maybe_complete_recv_trailing_metadata(t, s);
  }
  return handle;
}

void grpc_websocket_fail_pending_writes(grpc_websocket_transport* t,
                                        grpc_websocket_stream* s,
                                        grpc_error_handle error) {
  grpc_websocket_complete_closure_step(t, &s->send_initial_metadata_finished,
                                       error, "send_initial_metadata_finished");
  grpc_websocket_complete_closure_step(t, &s->send_message_finished, error,
                                       "send_message_finished");
  grpc_websocket_complete_closure_step(t, &s->send_trailing_metadata_finished,
                                       error,
                                       "send_trailing_metadata_finished");
}

void grpc_websocket_fake_status(grpc_websocket_transport* t,
                                grpc_websocket_stream* stream,
                                grpc_error_handle error) {
  // Set trailing metadata to reflect the error status.
  grpc_status_code status;
  std::string message;
  grpc_error_get_status(error, grpc_core::Timestamp::InfFuture(), &status,
                        &message, nullptr, nullptr);
  if (status != GRPC_STATUS_OK) {
    stream->trailing_metadata_buffer.Set(grpc_core::GrpcStatusMetadata(),
                                         status);
    if (!message.empty()) {
      stream->trailing_metadata_buffer.Set(
          grpc_core::GrpcMessageMetadata(),
          grpc_core::Slice::FromCopiedString(message));
    }
  }
  stream->published_metadata[1] = GRPC_METADATA_SYNTHESIZED_FROM_FAKE;
  grpc_websocket_maybe_complete_recv_trailing_metadata(t, stream);
}

void grpc_websocket_mark_stream_writable(grpc_websocket_transport* t,
                                         grpc_websocket_stream* s) {
  if (s->id != 0 && t->closed_with_error.ok() &&
      grpc_websocket_list_add_writable_stream(t, s)) {
    GRPC_WEBSOCKET_STREAM_REF(s, "ws_writing:become");
  }
}

void grpc_websocket_start_writing(grpc_websocket_transport* t) {
  grpc_websocket_initiate_write(t, GRPC_WEBSOCKET_INITIATE_WRITE_INITIAL_WRITE);
}

void grpc_websocket_ack_ping(grpc_websocket_transport* t, uint64_t id) {
  if (!t->ping_callbacks.AckPing(id, t->event_engine.get())) {
    return;
  }
  if (t->ping_callbacks.ping_requested()) {
    grpc_websocket_initiate_write(t,
                                  GRPC_WEBSOCKET_INITIATE_WRITE_CONTINUE_PINGS);
  }
}

void grpc_websocket_exceeded_ping_strikes(grpc_websocket_transport* t) {
  send_goaway(t,
              grpc_error_set_int(
                  GRPC_ERROR_CREATE("too_many_pings"),
                  grpc_core::StatusIntProperty::kHttp2Error,
                  static_cast<intptr_t>(
                      grpc_core::http2::Http2ErrorCode::kEnhanceYourCalm)),
              /*immediate_disconnect_hint=*/true);
  // The transport will be closed after the write is done
  close_transport_locked(
      t, grpc_error_set_int(GRPC_ERROR_CREATE("Too many pings"),
                            grpc_core::StatusIntProperty::kRpcStatus,
                            GRPC_STATUS_UNAVAILABLE));
}

void grpc_websocket_reset_ping_clock(grpc_websocket_transport* t) {
  if (!t->is_client) {
    t->ping_abuse_policy.ResetPingStrikes();
  }
  t->ping_rate_policy.ResetPingsBeforeDataRequired();
}

#ifndef NDEBUG
void grpc_websocket_stream_ref(grpc_websocket_stream* s, const char* reason) {
  grpc_stream_ref(s->refcount, reason);
}
void grpc_websocket_stream_unref(grpc_websocket_stream* s, const char* reason) {
  grpc_stream_unref(s->refcount, reason);
}
#else
void grpc_websocket_stream_ref(grpc_websocket_stream* s) {
  grpc_stream_ref(s->refcount);
}
void grpc_websocket_stream_unref(grpc_websocket_stream* s) {
  grpc_stream_unref(s->refcount);
}
#endif

//
// STATE WATCHER
//

void grpc_websocket_transport::StartWatch(
    grpc_core::RefCountedPtr<StateWatcher> watcher) {
  combiner->Run(
      grpc_core::NewClosure([t = RefAsSubclass<grpc_websocket_transport>(),
                             watcher = std::move(watcher)](
                                grpc_error_handle) mutable {
        GRPC_CHECK(t->watcher == nullptr);
        if (t->ep != nullptr) {
          auto* interested_parties = watcher->interested_parties();
          if (interested_parties != nullptr) {
            grpc_endpoint_add_to_pollset_set(t->ep.get(), interested_parties);
          }
        }
        t->watcher = std::move(watcher);
        if (!t->closed_with_error.ok()) {
          t->NotifyStateWatcherOnDisconnectLocked(t->closed_with_error, {});
        }
      }),
      absl::OkStatus());
}

void grpc_websocket_transport::StopWatch(
    grpc_core::RefCountedPtr<StateWatcher> watcher) {
  combiner->Run(
      grpc_core::NewClosure([t = RefAsSubclass<grpc_websocket_transport>(),
                             watcher = std::move(watcher)](grpc_error_handle) {
        if (t->watcher != watcher) return;
        if (t->ep != nullptr) {
          auto* interested_parties = watcher->interested_parties();
          if (interested_parties != nullptr) {
            grpc_endpoint_delete_from_pollset_set(t->ep.get(),
                                                  interested_parties);
          }
        }
        t->watcher.reset();
      }),
      absl::OkStatus());
}

void grpc_websocket_transport::NotifyStateWatcherOnDisconnectLocked(
    absl::Status status, StateWatcher::DisconnectInfo disconnect_info) {
  if (watcher == nullptr) return;
  if (ep != nullptr) {
    auto* interested_parties = watcher->interested_parties();
    if (interested_parties != nullptr) {
      grpc_endpoint_delete_from_pollset_set(ep.get(), interested_parties);
    }
  }
  watcher->OnDisconnect(std::move(status), std::move(disconnect_info));
}

void grpc_websocket_transport::MaybeNotifyOnReceiveSettingsLocked(
    absl::StatusOr<uint32_t> max_concurrent_streams) {
  if (notify_on_receive_settings == nullptr) return;
  if (interested_parties_until_recv_settings != nullptr && ep != nullptr) {
    grpc_endpoint_delete_from_pollset_set(
        ep.get(), interested_parties_until_recv_settings);
    interested_parties_until_recv_settings = nullptr;
  }
  auto cb = std::move(notify_on_receive_settings);
  notify_on_receive_settings = nullptr;
  cb(max_concurrent_streams);
}

void grpc_websocket_transport::SetPollset(grpc_stream* /*stream*/,
                                          grpc_pollset* pollset) {
  // We don't want the overhead of acquiring the mutex unless we're
  // using the "poll" polling engine, which is the only one that
  // actually uses pollsets.
  if (strcmp(grpc_get_poll_strategy_name(), "poll") != 0) return;
  grpc_core::MutexLock lock(&ep_destroy_mu);
  if (ep != nullptr) grpc_endpoint_add_to_pollset(ep.get(), pollset);
}

void grpc_websocket_transport::SetPollsetSet(grpc_stream* /*stream*/,
                                             grpc_pollset_set* pollset_set) {
  if (strcmp(grpc_get_poll_strategy_name(), "poll") != 0) return;
  grpc_core::MutexLock lock(&ep_destroy_mu);
  if (ep != nullptr) grpc_endpoint_add_to_pollset_set(ep.get(), pollset_set);
}

//
// CHANNELZ
//

void grpc_websocket_transport::ChannelzDataSource::AddData(
    grpc_core::channelz::DataSink sink) {
  // TODO: Populate channelz data.
}

std::unique_ptr<grpc_core::channelz::ZTrace>
grpc_websocket_transport::ChannelzDataSource::GetZTrace(
    absl::string_view name) {
  return nullptr;
}

//
// TIMEOUT HANDLERS
//

void grpc_websocket_keepalive_timeout(
    grpc_core::RefCountedPtr<grpc_websocket_transport> t) {
  t->combiner->Run(grpc_core::NewClosure([t](grpc_error_handle) {
                     close_transport_locked(
                         t.get(), grpc_error_set_int(
                                      GRPC_ERROR_CREATE("keepalive timeout"),
                                      grpc_core::StatusIntProperty::kRpcStatus,
                                      GRPC_STATUS_UNAVAILABLE));
                   }),
                   absl::OkStatus());
}

void grpc_websocket_ping_timeout(
    grpc_core::RefCountedPtr<grpc_websocket_transport> t) {
  t->combiner->Run(grpc_core::NewClosure([t](grpc_error_handle) {
                     close_transport_locked(
                         t.get(), grpc_error_set_int(
                                      GRPC_ERROR_CREATE("ping timeout"),
                                      grpc_core::StatusIntProperty::kRpcStatus,
                                      GRPC_STATUS_UNAVAILABLE));
                   }),
                   absl::OkStatus());
}

void grpc_websocket_settings_timeout(
    grpc_core::RefCountedPtr<grpc_websocket_transport> t) {
  t->combiner->Run(grpc_core::NewClosure([t](grpc_error_handle) {
                     close_transport_locked(
                         t.get(), grpc_error_set_int(
                                      GRPC_ERROR_CREATE("settings timeout"),
                                      grpc_core::StatusIntProperty::kRpcStatus,
                                      GRPC_STATUS_UNAVAILABLE));
                   }),
                   absl::OkStatus());
}

void grpc_websocket_retry_initiate_ping(
    grpc_core::RefCountedPtr<grpc_websocket_transport> t) {
  auto tp = t.get();
  tp->combiner->Run(
      grpc_core::NewClosure([t = std::move(t)](grpc_error_handle) {
        GRPC_CHECK(t->delayed_ping_timer_handle != TaskHandle::kInvalid);
        t->delayed_ping_timer_handle = TaskHandle::kInvalid;
        grpc_websocket_initiate_write(
            t.get(), GRPC_WEBSOCKET_INITIATE_WRITE_RETRY_SEND_PING);
      }),
      absl::OkStatus());
}

void schedule_bdp_ping_locked(
    grpc_core::RefCountedPtr<grpc_websocket_transport> t) {
  // BDP ping scheduling - simplified for WebSocket.
  // TODO: Implement BDP probing if needed.
}

//
// PUBLIC API
//

grpc_core::Transport* grpc_create_websocket_transport(
    const grpc_core::ChannelArgs& channel_args,
    grpc_core::OrphanablePtr<grpc_endpoint> ep, bool is_client) {
  return new grpc_websocket_transport(channel_args, std::move(ep), is_client);
}

void grpc_websocket_transport_start_reading(
    grpc_core::Transport* transport, grpc_slice_buffer* read_buffer,
    absl::AnyInvocable<void(absl::StatusOr<uint32_t>)>
        notify_on_receive_settings,
    grpc_pollset_set* interested_parties_until_recv_settings,
    grpc_closure* notify_on_close) {
  auto t = reinterpret_cast<grpc_websocket_transport*>(transport)->Ref();
  if (read_buffer != nullptr) {
    grpc_slice_buffer_move_into(read_buffer, &t->read_buffer);
  }
  auto* tp = t.get();
  tp->combiner->Run(
      grpc_core::NewClosure([t = std::move(t),
                             notify_on_receive_settings =
                                 std::move(notify_on_receive_settings),
                             interested_parties_until_recv_settings,
                             notify_on_close](grpc_error_handle) mutable {
        t->interested_parties_until_recv_settings =
            interested_parties_until_recv_settings;
        t->notify_on_receive_settings = std::move(notify_on_receive_settings);
        if (!t->closed_with_error.ok()) {
          t->MaybeNotifyOnReceiveSettingsLocked(t->closed_with_error);
          if (notify_on_close != nullptr) {
            grpc_core::ExecCtx::Run(DEBUG_LOCATION, notify_on_close,
                                    t->closed_with_error);
          }
          return;
        }
        t->notify_on_close = notify_on_close;
        read_action_locked(std::move(t), absl::OkStatus());
      }),
      absl::OkStatus());
}
