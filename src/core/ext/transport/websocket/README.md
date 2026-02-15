# gRPC WebSocket Transport

A gRPC transport that tunnels HTTP/2 frames over WebSocket (RFC 6455),
enabling gRPC in environments where only WebSocket connections are available
(browsers, restrictive proxies, load balancers that don't support HTTP/2).

## Protocol Overview

```
 gRPC Application
       |
  gRPC Core (metadata, messages, flow control)
       |
  HTTP/2 Frames (HEADERS, DATA, SETTINGS, PING, ...)
       |
  WebSocket Binary Frames (RFC 6455)
       |
  TCP / TLS
```

A standard gRPC call is encoded as HTTP/2 frames (the same frame types used
by chttp2) and then wrapped inside WebSocket binary messages.  The WebSocket
layer is transparent to the gRPC core: streams, flow control, HPACK, and
metadata all work identically to chttp2.

### Key Differences from chttp2

| Aspect | chttp2 | WebSocket Transport |
|---|---|---|
| Wire framing | Raw HTTP/2 frames on TCP | HTTP/2 frames inside WS binary messages |
| Connection preface | `PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n` | None (WebSocket handshake instead) |
| Client frame masking | None | XOR masking per RFC 6455 |
| Browser support | No | Yes (native WS framing mode) |
| Connection upgrade | Direct TCP or ALPN | HTTP/1.1 `Upgrade: websocket` |
| Control channel | HTTP/2 PING only | HTTP/2 PING + WS PING/PONG/CLOSE |

---

## Connection Establishment

### WebSocket Handshake

Before any gRPC data flows, an RFC 6455 handshake upgrades an HTTP/1.1
connection to WebSocket.

**Client request:**

```http
GET / HTTP/1.1
Host: server.example.com:50051
Upgrade: websocket
Connection: Upgrade
Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==
Sec-WebSocket-Version: 13
Sec-WebSocket-Protocol: grpc
```

**Server response:**

```http
HTTP/1.1 101 Switching Protocols
Upgrade: websocket
Connection: Upgrade
Sec-WebSocket-Accept: s3pPLMBiTxaQ9kYGzzhZRbK+xOo=
Sec-WebSocket-Protocol: grpc
```

The `Sec-WebSocket-Accept` value is computed as:

```
Base64(SHA-1(Sec-WebSocket-Key + "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"))
```

Both sides **must** advertise and validate `Sec-WebSocket-Protocol: grpc`.
A mismatch causes the handshake to fail.

### Post-Handshake: SETTINGS Exchange

Immediately after the WebSocket handshake completes, both sides exchange
HTTP/2 SETTINGS frames (no HTTP/2 connection preface).  The exchange follows
standard HTTP/2 semantics:

```
Client --> SETTINGS (no ACK)
Server --> SETTINGS (no ACK)
Client --> SETTINGS ACK
Server --> SETTINGS ACK
```

The `notify_on_receive_settings` callback fires when the peer's
`MAX_CONCURRENT_STREAMS` is received.  The connector waits for this before
allowing RPCs.

---

## Wire Format

### Layer 1: WebSocket Frame (RFC 6455)

Every chunk of gRPC data is wrapped in a WebSocket binary frame:

```
 0                   1                   2                   3
 0 1 2 3 4 5 6 7 8 9 0 1 2 3 4 5 6 7 8 9 0 1 2 3 4 5 6 7 8 9 0 1
+-+-+-+-+-------+-+-------------+-------------------------------+
|F|R|R|R| opcode|M| Payload len |    Extended payload length    |
|I|S|S|S|  (4)  |A|     (7)     |            (16/64)            |
|N|V|V|V|       |S|             |   (if payload len==126/127)   |
| |1|2|3|       |K|             |                               |
+-+-+-+-+-------+-+-------------+ - - - - - - - - - - - - - - - +
|     Extended payload length continued, if payload len == 127   |
+ - - - - - - - - - - - - - - - +-------------------------------+
|                               | Masking-key, if MASK set to 1  |
+-------------------------------+-------------------------------+
|                    Payload Data (HTTP/2 frames)                |
+---------------------------------------------------------------+
```

**Opcodes used:**

| Opcode | Name | Usage |
|---|---|---|
| `0x2` | Binary | Carries HTTP/2 frame data |
| `0x8` | Close | Shutdown handshake |
| `0x9` | Ping | Keepalive probe (WS-level) |
| `0xA` | Pong | Ping response (WS-level) |

**Masking rules (RFC 6455):**

- Clients **must** mask all frames (`MASK=1`, 4-byte masking key).
- Servers **must not** mask frames (`MASK=0`).
- Masking: `payload[i] ^= masking_key[(offset + i) % 4]`
- The `offset` parameter allows masking to continue across fragmented
  payloads.

**Control frame constraints:**

- `FIN` must be 1 (no fragmentation).
- Payload must be <= 125 bytes.
- RSV bits must be 0.

### Layer 2: HTTP/2 Frame (inside WebSocket payload)

Each WebSocket binary message contains one or more HTTP/2 frames, each
with a standard 9-byte header:

```
 0                   1                   2
 0 1 2 3 4 5 6 7 8 9 0 1 2 3 4 5 6 7 8 9 0 1 2 3
+-----------------------------------------------+
|                 Length (24)                    |
+---------------+---------------+---------------+
|   Type (8)    |   Flags (8)   |
+-+-------------+---------------+-------------------------------+
|R|                 Stream Identifier (31)                       |
+=+=============================================================+
|                   Frame Payload (0...)                          |
+---------------------------------------------------------------+
```

**Frame types:**

| Type | Value | Flags | Purpose |
|---|---|---|---|
| DATA | `0x00` | `END_STREAM(0x01)` | Message payload |
| HEADERS | `0x01` | `END_STREAM(0x01)`, `END_HEADERS(0x04)`, `PRIORITY(0x20)` | Request/response metadata (HPACK) |
| RST_STREAM | `0x03` | | Cancel a stream (4-byte error code) |
| SETTINGS | `0x04` | `ACK(0x01)` | Configuration parameters |
| PING | `0x06` | `ACK(0x01)` | Keepalive / RTT measurement (8-byte opaque data) |
| GOAWAY | `0x07` | | Graceful shutdown (last-stream-id + error code) |
| WINDOW_UPDATE | `0x08` | | Flow control credit (4-byte increment) |
| CONTINUATION | `0x09` | `END_HEADERS(0x04)` | Continuation of HEADERS |

Stream ID 0 is reserved for transport-level frames (SETTINGS, PING, GOAWAY,
WINDOW_UPDATE on the connection).

---

## Stream Management

### Stream ID Allocation

| Initiator | IDs | Rule |
|---|---|---|
| Client | 1, 3, 5, ... | Odd numbers |
| Server | 2, 4, 6, ... | Even numbers |

Maximum stream ID: `0x7FFFFFFF` (2^31 - 1).

### Stream Lifecycle

```
  Client                          Server
    |                               |
    |-- HEADERS (request metadata) -->
    |                               |
    |<-- HEADERS (response metadata)-|
    |                               |
    |-- DATA (request body) ------->|
    |         ...                   |
    |<-- DATA (response body) ------|
    |         ...                   |
    |-- DATA + END_STREAM --------->|  (or vice versa)
    |                               |
    |<-- HEADERS + END_STREAM ------|  (trailers: grpc-status, grpc-message)
    |                               |
```

A stream is fully closed when both sides have sent `END_STREAM`.

### Stream Lists

Streams are organized into linked lists by state to enable efficient
iteration during write operations:

| List | Purpose |
|---|---|
| `WRITABLE` | Stream has data queued for sending |
| `WRITING` | Stream is currently being written |
| `STALLED_BY_TRANSPORT` | Transport-level flow control window is 0 |
| `STALLED_BY_STREAM` | Stream-level flow control window is 0 |
| `WAITING_FOR_CONCURRENCY` | `MAX_CONCURRENT_STREAMS` limit reached |

---

## Flow Control

The transport implements HTTP/2 flow control at both the transport
(connection) and stream levels, reusing chttp2's `TransportFlowControl` and
`StreamFlowControl`.

### Windows

| Parameter | Default | Maximum |
|---|---|---|
| Initial window size | 65,535 bytes | 2^30 (1 GB) |
| Max frame size | 16,384 bytes | |
| Max window size | 2^31 - 1 bytes | |
| Max per-update delta | 2^20 (1 MB) | |
| Min positive initial window | 1,024 bytes | |

### Mechanism

1. Both sides start with an initial window for each stream and the
   connection.
2. Sending DATA consumes window: `remote_window -= data_length`.
3. The receiver sends WINDOW_UPDATE frames to grant more credit:
   `remote_window += increment`.
4. When a window reaches 0, the sender is stalled.  The stream is moved to
   the appropriate `STALLED_BY_*` list.
5. WINDOW_UPDATE frames unstall the stream/transport and move it back to
   `WRITABLE`.

### BDP Estimation

The transport uses PING-based Bandwidth Delay Product estimation (shared
with chttp2) to dynamically adjust window sizes.  A BDP PING is sent
periodically; the RTT of the PONG determines the optimal window.

---

## PING / Keepalive

The transport supports two independent PING mechanisms:

### HTTP/2 PING (inside gRPC frames)

- **Purpose:** RTT measurement, BDP estimation, dead connection detection.
- **Format:** 9-byte header + 8-byte opaque data.
- **Flags:** `ACK=0x01` on the response.
- **Policies:** Rate-limited by `Chttp2PingRatePolicy`, abuse detection by
  `Chttp2PingAbusePolicy`.

### WebSocket PING/PONG (RFC 6455 control frames)

- **Purpose:** WebSocket-level keepalive (may traverse WS-aware proxies).
- **Format:** WS header + 0-125 byte payload.
- **Behavior:** Incoming PING triggers automatic PONG with the same payload.
  Outgoing PINGs sent via `ws_control_qbuf`.

### Keepalive State Machine

```
WAITING  -- keepalive_time elapsed --> PINGING
PINGING  -- PONG received          --> WAITING
PINGING  -- keepalive_timeout      --> DYING (close transport)
DISABLED -- keepalive not configured
```

---

## Graceful Shutdown (GOAWAY)

The transport implements two-phase graceful shutdown, matching chttp2:

### State Machine

```
NO_GOAWAY_SEND
  |
  | disconnect requested
  v
GRACEFUL_GOAWAY
  |  - Send GOAWAY with last_stream_id = MAX
  |  - Send PING to flush in-flight streams
  |
  | PING ACK received (or timeout)
  v
FINAL_GOAWAY_SEND_SCHEDULED
  |  - Send GOAWAY with actual last_stream_id
  |
  v
FINAL_GOAWAY_SENT
  |  - Close transport
```

**GOAWAY frame format:**

```
+---------------------------------------------------------------+
|                  Last-Stream-ID (32)                          |
+---------------------------------------------------------------+
|                  Error Code (32)                              |
+---------------------------------------------------------------+
|                  Additional Debug Data (*)                     |
+---------------------------------------------------------------+
```

**Error codes (HTTP/2):**

| Code | Name | Meaning |
|---|---|---|
| `0x00` | NO_ERROR | Normal shutdown |
| `0x01` | PROTOCOL_ERROR | Protocol violation |
| `0x02` | INTERNAL_ERROR | Internal failure |
| `0x03` | FLOW_CONTROL_ERROR | Flow control violation |
| `0x07` | REFUSED_STREAM | Stream not processed |
| `0x08` | CANCEL | Stream cancelled |
| `0x0B` | ENHANCE_YOUR_CALM | Rate limiting |

On receiving GOAWAY, streams with IDs greater than `last_stream_id` are
cancelled with `UNAVAILABLE` and `GrpcStreamNetworkState::kNotSeenByServer`
so the client knows it can safely retry them.

### WebSocket CLOSE Handshake (RFC 6455)

In addition to GOAWAY, the transport performs a proper WebSocket CLOSE
handshake:

- **On shutdown:** Send WS CLOSE(1000, "transport closing").
- **On protocol error:** Send WS CLOSE(1002) for invalid frames, or
  WS CLOSE(1003) for unsupported opcodes.
- **Echo rule:** When a CLOSE is received, echo it with the same status
  code (RFC 6455 Section 7.1.4).
- **Once-only guard:** The `ws_close_sent` flag ensures CLOSE is never
  sent twice.

**WS CLOSE status codes used:**

| Code | Meaning |
|---|---|
| 1000 | Normal closure |
| 1002 | Protocol error |
| 1003 | Unsupported data type |

---

## Error Handling

### Stream Errors (RST_STREAM)

A stream error cancels a single stream without affecting the connection:

```
RST_STREAM: [9-byte header] + [4-byte error code]
```

When `RST_STREAM(NO_ERROR)` is received, the stream is closed gracefully
(matching chttp2 behavior: only treated as an error when `reason != 0` or
trailing metadata is empty).

### Connection Errors

Connection-level errors close the entire transport:

- TCP/endpoint read error
- GOAWAY received from peer
- SETTINGS ACK timeout (default: 2 minutes)
- Keepalive PING timeout
- Ping abuse detection (too many PINGs without data)

---

## Deframing State Machine

The read path uses a 5-state machine to parse the nested framing:

```
                    +---------------------------+
                    |  READING_WS_HEADER        |
                    |  (parse 2-14 byte WS hdr) |
                    +---------------------------+
                                |
                    WS header parsed, check opcode:
                    - Control frame -> handle inline, loop back
                    - Binary frame  -> proceed
                                |
                                v
                    +---------------------------+
                    |  READING_WS_PAYLOAD       |
                    |  (unmask, track remaining) |
                    +---------------------------+
                                |
                    Transition to gRPC framing:
                                |
                                v
                    +---------------------------+
                    |  READING_GRPC_FRAME_HEADER|
                    |  (accumulate 9 bytes in   |
                    |   frame_header_buffer[])  |
                    +---------------------------+
                                |
                    9 bytes received, parse:
                    length, type, flags, stream_id
                                |
                                v
                    +---------------------------+
                    |  READING_GRPC_FRAME_PAYLOAD|
                    |  (copy to frame_storage)  |
                    +---------------------------+
                                |
                    All payload bytes read
                                |
                                v
                    +---------------------------+
                    |  PROCESSING_GRPC_FRAME    |
                    |  (dispatch by frame type) |
                    +---------------------------+
                                |
              +--  more in WS payload?  --+
              |  yes                       |  no
              v                            v
   READING_GRPC_FRAME_HEADER     READING_WS_HEADER
```

**Key implementation details:**

- **Partial gRPC headers:** The 9-byte HTTP/2 frame header can span
  multiple TCP reads.  `frame_header_buffer[9]` accumulates bytes across
  reads, and `frame_header_bytes_received` tracks progress.
- **WS payload tracking:** `ws_payload_remaining` counts bytes left in the
  current WS frame.  When exhausted, the state machine returns to
  `READING_WS_HEADER`.
- **Mask offset continuity:** `ws_mask_offset` tracks how many bytes have
  been unmasked so the XOR key rotation is correct across reads.
- **Native WS framing:** When `native_ws_framing=true` (browser mode), the
  state machine starts at `READING_GRPC_FRAME_HEADER`, skipping all WS
  header parsing.

---

## Write Path

### Write State Machine

```
IDLE  -- data queued --> WRITING
WRITING  -- write completes, no more data --> IDLE
WRITING  -- write completes, more data    --> WRITING (loop)
WRITING  -- new data arrives during write --> WRITING_WITH_MORE
WRITING_WITH_MORE  -- write completes     --> WRITING (drain queued data)
```

### Serialization Flow

1. `grpc_websocket_begin_write()` iterates the `WRITABLE` stream list.
2. For each stream, flush:
   - Initial metadata (HEADERS frame via HPACK encoder)
   - DATA frames (respecting flow control windows and max frame size)
   - Trailing metadata (HEADERS + END_STREAM)
   - WINDOW_UPDATE, RST_STREAM, PING ACK as needed
3. SETTINGS, GOAWAY, and transport-level WINDOW_UPDATE are appended.
4. PING frames are generated via `ping_callbacks.maybe_initiate_ping()`.
5. The raw HTTP/2 bytes in `outbuf` are wrapped in WS binary frames
   (unless `native_ws_framing=true`).
6. WS control frames (`ws_control_qbuf`: CLOSE, PONG) are appended **after**
   binary wrapping to avoid double-framing.
7. The combined buffer is sent to the endpoint.

### Output Buffers

| Buffer | Content |
|---|---|
| `outbuf` | Main output: HTTP/2 frames, wrapped in WS binary |
| `qbuf` | Queued/stashed frames waiting for next write cycle |
| `ws_control_qbuf` | WS control frames (CLOSE, PONG) appended after binary wrapping |

---

## HPACK Header Compression

The transport reuses chttp2's HPACK encoder (`HPackCompressor`) and decoder
(`HPackParser`).  Headers are compressed and decompressed identically to
standard HTTP/2.

**Standard gRPC pseudo-headers:**

| Header | Value |
|---|---|
| `:method` | `POST` |
| `:scheme` | `http` or `https` |
| `:authority` | `host:port` |
| `:path` | `/package.Service/Method` |
| `content-type` | `application/grpc` |
| `grpc-encoding` | `gzip`, `deflate`, or `identity` |
| `grpc-status` | `0`-`16` (in trailers) |
| `grpc-message` | Error message (in trailers) |

---

## HTTP/2 SETTINGS

The following HTTP/2 settings are exchanged:

| ID | Name | Default | Purpose |
|---|---|---|---|
| `0x0001` | `HEADER_TABLE_SIZE` | 4096 | HPACK dynamic table size |
| `0x0003` | `MAX_CONCURRENT_STREAMS` | unbounded | Max simultaneous streams |
| `0x0004` | `INITIAL_WINDOW_SIZE` | 65535 | Initial per-stream flow window |
| `0x0005` | `MAX_FRAME_SIZE` | 16384 | Maximum HTTP/2 frame payload |
| `0x0006` | `MAX_HEADER_LIST_SIZE` | unbounded | Maximum uncompressed header list size |

---

## Emscripten / Browser Support

When running in a browser via WebAssembly (Emscripten), the browser's native
`WebSocket` API handles the WS framing layer.  The transport adapts:

### Native WS Framing Mode

Enabled by channel arg `grpc.native_ws_framing` (`GRPC_ARG_NATIVE_WS_FRAMING`).

**Read path:** Skips WS header parsing; starts at `READING_GRPC_FRAME_HEADER`.
The browser delivers already-decoded payloads.

**Write path:** Skips WS frame encoding; sends raw HTTP/2 frame bytes.
The browser's `WebSocket.send()` wraps them in WS frames.

**Control frames:** WS PING/PONG/CLOSE are handled by the browser, not by
this transport.

### Architecture

```
Browser JS Environment
    |
    | WebSocket API (handles WS framing, TLS, PING/PONG)
    |
    v
EmscriptenWsEndpoint (EventEngine::Endpoint)
    |
    | Raw HTTP/2 frames (no WS wrapping)
    |
    v
WebSocket Transport (native_ws_framing=true)
```

### Emscripten-Specific Components

| Component | Location |
|---|---|
| `EmscriptenWsEndpoint` | `emscripten/emscripten_ws_endpoint.{h,cc}` |
| `EmscriptenEventEngine` | `emscripten/emscripten_event_engine.{h,cc}` |

The client connector detects `GPR_EMSCRIPTEN` at compile time and creates
an `EmscriptenWsEndpoint` directly, bypassing the TCP + WS handshaker
chain.  Server-side code is excluded (`#ifndef GPR_EMSCRIPTEN`).

---

## Integration Components

### Plugin Registration (`websocket_plugin.cc`)

Registers the WebSocket transport with gRPC's plugin system.  On both
client and server, sets `GRPC_ARG_WEBSOCKET_TRANSPORT=true` in channel args
so the connector and server listener know to use WebSocket.

### Client Connector (`client/websocket_connector.{h,cc}`)

Establishes outgoing WebSocket connections:

1. TCP connect via EventEngine
2. Run handshaker chain (TCP handshaker -> WS handshaker)
3. WS handshaker performs the HTTP/1.1 Upgrade
4. Create `grpc_websocket_transport` (client mode, `next_stream_id=1`)
5. Wait for peer SETTINGS before allowing RPCs

### Server Listener (`server/websocket_server.{h,cc}`)

Accepts incoming WebSocket connections:

1. Listen on TCP port
2. Accept connection, run handshaker chain
3. WS handshaker validates Upgrade request, sends 101 response
4. Create `grpc_websocket_transport` (server mode, `next_stream_id=2`)
5. Register `accept_stream_cb` for incoming RPCs

### WS Handshaker (`handshaker/ws_handshaker.{h,cc}`)

A gRPC handshaker that performs the WebSocket Upgrade:

- **Client side:** Sends `GET / HTTP/1.1 ... Upgrade: websocket`, validates
  101 response, verifies `Sec-WebSocket-Accept`.
- **Server side:** Parses Upgrade request, validates headers, sends 101
  response.  Non-WS requests get an HTTP 426 error response.
- Activated when `GRPC_ARG_WEBSOCKET_TRANSPORT=true` in channel args.

---

## Channel Args

| Arg | Type | Default | Purpose |
|---|---|---|---|
| `grpc.preferred_transport_protocols` | string | `""` | Set to `"websocket"` to select this transport |
| `grpc.native_ws_framing` | bool | `false` | Skip WS encode/decode (browser mode) |
| `grpc.websocket_transport` | bool | `false` | Internal: signals WS handshaker to activate |

---

## File Layout

```
src/core/ext/transport/websocket/
  websocket_plugin.cc           Plugin registration

  transport/
    internal.h                  Transport & stream structs, state enums
    websocket_transport.h       Public transport API
    websocket_client_transport.cc  Client transport factory
    websocket_server_transport.cc  Server transport factory
    parsing.cc                  Read path / deframing state machine
    writing.cc                  Write path / frame serialization
    stream_lists.{h,cc}         Stream list management
    flow_control.h              Flow control constants (delegates to chttp2)
    legacy_frame.h              Frame type and flag constants
    ws_frame_codec.{h,cc}       WebSocket frame encode/decode (RFC 6455)
    ws_handshake.{h,cc}         WebSocket HTTP Upgrade helpers
    ws_endpoint.{h,cc}          Promise-based WS endpoint wrapper

  handshaker/
    ws_handshaker.{h,cc}        gRPC Handshaker for WS Upgrade

  client/
    websocket_connector.{h,cc}  Client-side connection establishment

  server/
    websocket_server.{h,cc}     Server-side listener

  emscripten/
    emscripten_ws_endpoint.{h,cc}   Browser WebSocket endpoint
    emscripten_event_engine.{h,cc}  Minimal EventEngine for Wasm
```
