# muro_plug

An Elixir [Plug](https://hex.pm/packages/plug) and Phoenix adapter that
serves HTTP/1.1 and HTTP/2 from the [muro-http](https://github.com/murolang/muro-http)
books. The books, emitted with muro's default Elixir backend, run on
[Thousand Island](https://hex.pm/packages/thousand_island) and decide the
protocol facts of a connection. Any Plug, or a
`Phoenix.Endpoint`, runs on it instead of Bandit or Cowboy.

## Status

Version 0.3.4: HTTP/1.1 over TCP and over TLS (HTTPS), HTTP/2 (RFC 9113)
on by default (ALPN `"h2"` over TLS and h2c with prior knowledge over TCP,
next to HTTP/1.1 on the same port), and WebSockets (RFC 6455, through
`WebSock`) over HTTP/1.1: `ws://` and `wss://`, including Phoenix channels
and LiveView sockets, with optional RFC 7692 `permessage-deflate`. The
protocol decisions for HTTP/1.1, HTTP/2, and WebSockets come from the
checked books in the `muro_http` dependency. The HTTP/2 server passes
h2spec 2.6.0, default and `--strict`, over TLS and h2c (see
[h2spec](#h2spec)). See [HTTP/2](#http2) and the CHANGELOG.

## Usage

Add the [Hex](https://hex.pm/packages/muro_plug) dependency:

```elixir
def deps do
  [
    {:muro_plug, "~> 0.3.4"}
  ]
end
```

A Plug in your supervision tree:

```elixir
children = [
  {MuroPlug, plug: MyApp.Router, port: 4000}
]
```

HTTPS:

```elixir
children = [
  {MuroPlug,
   plug: MyApp.Router,
   scheme: :https,
   port: 4040,
   certfile: "/etc/my_app/cert.pem",
   keyfile: "/etc/my_app/key.pem"}
]
```

Phoenix. In `config/config.exs` (or `config/dev.exs`), set the
endpoint adapter. Phoenix 1.8 generates `adapter: Bandit.PhoenixAdapter`;
replace that line. `http:`, `https:`, or both: each is its own server
under the endpoint, child id `{endpoint, scheme}`, and
`Endpoint.server_info/1` answers for either scheme. Then
`mix deps.get` and `mix phx.server`.

```elixir
config :my_app, MyAppWeb.Endpoint,
  adapter: MuroPlug.PhoenixAdapter,
  http: [ip: {127, 0, 0, 1}, port: 4000],
  https: [
    ip: {127, 0, 0, 1},
    port: 4040,
    certfile: "priv/cert/selfsigned.pem",
    keyfile: "priv/cert/selfsigned_key.pem"
  ]
```

Options (`MuroPlug.child_spec/1`, and the endpoint's `:http` and
`:https` lists): `:plug`, `:scheme` (`:http` default, or `:https`),
`:port` (default 4000 for `:http`, 4040 for `:https`), `:ip`,
`:max_body` (the book's `max`, default 8_000_000), `:header_limit`
(HTTP/1.1 header block, default 16_384, range `1..2^64-1`), `:body_limit` (HTTP/1.1
buffered body, default 16_384), `:idle_timeout` (default 60_000 ms, or
`:infinity` to leave an idle connection open),
`:compress` (default `false`; `true` or keyword list for HTTP/1.1 and
HTTP/2 response compression), `:http2` (default `true`),
`:http2_options`, `:http_1_options`, and `:thousand_island_options`.

With `scheme: :https` the server runs on
`ThousandIsland.Transports.SSL`, and these TLS options go through
`Plug.SSL.configure/1` (the checks Plug.Cowboy and Bandit run) to
`:ssl`: `:keyfile`, `:certfile`, `:cacertfile`, `:dhfile`, `:key`,
`:cert`, `:cacerts`, `:certs_keys`, `:sni_hosts`, `:sni_fun`,
`:password`, `:otp_app` (relative paths resolve against its app dir; a
Phoenix endpoint passes its own), `:cipher_suite` (`:strong` or
`:compatible`), `:ciphers`, `:versions`, `:eccs`, `:verify`,
`:fail_if_no_peer_cert`, and `:alpn_preferred_protocols` (`["h2",
"http/1.1"]`, the default; `["http/1.1"]`, which is the only list with
`http2: false`). TLS options inside
`thousand_island_options: [transport_options: ...]` are used too, and
top-level ones override them. `:ssl` is started before the listener.
Unknown top-level options, a bad `:scheme`, a missing key or
certificate, a missing file, other ALPN protocol lists, an invalid
`:compress`, `:http2`, `:http2_options`, or `:http_1_options`, a
`:header_limit` outside
`1..2^64-1`, a `:body_limit` outside `0..2^32-1`, an `:idle_timeout`
that is not a non-negative integer or `:infinity`, or TLS options with
`scheme: :http` (top-level or in `:transport_options`) raise
`ArgumentError`.

`:http_1_options` takes `:clear_process_dict` (default `true`).
HTTP/1.1 keep-alive requests share the connection process. Before
each request the connection restores the process dictionary to the
keys it had once the connection was set up, and it always keeps
OTP's `$ancestors`, `$initial_call`, and `$process_label`. Logger
metadata, a Gettext locale, and anything else a request stored are
gone for the next request. `false` leaves the dictionary alone.
HTTP/2 is unaffected, because each stream has its own process.

The handler and adapter are the same on both transports: Thousand
Island finishes the handshake, and every read and write is
`ThousandIsland.Socket`. `conn.scheme` is `:https`, `get_ssl_data/1`
is the `:ssl` connection information, and `get_peer_data/1` carries a
client certificate (DER) when one was sent. `send_file` over TLS is
Thousand Island's SSL `sendfile/4`: `:file.pread` of at most 1 MiB at
a time, written with `:ssl.send` (TCP uses the kernel's
`:file.sendfile`).

## Response compression

HTTP response compression is off by default (`compress: false`). Pass
`compress: true` or a keyword list to `MuroPlug` (or inside `:http` /
`:https` in `MuroPlug.PhoenixAdapter`) to enable RFC 9110
`Content-Encoding` negotiation on both HTTP/1.1 and HTTP/2:

* Negotiates against the request's `accept-encoding` header(s)
  (honoring q-values, wildcards, explicit `q=0` exclusions, and
  explicit `identity` preferences) using the non-empty server
  preference order in `:encodings` (default
  `["zstd", "gzip", "x-gzip", "deflate"]` when `:zstd` is available).
* Compresses eligible `send_resp/4` bodies at or above `:threshold`
  (default `300` bytes; empty bodies are never compressed) and
  `send_chunked/3` streams when `:chunked` is `true` (the default;
  each `chunk/2` flushes immediately via `:zlib` `:sync` or OTP 29
  `:zstd.flush/1`). `:threshold` does not apply to `send_chunked/3`,
  so streams of many tiny chunks can grow on the wire from per-chunk
  flush overhead; set `chunked: false` if needed. `send_file/6` is
  left uncompressed so zero-copy `sendfile` and `content-length` stay
  intact (use `Plug.Static` with pre-compressed files for static
  assets). For `HEAD` requests with a matching encoding,
  `content-encoding` and `vary: accept-encoding` are sent without
  compressing the body (or opening a chunked compressor) and
  `content-length` is omitted (RFC 9110 §9.3.2 / §8.6); when no
  encoding matches, `HEAD` sends the uncompressed `content-length`
  with `vary: accept-encoding`.
* Sets `content-encoding` when compressed (or negotiated on `HEAD`),
  and ensures `vary: accept-encoding` on every eligible response,
  including uncompressed responses when the client did not send a
  matching `accept-encoding` (RFC 9110 §12.5.5), merging into an
  existing `vary` header without duplicating `accept-encoding` or
  overriding `*`.
* Skips responses (leaving headers untouched) that already set
  `content-encoding`, `content-range`, `content-digest`,
  `repr-digest`, or `content-md5`, carry `cache-control: no-transform`
  or a strong `etag` (strong ETags disable compression rather than
  being rewritten; emit a weak `W/` ETag to allow compression), return
  `1xx`/`204`/`206`/`304`, or match `:incompressible_content_types`
  (defaults to pre-compressed media/archive/font formats,
  `application/pdf`, `application/octet-stream`, and
  `text/event-stream`; pass `[]` to compress all types).
* Tuning options: `:deflate_options` (`:level`, `:mem_level`,
  `:strategy`, `:window_bits` `9..15`) and `:zstd_options` (`:level`
  `-7..22`, default `3`). Request telemetry `:resp_body_bytes` reports
  the payload octets written on the wire (`0` for `HEAD`).
* Security note (BREACH): compressing TLS responses that combine
  attacker-controlled input with secrets (such as CSRF tokens) can
  expose those secrets via response length side-channels; leave
  `:compress` disabled or set `cache-control: no-transform` on
  sensitive endpoints.

## WebSockets

A Plug upgrades with `WebSockAdapter.upgrade/4` (what
`Phoenix.Endpoint` sockets and LiveView do) or directly with
`Plug.Conn.upgrade_adapter(conn, :websocket, {MyWebSock, state, opts})`:

```elixir
defmodule MyApp.Router do
  use Plug.Router
  plug :match
  plug :dispatch

  get "/ws" do
    WebSockAdapter.upgrade(conn, MyApp.EchoSocket, %{}, timeout: 60_000)
  end
end
```

`muro_plug` depends on `websock` only; `websock_adapter` (a Phoenix
dependency already) is what applications call.

* The request head is parsed and validated by the HTTP/1.1 book like
  any other request. `MuroPlug.Adapter.upgrade/3` then checks the
  RFC 6455 opening handshake via `MuroPlug.Ws.Upgrade` (`ws/upgrade.muro`):
  `GET`, HTTP/1.1, a Host, an `Upgrade` header with the `websocket` token
  and a `Connection` header with `upgrade` (case-insensitive, in a list
  or across lines), `Sec-WebSocket-Version: 13`, and one
  `Sec-WebSocket-Key` that is base64 of 16 octets. A failing request
  raises `MuroPlug.WebSocket.UpgradeError` and gets `400`, or `426` with
  `sec-websocket-version: 13` for another version (`WebSockAdapter`'s own
  early check answers `400`, and Phoenix renders its own `400`).
* When the Plug returns, `MuroPlug.Handler` writes `101 Switching
  Protocols` with `Sec-WebSocket-Accept` and the response headers the
  Plug set (`set-cookie`, `sec-websocket-protocol`, ...; never a second
  `upgrade`/`connection`/`sec-websocket-accept`, and never a
  Plug-supplied `sec-websocket-extensions`). If `:compress` is enabled
  and the client offered a valid RFC 7692 `permessage-deflate`, the 101
  includes the negotiated `Sec-WebSocket-Extensions` value. Then it
  runs MuroPlug.WebSocket.Connection on the same
  `ThousandIsland.Socket`. Bytes the client sent after the upgrade
  request (a pipelined first frame) are the first frame bytes.
* Framing: client frames must be masked; server frames are not. 7-,
  16-, and 64-bit lengths; unmasking is one `:crypto.exor` over the
  payload binary. Text, binary, continuation, ping (answered with a pong
  of the same payload before `handle_control/2`), pong, and close.
  Fragmented messages are reassembled with control frames allowed
  between fragments; every 1024 fragments are folded into one binary,
  so many tiny fragments cannot pile up list cells. Uncompressed text
  is checked as each fragment arrives and as payload bytes of a frame
  arrive; a prefix that cannot be valid UTF-8 closes with 1007 before
  the rest of the frame. Compressed text is checked after inflate.
  Close reasons must be UTF-8.
* Failures close the connection with a close frame: 1002 for an
  unmasked frame, RSV2/RSV3, RSV1 on a continuation or control frame
  or when `permessage-deflate` was not negotiated, a reserved
  opcode, a fragmented or over-125-byte control frame, an unexpected
  continuation or a data frame inside a fragmented message, a 1-byte
  close or a close code that may not be sent, a 64-bit length with
  the high bit set, or a length not in its minimal encoding (§5.2); 1007 for invalid UTF-8 (a partial uncompressed payload, a finished fragment, or after inflate) or a corrupt deflate payload; 1009 past
  `:max_frame_size` (checked on the frame header) or
  `:max_message_size` (including as inflated octets are produced).
* `WebSock` callbacks: `init/1`, `handle_in/2`, `handle_control/2`
  (optional), `handle_info/2` for every other process message (PubSub,
  channel processes), `terminate/2` (optional, called once: `:normal`,
  `:remote`, `:shutdown`, `:timeout`, or `{:error, reason}`), and every
  return: `{:ok, s}`, `{:push, frames, s}`, `{:reply, _, frames, s}`,
  and the three `{:stop, ...}` forms (`:normal` closes with 1000,
  `{:shutdown, :restart}` with 1012, other reasons with 1011; a raise is
  logged and closes with 1011). A client close is echoed with its code.
  After a server close the connection waits up to `:close_timeout` for
  the client's close.
* Options (the upgrade's `opts`): `:timeout` (idle, default 60_000 ms;
  then close 1001 and `terminate(:timeout, _)`), `:max_frame_size`
  (default 10_000_000), `:max_message_size` (default the frame limit),
  `:validate_utf8` (default `true`), `:close_timeout` (default 5_000
  ms), `:fullsweep_after`, `:max_heap_size` (an integer or a map with
  `:size` and optional `:kill`, `:error_logger`,
  `:include_shared_binaries`). `:compress` (`false` by default; `true`
  or a keyword list of `:zlib` options: `:level`, `:mem_level`,
  `:strategy`, and `:window_bits` 9..15) negotiates RFC 7692
  `permessage-deflate` when the client offers it, compresses outgoing
  data frames, and inflates incoming RSV1 data messages.
  `:deflate_options` (or `:deflate_opts`) is the same keyword list when
  `:compress` is `true`. `:window_bits` caps the server deflate window
  and is advertised as `server_max_window_bits` when it is below 15 or
  below the client's offer. A known option
  with a bad value (e.g. `close_timeout: :infinity` or
  `max_heap_size: %{size: -1}`) raises
  `ArgumentError` from the upgrade, before the 101; unknown keys (Phoenix
  passes its whole socket config) are ignored. An upgrade request whose
  body is still unread — a streamed body on the wire, or a fully-buffered
  non-empty body the Plug never read — gets `400` and a close. An empty
  or already-read body still upgrades. A server shutdown
  closes open WebSockets with 1001.

## Telemetry

`MuroPlug.Telemetry` documents every event. With no handler attached,
`:telemetry.execute/3` returns after the handler-table lookup and runs
no user code. A span that emitted `:start` ends with exactly one of
`:stop` or `:exception`.

`[:muro_plug, :request, *]` is one HTTP/1.0, HTTP/1.1, or HTTP/2
request. `:start` measurements: `:monotonic_time` (native time). On
HTTP/1 this is when the request's first byte was accepted; the event
itself is emitted when the request is runnable, or when it ends
without the Plug (a rejection, a timeout, or a shutdown of a partial
request), and the measurement stays that earlier time. On HTTP/2 it
is when the span opens: the HEADERS block is complete and the Plug is
about to run, or the connection rejects the request itself (for
example `CONNECT`). It is not backdated to an earlier frame.
`:start` metadata:
`:telemetry_span_context`, `:connection_telemetry_span_context` (the
Thousand Island connection span, when the socket has one), `:conn`
(absent when the request was rejected before a conn could be built),
`:plug` (`{module, opts}`), `:http_version` (`:"HTTP/1.0"`,
`:"HTTP/1.1"`, or `:"HTTP/2"`).

On HTTP/1.1 the connection process is the Plug's process, and it emits
`:start` and the ending. On HTTP/2 the stream worker emits `:start`
before it calls the Plug, and emits `:stop` or `:exception` after the
Plug returns, so a handler can store a value in the process on
`:start` and the Plug will see it. The connection emits the ending
only when the worker does not: the worker was stopped halfway, or an
async write outlived the worker so the byte count could include the
octets actually written. If the worker never ran, the connection emits
`:start` and then the ending. A request the connection rejects itself
has no worker, and both events run in the connection process.

`:stop` measurements add `:duration` (native time since `:start`'s
`:monotonic_time`), `:req_body_bytes`, and `:resp_body_bytes`. Request
body octets are the buffered body, or the streamed prefix plus what
`read_req_body/2` pulled. On HTTP/2 they are DATA payload octets
delivered to the stream before the span ended. Response body octets
are what was written, not the status line, headers, or chunk framing.
`HEAD` and a bodyless status count `0`. `:stop` metadata is the
`:start` metadata plus `:conn` when one exists (its status is the
response status), `:status`, and `:error` when the span did not finish
as a normal response: `{:protocol, status}` for a rejection the book
or the HTTP/2 connection answered (including `400`, `413`, `414`,
`417`, `431`, `501`, and an HTTP/2 `CONNECT`), `:closed` for a peer
disconnect, a failed write, or an HTTP/2 worker killed because the
stream or connection ended, `:timeout` for a read timeout, `:shutdown`
for a request abandoned because the server is shutting down, and
`:unsent` when the Plug returned without a response (the connection
then writes 500). `MuroPlug.WebSocket.UpgradeError` and
`WebSockAdapter.UpgradeError` end the request span with `:stop` and
`error: {:protocol, status}` (`400`, or `426` for a version other
than 13), not with `:exception`.

`:exception` measurements are `:monotonic_time` and `:duration`.
On HTTP/2 they also include `:req_body_bytes` and `:resp_body_bytes`
(DATA octets the session had delivered and written). When the session
has written any response DATA, `:resp_body_bytes` is that total.
Metadata adds `:kind` (`:error`, `:exit`, or `:throw`), `:exception`,
and `:stacktrace`. The connection still writes its error response
where it can. There is no `:stop` for that span.

`[:muro_plug, :websocket, *]` is one upgraded connection, after the
opening request span has stopped (status 101, `:resp_body_bytes` 0).
`:start` measurements: `:monotonic_time`, `:compress` (`true` when
`permessage-deflate` was negotiated). Metadata:
`:telemetry_span_context`, `:connection_telemetry_span_context` when
the socket has one, `:origin_telemetry_span_context` (the request
span), `:websock` (the WebSock module). `:stop` adds `:duration` and
the frame counters `:recv_text_frame_count`, `:recv_text_frame_bytes`,
`:recv_binary_frame_count`, `:recv_binary_frame_bytes`,
`:recv_ping_frame_count`, `:recv_ping_frame_bytes`,
`:recv_pong_frame_count`, `:recv_pong_frame_bytes`,
`:recv_connection_close_frame_count`,
`:recv_connection_close_frame_bytes`,
`:recv_continuation_frame_count`, `:recv_continuation_frame_bytes`,
and the same twelve `:send_*` keys. Every key is present; a counter
with no frames is `0`. Counts are frames. Byte measurements are the
frame payload, the compressed payload when `permessage-deflate` is in
use. A close payload of a status code is 2 octets. `:error` is set to
the `{:error, reason}` passed to `WebSock.terminate/2` when the
connection ended from a socket or protocol error. A clean close, a
client close, a shutdown 1001, and an idle timeout do not set it.
`:exception` is a WebSock callback that raised, threw, or exited
(`:monotonic_time`, `:duration`, plus `:kind`, `:exception`,
`:stacktrace`). The connection still closes with 1011. A raise inside
`WebSock.terminate/2` is logged and does not replace the ending
already chosen for the span.

## Graceful draining

Thousand Island shuts a listener down by stopping the listen socket
first, then the connection processes. Each connection traps exits.
The wait is the listener's `:shutdown_timeout`
(`:thousand_island_options`, default 15 seconds). A connection that
outlives it is killed and does not run `handle_shutdown/2`.

For HTTP/1.1 (`handle_shutdown/2` runs from `terminate/2` and the
socket closes as soon as it returns), while the process is still alive:

* A request whose Plug has been entered runs to completion and its
  response is written. The shutdown exit stays in the mailbox until
  that socket callback returns, so the Plug is not cancelled.
* If that exit is already waiting when the response headers are
  built, the response carries `connection: close`. Headers that were
  sent earlier are not rewritten. The socket still closes afterwards.
* After that response the connection does not start another request.
  A keep-alive request and a pipelined request already in the buffer
  are both left unserved, including one whose bytes are complete.
  That buffered pipelined follow-up is discarded without starting a
  span.
* An idle keep-alive connection is blocked in the socket receive, so
  the exit is handled at once and the socket closes without waiting
  out `:idle_timeout`.
* A request that has not entered the Plug is not answered and nothing
  is written for it. Writing a status onto a request the client is
  still sending would desynchronize that client. A partial request
  already accepted (`req_at` set: headers still arriving, or a body
  still arriving) ends its span with `:error` set to `:shutdown`.
  A buffered pipelined follow-up is discarded without starting a span.

For HTTP/2 (`MuroPlug.H2.Session`):

* On shutdown the session writes `GOAWAY` (`NO_ERROR`) with the
  highest stream id already accepted and keeps serving every stream
  already open (including request bodies still arriving and responses
  waiting on flow-control windows) until those streams and their
  workers finish, then closes cleanly.
* New streams above that `last_stream_id` are refused with
  `RST_STREAM` (`REFUSED_STREAM`) without invoking the Plug or
  starting a request span.
* An idle HTTP/2 connection (no open streams or running Plugs) writes
  `GOAWAY` (`NO_ERROR`) and closes at once without waiting out
  `:idle_timeout`.
* Streams that do not finish within `:shutdown_timeout` are forcibly
  stopped when Thousand Island kills the connection process (and its
  linked stream workers). Like HTTP/1.1 connections killed on timeout,
  those killed streams do not emit a `:stop` or `:exception` telemetry
  event.

A WebSocket still closes with status 1001.

## How it fits together

```
socket event ──fact──▶ MuroPlug.Step.stepFactHl (emitted step.muro)
                              │ Out
                              ▼
MuroPlug.Handler: read more │ owe 400/413/414/417/431/501 and close
                  │ write 100 Continue │ serve the request │ close
                              │
                              ▼ Plug.Conn on MuroPlug.Adapter
          send_resp / send_file / send_chunked ──▶ Step.hand ──▶ span + keep
                              │
                              ▼ wrote fact
        book closes, idles, or classifies the pipelined tail

upgrade_adapter(:websocket) ──▶ MuroPlug.Ws.Upgrade (ws/upgrade.muro)
                              │ Plug returns
                              ▼
        101 Switching Protocols ──▶ MuroPlug.WebSocket.Connection
        (MuroPlug.Ws.Frame + MuroPlug.Ws.Utf8 + WebSock callbacks)
```

* The protocol books come from the `muro_http` compile-time dependency
  (`priv/muro/{http,http2,ws}` in `muro_http`; `muro_plug` does not
  vendor copies in its own `priv/`). `muro.exs` resolves the
  `muro_http` path from Mix relative to the project root, so a custom
  `:deps_path` inside the project root still works and keeps relative
  paths in generated headers (`Path.relative_to/2` leaves a
  `:deps_path` outside the project root absolute, and `Muro.Manifest`
  refuses book paths outside the project root).
  For HTTP/1.1 (`http/step.muro`, `request.muro`, `limits.muro`):
  a finished header block is 400 when a field name is not a
  non-empty tchar token, when a value contains NUL or another CTL
  besides HTAB, when a value has a bare CR, or when the request target
  contains NUL. While the header end is unknown the book parks a scan
  cursor and the next chunk continues from there.
  HTTP/1.0 and HTTP/1.1 accept `http://` and `https://` absolute-form
  request-targets (RFC 9112 3.2.2): `pathView` and `queryView` expose
  the URI's path and query (an empty path becomes `/`), and the URI
  authority (`absAuth`) is the effective host for `conn.host`,
  `conn.port`, and any `Host` field in `conn.req_headers` (an empty
  port is stripped; userinfo, empty authority, port above 65535,
  fragments, and `CONNECT` with an absolute-form target are 400).
  muro-http #63 closes the step when a `100 Continue` write fails
  after the peer has already closed (book phase 8). A failed write
  while the connection is still the read (phase 6) still parks the
  interim.
  muro-http #64 rejects a `Host` with userinfo, a path, a raw comma,
  or any byte outside the host grammar, and rejects an empty `Host`
  on an HTTP/1.1 origin-form request. An empty `Host` on
  asterisk-form, absolute-form, or HTTP/1.0 stays legal. A chunk
  extension is checked and then ignored: a bare semicolon, a token
  that is not tchar, or a control character is 400. BWS (SP or HTAB)
  before the first `;` is legal. Bytes at or above 128 on the request
  line are 400. A percent-encoded octet in the target stays, including
  `%C0%AF`. `OPTIONS *` stays accepted. A request line with no LF in
  the first `headerLimit` bytes is 414 when that window contains a SP,
  501 when every byte is tchar, and 400 otherwise. 431 is the status
  when the request line fit and the header block ran past the limit.
  muro-http #84 puts `headerLimit` and `bodyLimit` in `limits.muro`,
  both 16384. `:header_limit` (default `16_384`, range `1..2^64-1`)
  is passed to `stepFactHl`, so the book applies the same cap above
  and below 16384. A block of that many bytes is still legal. One
  byte past it is the book's cap status. The connection buffers the
  header block up to the configured limit. A `:body_limit` other
  than 16384 is still applied by the host around the emitted step,
  because `bodyLimit` stays a constant in the book.
  Hex muro `0.28.40` is locked (`{:muro, "~> 0.28.40"}` in `mix.exs`,
  `muro: "0.28.40"` in `muro.exs`, and `mix.lock` names that release).
  That compiler drops in-range U64 masks, lifts byte folds to private
  functions, writes `@compile {:inline, ...}` on the helpers, emits
  the header scans as `:binary.match` and a class scan as one search,
  and lowers `sliceUntil`, `sliceAfter`, `slice`, and `sliceGet` to
  inlined helpers that scan the first 16 octets by pattern matching
  and slice with `binary_part/3`. Since 0.28.27 the Elixir emitter
  caches literal scan patterns in `:persistent_term`, walks short
  character classes with sub-binary clauses, and passes multi-field
  fold accumulators as separate arguments (the pure-BEAM FoldFast
  speedups). It does not write a module-wide
  `:inline`, `inline_size`, `inline_effort`, or `inline_unroll`.
  `Mix.Tasks.Compile.MuroInline` adds those after `mix muro.gen` for
  every emitted book module (`MuroPlug.Step`, `MuroPlug.H2.*`, and
  `MuroPlug.Ws.*`), and the emitted sources stay the bytes the
  generator writes.
* `lib/muro_plug/step.ex` (`MuroPlug.Step`) is generated by
  `mix muro.gen` from `muro.exs`. Do not edit it. `mix muro.gen --check`
  compares every generated file with its book in `muro_http`.
* `test/step_book_test.exs` is generated from the same book
  (`kind: :exunit`): the book's closed equations run against the
  emitted `MuroPlug.Step`.
* `MuroPlug.Book` names the fields of the book's `Out` and feeds it
  facts. `MuroPlug.Handler` does what the `Out` says. Request views
  (`methodView`, `targetView`, `pathView`, `queryView`, `versionView`,
  `absGood`/`absAuth`), the header-block end, Content-Length, chunked
  framing, request ends, keep-alive, pipelining, `100 Continue`, and
  every protocol status are the book's.
* The host still owns: splitting the validated header block into
  Plug's `req_headers` (checked equal to the book's `headerName` /
  `headerValue` in `test/headers_test.exs`), decoding chunk data (the
  book validates the framing), reading a streamed body (a
  Content-Length past the buffered body limit, 16384 by default, or a
  chunk tail past that limit) from the socket, and rendering status
  lines and headers.
* WebSocket protocol decisions come from `muro_http`'s `ws/upgrade.muro`
  (`MuroPlug.Ws.Upgrade`), `ws/frame.muro` (`MuroPlug.Ws.Frame`), and
  `ws/utf8.muro` (`MuroPlug.Ws.Utf8`), each with its generated
  `test/ws_*_book_test.exs`. `MuroPlug.WebSocket`,
  `MuroPlug.WebSocket.Frame`, and `MuroPlug.WebSocket.Connection` call
  those generated modules for the opening handshake check, frame header
  parsing and validation, fragmentation state, close payload validation,
  and strict RFC 3629 streaming UTF-8 (skipping ASCII runs from
  `:uAccept` via `:binary.match` on the strength of `ascii-keeps-accept`
  in `ws/utf8.muro`). Host code retains socket I/O, buffering, payload
  unmasking (`:crypto.exor`), outgoing server frame length encoding,
  `Sec-WebSocket-Accept` SHA-1/base64, RFC 7692 `permessage-deflate`
  (`MuroPlug.WebSocket.PerMessageDeflate` + RSV1 passthrough on
  compressed data start frames), and IANA close codes `1012..1014`.

## HTTP/2

HTTP/2 is on unless `http2: false`:

* Over TLS the server offers ALPN `["h2", "http/1.1"]` and the handler
  runs HTTP/2 when `"h2"` was negotiated. A client that offers only
  `http/1.1`, or no ALPN, is served HTTP/1.1 as before.
* Over plain TCP a connection whose first bytes are the HTTP/2 preface
  (`PRI * HTTP/2.0 ...`) is h2c with prior knowledge (RFC 9113 3.3).
  Anything else is HTTP/1.1, except a first line that cannot be an
  HTTP/1 request line (it does not end in `HTTP/1.0` or `HTTP/1.1`): that
  is an invalid preface and gets GOAWAY `PROTOCOL_ERROR`. The first read
  decides. The `Upgrade: h2c` request upgrade of RFC 7540 is not served.
* `:http2_options` sets `:max_concurrent_streams` (100, `0..2^32-1`),
  `:initial_window_size` (65_535, per stream, `0..2^31-1`),
  `:connection_window` (1_048_576, `65_535..2^31-1`), `:max_frame_size`
  (16_384, `16_384..16_777_215`), `:header_table_size` (4_096,
  `0..2^32-1`), `:max_header_block` (65_536 octets, `1..2^32-1`),
  `:max_fields` (128, `1..2^32-1`), `:max_header_continuations` (32,
  `0..2^32-1`), and `:finish_on_rst` (`false`).
  Integer values outside those ranges, or a `:finish_on_rst` that is
  not a boolean, raise `ArgumentError` at startup.
  `:max_body` (413) and `:idle_timeout` (GOAWAY NO_ERROR when no stream
  is open and nothing was sent or received, or when a header block does
  not finish within `:idle_timeout`; `:infinity` disables both) apply
  as in HTTP/1.1.

Each stream's Plug call runs in its own process, so streams are
concurrent and a slow one does not hold up another. A request body is
read as DATA arrives, and the peer's stream window opens as the Plug
reads it, not before. A response is written as the peer's stream and
connection windows allow, and `send_resp/3`, `chunk/2` and `send_file/3`
return once their frames are written, so a Plug that streams a large
body waits for a slow peer. `get_http_protocol/1` is `:"HTTP/2"`.
`send_file/3` is read and written in 64 KiB slices (there is no
`sendfile` under HTTP/2 framing). Informational (1xx) responses through
`inform/3` are sent as HEADERS. A client's RST_STREAM stops that stream's
Plug by default (`http2_options: [finish_on_rst: false]`), which limits
what a client can cost by opening streams and resetting them. Set
`:finish_on_rst` to `true` and the Plug runs to completion; what it
writes after the reset is discarded, and a body read returns
`{:error, :closed}`. A Plug can also finish under the default, without
that option, by calling `Process.flag(:trap_exit, true)`: the reset is
delivered as `{:EXIT, _session, {:shutdown, :stream_reset}}` and writes
after it are still discarded. Closing the connection stops every Plug
of it.

Differences from HTTP/1.1 that follow from the protocol:

* Response headers are lowercased, and `connection`, `keep-alive`,
  `proxy-connection`, `transfer-encoding` and `upgrade` are dropped
  (RFC 9113 8.2.2). `content-length` is the length of the body that is
  written. A header the h2sem book refuses (a name that is not a lowercase
  token, a value with NUL, CR or LF) answers 500 with no body.
* A Plug that raises answers `Plug.Exception.status/1` of the exception
  on both protocols (an empty body; HTTP/1.1 then closes). A raise
  after the response began does not write a second status line, and on
  HTTP/2 resets the stream with `INTERNAL_ERROR`. An exception whose
  status is 500 or more is logged at `:error` on both, including when
  the error page was already sent.
* A request's `cookie` fields are joined with `"; "` (RFC 9113 8.2.3),
  and `:authority` is the `host` header when the request has none.
* WebSockets stay on HTTP/1.1: `upgrade/3` is `{:error, :not_supported}`
  on a stream (RFC 8441 is not served) and server push is not offered.
  Browsers open WebSockets over HTTP/1.1.

The protocol decisions are the books'. `http2/h2.muro` (frames,
the connection preface and `clearOpen`, the stream state table,
SETTINGS rules), `http2/hpack.muro` (RFC 7541 integers, strings,
Huffman, the static table, the dynamic table's accounting), and
`http2/h2sem.muro` (flow-control windows, field and block validation,
`content-length` against DATA) come from the `muro_http` dependency
and are emitted by `mix muro.gen` into `MuroPlug.H2.Frame`,
`MuroPlug.H2.Hpack`, and `MuroPlug.H2.Sem`, each with its generated
`test/h2_*_book_test.exs`. MuroPlug.H2.Connection is a value (bytes
in, bytes and events out) that applies those transitions; it keeps
only what the books leave to a host (buffers, the stream table, the
dynamic table's strings, the frame queue), after muro-http's
`c/host_h2.c`. MuroPlug.H2.Session runs a connection in the Thousand
Island handler process, MuroPlug.H2.Worker and `MuroPlug.H2.Adapter`
run a stream's Plug. A peer that sends too many RST_STREAMs (rapid
reset, CVE-2023-44487) is sent GOAWAY `ENHANCE_YOUR_CALM`.

## h2spec

`scripts/h2spec.sh` runs [h2spec](https://github.com/summerwind/h2spec)
2.6.0 against a MuroPlug server (`scripts/h2spec_server.exs`: one TLS
listener with ALPN `h2` and one plaintext h2c listener, on ephemeral
`127.0.0.1` ports, with a throwaway certificate made by `openssl`). It
runs the default suite and then `--strict` on each transport and exits
non-zero if any case fails:

```
$ scripts/h2spec.sh
h2spec tls: 146 tests, 145 passed, 1 skipped, 0 failed
h2spec tls --strict: 147 tests, 146 passed, 1 skipped, 0 failed
h2spec h2c: 146 tests, 145 passed, 1 skipped, 0 failed
h2spec h2c --strict: 147 tests, 146 passed, 1 skipped, 0 failed
```

(The one skipped case is h2spec's own: 6.9.2 "window size to be
negative".) Install h2spec and put it on `PATH`, or set `H2SPEC` to the
binary. `H2SPEC_TIMEOUT` is the per-case timeout in seconds (default 2)
and `MIX_ENV` the environment the server runs in (default `dev`).
`test/h2_conformance_test.exs` keeps the defects h2spec found as ExUnit
tests.

## Octets stay binaries

muro-http #24 requires that `Bytes` and `Slice` lower to BEAM binaries
and that no HTTP body or buffer is a list of octets.
`test/binary_test.exs` checks this on the emitted module and on the
request and response path:

* `sliceFold` is `<<b, rest::binary>>`; `slice`, `sliceAfter`,
  `sliceUntil`, `sliceGet` are `muro_bsub`, `muro_baft`, `muro_btil`,
  `muro_bget`, and `binary_part/3`.
* The generated module has no list literal, no cons pattern, no
  `Enum`/`List`, and no `binary_to_list` / `bin_to_list` / charlists.
* Fixtures and views are binaries; stepping a charlist buffer fails.
* The receive buffer is one binary; request bodies, header names and
  values, and paths reach the Plug as binaries; responses are iodata.

## Tests

`mix test` runs the book's own equations against the emitted step,
the binary checks, HTTP/1.1 over real TCP sockets (GET, Content-Length
and chunked bodies, one-byte packets, keep-alive, pipelining,
`100 Continue`, 400/413/414/417/431/501, streamed request bodies,
chunked and close-delimited responses, `send_file`, HEAD, 204,
`Connection: close`, HTTP/1.0, `inform/3`, a raising plug), a
`Plug.Router` app through `:httpc`, and a `Phoenix.Endpoint` with a
router and controller on `MuroPlug.PhoenixAdapter`.

`test/h2_*_test.exs` cover HTTP/2 with two clients: Mint (an
independent implementation) and a raw frame client with HPAX, over TCP
and TLS. They cover GET, POST, HEAD and the other methods, request and
response headers, bodies in many DATA frames and 2.5 MiB through the
windows, streamed requests and responses, `send_file`, `inform/3`,
fifty multiplexed streams and a slow stream beside a fast one,
per-stream and connection flow control (including a peer that shrinks
its window), RST_STREAM, GOAWAY, PING, SETTINGS, CONTINUATION, padding,
the malformed requests and connection errors of RFC 9113, stream
limits, rapid reset, idle timeout and shutdown, ALPN `"h2"` and the
HTTP/1.1 fallback, h2c, `http2: false`, a `Plug.Router` app and
Phoenix endpoints on `http:` and `https:`.

`test/tls_test.exs` runs the same paths over real TLS sockets: a test
CA and a localhost certificate are made with `openssl` in a temp dir
when the suite starts and removed after it (no key is committed).
It covers `conn.scheme == :https`, TLS and peer data, ALPN,
Content-Length, chunked and streamed bodies, keep-alive, pipelining,
`100 Continue`, the book's 400/413/414/417/431/501, `send_file` (with a
2.5 MiB file past the SSL transport's 1 MiB chunk, an offset, past
EOF, HEAD, and a closed socket), `send_chunked`, `inform/3`, client
certificates, DER `:cert`/`:key`, option errors, a `Plug.Router` app
through `:httpc` over HTTPS, and Phoenix endpoints with `https:` alone
and `http:` + `https:` together, with `server_info/2` for each.
`openssl` must be on the `PATH` for `mix test`.

`test/telemetry_test.exs` attaches handlers and checks the request
and WebSocket spans (keep-alive, chunked, `send_file`, a streamed
body, HTTP/2, a raising Plug, a client disconnect, protocol
rejections, timeouts). `test/drain_test.exs` stops the listener while
a request is in flight, while a keep-alive connection is idle, and
with a pipelined follow-up.

`test/ws_*_book_test.exs` run the generated equations for the three
WebSocket books (`MuroPlug.Ws.Frame`, `MuroPlug.Ws.Upgrade`,
`MuroPlug.Ws.Utf8`). `test/websocket_test.exs` runs every WebSocket
test over real TCP (`ws://`) and real TLS (`wss://`) sockets with a
raw frame client:
the handshake and `Sec-WebSocket-Accept` (and RFC 6455's example),
response headers on the 101, rejected upgrades (400/426), text and
binary echo, 16- and 64-bit lengths, fragmentation with pings between
fragments, 2000 one-byte fragments (exact reassembly, bounded state),
one-byte packets, a first frame pipelined with the upgrade request, an
upgrade with an unread streamed or fully-buffered body, option validation (including a `max_heap_size` map), RFC 7692 `permessage-deflate` negotiation and compressed echo (zip bombs, corrupt deflate, RSV1 misuse), a client that
never answers the server's close (`close_timeout`), each 1002/1007/1009 failure above, `handle_info/2` pushes,
`handle_control/2`, `terminate/2` on client close, server stop,
timeout, a dropped socket and server shutdown, close codes and reasons,
a raising callback, and a `Phoenix.Endpoint` with both `http:` and
`https:` serving a `Phoenix.Socket.Transport` and a `Phoenix.Socket`
channel (join, reply, a 70 KB broadcast, heartbeat) over `ws://` and
`wss://`, including with `compress: true`.

## Performance

`BENCH.md` keeps the older oha sittings and the earlier h2load tables.
The figures below are from one h2load sitting on 2026-12-24.

The same hello-world Plug runs on muro_plug 0.3.1, Bandit 1.16.0, and
Cowboy 2.23.0. `bench/h2load.sh` drives `h2load` (nghttp2 1.71.0) with
`-c 64 -t 4 -D 10`, a discarded 3 s warmup, then the median of five
runs. Each server is started fresh for every run. The server is pinned
with `taskset` to CPUs 0-3 and h2load to CPUs 4-7. `MIX_ENV=prod`,
Elixir 1.20.4, OTP 29.1. TLS is 1.3 with an ECDSA P-256 certificate
(negotiated `TLS_AES_128_GCM_SHA256`, ALPN `h2` or `http/1.1`). The
machine is an Intel Core i7-4870HQ @ 2.50 GHz, 4 cores / 8 threads,
governor `schedutil`. Dependencies in that bench: muro 0.28.40,
muro_http 0.3.6, Thousand Island 1.6.0, Plug 1.21.0, Cowboy through
plug_cowboy 2.9.0 (cowlib 2.24.0, ranch 2.5.0). Every run had zero
failed, errored, or timed-out requests.

| protocol | muro_plug 0.3.1 | Bandit 1.16.0 | Cowboy 2.23.0 |
| --- | ---: | ---: | ---: |
| HTTP/1.1 | 59,284 | 54,338 | 35,187 |
| TLS HTTP/1.1 | 39,222 | 33,097 | 25,186 |
| TLS HTTP/2, 1 stream | 20,356 | 17,493 | 20,027 |
| TLS HTTP/2, 100 streams | 51,257 | 18,251 | 21,771 |
| h2c, 100 streams | 52,630 | 25,606 | 31,696 |

Median requests/s. muro_plug is ahead of Bandit and Cowboy on every
protocol in this sitting. The smallest lead is TLS HTTP/2 with one
stream, where Cowboy's median is 20,027 against 20,356 (about 1.6%
behind). That protocol also moved more between runs than the others.
On HTTP/2 with 100 streams, muro_plug is 2.81x Bandit over TLS and
2.06x Bandit on h2c. Per-run values are in `BENCH.md`.

## License

MIT, the same license as muro-http.
