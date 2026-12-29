# Changelog

## 0.3.4 - 2026-12-28

* HTTP/2 resets the consecutive empty or ignored frame counter
  (`consec_empty`, limit 32) on frames that do real work, including
  nonzero `WINDOW_UPDATE` frames (on stream 0 or an open stream),
  non-ACK `PING` and `SETTINGS` frames, and `RST_STREAM` frames on open
  streams, in addition to non-empty or `END_STREAM` `DATA` frames and
  accepted header blocks. Long-lived streaming connections that receive
  more than 32 ignored extension frames (such as `PRIORITY_UPDATE`)
  interleaved with normal traffic are no longer closed with
  `GOAWAY ENHANCE_YOUR_CALM`, while 33 truly consecutive empty or
  ignored frames still trip the limit.
* HTTP/2 enforces a header-completion deadline bound by `:idle_timeout`
  whenever a header block is incomplete (a `HEADERS` frame without
  `END_HEADERS` awaiting `CONTINUATION`, including trailers and dropped
  blocks, or a partial `HEADERS` frame buffered on the socket).
  Previously an unfinished header block kept the stream table non-empty
  and prevented the idle timer from closing the connection, and trickled
  bytes reset the idle timestamp. Connections whose header block does
  not finish within `:idle_timeout` now receive `GOAWAY NO_ERROR` and
  close; `idle_timeout: :infinity` still disables the timer. Also avoids
  re-arming the idle timer with a 0 ms delay while a long-lived stream
  remains open past `:idle_timeout`.

## 0.3.3 - 2026-12-28

* HTTP/2 limits the number of `CONTINUATION` frames in one header block,
  including trailers and dropped header blocks. Previously only the
  total byte size was checked against `:max_header_block`, so a client
  could send empty or tiny `CONTINUATION` frames without `END_HEADERS`
  and exhaust server memory. The new `:http2_options` key
  `:max_header_continuations` defaults to `32`. A client that exceeds
  it receives `GOAWAY ENHANCE_YOUR_CALM`. Reported by Crux (@Crux-xurC).
* HPACK allows at most 8 dynamic table size updates per header block.
  Dropped header blocks now enforce `:max_fields` and the same limit
  on dynamic table size updates.
* HTTP/2 accepts at most 64 parameters in one `SETTINGS` frame, 64
  non-ACK `SETTINGS` frames and 64 non-ACK `PING` frames per 10 seconds,
  and 32 consecutive empty `DATA` or ignored frames. A client that
  exceeds any of these limits receives `GOAWAY ENHANCE_YOUR_CALM`.
* Error `RST_STREAM` frames sent by the server now count toward the
  HTTP/2 reset rate limit, as client resets already did. The 10 second
  reset window now rolls over correctly when BEAM monotonic time is
  negative.

## 0.3.2 - 2026-12-25

* `idle_timeout: :infinity` keeps an idle HTTP/1.1 or HTTP/2 connection
  open. The value is a legal Thousand Island read timeout, and the
  receive loops already treated it as "no timer". The emitted step
  still needs a number, so it is given `0` (its `wake` field is not
  read) and the loops keep `:infinity`. Any other non-integer, or a
  negative number, raises `ArgumentError` at startup. `terminate/2`
  on a connection that failed before its state was built no longer
  raises `key :span not found` over the original error.
* HTTP/1.1 answers `Plug.Exception.status/1` when a Plug raises, as
  HTTP/2 already did. A malformed JSON body is 400 and a body past
  the parser's limit is 413, with an empty body and `content-length: 0`.
  The connection closes, because the request body may be unconsumed.
  A response that had already begun does not get a second status line.
  The exception is logged at `:error` only when that status is 500 or
  more, which is the status the client was sent.
* An HTTP/2 exception whose status is 500 or more is logged at `:error`
  with its stacktrace whether or not the response had already begun.
  Phoenix and `Plug.ErrorHandler` send the error page and then raise
  again so the server will log it. A 4xx and a body error stay quiet.
* `[:muro_plug, :request, :start]` on HTTP/2 is emitted in the stream
  worker, before the Plug runs, and the worker emits `:stop` or
  `:exception` after the Plug returns. A telemetry handler can store
  a value in the process on `:start` and the Plug will see it, as it
  does on HTTP/1.1. The connection still ends the span, exactly once,
  when the worker is stopped halfway or an async write outlives the
  worker. If the worker never ran, the connection emits `:start` and
  then the ending.
* `:http2_options` `:finish_on_rst` (default `false`) controls a client
  `RST_STREAM`. `false` stops that stream's Plug, which limits what a
  client can cost by opening streams and resetting them. `true` lets
  the Plug finish and discards what it writes after the reset. A Plug
  can also finish under the default with `Process.flag(:trap_exit, true)`:
  the reset arrives as an exit message and later writes are discarded.
* HTTP/1.1 keep-alive requests no longer share the process dictionary.
  Before each request the connection restores the keys it had after
  setup, plus `$ancestors`, `$initial_call`, and `$process_label`.
  Logger metadata and anything else a request stored are gone for the
  next one. `:http_1_options` `:clear_process_dict` defaults to `true`;
  `false` leaves the dictionary alone. Unknown keys and non-booleans
  raise `ArgumentError`. HTTP/2 is unchanged, because each stream has
  its own process.
* Idle connections hibernate. A new `:hibernate_after` option sets how
  many milliseconds a connection process may sit idle before it
  hibernates, which garbage collects it and shrinks its heap to a
  minimum. It defaults to `15_000`, and `:infinity` disables it. It
  applies to idle WebSocket connections and to idle HTTP/1.1 keep-alive
  and HTTP/2 connections with no open stream, and never runs while a
  connection is busy. WebSocket connections hibernate through
  GenServer. The HTTP/1.1 and HTTP/2 loops call `:erlang.hibernate/0`
  on OTP 28 and newer, which keeps the call stack so a later close,
  idle timeout, socket error, or WebSocket upgrade still returns to
  Thousand Island. OTP 27 has no `:erlang.hibernate/0`, so those two
  loops do not hibernate. Before, an idle WebSocket kept the heap it grew
  to while busy (several MB after a LiveView mount) until it closed. A
  `hibernate_after` in
  `thousand_island_options: [genserver_options: ...]` wins over this
  option, and the other `:genserver_options` are kept.

* Decode each HPACK Huffman string once, four bits at a time. Before,
  each string was decoded twice, one bit at a time, so one request with
  a 64 KB Huffman-coded header block took about 90 ms of CPU, and any
  client could keep a core busy with such requests. It now takes about
  1.4 ms. The table is built from the book at compile time, so the book
  still decides every code.

## 0.3.1 - 2026-12-24

* `:header_limit` accepts values above 16_384, in `1..2^64-1`.
  Zero, negatives, and non-integers are still rejected. The handler
  passes the configured limit to `stepFactHl` on the accepted fact
  and every later fact, so the book decides the cap above and below
  16384. A block of exactly the limit is accepted. One byte past is
  the book's cap status (431, 414, 400, or 501). The default stays
  16_384. `:body_limit` is unchanged and is still applied by the host.
  The connection buffers the header block up to the configured limit.
  The re-emitted `lib/muro_plug/step.ex` also includes the linear
  incremental header path from muro-http #114 (avoiding request-line
  parsing on incomplete header reads).
* Re-emit the generated modules with muro 0.28.40. That compiler's
  Elixir emitter includes the pure-BEAM FoldFast speedups from muro
  0.28.27: literal scan patterns cached in `:persistent_term`, short
  character-class scans as sub-binary clauses, and multi-field fold
  accumulators passed as separate arguments. Require muro `~> 0.28.40`
  (`muro: "0.28.40"` in `muro.exs`).

## 0.3.0 - 2026-12-20

* Add opt-in HTTP response compression (`:compress`, `false` by default)
  for HTTP/1.1 and HTTP/2 (`MuroPlug.Compress`): negotiates `zstd`,
  `gzip`, `x-gzip`, and `deflate` from `accept-encoding` per RFC 9110
  §12.5.3, compresses eligible `send_resp/4` and streaming
  `send_chunked/3` responses (flushing each chunk via `:zlib` `:sync`
  or OTP 29 `:zstd.flush/1`), sets `content-encoding` when compressed
  and merges `vary: accept-encoding` on every eligible response
  (including uncompressed ones per RFC 9110 §12.5.5), negotiates
  `content-encoding` on `HEAD` without compressing the body (omitting
  `content-length` per RFC 9110 §9.3.2 / §8.6), skips `send_file/6`,
  responses carrying `content-encoding`,
  `content-range`, `content-digest`, `repr-digest`, `content-md5`,
  `cache-control: no-transform`, strong `etag` (weak `W/` ETags remain
  eligible), `1xx`/`204`/`206`/`304`, incompressible media types
  (including `text/event-stream`), or `send_resp/4` bodies below
  `:threshold` (default `300`), and validates `:encodings` (non-empty),
  `:threshold`, `:chunked`, `:incompressible_content_types`,
  `:deflate_options`, and `:zstd_options` with `ArgumentError`.
* Drain in-flight HTTP/2 streams on orderly server shutdown instead of
  cutting them off: `MuroPlug.H2.Connection.drain/1` queues `GOAWAY`
  (`NO_ERROR`) with the highest accepted stream id and refuses new
  streams above it with `RST_STREAM` (`REFUSED_STREAM`), while
  `MuroPlug.H2.Session` keeps serving already-open streams (including
  streaming request bodies and flow-controlled responses) until they
  and their workers finish, bounded by Thousand Island's
  `:shutdown_timeout`. Idle HTTP/2 connections still close immediately
  after `GOAWAY`. Long-lived HTTP/2 streams (such as SSE, long-polling,
  or streaming RPCs) now delay orderly server shutdown by up to
  `:shutdown_timeout` (15 s by default) instead of closing immediately,
  so tune `thousand_island_options: [shutdown_timeout: ...]` if shorter
  shutdowns are needed; streams still open when that timeout expires
  are killed with the connection process and do not emit a `:stop` or
  `:exception` telemetry event (matching HTTP/1.1).
* Reject unknown top-level options in `MuroPlug.start_link/1`,
  `MuroPlug.child_spec/1`, and `MuroPlug.PhoenixAdapter.child_specs/2`
  with `ArgumentError` naming the unknown option keys instead of
  silently ignoring them (and deduplicate keys before checking so
  repeated valid options are not misreported).
* Route cleartext h2c opening timeouts and peer closes in
  `MuroPlug.Handler` through `MuroPlug.H2.Frame.clearOpen/4` (with
  `idle = 1` on `handle_timeout/2` and `peerEnd = 1` on
  `handle_close/2`): a stalled or ended preface prefix whose first line
  cannot be HTTP/1 (such as `PRI * HTTP/2.0\r\n`) now answers with
  `SETTINGS` and `GOAWAY PROTOCOL_ERROR` instead of closing silently,
  while an incomplete HTTP/1-compatible prefix (such as `PR`) closes as
  HTTP/1.1 and reports its request span. Clarify the `README.md` note on
  relative book paths in `muro.exs`.
* Cut per-request HTTP/2 process hops, socket writes, and host overhead
  while keeping every protocol decision in the checked books and keeping
  telemetry spans, shutdown behavior, and the public API unchanged:
  * Run `MuroPlug.H2.Session` in a dedicated receive loop using
    `{active, 100}` socket reads (with `:sys` callbacks preserved) and
    drain queued worker writes/completions before flushing the socket so
    concurrent responses leave in batched writes instead of one write per
    stream.
  * Send small (`<= 16_384` byte) complete `send_resp/4` responses
    asynchronously without blocking the worker on a synchronous reply,
    drop the per-request `:muro_h2_go` startup handshake, unlink workers
    after reporting clean span stops, and pass the cached per-second
    `Date` header value from the session to avoid per-worker cache misses.
  * Maintain a per-connection HPACK response encoder dynamic table
    (`MuroPlug.H2.Headers.EncTable`) bounded by the peer's
    `SETTINGS_HEADER_TABLE_SIZE` (capped at 4,096 octets) with RFC 7541
    section 4.2 size-update tracking and never-indexed handling for
    sensitive headers, using `MuroPlug.H2.Hpack` for every sizing,
    eviction, ring-slot, static-table, and integer-encoding decision.
  * Replace O(N) active-stream counting and closed-stream sweeps in
    `MuroPlug.H2.Connection` with O(1) bookkeeping, add direct fast paths
    for single-frame headers/small responses, combine small HEADERS+DATA
    pairs into a single flat binary, extract connection queues in one
    struct update, and construct `Plug.Conn` directly in
    `MuroPlug.H2.Worker` without allocating a throwaway `URI`.
  * Expand `Mix.Tasks.Compile.MuroInline` inlining budgets and include
    `MuroPlug.H2.Frame.octetWord/5` and `MuroPlug.H2.Hpack.prefixMax/1`
    so hot book helpers fold into their callers without modifying any
    emitted book module.
* Cut per-request HTTP/1.1 socket re-arming, GC pressure, and host
  overhead over plain TCP and TLS while keeping every protocol decision
  in `MuroPlug.Step` and keeping telemetry spans, shutdown behavior, and
  the public API unchanged:
  * Run HTTP/1.1 connections in a dedicated receive loop inside
    `MuroPlug.Handler` using `{active, 100}` socket reads, a lazy idle
    timer, `:sys` callback support, and a per-connection `min_heap_size`
    floor (reset on WebSocket upgrade), switching back to passive mode
    and draining queued packets before streamed request bodies or
    WebSocket upgrades.
  * Drive `MuroPlug.Step` through its raw state and output tuples
    directly in `MuroPlug.Handler` and `MuroPlug.Adapter` without
    building intermediate wrapper maps, separate immutable per-connection
    context from mutable request state, cache parsed `Host` values across
    keep-alive requests, and skip redundant shutdown mailbox inspections.
  * Parse book-validated HTTP/1.x request heads in one pass in
    `MuroPlug.HTTP.parse_head/1` (delegating absolute-form targets to
    `MuroPlug.Step`), pre-bake standard HTTP/1.0 and HTTP/1.1 status
    lines at compile time, cache the formatted `date:` header line per
    second, and build small HTTP/1.1 responses as a single flat binary
    in `MuroPlug.Adapter`.
  * Pre-shape request span metadata in `MuroPlug.Telemetry` and avoid
    process-dictionary byte counter updates on non-streamed requests.
  * Expand `MuroPlug.Step` inlining in `Mix.Tasks.Compile.MuroInline`
    (adding hot host/header helpers and raising the step's inliner
    budget and unroll limit) without modifying any emitted book module.

* Depend on `muro_http` (`runtime: false`) instead of keeping vendored
  book copies in `priv/muro/`. `priv/muro/` is removed (and dropped
  from the Hex package files list). `muro.exs` computes each book path
  from Mix's `:muro_http` dependency path relative to the project root,
  so custom `:deps_path` setups work and generated headers keep
  relative paths.
* Bump `muro` to `~> 0.28.9` (`muro: "0.28.9"` in `muro.exs`, as
  `muro_http` 0.3.5 requires) and
  regenerate all emitted Elixir modules and ExUnit book tests with
  `mix muro.gen`. `Mix.Tasks.Compile.MuroInline` now compiles the
  WebSocket book modules alongside `MuroPlug.Step` and the HTTP/2 book
  modules.
* Pick up upstream `muro-http` HTTP/1.x absolute-form request-target
  support (`http://` and `https://` on HTTP/1.0 and HTTP/1.1):
  `MuroPlug.Book`, `MuroPlug.HTTP`, and `MuroPlug.Handler` pass the
  book's normalized path, query, and effective URI authority host
  (overriding `Host` when present, and setting `conn.host`/`conn.port`
  even on HTTP/1.0 without `Host`) to `Plug.Conn`.
* Pick up `clearOpen` in `h2.muro` (`MuroPlug.H2.Frame`) and use
  `checkPreface/1` + `clearOpen/4` in `MuroPlug.Handler` for the
  cleartext h2c opening decision while keeping shared HTTP/1.1 + h2c
  behavior and `GOAWAY PROTOCOL_ERROR` on invalid prefaces.
* Generate the `muro_http` WebSocket books (`ws/frame.muro`,
  `ws/upgrade.muro`, `ws/utf8.muro`) into `MuroPlug.Ws.Frame`,
  `MuroPlug.Ws.Upgrade`, and `MuroPlug.Ws.Utf8` with ExUnit book tests
  (`test/ws_*_book_test.exs`). Move RFC 6455 opening handshake checks,
  frame header parsing and validation, fragmentation rules, close
  payload validation, and strict RFC 3629 streaming UTF-8 validation
  onto the generated modules. Host code retains socket I/O, buffering,
  payload unmasking (`:crypto.exor`), outgoing server frame length
  encoding, `Sec-WebSocket-Accept` SHA-1/base64, RFC 7692
  `permessage-deflate`, and IANA close codes `1012..1014`.
* Emit `:telemetry` spans for HTTP requests and WebSocket connections:
  `[:muro_plug, :request, :start]`, `:stop`, and `:exception`, and
  `[:muro_plug, :websocket, :start]`, `:stop`, and `:exception`.
  Measurements and metadata follow Bandit's shape under the
  `[:muro_plug, ...]` prefix. See `MuroPlug.Telemetry`.
* Drain HTTP/1.1 on server shutdown. A request already inside the Plug
  finishes, and the response carries `connection: close` when shutdown
  is pending as the headers are written. A later keep-alive or
  pipelined request is not started. An idle keep-alive connection
  closes without waiting for the idle timeout. A request that has not
  entered the Plug is not answered. HTTP/2 GOAWAY and WebSocket close
  1001 are unchanged.

## 0.2.4 - 2026-12-09

* Vendored the HTTP/1.1 books from muro-http `6727eec`.
  `priv/muro/http/step.muro` and `request.muro` replace the copies
  that matched `39383d3` and `11f9c5b`. `priv/muro/http/limits.muro`
  is new. The HTTP/2 books were already those bytes and are unchanged
  on disk.
  muro-http #63 closes the step when a `100 Continue` write fails
  after the peer has already closed. A failed write while the
  connection is still the read still parks the interim.
  muro-http #64 rejects a `Host` value with userinfo, a path, a raw
  comma, or any byte outside the host grammar, and rejects an empty
  `Host` on an HTTP/1.1 origin-form request. An empty `Host` on
  asterisk-form, absolute-form, or HTTP/1.0 stays legal. A chunk
  extension is checked and then ignored: a bare semicolon, a token
  that is not tchar, or a control character is 400. BWS (SP or HTAB)
  before the first `;` is legal. Bytes at or above 128 on the request
  line are 400. A percent-encoded octet in the target stays, including
  `%C0%AF`. `OPTIONS *` stays accepted. A request line with no LF in
  the first 16384 bytes is 414 when that window contains a SP, 501
  when every byte is tchar, and 400 otherwise. 431 stays the status
  when the request line fit and the header block ran past the limit.
  muro-http #84 names the header block limit and the buffered body
  limit `headerLimit` and `bodyLimit` in `limits.muro`. Both are
  16384, the threshold 0.2.3 baked in. The step folds those constants
  in. A header block of that many bytes is still legal, and a declared
  body of that many bytes stays buffered.

* Re-emitted `MuroPlug.Step` and the HTTP/2 books with Hex muro
  `0.27.8` (`{:muro, "~> 0.27.8"}` in `mix.exs`, `muro: "0.27.8"` in
  `muro.exs`, and `mix.lock` names that release). `:muro_inline` stays.
  muro 0.27.8 writes `@compile {:inline, ...}` on helpers and does not
  write a module-wide `:inline`, `inline_size`, `inline_effort`, or
  `inline_unroll`.

* `:header_limit` (default `16_384`, range `1..16_384`) is the HTTP/1.1
  header block limit. `:body_limit` (default `16_384`, range
  `0..2^32-1`) is the HTTP/1.1 buffered body limit. One byte past the
  header limit is closed with the book's cap status for that window.
  One byte past the body limit is streamed when the length is within
  `:max_body`, and 413 when it is not. The same body threshold applies
  to an unfinished chunk tail. These are not `:max_body` (the 413 cap,
  default `8_000_000`) and not `:http2_options` `:max_header_block`.
  A bad value raises `ArgumentError` at startup. The step has no
  runtime argument for either limit, so a header limit above 16384 is
  rejected: `stepFact` has already refused the block. A lower header
  limit, and a body limit other than 16384, are applied by the host
  around the emitted step. The book would need `headerLimit` and
  `bodyLimit` as runtime arguments of `stepFact` and of `capScan`,
  `statusHe`, `chunkStatus`, `streamLen`, and `gt16384` for every emit
  target to share that decision. `capCode` scans a fixed 16384-byte
  window and answers 501 when the buffer is shorter, so a tighter
  header window is padded with tchar before that call.

## 0.2.3 — 2026-12-04

* Re-emitted `MuroPlug.Step` and the HTTP/2 books with muro `0.26.3`.
  That compiler lowers `sliceUntil`, `sliceAfter`, `slice`, and
  `sliceGet` to inlined module helpers: the first 16 octets are
  scanned by pattern matching, a longer search continues with
  `:binary.match/2`, and a slice is `binary_part/3`. Same books, same
  values. A stubbed-socket `Handler.handle_data` of a hello request
  drops from about 40.3 to 30.3 µs. `h2load` hello Plug, interleaved
  before/after (HTTP/2 does not use these request-line helpers; those
  rows are within run-to-run noise):

  | protocol | before | after | change |
  | --- | ---: | ---: | ---: |
  | HTTP/1.1 | 25,932 | 29,377 | +13.3% |
  | TLS HTTP/1.1 | 17,710 | 19,079 | +7.7% |
  | TLS h2 `-m 1` | 17,998 | 18,502 | +2.8% |
  | TLS h2 `-m 100` | 14,262 | 14,870 | +4.3% (noise) |
  | h2c `-m 1` | 15,517 | 15,274 | -1.6% (noise) |
  | h2c `-m 100` | 19,877 | 19,483 | -2.0% (noise) |

  Settings: `bench/h2load.sh`, nghttp2 1.71.0 `h2load -c 64 -t 4 -D 10`,
  a discarded 3 s warmup, median of five runs interleaved between the two
  trees in one sitting, server on CPUs 0-3 and `h2load` on CPUs 4-7
  (`taskset`), `MIX_ENV=prod`, Elixir 1.20.4 / OTP 29, `schedutil`
  governor, 4-core / 8-thread laptop CPU. Zero failed, errored or
  timed-out requests. The TLS HTTP/2 100-stream row dropped mid-session
  for both trees, so that median is noisy.

## 0.2.2 — 2026-12-04

* HTTP/1.1 host: request header names are lowercased with
  `String.downcase(name, :ascii)` (a tight binary loop) instead of a
  per-byte comprehension, and the response path no longer runs a full
  Unicode `String.downcase/1` over every response header name to find
  `connection` (a lowercase name is matched directly). Same bytes in, same
  bytes out. `h2load` hello Plug, interleaved before/after (HTTP/2 does not
  use this code; those rows are noise):

  | protocol | before | after | change |
  | --- | ---: | ---: | ---: |
  | HTTP/1.1 | 24,733 | 25,178 | +1.8% |
  | TLS HTTP/1.1 | 16,474 | 17,284 | +4.9% |
  | TLS h2 `-m 1` | 18,037 | 18,156 | +0.7% |
  | TLS h2 `-m 100` | 20,427 | 20,263 | -0.8% (noise) |
  | h2c `-m 1` | 15,612 | 15,534 | -0.5% (noise) |
  | h2c `-m 100` | 18,939 | 19,054 | +0.6% |

  Settings: `bench/h2load.sh`, nghttp2 1.71.0 `h2load -c 64 -t 4 -D 10`,
  a discarded 3 s warmup, median of five runs interleaved between the two
  trees in one sitting, server on CPUs 0-3 and `h2load` on CPUs 4-7
  (`taskset`), `MIX_ENV=prod`, Elixir 1.20.4 / OTP 29, `schedutil`
  governor, 4-core / 8-thread laptop CPU. Zero failed, errored or
  timed-out requests. A stubbed-socket `Handler.handle_data` of a hello
  request drops from about 40.3 to 38.5 us.

* The permessage-deflate test for a corrupt payload uses a fixed reserved
  deflate block type (`BTYPE=11`) instead of 32 random bytes, which could
  occasionally inflate into invalid UTF-8 and fail for the wrong reason.

## 0.2.1 — 2026-12-04

* The compile step for the emitted books also sets
  `{:inline_effort, 2000}` and `{:inline_unroll, 3}` next to
  `{:inline_size, 100}`. The emitted sources are unchanged (`mix muro.gen
  --check` passes) and no host code changed. With the larger effort the
  Erlang inliner folds `muro_u64`, `u64eq` and `wordQ` into their callers
  in `MuroPlug.Step` (about 240 fewer calls per HTTP/1.1 request), and a
  pure `Handler.handle_data` of a hello request with a stub socket drops
  from 44 to 39 us. `h2load` hello Plug, interleaved before/after:

  | protocol | before | after | change |
  | --- | ---: | ---: | ---: |
  | TLS h2 `-m 1` | 17,654 | 18,242 | +3.3% |
  | TLS h2 `-m 100` | 20,034 | 20,206 | +0.9% |
  | h2c `-m 1` | 15,848 | 16,153 | +1.9% |
  | h2c `-m 100` | 19,404 | 19,904 | +2.6% |
  | TLS HTTP/1.1 | 16,602 | 17,158 | +3.4% |
  | HTTP/1.1 | 24,245 | 25,669 | +5.9% |

  Settings: `bench/h2load.sh`, nghttp2 1.71.0 `h2load -c 64 -t 4 -D 10`,
  a discarded 3 s warmup, median of five runs interleaved between the
  two trees in one sitting, server on CPUs 0-3 and `h2load` on CPUs 4-7
  (`taskset`), `MIX_ENV=prod`, Elixir 1.20.4 / OTP 29, TLS 1.3 with an
  ECDSA P-256 certificate, `schedutil` governor, 4-core / 8-thread
  laptop CPU. Zero failed, errored or timed-out requests.

* Re-emitted `MuroPlug.Step` and the HTTP/2 books with muro `0.24.10`
  (lifted byte folds, dropped in-range U64 masks, and the emitter's
  own `@compile {:inline, ...}`). `MuroInline` is kept: the
  module-wide `{:inline_size, 100}` inliner still measures faster
  (about +10–13% on HTTP/2, +3–5% on HTTP/1.1). `h2load` hello Plug
  vs the previous tree: h2c +34–39%, TLS h2 +30–33%, HTTP/1.1
  +8–10%. `BENCH.md` has the table. `bench/h2load.sh` is the harness.
* The HTTP/2 books (`MuroPlug.H2.Frame`, `MuroPlug.H2.Hpack`,
  `MuroPlug.H2.Sem`) and `MuroPlug.Step` are compiled with the Erlang
  inliner (`@compile [:inline, {:inline_size, 100}]`, plus the step's
  existing word-predicate list). The compile step is now
  `Mix.Tasks.Compile.MuroInline` (`:muro_inline`); the emitted files are
  still the `mix muro.gen` output. `h2load` hello Plug: h2c +43–47%,
  TLS h2 +46–54%, HTTP/1.1 +9–10%. `BENCH.md` has the table.
* HTTP/2 host: response header names that are already lowercase ASCII
  skip `String.downcase/1`, the session splits reply events in one pass
  and tests for an empty write without `IO.iodata_length/1`, and a frame
  header is one binary of the book's nine `encOctet` octets.

## 0.2.0 — 2026-12-03

* HTTP/2 (RFC 9113), on by default. Over TLS, ALPN offers
  `["h2", "http/1.1"]`; over TCP, a connection that starts with the
  HTTP/2 preface is h2c with prior knowledge. HTTP/1.1 is served on the
  same port otherwise. `http2: false` serves HTTP/1.1 only and keeps ALPN
  at `["http/1.1"]`. New options: `:http2` and `:http2_options`
  (`:max_concurrent_streams`, `:initial_window_size`,
  `:connection_window`, `:max_frame_size`, `:header_table_size`,
  `:max_header_block`, `:max_fields`).
* The protocol is the checked HTTP/2 books of muro-http at `1b62a3e`
  (`h2.muro`, `hpack.muro`, `h2sem.muro`), vendored under
  `priv/muro/http2/` and emitted into `MuroPlug.H2.Frame`,
  `MuroPlug.H2.Hpack` and `MuroPlug.H2.Sem`. MuroPlug.H2.Connection
  applies their transitions; MuroPlug.H2.Session, MuroPlug.H2.Worker
  and `MuroPlug.H2.Adapter` map streams to `Plug.Conn`, one process per
  stream, with streamed request bodies and flow-controlled responses.
* **Changed:** with TLS, ALPN now offers `h2` first, so an HTTP/2 client
  gets HTTP/2. Pass `http2: false` for the previous behavior. Any
  `:alpn_preferred_protocols` other than `["h2", "http/1.1"]` (or
  `["http/1.1"]`) raises `ArgumentError`.
* On HTTP/2 a Plug that raises answers `Plug.Exception.status/1`;
  WebSocket upgrades and server push are refused, and WebSockets stay on
  HTTP/1.1.
* Hex muro is `0.22.72` (`step.ex` differs only in its header).
* Tests: Mint and a raw frame client with HPAX, plus the three generated
  book test files. `mint` is a test-only dependency.
* `:http2_options` values are checked against their RFC 9113 (or host)
  ranges at startup. `WINDOW_UPDATE` increments past `2^31-1` are split
  so the 31-bit frame field cannot raise. `send_file` on 1xx/204/304
  omits `content-length`, matching `send_resp/4`.
* h2spec 2.6.0 conformance: `scripts/h2spec.sh` runs the default suite and
  `--strict` over TLS (ALPN `h2`) and h2c. Both pass on both transports
  (146 tests, 145 passed, 1 skipped by h2spec, 0 failed; strict 147 tests,
  146 passed, 1 skipped, 0 failed), repeated 25 times. It found three
  defects, now fixed, with regressions in `test/h2_conformance_test.exs`:
  * A frame on a stream the peer had reset got no answer when it arrived
    in the same read as the RST_STREAM. It is now a STREAM_CLOSED stream
    error.
  * A connection that ended after a GOAWAY the peer sent could reset the
    TCP connection when a frame was still in flight behind it. The write
    side is now shut and the socket read for a moment before it closes.
  * On a plain port, a first line that is not an HTTP/1 request line (it
    does not end in `HTTP/1.0` or `HTTP/1.1`) is an invalid HTTP/2
    preface and is answered with GOAWAY `PROTOCOL_ERROR`, not an HTTP/1.1
    400. The first read decides; with `http2: false` nothing changes.

## 0.1.1 — 2026-12-02

* Point the Hex package links, ExDoc source, and README at the
  `murolang` organization. The Hex `muro-http` link is now
  https://github.com/murolang/muro-http.

## 0.1.0

First release of `muro_plug`.

* HTTP/1.1 on Thousand Island, as a `Plug.Conn.Adapter` and as a
  Phoenix endpoint adapter (`MuroPlug.PhoenixAdapter`).
* HTTPS on `ThousandIsland.Transports.SSL`. ALPN advertises
  `http/1.1` only.
* WebSockets (RFC 6455, `WebSock`) on `ws://` and `wss://`, including
  Phoenix channels and LiveView, with optional RFC 7692
  `permessage-deflate`.
* The protocol book is the muro-http copy at `239a815` (muro-http #33).
  Header scans resume from a parked cursor. Emitted with Hex muro
  0.22.63. `lib/muro_plug/step.ex` is that emit.
* Compile time inlines the emitted word-sized predicates. The emitter
  exports every helper, so the Erlang compiler leaves them as calls
  until this step. One GET in the book fell from about 4,200 reductions
  to about 2,200. `BENCH.md` is the oha before/after.
* `CHANGELOG.md` and `BENCH.md` are part of the Hex package. The bench
  is a hello-world comparison with Bandit and Cowboy.
