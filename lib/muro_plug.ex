defmodule MuroPlug do
  @moduledoc """
  A Plug and Phoenix adapter that serves HTTP/1.1 and HTTP/2 from the
  muro-http books.

  The protocol books come from the `muro_http` compile-time dependency
  (`priv/muro/{http,http2,ws}` in `muro_http`). `mix muro.gen` emits
  `http/step.muro` (and the `request.muro` and `limits.muro` it imports)
  with muro's default Elixir backend into `MuroPlug.Step`. The Thousand
  Island handler (`MuroPlug.Handler`) feeds every socket event to that
  emitted step as a fact and does what the step's `Out` says. The
  `Plug.Conn.Adapter` (`MuroPlug.Adapter`) asks the same book how to
  frame each response. Octets stay binaries on the BEAM.

  HTTP/2 is the checked `h2`, `hpack`, and `h2sem` books from
  `muro_http` (`http2/`, emitted into `MuroPlug.H2.Frame`,
  `MuroPlug.H2.Hpack`, and `MuroPlug.H2.Sem`). MuroPlug.H2.Connection
  is a pure value that applies the books' transitions to bytes (frames,
  the stream state table, HPACK, flow-control windows, field and
  `content-length` validation). MuroPlug.H2.Session runs one in the
  connection's process, and each stream's Plug call runs in its own
  process (MuroPlug.H2.Worker, `MuroPlug.H2.Adapter`). Streams are
  multiplexed; a request body is read as DATA arrives, and a response
  waits for the peer's flow-control windows.

  WebSocket handshake, framing, fragmentation, close payload, and
  strict UTF-8 checks come from `muro_http`'s `ws/upgrade.muro`,
  `ws/frame.muro`, and `ws/utf8.muro` (emitted into
  `MuroPlug.Ws.Upgrade`, `MuroPlug.Ws.Frame`, and `MuroPlug.Ws.Utf8`).

  `MuroPlug.Telemetry` emits a span for each HTTP request and each
  upgraded WebSocket. On server shutdown an HTTP/1.1 connection
  finishes a request already inside the Plug and does not start
  another, and an HTTP/2 connection sends GOAWAY (`NO_ERROR`) with its
  last processed stream id, refuses new streams above it, and finishes
  in-flight streams (bounded by `:shutdown_timeout`); the README states
  what those paths guarantee. A WebSocket still closes with 1001.

  ## Usage

      children = [
        {MuroPlug, plug: MyApp.Router, port: 4000}
      ]

  HTTPS, over `ThousandIsland.Transports.SSL`:

      children = [
        {MuroPlug,
         plug: MyApp.Router,
         scheme: :https,
         port: 4040,
         certfile: "/etc/my_app/cert.pem",
         keyfile: "/etc/my_app/key.pem"}
      ]

  Options:

    * `:plug` — a Plug module or `{module, opts}`. Required.
    * `:scheme` — `:http` (the default) or `:https`.
    * `:port` — listen port. Defaults to `4000` for `:http` and `4040`
      for `:https`; `0` lets the OS pick.
    * `:ip` — listen address tuple. Defaults to all interfaces.
    * `:max_body` — the book's `max`: a Content-Length or chunked
      total past this is 413. Defaults to `8_000_000`.
    * `:header_limit` - the HTTP/1.1 header block limit. A block of
      this many bytes is still legal. One byte past it, with the
      headers unfinished or the block ending past the limit, is
      closed with the book's cap status for that window: 414 when the
      window holds a SP and no LF, 501 when every byte is a tchar,
      400 otherwise, and 431 when the request line fit. Defaults to
      `16_384`. The range is `1..2^64-1`. The handler passes this
      value to `stepFactHl` on the accepted fact and every later
      fact, so the book decides the cap above and below 16384. The
      connection buffers the header block up to this limit. This is
      not `:http2_options` `:max_header_block` (one HTTP/2 header
      block, default 65_536).
    * `:body_limit` - the HTTP/1.1 buffered body limit, the book's
      `bodyLimit`. A declared body of this many bytes stays buffered.
      One byte past it is streamed when the length is within
      `:max_body`, and 413 when it is not. The same threshold applies
      to an unfinished chunk tail. Defaults to `16_384`, the 0.2.3
      threshold. `:max_body` is the 413 cap, not this threshold.
      Values other than `16_384` are applied by the host around the
      emitted step, because `bodyLimit` is a constant in the book.
      The step would have to take `bodyLimit` as a runtime argument
      for every emit target to share that decision.
    * `:idle_timeout`: the book's idle budget in milliseconds, and
      the Thousand Island read timeout. Defaults to `60_000`.
      `:infinity` never closes an idle connection. A negative
      number, or any other value, raises `ArgumentError`.
    * `:compress`: HTTP response compression (`false` by default).
      `true` or a keyword list enables RFC 9110 `Content-Encoding`
      negotiation from the request's `accept-encoding` header(s) for
      both HTTP/1.1 and HTTP/2 (`send_resp/4` and `send_chunked/3`).
      Eligible responses always carry `vary: accept-encoding` (merging
      with an existing `vary` header without duplicating it or
      overriding `*`), even when left uncompressed because the client
      did not accept a configured encoding (per RFC 9110 §12.5.5). For
      `HEAD` requests with a matching encoding, `content-encoding` and
      `vary: accept-encoding` are sent without compressing the body, and
      `content-length` is omitted (RFC 9110 §9.3.2 / §8.6). Responses that
      already set `content-encoding`, `content-range`, `content-digest`,
      `repr-digest`, or `content-md5`, carry `cache-control:
      no-transform` or a strong `etag` (strong ETags disable compression
      rather than being rewritten; use a case-sensitive `W/` weak ETag
      to allow compression), use `1xx`/`204`/`206`/`304` statuses, use
      `send_file/6`, match an incompressible media type, or are shorter
      than `:threshold` (for `send_resp/4`) are left uncompressed with
      headers untouched. Sub-options (invalid keys or values raise
      `ArgumentError`):
      * `:encodings`: non-empty preference-ordered list of encodings
        from `["zstd", "gzip", "x-gzip", "deflate"]` (default: all four,
        or without `"zstd"` if `:zstd` is unavailable).
      * `:threshold`: minimum uncompressed byte size for `send_resp/4`
        compression (default `300`; empty bodies are never compressed).
      * `:chunked`: whether to compress `send_chunked/3` responses,
        flushing each chunk as it is written (default `true`; on OTP
        releases without `:zstd.flush/1`, chunked negotiation skips
        `"zstd"`). `:threshold` does not apply to chunked responses, so
        streams emitting many tiny chunks can grow on the wire due to
        per-chunk flush overhead; set `chunked: false` to disable.
      * `:incompressible_content_types`: list of `"type/subtype"` or
        `"type/*"` media types never compressed (defaults to pre-compressed
        image/audio/video/font/archive formats, `application/pdf`,
        `application/octet-stream`, and `text/event-stream`; pass `[]`
        to compress every content type).
      * `:deflate_options`: `:zlib` keyword options for `gzip`,
        `x-gzip`, and `deflate`: `:level` (`:none`, `:default`,
        `:best_speed`, `:best_compression`, or `0..9`), `:mem_level`
        (`1..9`), `:strategy` (`:default`, `:filtered`, `:huffman_only`,
        `:rle`, `:fixed`), and `:window_bits` (`9..15`).
      * `:zstd_options`: `:zstd` keyword options: `:level` (`-7..22`,
        default `3`).
    * `:http_1_options`: HTTP/1.1 connection options. The only key is
      `:clear_process_dict` (default `true`). Every request on an
      HTTP/1.1 keep-alive connection runs in that connection's
      process. Before each request the process dictionary is restored
      to the keys the connection had after it set itself up, plus
      OTP's `$ancestors`, `$initial_call`, and `$process_label`.
      Logger metadata, a Gettext locale, and anything else a request
      stored are gone for the next request. `false` leaves the
      dictionary alone. An unknown key, or a `:clear_process_dict`
      that is not a boolean, raises `ArgumentError`. HTTP/2 is
      unaffected: each stream has its own process.
    * `:http2` — serve HTTP/2. Defaults to `true`: over `:https` it is
      negotiated with ALPN `"h2"`, and over `:http` a connection that
      starts with the HTTP/2 preface is h2c with prior knowledge
      (RFC 9113 3.3). HTTP/1.1 is served on the same port otherwise.
      The `Upgrade: h2c` request upgrade (RFC 7540 3.2, removed from
      RFC 9113) is not served. `false` serves HTTP/1.1 only.
    * `:http2_options` — HTTP/2 settings, each checked at startup
      against its RFC 9113 (or host) range; a value outside it raises
      `ArgumentError`: `:max_concurrent_streams` (`100`, `0..2^32-1`),
      `:initial_window_size` (`65_535`, the per-stream receive window,
      `0..2^31-1`), `:connection_window` (`1_048_576`, the connection
      receive window, `65_535..2^31-1`; WINDOW_UPDATE cannot shrink the
      default 65_535 and cannot exceed `2^31-1`), `:max_frame_size`
      (`16_384`, `16_384..16_777_215`), `:header_table_size` (`4_096`,
      `0..2^32-1`), `:max_header_block` (`65_536`, octets of one header
      block, `1..2^32-1`), `:max_fields` (`128`, fields in one
      header block, `1..2^32-1`), `:max_header_continuations` (`32`,
      `CONTINUATION` frames in one header block, `0..2^32-1`), and
      `:finish_on_rst` (`false`).
      With `:finish_on_rst` left `false`, a client's `RST_STREAM`
      stops that stream's Plug where it is (and the processes linked
      to it). `true` lets the Plug run to completion and discards
      what it writes after the reset, including a request body read,
      which returns `{:error, :closed}`. The default stops the Plug
      so a client cannot keep server work alive by opening streams
      and resetting them. A Plug can also finish under the default by
      calling `Process.flag(:trap_exit, true)`: the reset arrives as
      an exit message (`{:shutdown, :stream_reset}`) and writes after
      it are still discarded. `:max_body` and `:idle_timeout` apply
      to HTTP/2 too: a request body past `:max_body` gets 413, and a
      connection with no stream and no traffic for `:idle_timeout`, or
      with an unfinished header block past `:idle_timeout`, is sent
      GOAWAY and closed. `:finish_on_rst` must be a boolean.
      Any other value raises `ArgumentError`.
    * `:thousand_island_options` — passed to `ThousandIsland`. Its
      `:transport_options` go to the transport (`:gen_tcp` or `:ssl`).
    * `:hibernate_after`: milliseconds a connection process may sit
      idle before it hibernates, which garbage collects it and shrinks
      its heap to a minimum. Defaults to `15_000`; `:infinity` disables
      hibernation. It applies to idle WebSocket connections and to idle
      HTTP/1.1 keep-alive and HTTP/2 connections, and never runs while a
      connection is busy. WebSocket connections hibernate through
      GenServer on every OTP this library supports. The HTTP/1.1 and
      HTTP/2 loops call `:erlang.hibernate/0` (OTP 28 and newer) so the
      call stack stays and a later close, idle timeout, socket error, or
      WebSocket upgrade still returns to Thousand Island. OTP 27 has no
      `:erlang.hibernate/0`, so those two loops do not hibernate there.
      A `hibernate_after` in
      `thousand_island_options: [genserver_options: ...]` wins over this
      option, and the other `:genserver_options` are kept.
    * `:id` — supervisor child id (`child_spec/1` only). Defaults to
      `MuroPlug`.

  With `scheme: :https` these TLS options are passed to `:ssl` after
  `Plug.SSL.configure/1`, the same checks Plug.Cowboy and Bandit run:
  `:keyfile`, `:certfile`, `:cacertfile`, `:dhfile`, `:key`, `:cert`,
  `:cacerts`, `:certs_keys`, `:sni_hosts`, `:sni_fun`, `:password`,
  `:otp_app` (relative file paths resolve against its app dir),
  `:cipher_suite` (`:strong` or `:compatible`), `:ciphers`,
  `:versions`, `:eccs`, `:verify`, `:fail_if_no_peer_cert`, and
  `:alpn_preferred_protocols`. A key and a certificate (or
  `:certs_keys`, or SNI) are required. ALPN offers `["h2", "http/1.1"]`
  by default, or `["http/1.1"]` with `http2: false`. The only other
  list accepted is `["http/1.1"]` itself, which serves HTTP/1.1 over
  TLS and leaves h2c on plain TCP; any other protocol list raises.

  TLS options may also sit in `thousand_island_options:
  [transport_options: ...]`; top-level ones win. `:ssl` is started
  before the listener.

  Unknown top-level options, an invalid `:scheme`, missing TLS key or
  certificate, or TLS options given with `scheme: :http` (top-level or
  in `:transport_options`) raise `ArgumentError`.

  WebSocket upgrades (`ws://` over `:http`, `wss://` over `:https`) go
  through the `WebSock` API; see `MuroPlug.WebSocket`. They are an
  HTTP/1.1 feature: a client that wants one must not negotiate `"h2"`
  (RFC 8441's WebSocket over HTTP/2 is not served), and `upgrade/3` on
  an HTTP/2 stream is refused.

  Differences between the two protocols' handling of a Plug that
  raises: both answer `Plug.Exception.status/1` of the exception
  (so a `Plug.Parsers` error is its 4xx, and a plain raise is 500)
  with an empty body. HTTP/1.1 then closes the connection, because
  the request body may be unconsumed. A Plug that raises after
  its response began does not get a second status line. On HTTP/2
  that stream is reset with `INTERNAL_ERROR`. An exception whose
  status is 500 or more is logged at `:error` on both protocols,
  whether or not the response had already begun.

  For Phoenix, see `MuroPlug.PhoenixAdapter`.
  """

  @options [
    :plug,
    :scheme,
    :port,
    :ip,
    :idle_timeout,
    :hibernate_after,
    :max_body,
    :header_limit,
    :body_limit,
    :compress,
    :http2,
    :http2_options,
    :http_1_options,
    :thousand_island_options
  ]

  @tls_options [
    :keyfile,
    :certfile,
    :cacertfile,
    :dhfile,
    :key,
    :cert,
    :cacerts,
    :certs_keys,
    :sni_hosts,
    :sni_fun,
    :password,
    :otp_app,
    :cipher_suite,
    :ciphers,
    :versions,
    :eccs,
    :verify,
    :fail_if_no_peer_cert,
    :alpn_preferred_protocols
  ]

  @known_options @options ++ @tls_options

  # http/limits.muro in muro_http. stepFactHl takes the header limit.
  # bodyLimit stays 16384 in the book, so a body past that is already
  # a stream decision the host may adjust.
  @book_header_limit 16_384
  @book_body_limit 16_384
  @header_limit_range 1..0xFFFFFFFFFFFFFFFF
  @body_limit_range 0..0xFFFFFFFF

  @alpn_h1 ["http/1.1"]
  @alpn_h2 ["h2", "http/1.1"]
  @http2_options [
    :max_concurrent_streams,
    :initial_window_size,
    :connection_window,
    :max_frame_size,
    :header_table_size,
    :max_header_block,
    :max_fields,
    :max_header_continuations,
    :finish_on_rst
  ]

  # SETTINGS identifiers are 32-bit (RFC 9113 6.5.1); flow-control
  # windows are 31-bit (6.9.1). :connection_window is not a setting:
  # it is the connection receive window the host opens after the
  # preface, so it cannot be below the default 65_535.
  @http2_option_ranges %{
    max_concurrent_streams: 0..0xFFFFFFFF,
    initial_window_size: 0..0x7FFFFFFF,
    connection_window: 65_535..0x7FFFFFFF,
    max_frame_size: 16_384..0xFFFFFF,
    header_table_size: 0..0xFFFFFFFF,
    max_header_block: 1..0xFFFFFFFF,
    max_fields: 1..0xFFFFFFFF,
    max_header_continuations: 0..0xFFFFFFFF
  }

  @doc "A child spec for a MuroPlug server."
  @spec child_spec(keyword()) :: Supervisor.child_spec()
  def child_spec(opts) when is_list(opts) do
    keyword_list!(opts)
    {id, opts} = Keyword.pop(opts, :id, __MODULE__)

    opts
    |> thousand_island_options()
    |> ThousandIsland.child_spec()
    |> Supervisor.child_spec(id: id)
  end

  @doc "Start a MuroPlug server linked to the caller."
  @spec start_link(keyword()) :: Supervisor.on_start()
  def start_link(opts) when is_list(opts),
    do: opts |> thousand_island_options() |> ThousandIsland.start_link()

  @doc false
  def thousand_island_options(opts) do
    validate_options!(opts)
    scheme = scheme!(opts)

    plug =
      case Keyword.fetch!(opts, :plug) do
        {mod, plug_opts} when is_atom(mod) -> {mod, mod.init(plug_opts)}
        mod when is_atom(mod) -> {mod, mod.init([])}
      end

    idle = idle_timeout!(opts)
    max_body = Keyword.get(opts, :max_body, 8_000_000)

    header_limit =
      limit_option!(
        :header_limit,
        Keyword.get(opts, :header_limit, @book_header_limit),
        @header_limit_range
      )

    body_limit =
      limit_option!(
        :body_limit,
        Keyword.get(opts, :body_limit, @book_body_limit),
        @body_limit_range
      )

    ti = Keyword.get(opts, :thousand_island_options, [])

    unless Keyword.keyword?(ti) do
      raise ArgumentError,
            "MuroPlug: invalid :thousand_island_options #{inspect(ti)}, expected a keyword list"
    end

    hibernate_after = hibernate_after!(opts, ti)

    transport =
      case Keyword.fetch(opts, :ip) do
        {:ok, ip} -> Keyword.put(Keyword.get(ti, :transport_options, []), :ip, ip)
        :error -> Keyword.get(ti, :transport_options, [])
      end

    compress = MuroPlug.Compress.validate!(Keyword.get(opts, :compress, false))
    http2 = http2!(opts)
    clear_process_dict = http1!(opts)
    {module, transport, port} = transport(scheme, opts, transport, http2 != nil)

    Keyword.merge(ti,
      port: Keyword.get(opts, :port, port),
      read_timeout: idle,
      transport_module: module,
      transport_options: transport,
      handler_module: MuroPlug.Handler,
      genserver_options:
        Keyword.put_new(
          Keyword.get(ti, :genserver_options, []),
          :hibernate_after,
          hibernate_after
        ),
      handler_options: %{
        plug: plug,
        scheme: Atom.to_string(scheme),
        max_body: max_body,
        idle_timeout: idle,
        header_limit: header_limit,
        body_limit: body_limit,
        compress: compress,
        http2: http2 && Map.put(http2, :max_body, max_body),
        hibernate_after: hibernate_after,
        clear_process_dict: clear_process_dict
      }
    )
  end

  # `:infinity` is a legal Thousand Island read timeout and a legal
  # receive timeout. The emitted step only ever adds this value to a
  # clock, so the handler passes `0` in its place (the book's `wake`
  # is not read). The dedicated HTTP/1.1 and HTTP/2 loops keep
  # `:infinity` and do not arm an idle timer.
  defp idle_timeout!(opts) do
    value = Keyword.get(opts, :idle_timeout, 60_000)

    unless value == :infinity or (is_integer(value) and value >= 0) do
      raise ArgumentError,
            "MuroPlug: invalid :idle_timeout #{inspect(value)}, " <>
              "expected a non-negative integer (milliseconds) or :infinity"
    end

    value
  end

  # The connection processes' hibernation delay: `:hibernate_after`, or
  # a `hibernate_after` inside `thousand_island_options`
  # `:genserver_options`, which wins. The dedicated HTTP/1.1 and HTTP/2
  # receive loops read it from `handler_options` and hibernate with
  # `:erlang.hibernate/0` when that BIF exists (OTP 28 and newer).
  # WebSocket connections (back in Thousand Island's `GenServer` loop)
  # get it through `genserver_options` on every supported OTP.
  defp hibernate_after!(opts, ti) do
    gs = Keyword.get(ti, :genserver_options, [])

    unless Keyword.keyword?(gs) do
      raise ArgumentError,
            "MuroPlug: invalid :genserver_options #{inspect(gs)}, expected a keyword list"
    end

    value =
      case Keyword.fetch(gs, :hibernate_after) do
        {:ok, v} -> v
        :error -> Keyword.get(opts, :hibernate_after, 15_000)
      end

    unless value == :infinity or (is_integer(value) and value >= 0) do
      raise ArgumentError,
            "MuroPlug: invalid :hibernate_after #{inspect(value)}, " <>
              "expected a non-negative integer (milliseconds) or :infinity"
    end

    value
  end

  defp keyword_list!(opts) do
    unless Keyword.keyword?(opts) do
      raise ArgumentError, "MuroPlug: expected a keyword list of options, got #{inspect(opts)}"
    end

    :ok
  end

  defp validate_options!(opts) do
    keyword_list!(opts)

    case Enum.uniq(Keyword.keys(opts)) -- @known_options do
      [] ->
        :ok

      bad ->
        expected =
          if Keyword.get(opts, :scheme, :http) == :https do
            "#{inspect(@options)} or TLS options #{inspect(@tls_options)}"
          else
            "#{inspect(@options)} (plus TLS options with scheme: :https)"
          end

        raise ArgumentError, "MuroPlug: unknown options #{inspect(bad)}, expected #{expected}"
    end
  end

  @http1_options [:clear_process_dict]

  # `true` when the HTTP/1.1 keep-alive loop should restore the process
  # dictionary before each request.
  defp http1!(opts) do
    h1 = Keyword.get(opts, :http_1_options, [])

    unless Keyword.keyword?(h1) do
      raise ArgumentError,
            "MuroPlug: invalid :http_1_options #{inspect(h1)}, expected a keyword list"
    end

    case Enum.uniq(Keyword.keys(h1)) -- @http1_options do
      [] ->
        :ok

      bad ->
        raise ArgumentError,
              "MuroPlug: unknown :http_1_options #{inspect(bad)}, " <>
                "expected #{inspect(@http1_options)}"
    end

    clear = Keyword.get(h1, :clear_process_dict, true)

    unless is_boolean(clear) do
      raise ArgumentError,
            "MuroPlug: :http_1_options :clear_process_dict must be a boolean, " <>
              "got #{inspect(clear)}"
    end

    clear
  end

  # nil when HTTP/2 is off, else the settings as a map.
  defp http2!(opts) do
    case Keyword.get(opts, :http2, true) do
      true ->
        h2 = Keyword.get(opts, :http2_options, [])

        unless Keyword.keyword?(h2) do
          raise ArgumentError,
                "MuroPlug: invalid :http2_options #{inspect(h2)}, expected a keyword list"
        end

        case Enum.uniq(Keyword.keys(h2)) -- @http2_options do
          [] ->
            :ok

          bad ->
            raise ArgumentError,
                  "MuroPlug: unknown :http2_options #{inspect(bad)}, " <>
                    "expected #{inspect(@http2_options)}"
        end

        Enum.each(h2, fn {k, v} -> http2_option!(k, v) end)

        Map.new(h2)

      false ->
        nil

      other ->
        raise ArgumentError, "MuroPlug: invalid :http2 #{inspect(other)}, expected a boolean"
    end
  end

  defp limit_option!(name, value, range) do
    unless is_integer(value) and value in range do
      raise ArgumentError, limit_message(name, value, range)
    end

    value
  end

  defp limit_message(:header_limit, value, range) do
    "MuroPlug: :header_limit must be in #{inspect(range)}, got #{inspect(value)}. " <>
      "The connection buffers the header block up to this limit."
  end

  defp limit_message(name, value, range) do
    "MuroPlug: #{inspect(name)} must be in #{inspect(range)}, got #{inspect(value)}"
  end

  defp http2_option!(:finish_on_rst, v) when is_boolean(v), do: :ok

  defp http2_option!(:finish_on_rst, v) do
    raise ArgumentError,
          "MuroPlug: :http2_options :finish_on_rst must be a boolean, got #{inspect(v)}"
  end

  defp http2_option!(k, v) do
    range = Map.fetch!(@http2_option_ranges, k)

    unless is_integer(v) and v in range do
      raise ArgumentError,
            "MuroPlug: :http2_options #{inspect(k)} must be in #{inspect(range)}, " <>
              "got #{inspect(v)}"
    end
  end

  defp scheme!(opts) do
    case Keyword.get(opts, :scheme, :http) do
      scheme when scheme in [:http, :https] ->
        scheme

      other ->
        raise ArgumentError,
              "MuroPlug: invalid :scheme #{inspect(other)}, expected :http or :https"
    end
  end

  # TLS options under :http would serve plain HTTP, or fail in
  # :gen_tcp. A top-level :otp_app is harmless; in transport_options it
  # would reach :gen_tcp, so it is refused there too.
  defp transport(:http, opts, transport, _http2) do
    keys =
      Keyword.keys(Keyword.take(opts, @tls_options -- [:otp_app])) ++
        Keyword.keys(Keyword.take(transport, @tls_options))

    case Enum.uniq(keys) do
      [] ->
        {ThousandIsland.Transports.TCP, transport, 4000}

      keys ->
        raise ArgumentError,
              "MuroPlug: TLS options #{inspect(keys)} need scheme: :https"
    end
  end

  # Top-level TLS options override the same keys in transport_options.
  defp transport(:https, opts, transport, http2) do
    # As Plug.Cowboy.https/3: :ssl must run before the SSL listener.
    {:ok, _} = Application.ensure_all_started(:ssl)
    tls = Keyword.merge(transport, Keyword.take(opts, @tls_options))

    default = if http2, do: @alpn_h2, else: @alpn_h1
    alpn = Keyword.get(tls, :alpn_preferred_protocols, default)

    unless alpn == @alpn_h1 or (http2 and alpn == @alpn_h2) do
      raise ArgumentError,
            "MuroPlug serves HTTP/1.1 and HTTP/2: :alpn_preferred_protocols must be " <>
              "#{inspect(if http2, do: @alpn_h2, else: @alpn_h1)}" <>
              "#{if http2, do: " or " <> inspect(@alpn_h1), else: ""}, got #{inspect(alpn)}"
    end

    case Plug.SSL.configure(Keyword.put(tls, :alpn_preferred_protocols, alpn)) do
      {:ok, tls} ->
        {ThousandIsland.Transports.SSL, Keyword.delete(tls, :otp_app), 4040}

      {:error, message} ->
        raise ArgumentError, "MuroPlug: invalid TLS options: #{message}"
    end
  end
end
