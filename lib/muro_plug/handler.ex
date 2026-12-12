defmodule MuroPlug.Handler do
  @moduledoc """
  The Thousand Island handler that drives the emitted `step.muro`.

  Each socket event is one book fact: accept, bytes, wrote, now. The
  book's `Out` says what to do next and the handler does only that:

    * read more (book phases 0, 4, 7),
    * write an owed protocol status and close (phase 1: 400, 413, 414,
      417, 431, 501, or a `status_now` close),
    * write the `100 Continue` interim (span 6) and feed the wrote back,
    * serve a finished request through the Plug (phase 3, span 2),
      then feed the wrote so the book either closes, idles, or
      classifies a pipelined tail in the same step,
    * close (phases 2 and 5, or `cover`).

  The receive buffer is one binary. Request views, framing ends and
  header-block ends all come from the book.

  A Plug that upgrades to WebSocket (`Plug.Conn.upgrade_adapter/3`
  with `:websocket`, e.g. through `WebSockAdapter.upgrade/4`) leaves the
  book here: once the Plug returns, the handler writes the
  `101 Switching Protocols` and the connection becomes a
  MuroPlug.WebSocket.Connection. Any bytes after the upgrade request
  are its first frame bytes. Process messages go to the `WebSock`
  module's `handle_info/2`.

  HTTP/2 (MuroPlug.H2.Session) takes the connection when TLS
  negotiated ALPN `"h2"`, or, over plain TCP, when the first bytes are
  the HTTP/2 connection preface (h2c with prior knowledge, RFC 9113
  3.3). The h2c upgrade of RFC 7540 3.2 is not served. Both are off
  with `http2: false`. After that point the connection never returns to
  this module's HTTP/1.1 path.

  The handler is the same over TCP and TLS: Thousand Island finishes
  the TLS handshake before `handle_connection/2`, and every read and
  write goes through `ThousandIsland.Socket`. The scheme (`"http"` or
  `"https"`) comes from `MuroPlug`'s options.

  ## HTTP/1.1 draining

  Thousand Island stops the listener first, then exits each connection
  process (`:shutdown`), bounded by the listener's `:shutdown_timeout`.
  `handle_shutdown/2` runs from that process's `terminate/2` and the
  socket is closed as soon as it returns, so the callback cannot keep
  the socket open to read another request.

  A Plug that has already been entered runs to completion: the exit
  sits in the mailbox until the socket callback returns, the response
  is written, and if the exit is waiting when the response headers are
  built they carry `connection: close`. The handler then does not start
  another request on that socket, including a pipelined request already
  in the buffer, and returns so the socket can close.

  An idle keep-alive connection is blocked in the receive, so the exit
  is handled at once and the socket closes without waiting out
  `:idle_timeout`. A request that has not entered the Plug is not
  answered and is not passed to the Plug. Writing a status onto a
  request the client is still sending would desynchronize that client,
  so nothing is written. A partial request already accepted (`req_at`
  set: headers still arriving, or a body still arriving) ends its span
  with `:error` set to `:shutdown`. A buffered pipelined follow-up is
  discarded without starting a span.

  HTTP/2 still sends GOAWAY from `MuroPlug.H2.Session.handle_shutdown/2`.
  A WebSocket still closes with status 1001.
  """

  use ThousandIsland.Handler

  require Logger

  alias MuroPlug.{Adapter, Book, Chunked, HTTP, Shutdown, Step, Telemetry}
  alias MuroPlug.H2.Session
  alias MuroPlug.WebSocket.Connection
  alias ThousandIsland.Socket

  @preface "PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n"

  @impl ThousandIsland.Handler
  def handle_connection(socket, opts) do
    peer = peer_data(socket)
    sock = sock_data(socket)

    if opts.http2 != nil and alpn(socket) == "h2" do
      start_h2(socket, opts, peer, sock, <<>>)
    else
      cfg = %{
        max_body: opts.max_body,
        idle: opts.idle_timeout,
        header_limit: opts.header_limit,
        body_limit: opts.body_limit
      }

      out = Book.step(Book.read_st(), :accepted, <<>>, cfg)

      state = %{
        plug: opts.plug,
        scheme: opts.scheme,
        cfg: cfg,
        st: Book.take(out),
        buf: <<>>,
        # True after a 100 Continue has been written for this request.
        # The host uses it only when :body_limit is not the book's.
        cont_sent: false,
        peer: peer,
        sock: sock,
        # Plain TCP with HTTP/2 on: the first bytes may be the preface.
        h2c: if(opts.http2 != nil and opts.scheme == "http", do: opts),
        peer_sock: {peer, sock},
        # Monotonic time of the first byte of the request in progress.
        # Nil while the connection is idle. `span` is set only while
        # `serve/3` has started a request span and not yet ended it.
        req_at: nil,
        span: nil
      }

      {:continue, state}
    end
  end

  defp alpn(socket) do
    with true <- Socket.secure?(socket),
         {:ok, protocol} <- Socket.negotiated_protocol(socket) do
      protocol
    else
      _ -> nil
    end
  end

  # The HTTP/2 session reads on its own idle timer, so Thousand Island's
  # read timeout is turned off for the connection.
  defp start_h2(socket, opts, peer, sock, data) do
    opts = %{
      plug: opts.plug,
      scheme: opts.scheme,
      idle_timeout: opts.idle_timeout,
      http2: opts.http2,
      peer: peer,
      sock: sock
    }

    case Session.start(socket, opts, data) do
      {:close, session} -> {:close, session}
      {:continue, session} -> {:continue, session, {:persistent, :infinity}}
    end
  end

  @impl ThousandIsland.Handler
  def handle_data(data, socket, %Session{} = session) do
    case Session.handle_data(data, socket, session) do
      {:close, session} -> {:close, session}
      {:continue, session} -> {:continue, session}
    end
  end

  def handle_data(data, socket, %Connection{} = ws),
    do: data |> Connection.handle_data(socket, ws) |> ws_continuation()

  def handle_data(data, socket, %{h2c: opts} = state) when opts != nil do
    buf = <<state.buf::binary, data::binary>>
    {peer, sock} = state.peer_sock

    cond do
      String.starts_with?(buf, @preface) ->
        start_h2(socket, opts, peer, sock, buf)

      byte_size(buf) < byte_size(@preface) and String.starts_with?(@preface, buf) ->
        # Could still become the preface.
        {:continue, %{state | buf: buf}}

      not http1_line?(buf) ->
        # A first line that cannot be an HTTP/1 request line, on a port
        # where HTTP/2 is also spoken, is an invalid connection preface:
        # the connection answers GOAWAY with PROTOCOL_ERROR (RFC 9113 3.4).
        start_h2(socket, opts, peer, sock, buf)

      true ->
        handle_data(<<>>, socket, %{state | h2c: nil, buf: buf})
    end
  end

  def handle_data(data, socket, state) do
    buf = <<state.buf::binary, data::binary>>
    state = note_request(state, buf)

    # Shutdown already queued, and the Plug has not been entered (this
    # callback is the only place a span is open, and it is synchronous).
    # Do not read the buffer as a new request.
    if Shutdown.pending?() and state.span == nil do
      {:close, finish_request(state, socket, %{error: :shutdown})}
    else
      act(Book.step(state.st, :bytes, state.buf, state.cfg), socket, state)
    end
  end

  # False when `buf` holds a whole first line that does not end in
  # `HTTP/1.0` or `HTTP/1.1`. A request that merely is malformed (a bad
  # target, a missing Host) still ends its first line that way, and the
  # book answers it with 400.
  defp http1_line?(buf) do
    case :binary.split(buf, "\n") do
      [line, _rest] ->
        line = String.trim_trailing(line, "\r")
        String.ends_with?(line, "HTTP/1.1") or String.ends_with?(line, "HTTP/1.0")

      [_incomplete] ->
        true
    end
  end

  @impl ThousandIsland.Handler
  def handle_timeout(_socket, %Session{}), do: :ok

  def handle_timeout(socket, %Connection{} = ws) do
    _ = Connection.handle_timeout(socket, ws)
    :ok
  end

  def handle_timeout(socket, state) do
    # NOW while reading or idle closes in the book. Thousand Island
    # closes the socket after this callback. An idle connection has no
    # request span. A request whose headers or body were still arriving
    # ends with `:timeout`.
    _ = Book.step(state.st, :now, state.buf, state.cfg)
    _ = finish_request(state, socket, %{error: :timeout})
    :ok
  end

  @impl ThousandIsland.Handler
  def handle_close(_socket, %Session{} = session), do: Session.terminate(session)

  def handle_close(_socket, %Connection{} = ws) do
    _ = Connection.handle_close(ws)
    :ok
  end

  def handle_close(socket, state), do: _ = finish_request(state, socket, %{error: :closed})

  @impl ThousandIsland.Handler
  def handle_shutdown(socket, %Session{} = session), do: Session.handle_shutdown(socket, session)

  def handle_shutdown(socket, %Connection{} = ws) do
    _ = Connection.handle_shutdown(socket, ws)
    :ok
  end

  def handle_shutdown(socket, state) do
    # Last chance to write. A Plug still on the stack cannot be here:
    # this runs from `terminate/2` after the socket callback returns.
    # Finish a partial request's span and let Thousand Island close.
    _ = finish_request(state, socket, %{error: :shutdown})
    :ok
  end

  @impl ThousandIsland.Handler
  def handle_error(_reason, _socket, %Session{} = session), do: Session.terminate(session)

  def handle_error(reason, _socket, %Connection{} = ws) do
    _ = Connection.handle_error(reason, ws)
    :ok
  end

  def handle_error(_reason, socket, state),
    do: _ = finish_request(state, socket, %{error: :closed})

  # A WebSocket connection gets every other process message (PubSub,
  # Phoenix channel replies, timers) through WebSock's handle_info/2.
  @impl GenServer
  def handle_info(msg, {socket, %Session{} = session}) do
    case Session.handle_info(msg, socket, session) do
      {:close, session} -> {:stop, {:shutdown, :local_closed}, {socket, session}}
      {:noreply, session} -> {:noreply, {socket, session}}
    end
  end

  def handle_info(msg, {socket, %Connection{} = ws}) do
    case Connection.handle_info(msg, socket, ws) do
      {:close, ws} -> {:stop, {:shutdown, :local_closed}, {socket, ws}}
      {_continue_or_linger, ws} -> {:noreply, {socket, ws}}
    end
  end

  defp ws_continuation({:close, ws}), do: {:close, ws}
  defp ws_continuation({_continue_or_linger, ws}), do: {:continue, ws}

  ## The book's verdicts

  # The emitted step folds headerLimit and bodyLimit in as 16384
  # (priv/muro/http/limits.muro). When the listener asks for those
  # defaults, this is the book's Out unchanged. A tighter header limit
  # closes with the book's capCode on that shorter window. A different
  # body limit moves only the buffer-or-stream threshold: the host
  # waits where the book already chose to stream, or serves where the
  # book is still waiting. The book would need headerLimit and
  # bodyLimit as runtime arguments of stepFact (and of the comparisons
  # in statusHe, capScan, streamLen, and chunkStatus) for that decision
  # to live in the book. A header block past 16384 cannot be accepted
  # here: stepFact has already refused it.
  @book_header_limit 16_384
  @book_body_limit 16_384

  defp act(out, socket, state) do
    if state.cfg.header_limit == @book_header_limit and
         state.cfg.body_limit == @book_body_limit do
      act_book(out, socket, state)
    else
      case header_cap(state) do
        nil ->
          act_tuned(out, socket, state)

        status ->
          state = finish_request(state, socket, %{status: status, error: {:protocol, status}})
          _ = Socket.send(socket, HTTP.status_close(status))
          {:close, state}
      end
    end
  end

  defp act_tuned(%{read_more: 1} = out, socket, state) do
    if stream_early?(out, state) do
      serve(promote(out, state), socket, state)
    else
      {:continue, %{state | st: Book.take(out)}}
    end
  end

  defp act_tuned(%{phase: 3, span: 2} = out, socket, state) do
    if hold_body?(out, state) do
      {:continue, %{state | st: defer_st(out, state)}}
    else
      serve(out, socket, state)
    end
  end

  defp act_tuned(out, socket, state), do: act_book(out, socket, state)

  defp act_book(%{cover: 1}, socket, state),
    do: {:close, finish_request(state, socket, %{error: :closed})}

  defp act_book(%{phase: phase} = out, socket, state) when phase in [2, 5] do
    state =
      if out.status_now == 1 and out.code > 0 do
        _ = Socket.send(socket, HTTP.status_close(out.code))
        finish_request(state, socket, %{status: out.code, error: {:protocol, out.code}})
      else
        # A request span still open (the write failed, or the book
        # closed without a status) ends once. A span already ended
        # above, or an idle close, is left alone.
        finish_request(state, socket, %{error: :closed})
      end

    {:close, state}
  end

  defp act_book(%{read_more: 1} = out, _socket, state),
    do: {:continue, %{state | st: Book.take(out)}}

  defp act_book(%{span: 6} = out, socket, state),
    do: write_then(out, HTTP.continue(), socket, state)

  defp act_book(%{phase: 1, span: 2} = out, socket, state) do
    state = finish_request(state, socket, %{status: out.code, error: {:protocol, out.code}})
    write_then(out, HTTP.status_close(out.code), socket, state)
  end

  defp act_book(%{phase: 3, span: 2} = out, socket, state), do: serve(out, socket, state)

  defp act_book(_out, _socket, state), do: {:close, state}

  # Unfinished headers park a scan cursor in te, saw_cl, and cl. Those
  # words are framing facts only once hend is a real header end.
  defp known_end?(hend, buf) when is_integer(hend) and hend > 0 and hend <= byte_size(buf),
    do: true

  defp known_end?(_, _), do: false

  defp header_cap(%{buf: buf, cfg: %{header_limit: limit}}) when limit < @book_header_limit do
    size = byte_size(buf)

    if size > limit and Step.headerEnd(buf) > limit do
      # capScan takes the first headerLimit bytes. A shorter buffer
      # slices to empty, and capCode then answers 501. Pad with tchar
      # so only this window sets the LF / SP / non-tchar bits. The book
      # would need capCode to scan min(headerLimit, sliceLen), or
      # headerLimit as a runtime argument, for the host to pass the
      # window through unchanged.
      window = binary_part(buf, 0, limit)
      Step.capCode(window <> :binary.copy("a", @book_header_limit - limit))
    else
      nil
    end
  end

  defp header_cap(_state), do: nil

  # The book is still waiting on a body it would buffer at 16384.
  # The listener's lower body_limit streams it now.
  defp stream_early?(out, %{buf: buf, cfg: %{body_limit: limit}}) when limit < @book_body_limit do
    case framing(out, buf) do
      {:cl, cl, false} -> cl > limit
      {:chunk, tail, false} -> tail > limit
      _ -> false
    end
  end

  defp stream_early?(_out, _state), do: false

  # The book already chose to stream because the body is past 16384.
  # The listener's higher body_limit keeps buffering.
  defp hold_body?(out, %{buf: buf, cfg: %{body_limit: limit}}) when limit > @book_body_limit do
    case framing(out, buf) do
      {:cl, cl, false} -> cl > @book_body_limit and cl <= limit
      {:chunk, tail, false} -> tail > @book_body_limit and tail <= limit
      _ -> false
    end
  end

  defp hold_body?(_out, _state), do: false

  defp framing(%{hend: hend, te: te, saw_cl: saw, cl: cl}, buf) do
    if known_end?(hend, buf) do
      done = hend + cl <= byte_size(buf)

      cond do
        saw == 1 and te == 0 ->
          {:cl, cl, done}

        te == 1 and saw == 0 ->
          {:chunk, byte_size(buf) - hend, Book.chunk_done?(%{hend: hend}, buf)}

        true ->
          :other
      end
    else
      :open
    end
  end

  defp promote(%{hend: hend, te: te, saw_cl: saw, cl: cl}, %{buf: buf}) do
    Step.replyKeep(Step.keepOf(buf), hend, te, saw, cl) |> Book.out()
  end

  # Phase 7 is the read after 100 Continue, so a later short body does
  # not park a second interim. Phase 0 is a read that has not sent one.
  defp defer_st(%{hend: hend, te: te, saw_cl: saw, cl: cl}, state) do
    phase = if state.cont_sent, do: 7, else: 0
    {:st, phase, 0, 0, 0, hend, te, saw, cl}
  end

  defp write_then(out, data, socket, state) do
    case Socket.send(socket, data) do
      :ok ->
        n = IO.iodata_length(data)
        state = if out.span == 6, do: %{state | cont_sent: true}, else: state
        act(Book.step(Book.take(out), :wrote, state.buf, state.cfg, n, n), socket, state)

      {:error, _} ->
        failed(out, socket, state)
    end
  end

  # A write failed: the book's write-failed fact (quiet, so it closes).
  defp failed(out, socket, state),
    do: act(Book.step(Book.take(out), :failed, state.buf, state.cfg), socket, state)

  ## One finished request

  defp serve(req, socket, state) do
    # Shutdown became visible after `wrote/6` looked, and no span is
    # open: a complete buffered follow-up. Drop it. `finish_request/3`
    # would open a span and stop it with `error: :shutdown`. An
    # incomplete request is not served here. `handle_shutdown/2` ends
    # that span with `error: :shutdown` when `req_at` is set.
    if Shutdown.pending?() and state.span == nil do
      {:close, %{state | req_at: nil, span: nil}}
    else
      serve_now(req, socket, state)
    end
  end

  defp serve_now(req, socket, state) do
    buf = state.buf
    size = byte_size(buf)
    hend = req.hend
    views = Book.views(buf)

    case body_of(req, buf, size, state.cfg) do
      {:error, _} ->
        state = finish_request(state, socket, %{status: 400, error: {:protocol, 400}})
        Socket.send(socket, HTTP.status_close(400))
        {:close, state}

      {body, tail} ->
        headers = HTTP.headers(binary_part(buf, 0, hend))

        payload = %Adapter{
          socket: socket,
          cfg: state.cfg,
          req: req,
          peer: state.peer,
          sock: state.sock,
          http11: views.version == "HTTP/1.1",
          head: views.method == "HEAD",
          method: views.method,
          headers: headers,
          body: body
        }

        conn = build_conn(payload, views, headers, state)
        Process.delete(Adapter.sent_key())
        Process.delete(Adapter.body_error_key())
        Telemetry.reset_bytes()
        Telemetry.add_req(buffered_body(body))

        span =
          start_request(state, socket, %{conn: conn, http_version: version_of(views.version)})

        state = %{state | span: span}
        result = call_plug(conn, state.plug)
        reply = finish(result, req, tail, socket, state)
        flush_sent()
        reply
    end
  end

  # The body view, and the tail past this request. Streamed bodies end
  # at the buffer end in the book (framedEnd), so their tail is empty
  # and anything read past the body is the adapter's leftover.
  defp body_of(%{te: 1} = req, buf, size, cfg) do
    hend = req.hend

    if Book.chunk_done?(req, buf) do
      e = Book.framed_end(req, buf)

      case Chunked.decode_all(binary_part(buf, hend, e - hend)) do
        {:ok, data, <<>>} -> {{:buffered, data}, binary_part(buf, e, size - e)}
        _ -> {:error, :bad_chunk}
      end
    else
      {{:chunked, Chunked.new(cfg.max_body), binary_part(buf, hend, size - hend)}, <<>>}
    end
  end

  defp body_of(%{saw_cl: 1, hend: hend, cl: cl}, buf, size, _cfg) when hend + cl > size,
    do: {{:cl, binary_part(buf, hend, size - hend), hend + cl - size}, <<>>}

  defp body_of(req, buf, size, _cfg) do
    e = Book.framed_end(req, buf)
    body = if req.saw_cl == 1, do: {:buffered, binary_part(buf, req.hend, req.cl)}, else: :done
    {body, binary_part(buf, e, size - e)}
  end

  defp call_plug(conn, {mod, opts}) do
    {:ok, mod.call(conn, opts)}
  catch
    kind, reason -> {:raised, kind, reason, __STACKTRACE__}
  end

  defp finish({:ok, %Plug.Conn{state: :set} = conn}, req, tail, socket, state),
    do: finish({:ok, Plug.Conn.send_resp(conn)}, req, tail, socket, state)

  defp finish(
         {:ok,
          %Plug.Conn{state: :upgraded, adapter: {Adapter, %{upgrade: {:websocket, _, _}} = p}} =
            conn},
         _req,
         tail,
         socket,
         state
       ),
       do: websocket(conn, p, tail, socket, state)

  defp finish({:ok, %Plug.Conn{adapter: {Adapter, p}} = conn}, req, tail, socket, state) do
    case {p.resp, Process.get(Adapter.body_error_key())} do
      {:unsent, error} when error != nil -> body_failed(error, req, socket, state)
      {resp, _} -> answered(resp, p, conn, req, tail, socket, state)
    end
  end

  defp finish({:raised, kind, reason, stack}, req, _tail, socket, state) do
    error = Process.get(Adapter.body_error_key())

    if error == nil and not upgrade_error?(reason) and status_of(kind, reason) >= 500,
      do: Logger.error(Exception.format(kind, reason, stack), crash_reason: {reason, stack})

    cond do
      Process.get(Adapter.sent_key()) ->
        {kind, reason, stack} = unwrap_raise(kind, reason, stack)
        {:close, exception_request(state, kind, reason, stack)}

      error != nil ->
        body_failed(error, req, socket, state)

      upgrade_error?(reason) ->
        upgrade_refused(reason, socket, state)

      true ->
        {kind, reason, stack} = unwrap_raise(kind, reason, stack)
        state = exception_request(state, kind, reason, stack)
        refuse(req, socket, state)
    end
  end

  # A request that is not a WebSocket handshake, refused by the
  # adapter's upgrade/3 or by WebSockAdapter's early validation: its
  # status (400, or 426 with `sec-websocket-version: 13`), then close.
  defp upgrade_error?(%MuroPlug.WebSocket.UpgradeError{}), do: true
  defp upgrade_error?(%{__struct__: WebSockAdapter.UpgradeError}), do: true
  defp upgrade_error?(_), do: false

  defp upgrade_refused(error, socket, state) do
    status = Map.get(error, :plug_status, 400)
    message = Exception.message(error)

    data =
      HTTP.head(:"HTTP/1.1", status, Map.get(error, :headers, []), [
        {"content-type", "text/plain"},
        {"content-length", Integer.to_string(byte_size(message))},
        {"connection", "close"},
        {"date", HTTP.date()}
      ])

    case Socket.send(socket, [data, message]) do
      :ok -> Telemetry.add_resp(byte_size(message))
      {:error, _} -> :ok
    end

    # The handshake was refused before a WebSocket span exists. The
    # request span stops with the status, not an exception.
    {:close, finish_request(state, socket, %{status: status, error: {:protocol, status}})}
  end

  # The Plug upgraded: write the 101 with its response headers, then run
  # the WebSocket on this socket with the bytes past the request.
  defp websocket(
         conn,
         %Adapter{upgrade: {:websocket, {mod, ws_state, opts}, key}} = p,
         tail,
         socket,
         state
       ) do
    if Adapter.unread_body?(p) do
      Socket.send(socket, HTTP.status_close(400))
      {:close, finish_request(state, socket, %{status: 400, error: {:protocol, 400}})}
    else
      tail = if p.leftover != <<>>, do: p.leftover, else: tail
      Process.put(Adapter.sent_key(), true)
      {extension, compress} = negotiate_deflate(p.headers, opts)

      case Socket.send(socket, MuroPlug.WebSocket.handshake(key, conn.resp_headers, extension)) do
        :ok ->
          origin = span_context(state)
          _ = finish_request(state, socket, %{conn: %{conn | status: 101}, status: 101})
          ws = Connection.new(mod, opts, compress)

          ws = %{
            ws
            | span:
                Telemetry.start_span(
                  :websocket,
                  %{compress: compress != nil},
                  ws_meta(socket, mod, origin)
                )
          }

          case Connection.init(ws, ws_state, tail, socket) do
            {:close, ws} -> {:close, ws}
            {_continue_or_linger, ws} -> {:continue, ws, {:persistent, ws.timeout}}
          end

        {:error, _} ->
          {:close, finish_request(state, socket, %{status: 101, error: :closed})}
      end
    end
  end

  defp negotiate_deflate(headers, opts) do
    case MuroPlug.WebSocket.PerMessageDeflate.negotiate(headers, opts) do
      {:ok, params} -> {MuroPlug.WebSocket.PerMessageDeflate.header(params), params}
      :none -> {nil, nil}
    end
  end

  # A streamed body failed and nothing was sent. Bad framing or a total
  # past max is the book's overStatus span (400 or 413, then close). A
  # socket error mid-body has no status: close.
  defp body_failed({:status, code}, req, socket, state),
    do: act(Book.over_status(req, code), socket, state)

  defp body_failed({:abort, _reason}, _req, socket, state),
    do: {:close, finish_request(state, socket, %{error: :closed})}

  defp answered(resp, p, conn, req, tail, socket, state) do
    case resp do
      {:done, out, n} ->
        state = finish_request(state, socket, %{conn: conn, status: conn.status})
        wrote(out, n, p, tail, socket, state)

      {:chunked, out, n} ->
        last = if out.span == 4 and not p.head, do: "0\r\n\r\n", else: <<>>

        case Socket.send(socket, last) do
          :ok ->
            state = finish_request(state, socket, %{conn: conn, status: conn.status})
            wrote(out, n + byte_size(last), p, tail, socket, state)

          {:error, _} ->
            state =
              finish_request(state, socket, %{conn: conn, status: conn.status, error: :closed})

            failed(out, socket, state)
        end

      {:failed, out} ->
        state = finish_request(state, socket, %{conn: conn, status: conn.status, error: :closed})
        failed(out, socket, state)

      :unsent ->
        Logger.error("MuroPlug: #{inspect(elem(state.plug, 0))} returned without a response")
        state = finish_request(state, socket, %{status: 500, error: :unsent})
        refuse(req, socket, state)
    end
  end

  # A handler that did not answer: the book's `hand` with href 1 and
  # owe_status 1 shuts with code 500 (book phase 5). The host renders
  # that code as a closing status so the client sees an answer.
  defp refuse(req, socket, state) do
    out = Book.hand(req, refused: true, owe: true)
    if out.code > 0, do: Socket.send(socket, HTTP.status_close(out.code))
    {:close, state}
  end

  defp wrote(out, n, %Adapter{} = p, tail, socket, state) do
    buf = state.buf
    next = Book.step(Book.take(out), :wrote, buf, state.cfg, n, n)
    # The response finished this request. A pipelined tail is a new one,
    # unless the server is already shutting down: then the tail is
    # discarded without starting a span, and the socket closes after
    # this response. A partial request (`req_at` set) is a different
    # case: `handle_shutdown/2` ends that span with `error: :shutdown`.
    state = %{state | cont_sent: false}

    cond do
      Shutdown.pending?() ->
        {:close, %{state | req_at: nil, span: nil}}

      next.phase in [2, 5] ->
        {:close, state}

      Adapter.body_open?(p) ->
        {:close, state}

      p.leftover != <<>> ->
        # A streamed body ended inside this read: the book is idle and
        # the leftover is the next request's first bytes.
        state = arm_request(%{state | st: Book.take(next)}, p.leftover)
        act(Book.step(state.st, :bytes, state.buf, state.cfg), socket, state)

      true ->
        act(next, socket, arm_request(state, tail))
    end
  end

  defp build_conn(payload, views, headers, state) do
    {host, port} = host_port(headers, state)
    {path, query} = path_query(views)

    uri = %URI{scheme: state.scheme, host: host, port: port, path: path, query: query}

    {Adapter, payload}
    |> Plug.Conn.Adapter.conn(views.method, uri, state.peer.address, headers)
    |> Map.put(:owner, self())
  end

  defp path_query(%{target: "http://" <> _ = t}), do: absolute(t)
  defp path_query(%{target: "https://" <> _ = t}), do: absolute(t)
  defp path_query(%{path: path, query: query}), do: {path, query}

  defp absolute(t) do
    uri = URI.parse(t)
    {uri.path || "/", uri.query || ""}
  end

  defp host_port(headers, state) do
    default = state.sock.port

    case List.keyfind(headers, "host", 0) do
      {_, "[" <> _ = v} ->
        case :binary.split(v, "]:") do
          [h, p] -> {h <> "]", port(p, default)}
          [h] -> {h, default}
        end

      {_, v} ->
        case :binary.split(v, ":") do
          [h, p] -> {h, port(p, default)}
          [h] -> {h, default}
        end

      nil ->
        {state.sock.address |> :inet.ntoa() |> to_string(), default}
    end
  end

  defp port(p, default) do
    case Integer.parse(p) do
      {n, ""} -> n
      _ -> default
    end
  end

  defp status_of(:error, reason), do: Plug.Exception.status(reason)
  defp status_of(_, _), do: 500

  defp flush_sent do
    receive do
      {:plug_conn, :sent} -> flush_sent()
    after
      0 -> :ok
    end
  end

  defp peer_data(socket) do
    case Socket.peername(socket) do
      {:ok, {address, port}} -> %{address: address, port: port, ssl_cert: peer_cert(socket)}
      _ -> %{address: {0, 0, 0, 0}, port: 0, ssl_cert: peer_cert(socket)}
    end
  end

  # The client's DER certificate over TLS, when it sent one.
  defp peer_cert(socket) do
    with true <- Socket.secure?(socket), {:ok, cert} <- Socket.peercert(socket) do
      cert
    else
      _ -> nil
    end
  end

  defp sock_data(socket) do
    case Socket.sockname(socket) do
      {:ok, {address, port}} -> %{address: address, port: port}
      _ -> %{address: {0, 0, 0, 0}, port: 0}
    end
  end

  ## Request spans

  # Remember the first byte. A later read of the same request keeps
  # `req_at`. An empty buffer is idle.
  defp note_request(%{req_at: at} = state, buf) when is_integer(at), do: %{state | buf: buf}
  defp note_request(state, buf), do: arm_request(state, buf)

  defp arm_request(state, buf) do
    %{
      state
      | buf: buf,
        span: nil,
        req_at: if(buf == <<>>, do: nil, else: System.monotonic_time())
    }
  end

  defp buffered_body({:buffered, bin}) when is_binary(bin), do: byte_size(bin)
  defp buffered_body({:cl, prefix, _rem}) when is_binary(prefix), do: byte_size(prefix)
  defp buffered_body(_body), do: 0

  defp version_of("HTTP/1.0"), do: :"HTTP/1.0"
  defp version_of(_version), do: :"HTTP/1.1"

  defp start_request(state, socket, extra) do
    measurements =
      if is_integer(state.req_at), do: %{monotonic_time: state.req_at}, else: %{}

    version = extra[:http_version] || version_of(request_version(state.buf))

    %{plug: state.plug, http_version: version}
    |> maybe_put(:conn, extra[:conn])
    |> maybe_put(:connection_telemetry_span_context, Telemetry.connection_context(socket))
    |> then(&Telemetry.start_span(:request, measurements, &1))
  end

  # End the open request span, or open-and-end one when the request
  # never reached the Plug. Nothing is emitted for an idle connection.
  defp finish_request(%{span: nil, req_at: nil} = state, _socket, _extra), do: state

  defp finish_request(state, socket, extra) do
    if state.span == nil, do: Telemetry.reset_bytes()

    span =
      case state.span do
        %Telemetry{} = span -> span
        _ -> start_request(state, socket, late_meta(state, extra))
      end

    Telemetry.stop_span(span, byte_measurements(), stop_meta(extra))
    %{state | span: nil, req_at: nil}
  end

  defp late_meta(state, extra) do
    %{
      conn: extra[:conn] || error_conn(state, extra[:status]),
      http_version: extra[:http_version] || version_of(request_version(state.buf))
    }
  end

  defp stop_meta(extra) do
    %{}
    |> maybe_put(:conn, extra[:conn])
    |> maybe_put(:status, extra[:status])
    |> maybe_put(:error, extra[:error])
  end

  defp byte_measurements do
    %{req_body_bytes: Telemetry.req_bytes(), resp_body_bytes: Telemetry.resp_bytes()}
  end

  defp exception_request(%{span: %Telemetry{} = span} = state, kind, reason, stack) do
    Telemetry.span_exception(span, kind, reason, stack)
    %{state | span: nil, req_at: nil}
  end

  defp exception_request(state, _kind, _reason, _stack), do: %{state | span: nil, req_at: nil}

  defp unwrap_raise(_kind, %Plug.Conn.WrapperError{kind: kind, reason: reason, stack: stack}, _),
    do: unwrap_raise(kind, reason, stack)

  defp unwrap_raise(kind, reason, stack), do: {kind, reason, stack}

  defp span_context(%{span: %Telemetry{context: context}}), do: context
  defp span_context(_state), do: nil

  defp ws_meta(socket, mod, origin) do
    %{websock: mod}
    |> maybe_put(:origin_telemetry_span_context, origin)
    |> maybe_put(:connection_telemetry_span_context, Telemetry.connection_context(socket))
  end

  defp maybe_put(map, _key, nil), do: map
  defp maybe_put(map, key, value), do: Map.put(map, key, value)

  # A conn for a request the book rejected, when the header block is
  # complete enough to parse. Otherwise the span omits `:conn`.
  defp error_conn(%{buf: buf} = state, status) when is_binary(buf) do
    hend = Step.headerEnd(buf)

    if Step.headersDone(buf) == true and known_end?(hend, buf) do
      try do
        views = Book.views(buf)
        headers = HTTP.headers(binary_part(buf, 0, hend))

        payload = %Adapter{
          socket: nil,
          cfg: state.cfg,
          req: %{hend: hend},
          peer: state.peer,
          sock: state.sock,
          http11: views.version == "HTTP/1.1",
          head: views.method == "HEAD",
          method: views.method,
          headers: headers,
          body: :done
        }

        conn = build_conn(payload, views, headers, state)
        if is_integer(status), do: Plug.Conn.put_status(conn, status), else: conn
      rescue
        _ -> nil
      end
    else
      nil
    end
  end

  defp error_conn(_state, _status), do: nil

  defp request_version(buf) when is_binary(buf) do
    try do
      Book.views(buf).version
    rescue
      _ -> "HTTP/1.1"
    end
  end
end
