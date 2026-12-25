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
  negotiated ALPN `"h2"`, or, over plain TCP, when `MuroPlug.H2.Frame`
  (`checkPreface/1` and `clearOpen/4`) recognizes the HTTP/2 connection
  preface (h2c with prior knowledge, RFC 9113 3.3) or an invalid
  preface. The h2c upgrade of RFC 7540 3.2 is not served. Both are off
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

  HTTP/2 connections send GOAWAY (`NO_ERROR`) with the last processed
  stream id, refuse streams above it, and finish in-flight streams in
  `MuroPlug.H2.Session` (bounded by `:shutdown_timeout`). A WebSocket
  still closes with status 1001.
  """

  use ThousandIsland.Handler

  require Logger

  alias MuroPlug.{Adapter, Book, Chunked, Compress, HTTP, Shutdown, Step, Telemetry}
  alias MuroPlug.H2.Frame, as: H2Frame
  alias MuroPlug.H2.Session
  alias MuroPlug.WebSocket.Connection
  alias ThousandIsland.Socket

  @active_n 100
  @h1_min_heap_size 6_765
  @default_min_heap_size 233
  @book_header_limit 16_384
  @book_body_limit 16_384

  # Fact numbers matching step.muro / MuroPlug.Book.
  @fact_accepted 1
  @fact_bytes 2
  @fact_wrote 4
  @fact_failed 5
  @fact_now 6

  # See `MuroPlug.Hibernate`. False on OTP 27, where the keep-alive
  # loop must not call `:erlang.hibernate/3`.
  @can_hibernate function_exported?(:erlang, :hibernate, 0)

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

      out =
        book_step(Step.readSt(), @fact_accepted, <<>>, cfg)

      scheme_atom =
        case opts.scheme do
          "https" -> :https
          "http" -> :http
          other -> String.to_atom(other)
        end

      conn_ctx = Telemetry.connection_context(socket)

      base_meta_11 =
        if conn_ctx,
          do: %{
            plug: opts.plug,
            http_version: :"HTTP/1.1",
            connection_telemetry_span_context: conn_ctx,
            conn: nil,
            telemetry_span_context: nil
          },
          else: %{
            plug: opts.plug,
            http_version: :"HTTP/1.1",
            conn: nil,
            telemetry_span_context: nil
          }

      base_meta_10 =
        if conn_ctx,
          do: %{
            plug: opts.plug,
            http_version: :"HTTP/1.0",
            connection_telemetry_span_context: conn_ctx,
            conn: nil,
            telemetry_span_context: nil
          },
          else: %{
            plug: opts.plug,
            http_version: :"HTTP/1.0",
            conn: nil,
            telemetry_span_context: nil
          }

      h2c = if opts.http2 != nil and opts.scheme == "http", do: opts, else: nil

      ctx = %{
        plug: opts.plug,
        scheme: opts.scheme,
        scheme_atom: scheme_atom,
        cfg: cfg,
        compress: Map.get(opts, :compress),
        default_limits?:
          opts.header_limit == @book_header_limit and opts.body_limit == @book_body_limit,
        peer: peer,
        sock: sock,
        sock_host: sock.address |> :inet.ntoa() |> to_string(),
        sock_port: sock.port,
        base_meta_11: base_meta_11,
        base_meta_10: base_meta_10,
        tags: nil,
        hibernate_after: Map.get(opts, :hibernate_after, :infinity),
        # Taken once `serve_h1/3` has set the socket up. Nil until
        # then, and nil when clearing is off.
        clear_process_dict: Map.get(opts, :clear_process_dict, true),
        dict_keys: nil
      }

      state = %{
        ctx: ctx,
        st: Step.take(out),
        buf: <<>>,
        # True after a 100 Continue has been written for this request.
        # The host uses it only when :body_limit is not the book's.
        cont_sent: false,
        host_cache: nil,
        # Plain TCP with HTTP/2 on: the first bytes may be the preface.
        h2c: h2c,
        active: false,
        # Monotonic time of the first byte of the request in progress.
        # Nil while the connection is idle. `span` is set only while
        # `serve/3` has started a request span and not yet ended it.
        req_at: nil,
        last_at: nil,
        span: nil
      }

      if h2c == nil do
        serve_h1(socket, state, <<>>)
      else
        {:continue, state}
      end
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
      compress: Map.get(opts, :compress),
      peer: peer,
      sock: sock,
      hibernate_after: Map.get(opts, :hibernate_after, :infinity)
    }

    Session.serve(socket, opts, data)
  end

  # Dedicated HTTP/1.1 receive loop with `{active, N}` reads and `:sys`
  # support. Returns `{:close, state}`, `{:error, reason, state}`, or a
  # WebSocket `{:continue, ws, {:persistent, timeout}}` tuple to
  # `ThousandIsland.Handler`.
  defp serve_h1(socket, state, initial_data) do
    if socket.read_timer do
      _ = Process.cancel_timer(socket.read_timer)
    end

    receive do
      :read_timeout -> :ok
    after
      0 -> :ok
    end

    case Socket.setopts(socket, active: @active_n) do
      :ok ->
        :erlang.process_flag(:min_heap_size, @h1_min_heap_size)

        tags =
          if Socket.secure?(socket),
            do: {:ssl, :ssl_closed, :ssl_error, :ssl_passive},
            else: {:tcp, :tcp_closed, :tcp_error, :tcp_passive}

        parent = parent_pid()
        raw = socket.socket
        ctx = %{state.ctx | tags: tags, dict_keys: dict_snapshot(state.ctx)}
        hib = ctx.hibernate_after
        idle = ctx.cfg.idle
        timer = arm_idle_timer(idle)

        state = %{
          Map.delete(state, :h2c)
          | ctx: ctx,
            active: true,
            last_at: :erlang.monotonic_time()
        }

        if initial_data != <<>> do
          case on_bytes(initial_data, socket, state) do
            {:continue, %{active: true} = state} ->
              h1_loop(socket, state, parent, raw, tags, idle, timer, hib)

            {:continue, state} ->
              case Socket.setopts(socket, active: @active_n) do
                :ok ->
                  h1_loop(socket, %{state | active: true}, parent, raw, tags, idle, timer, hib)

                {:error, _} ->
                  cancel_idle_timer(timer)
                  {:close, state}
              end

            other ->
              cancel_idle_timer(timer)
              other
          end
        else
          h1_loop(socket, state, parent, raw, tags, idle, timer, hib)
        end

      {:error, _} ->
        {:close, state}
    end
  end

  defp arm_idle_timer(:infinity), do: nil
  defp arm_idle_timer(idle), do: Process.send_after(self(), :muro_h1_idle, idle)

  # OTP's own keys, kept even when they appear after the snapshot.
  @otp_dict_keys [:"$ancestors", :"$initial_call", :"$process_label"]

  # Keys present once the connection process has set up its socket.
  # Thousand Island's connection span and `$process_label` are already
  # in the dictionary. A request's keys are whatever appears later.
  defp dict_snapshot(%{clear_process_dict: true}) do
    Enum.reduce(:erlang.get(), MapSet.new(@otp_dict_keys), fn {key, _}, acc ->
      MapSet.put(acc, key)
    end)
  end

  defp dict_snapshot(_ctx), do: nil

  # Drop every key a previous request left behind. Connection keys and
  # OTP keys stay. The date cache is not a connection key; `HTTP.date/0`
  # fills it again. Runs at the start of `serve_now/3`, after
  # `Shutdown.pending?/0` has had a chance to see a test pin.
  defp restore_dict(%{clear_process_dict: true, dict_keys: keys}) when keys != nil do
    Enum.each(:erlang.get(), fn {key, _} ->
      unless MapSet.member?(keys, key), do: :erlang.erase(key)
    end)

    :ok
  end

  defp restore_dict(_ctx), do: :ok

  defp cancel_idle_timer(nil), do: :ok

  defp cancel_idle_timer(timer) do
    _ = Process.cancel_timer(timer)

    receive do
      :muro_h1_idle -> :ok
    after
      0 -> :ok
    end
  end

  defp h1_loop(
         socket,
         state,
         parent,
         raw,
         tags,
         idle,
         timer,
         hib
       ) do
    # An idle keep-alive connection (no request in progress, nothing
    # buffered) hibernates once no message has arrived for `hib` ms.
    # `hibernate_h1/8` calls `:erlang.hibernate/0`, which keeps this
    # stack, so the tuple the loop returns still reaches Thousand
    # Island. While a request is in progress, or on OTP 27, the plain
    # receive is kept.
    if @can_hibernate and hib != :infinity and state.req_at == nil and state.buf == <<>> do
      receive do
        msg ->
          h1_message(msg, socket, state, parent, raw, tags, idle, timer, hib)
      after
        hib ->
          hibernate_h1(socket, state, parent, raw, tags, idle, timer, hib)
      end
    else
      receive do
        msg ->
          h1_message(msg, socket, state, parent, raw, tags, idle, timer, hib)
      end
    end
  end

  # The call in `h1_loop/8` is compiled on OTP 27 too, so this clause
  # exists on every OTP and is reached only when `@can_hibernate` is
  # true. OTP 27 has no `:erlang.hibernate/0`. `apply/3` keeps that
  # missing BIF out of this build. The loop never calls it there.
  if @can_hibernate do
    # Suspended here, `process_info` reports this function. The call is
    # not a tail call, so the frames under `h1_loop/8` stay in place.
    defp hibernate_h1(socket, state, parent, raw, tags, idle, timer, hib) do
      :erlang.hibernate()
      h1_loop(socket, state, parent, raw, tags, idle, timer, hib)
    end
  else
    defp hibernate_h1(socket, state, parent, raw, tags, idle, timer, hib) do
      apply(:erlang, :hibernate, [])
      h1_loop(socket, state, parent, raw, tags, idle, timer, hib)
    end
  end

  defp h1_message(
         msg,
         socket,
         state,
         parent,
         raw,
         {data_tag, closed_tag, error_tag, passive_tag} = tags,
         idle,
         timer,
         hib
       ) do
    case msg do
      {^data_tag, ^raw, data} ->
        case on_bytes(data, socket, state) do
          {:continue, %{active: true} = state} ->
            h1_loop(socket, state, parent, raw, tags, idle, timer, hib)

          {:continue, state} ->
            case Socket.setopts(socket, active: @active_n) do
              :ok ->
                h1_loop(socket, %{state | active: true}, parent, raw, tags, idle, timer, hib)

              {:error, _} ->
                cancel_idle_timer(timer)
                {:close, state}
            end

          other ->
            cancel_idle_timer(timer)
            other
        end

      {^passive_tag, ^raw} ->
        case Socket.setopts(socket, active: @active_n) do
          :ok ->
            h1_loop(socket, state, parent, raw, tags, idle, timer, hib)

          {:error, _} ->
            cancel_idle_timer(timer)
            {:close, state}
        end

      {:plug_conn, :sent} ->
        h1_loop(socket, state, parent, raw, tags, idle, timer, hib)

      :muro_h1_idle ->
        elapsed =
          :erlang.convert_time_unit(
            :erlang.monotonic_time() - state.last_at,
            :native,
            :millisecond
          )

        if is_integer(idle) and elapsed >= idle do
          {:error, :timeout, state}
        else
          new_timer =
            if is_integer(idle),
              do: Process.send_after(self(), :muro_h1_idle, max(idle - elapsed, 1)),
              else: nil

          h1_loop(socket, state, parent, raw, tags, idle, new_timer, hib)
        end

      {^closed_tag, ^raw} ->
        cancel_idle_timer(timer)
        {:close, state}

      {^error_tag, ^raw, reason} ->
        cancel_idle_timer(timer)
        {:error, reason, state}

      {:EXIT, ^parent, :shutdown} when parent != nil ->
        cancel_idle_timer(timer)
        _ = finish_request(state, socket, %{error: :shutdown})
        {:close, %{state | span: nil, req_at: nil}}

      {:EXIT, ^parent, reason} when parent != nil ->
        cancel_idle_timer(timer)
        {:error, reason, state}

      {:system, from, request} ->
        :sys.handle_system_msg(
          request,
          from,
          parent,
          __MODULE__,
          [],
          {socket, state, raw, tags, idle, timer, hib}
        )

      _other ->
        h1_loop(socket, state, parent, raw, tags, idle, timer, hib)
    end
  end

  defp parent_pid do
    case :erlang.get(:"$ancestors") do
      [pid | _] when is_pid(pid) -> pid
      [name | _] when is_atom(name) -> Process.whereis(name)
      _ -> nil
    end
  end

  @doc false
  def system_continue(parent, _debug, {socket, state, raw, tags, idle, timer, hib}),
    do: h1_loop(socket, state, parent, raw, tags, idle, timer, hib)

  @doc false
  def system_terminate(reason, _parent, _debug, {socket, state, _raw, _tags, _idle, timer, _hib}) do
    cancel_idle_timer(timer)
    _ = handle_shutdown(socket, state)
    _ = Socket.close(socket)
    exit(reason)
  end

  @doc false
  def system_code_change(misc, _module, _old_vsn, _extra), do: {:ok, misc}

  @doc false
  def system_get_state({socket, state, _raw, _tags, _idle, _timer, _hib}),
    do: {:ok, {socket, state}}

  @doc false
  def system_replace_state(fun, {socket, state, raw, tags, idle, timer, hib}) do
    {new_socket, new_state} = fun.({socket, state})
    {:ok, {new_socket, new_state}, {new_socket, new_state, raw, tags, idle, timer, hib}}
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
    buf = if state.buf == <<>>, do: data, else: <<state.buf::binary, data::binary>>
    %{peer: peer, sock: sock} = state.ctx

    case clear_open(buf, 0, 0) do
      :openHttp2 ->
        start_h2(socket, opts, peer, sock, buf)

      :openWait ->
        {:continue, note_request(state, buf)}

      :openH2Err ->
        # A first line that cannot be an HTTP/1 request line, on a port
        # where HTTP/2 is also spoken, is an invalid connection preface:
        # the connection answers GOAWAY with PROTOCOL_ERROR (RFC 9113 3.4).
        :ok = Session.reject_preface(socket, opts)
        {:close, %{state | h2c: nil, buf: <<>>, req_at: nil, span: nil}}

      :openHttp1 ->
        serve_h1(socket, %{state | h2c: nil, buf: <<>>}, buf)
    end
  end

  def handle_data(data, socket, state), do: on_bytes(data, socket, state)

  defp on_bytes(data, socket, state) do
    buf = if state.buf == <<>>, do: data, else: <<state.buf::binary, data::binary>>
    state = note_request(state, buf)

    # Shutdown already queued, and the Plug has not been entered (this
    # callback is the only place a span is open, and it is synchronous).
    # Do not read the buffer as a new request.
    if Shutdown.pending?() and state.span == nil do
      {:close, finish_request(state, socket, %{error: :shutdown})}
    else
      cfg = state.ctx.cfg

      state.st
      |> book_step(@fact_bytes, buf, cfg)
      |> act(socket, state, false)
    end
  end

  defp clear_open(buf, peer_end, idle) do
    pol = if http1_line?(buf), do: :polShared, else: :polH2Only
    H2Frame.clearOpen(H2Frame.checkPreface(buf), peer_end, idle, pol)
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

  def handle_timeout(socket, %{h2c: opts} = state) when opts != nil do
    case clear_open(state.buf, 0, 1) do
      :openH2Err ->
        # RFC 9113 3.4: a stalled preface prefix whose first line is
        # already not HTTP/1 is an invalid connection preface. The
        # socket is still open here, so send SETTINGS + GOAWAY
        # PROTOCOL_ERROR before Thousand Island closes it.
        Session.reject_preface(socket, opts)

      :openHttp1 ->
        cfg = state.ctx.cfg

        st =
          if state.buf == <<>> do
            state.st
          else
            state.st
            |> book_step(@fact_bytes, state.buf, cfg)
            |> Step.take()
          end

        _ = book_step(st, @fact_now, state.buf, cfg)
        _ = finish_request(state, socket, %{error: :timeout})
        :ok

      :openHttp2 ->
        :ok
    end
  end

  def handle_timeout(_socket, state) when not is_map_key(state, :span), do: :ok

  def handle_timeout(socket, state) do
    # NOW while reading or idle closes in the book. Thousand Island
    # closes the socket after this callback. An idle connection has no
    # request span. A request whose headers or body were still arriving
    # ends with `:timeout`.
    cfg = state.ctx.cfg
    _ = book_step(state.st, @fact_now, state.buf, cfg)
    _ = finish_request(state, socket, %{error: :timeout})
    :ok
  end

  @impl ThousandIsland.Handler
  def handle_close(_socket, %Session{} = session), do: Session.terminate(session)

  def handle_close(_socket, %Connection{} = ws) do
    _ = Connection.handle_close(ws)
    :ok
  end

  def handle_close(socket, %{h2c: opts} = state) when opts != nil do
    case clear_open(state.buf, 1, 0) do
      :openH2Err ->
        # Best-effort GOAWAY PROTOCOL_ERROR when the socket is still
        # writable (e.g. a peer half-close with `exit_on_close: false`);
        # ignored if already closed. No HTTP/1.1 request span.
        Session.reject_preface(socket, opts)

      :openHttp1 ->
        _ = finish_request(state, socket, %{error: :closed})
        :ok

      :openHttp2 ->
        :ok
    end
  end

  def handle_close(_socket, state) when not is_map_key(state, :span), do: :ok

  def handle_close(socket, state), do: _ = finish_request(state, socket, %{error: :closed})

  @impl ThousandIsland.Handler
  def handle_shutdown(_socket, %Session{} = session), do: Session.terminate(session)

  def handle_shutdown(socket, %Connection{} = ws) do
    _ = Connection.handle_shutdown(socket, ws)
    :ok
  end

  def handle_shutdown(socket, %{h2c: opts} = state) when opts != nil do
    if http1_line?(state.buf) do
      _ = finish_request(state, socket, %{error: :shutdown})
    end

    :ok
  end

  def handle_shutdown(_socket, state) when not is_map_key(state, :span), do: :ok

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

  def handle_error(_reason, socket, %{h2c: opts} = state) when opts != nil do
    case clear_open(state.buf, 1, 0) do
      :openHttp1 ->
        _ = finish_request(state, socket, %{error: :closed})
        :ok

      _ ->
        :ok
    end
  end

  def handle_error(_reason, _socket, state) when not is_map_key(state, :span), do: :ok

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

  # stepFactHl takes the listener's header limit. bodyLimit is still
  # the constant 16384 in the book. When the listener asks for both
  # defaults, this is the book's Out unchanged. A different body limit
  # moves only the buffer-or-stream threshold: the host waits where the
  # book already chose to stream, or serves where the book is still
  # waiting. The header cap, above or below 16384, is the book's.

  # The book's `wake` is not read. `:infinity` cannot be added to the
  # step's clock, so the step sees `0` and the receive loop keeps
  # `:infinity` (no idle timer). A finite idle is unchanged.
  defp book_step(st, fact, buf, cfg, n \\ 0, owed \\ 0) do
    Step.stepFactHl(
      st,
      fact,
      buf,
      cfg.max_body,
      n,
      owed,
      0,
      0,
      step_idle(cfg.idle),
      cfg.header_limit
    )
  end

  defp step_idle(:infinity), do: 0
  defp step_idle(idle), do: idle

  defp act(out, socket, %{ctx: %{default_limits?: true}} = state, check_shutdown?),
    do: act_book(out, socket, state, check_shutdown?)

  defp act(out, socket, state, check_shutdown?),
    do: act_tuned(out, socket, state, check_shutdown?)

  defp act_tuned(
         {:out, _, _, _, _, 1, _, _, _, _, _, _, _, _, _, _} = out,
         socket,
         state,
         check_shutdown?
       ) do
    if stream_early?(out, state) do
      serve(promote(out, state), socket, state, check_shutdown?)
    else
      {:continue, %{state | st: Step.take(out)}}
    end
  end

  defp act_tuned(
         {:out, 3, _, _, _, _, _, 2, _, _, _, _, _, _, _, _} = out,
         socket,
         state,
         check_shutdown?
       ) do
    if hold_body?(out, state) do
      {:continue, %{state | st: defer_st(out, state)}}
    else
      serve(out, socket, state, check_shutdown?)
    end
  end

  defp act_tuned(out, socket, state, check_shutdown?),
    do: act_book(out, socket, state, check_shutdown?)

  defp act_book({:out, _, _, _, _, _, _, _, 1, _, _, _, _, _, _, _}, socket, state, _check?),
    do: {:close, finish_request(state, socket, %{error: :closed})}

  defp act_book(
         {:out, phase, code, _, status_now, _, _, _, _, _, _, _, _, _, _, _},
         socket,
         state,
         _check?
       )
       when phase in [2, 5] do
    state =
      if status_now == 1 and code > 0 do
        _ = Socket.send(socket, HTTP.status_close(code))
        finish_request(state, socket, %{status: code, error: {:protocol, code}})
      else
        # A request span still open (the write failed, or the book
        # closed without a status) ends once. A span already ended
        # above, or an idle close, is left alone.
        finish_request(state, socket, %{error: :closed})
      end

    {:close, state}
  end

  defp act_book(
         {:out, _, _, _, _, 1, _, _, _, _, _, _, _, _, _, _} = out,
         _socket,
         state,
         _check?
       ),
       do: {:continue, %{state | st: Step.take(out)}}

  defp act_book(
         {:out, _, _, _, _, _, _, 6, _, _, _, _, _, _, _, _} = out,
         socket,
         state,
         _check?
       ),
       do: write_then(out, HTTP.continue(), socket, state)

  defp act_book(
         {:out, 1, code, _, _, _, _, 2, _, _, _, _, _, _, _, _} = out,
         socket,
         state,
         _check?
       ) do
    state = finish_request(state, socket, %{status: code, error: {:protocol, code}})
    write_then(out, HTTP.status_close(code), socket, state)
  end

  defp act_book(
         {:out, 3, _, _, _, _, _, 2, _, _, _, _, _, _, _, _} = out,
         socket,
         state,
         check_shutdown?
       ),
       do: serve(out, socket, state, check_shutdown?)

  defp act_book(_out, _socket, state, _check?), do: {:close, state}

  # Unfinished headers park a scan cursor in te, saw_cl, and cl. Those
  # words are framing facts only once hend is a real header end.
  defp known_end?(hend, buf) when is_integer(hend) and hend > 0 and hend <= byte_size(buf),
    do: true

  defp known_end?(_, _), do: false

  # The book is still waiting on a body it would buffer at 16384.
  # The listener's lower body_limit streams it now.
  defp stream_early?(out, %{buf: buf, ctx: %{cfg: %{body_limit: limit}}})
       when limit < @book_body_limit do
    case framing(out, buf) do
      {:cl, cl, false} -> cl > limit
      {:chunk, tail, false} -> tail > limit
      _ -> false
    end
  end

  defp stream_early?(_out, _state), do: false

  # The book already chose to stream because the body is past 16384.
  # The listener's higher body_limit keeps buffering.
  defp hold_body?(out, %{buf: buf, ctx: %{cfg: %{body_limit: limit}}})
       when limit > @book_body_limit do
    case framing(out, buf) do
      {:cl, cl, false} -> cl > @book_body_limit and cl <= limit
      {:chunk, tail, false} -> tail > @book_body_limit and tail <= limit
      _ -> false
    end
  end

  defp hold_body?(_out, _state), do: false

  defp framing({:out, _, _, _, _, _, _, _, _, _, _, _, hend, te, saw, cl}, buf) do
    if known_end?(hend, buf) do
      done = hend + cl <= byte_size(buf)

      cond do
        saw == 1 and te == 0 ->
          {:cl, cl, done}

        te == 1 and saw == 0 ->
          {:chunk, byte_size(buf) - hend, Step.ckDone(Step.chunkScanAt(hend, buf))}

        true ->
          :other
      end
    else
      :open
    end
  end

  defp promote({:out, _, _, _, _, _, _, _, _, _, _, _, hend, te, saw, cl}, %{buf: buf}) do
    Step.replyKeep(Step.keepOf(buf), hend, te, saw, cl)
  end

  # Phase 7 is the read after 100 Continue, so a later short body does
  # not park a second interim. Phase 0 is a read that has not sent one.
  defp defer_st({:out, _, _, _, _, _, _, _, _, _, _, _, hend, te, saw, cl}, state) do
    phase = if state.cont_sent, do: 7, else: 0
    {:st, phase, 0, 0, 0, hend, te, saw, cl}
  end

  defp write_then(
         {:out, _, _, _, _, _, _, span, _, _, _, _, _, _, _, _} = out,
         data,
         socket,
         state
       ) do
    case Socket.send(socket, data) do
      :ok ->
        state = if span == 6, do: %{state | cont_sent: true}, else: state
        cfg = state.ctx.cfg

        out
        |> Step.take()
        |> book_step(@fact_wrote, state.buf, cfg, 1, 1)
        |> act(socket, state, true)

      {:error, _} ->
        failed(out, socket, state)
    end
  end

  # A write failed: the book's write-failed fact (quiet, so it closes).
  defp failed(out, socket, state) do
    cfg = state.ctx.cfg

    out
    |> Step.take()
    |> book_step(@fact_failed, state.buf, cfg)
    |> act(socket, state, true)
  end

  ## One finished request

  defp serve(req, socket, state, false), do: serve_now(req, socket, state)

  defp serve(req, socket, state, true) do
    # Shutdown became visible after `wrote/5` looked, and no span is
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
    restore_dict(state.ctx)
    buf = state.buf
    size = byte_size(buf)
    ctx = state.ctx

    case body_of(req, buf, size, ctx.cfg) do
      {:error, _} ->
        state = finish_request(state, socket, %{status: 400, error: {:protocol, 400}})
        Socket.send(socket, HTTP.status_close(400))
        {:close, state}

      {body, tail} ->
        {body, leftover, state} = prepare_stream_body(body, socket, state)
        {method, path, query, http11, abs_host, headers, host_val} = HTTP.parse_head(buf)
        {host, port, state} = resolve_host_port(abs_host, host_val, ctx, state)

        payload = %Adapter{
          socket: socket,
          cfg: ctx.cfg,
          compress: ctx.compress,
          req: req,
          peer: ctx.peer,
          sock: ctx.sock,
          http11: http11,
          head: method == "HEAD",
          method: method,
          headers: headers,
          body: body,
          leftover: leftover
        }

        conn = %Plug.Conn{
          adapter: {Adapter, payload},
          host: host,
          method: method,
          owner: self(),
          path_info: split_path(path),
          port: port,
          remote_ip: ctx.peer.address,
          query_string: query,
          req_headers: headers,
          request_path: path,
          scheme: ctx.scheme_atom
        }

        :erlang.put(Adapter.sent_key(), false)

        req_bytes =
          case body do
            :done ->
              0

            {:buffered, bin} ->
              byte_size(bin)

            _ ->
              Telemetry.reset_bytes()
              Telemetry.add_req(buffered_body(body))
              :streamed
          end

        base_meta = if http11, do: ctx.base_meta_11, else: ctx.base_meta_10
        start_time = state.req_at || :erlang.monotonic_time()
        span = Telemetry.start_request_span(start_time, base_meta, conn)

        result = call_plug(conn, ctx.plug)
        finish(result, req, req_bytes, tail, socket, span, state)
    end
  end

  # When the socket is in `{active, N}` mode and the request body must be
  # pulled with `Socket.recv/3`, switch to passive mode and drain any
  # already-queued packets from the mailbox into the body before running
  # the Plug.
  defp prepare_stream_body({:cl, prefix, rem}, socket, %{active: true} = state) do
    extra = drain_active(socket, state.ctx.tags)
    state = %{state | active: false}
    k = byte_size(extra)

    cond do
      k == 0 ->
        {{:cl, prefix, rem}, <<>>, state}

      k < rem ->
        {{:cl, <<prefix::binary, extra::binary>>, rem - k}, <<>>, state}

      k == rem ->
        {{:buffered, <<prefix::binary, extra::binary>>}, <<>>, state}

      true ->
        <<part::binary-size(^rem), rest::binary>> = extra
        {{:buffered, <<prefix::binary, part::binary>>}, rest, state}
    end
  end

  defp prepare_stream_body({:chunked, dec, pending}, socket, %{active: true} = state) do
    extra = drain_active(socket, state.ctx.tags)
    pending = if extra == <<>>, do: pending, else: <<pending::binary, extra::binary>>
    {{:chunked, dec, pending}, <<>>, %{state | active: false}}
  end

  defp prepare_stream_body(body, _socket, state), do: {body, <<>>, state}

  defp drain_active(socket, {data_tag, _closed_tag, _error_tag, passive_tag}) do
    _ = Socket.setopts(socket, active: false)
    drain_mailbox(socket.socket, data_tag, passive_tag, [])
  end

  defp drain_mailbox(raw, data_tag, passive_tag, acc) do
    receive do
      {^data_tag, ^raw, chunk} ->
        drain_mailbox(raw, data_tag, passive_tag, [chunk | acc])

      {^passive_tag, ^raw} ->
        drain_mailbox(raw, data_tag, passive_tag, acc)
    after
      0 ->
        case acc do
          [] -> <<>>
          [single] -> single
          many -> IO.iodata_to_binary(:lists.reverse(many))
        end
    end
  end

  # The body view, and the tail past this request. Streamed bodies end
  # at the buffer end in the book (framedEnd), so their tail is empty
  # and anything read past the body is the adapter's leftover.
  defp body_of({:out, _, _, _, _, _, _, _, _, _, _, _, hend, 0, 0, 0}, buf, size, _cfg) do
    e = Step.framedEndAt(hend, 0, 0, 0, buf)
    tail = if e == size, do: <<>>, else: binary_part(buf, e, size - e)
    {:done, tail}
  end

  defp body_of({:out, _, _, _, _, _, _, _, _, _, _, _, hend, 1, saw_cl, cl}, buf, size, cfg) do
    if Step.ckDone(Step.chunkScanAt(hend, buf)) do
      e = Step.framedEndAt(hend, 1, saw_cl, cl, buf)

      case Chunked.decode_all(binary_part(buf, hend, e - hend)) do
        {:ok, data, <<>>} ->
          tail = if e == size, do: <<>>, else: binary_part(buf, e, size - e)
          {{:buffered, data}, tail}

        _ ->
          {:error, :bad_chunk}
      end
    else
      {{:chunked, Chunked.new(cfg.max_body), binary_part(buf, hend, size - hend)}, <<>>}
    end
  end

  defp body_of({:out, _, _, _, _, _, _, _, _, _, _, _, hend, 0, 1, cl}, buf, size, _cfg)
       when hend + cl > size do
    {{:cl, binary_part(buf, hend, size - hend), hend + cl - size}, <<>>}
  end

  defp body_of({:out, _, _, _, _, _, _, _, _, _, _, _, hend, te, saw_cl, cl}, buf, size, _cfg) do
    e = Step.framedEndAt(hend, te, saw_cl, cl, buf)
    body = if saw_cl == 1, do: {:buffered, binary_part(buf, hend, cl)}, else: :done
    tail = if e == size, do: <<>>, else: binary_part(buf, e, size - e)
    {body, tail}
  end

  defp call_plug(conn, {mod, opts}) do
    {:ok, mod.call(conn, opts)}
  catch
    kind, reason -> {:raised, kind, reason, __STACKTRACE__}
  end

  defp finish({:ok, %Plug.Conn{state: :set} = conn}, req, req_bytes, tail, socket, span, state),
    do: finish({:ok, Plug.Conn.send_resp(conn)}, req, req_bytes, tail, socket, span, state)

  defp finish(
         {:ok,
          %Plug.Conn{state: :upgraded, adapter: {Adapter, %{upgrade: {:websocket, _, _}} = p}} =
            conn},
         _req,
         req_bytes,
         tail,
         socket,
         span,
         state
       ) do
    flush_sent_once()
    websocket(conn, p, resolve_req_bytes(req_bytes), tail, socket, %{state | span: span})
  end

  defp finish(
         {:ok,
          %Plug.Conn{adapter: {Adapter, %Adapter{resp: {:done, out, resp_bytes}} = p}} = conn},
         _req,
         req_bytes,
         tail,
         socket,
         span,
         state
       ) do
    flush_sent_once()
    done_at = Telemetry.stop_request_span(span, conn, resolve_req_bytes(req_bytes), resp_bytes)
    wrote(out, p, tail, socket, done_at, state)
  end

  defp finish(
         {:ok, %Plug.Conn{adapter: {Adapter, p}} = conn},
         req,
         req_bytes,
         tail,
         socket,
         span,
         state
       ) do
    flush_sent_once()
    req_b = resolve_req_bytes(req_bytes)
    state = %{state | span: span}

    case p.resp do
      :unsent ->
        case :erlang.erase(Adapter.body_error_key()) do
          error when error != :undefined ->
            body_failed(error, req, req_b, socket, state)

          :undefined ->
            answered(:unsent, p, conn, req, req_b, tail, socket, state)
        end

      resp ->
        answered(resp, p, conn, req, req_b, tail, socket, state)
    end
  end

  defp finish({:raised, kind, reason, stack}, req, req_bytes, _tail, socket, span, state) do
    flush_sent_once()
    Adapter.close_compressor()
    state = %{state | span: span}
    error = :erlang.erase(Adapter.body_error_key())
    error = if error == :undefined, do: nil, else: error
    # `Plug.Router` wraps a route exception in `Plug.Conn.WrapperError`,
    # whose own status is 500. HTTP/2 unwraps before `status_of/2`.
    # Do the same here so a 400 or 413 raised from a route is that status.
    {kind, reason, stack} = unwrap_raise(kind, reason, stack)
    status = status_of(kind, reason)

    # Log the exception whose status is actually sent (or would be, when
    # the response had already begun and no second status line is
    # written). A 4xx such as Plug.Parsers' 400 or 413 stays quiet.
    # HTTP/2 logs on the same rule, with the same unwrapped stack.
    if error == nil and not upgrade_error?(reason) and status >= 500,
      do: Logger.error(Exception.format(kind, reason, stack), crash_reason: {reason, stack})

    cond do
      :erlang.get(Adapter.sent_key()) == true ->
        {:close, exception_request(state, kind, reason, stack)}

      error != nil ->
        body_failed(error, req, resolve_req_bytes(req_bytes), socket, state)

      upgrade_error?(reason) ->
        upgrade_refused(reason, resolve_req_bytes(req_bytes), socket, state)

      true ->
        state = exception_request(state, kind, reason, stack)
        # Empty body, content-length 0, date, and close. The body may
        # be unconsumed, so the connection does not stay open. HTTP/2
        # answers the same status with an empty body and keeps the
        # connection.
        _ = Socket.send(socket, HTTP.status_close(status))
        {:close, state}
    end
  end

  defp resolve_req_bytes(:streamed), do: Telemetry.req_bytes()
  defp resolve_req_bytes(n), do: n

  # A request that is not a WebSocket handshake, refused by the
  # adapter's upgrade/3 or by WebSockAdapter's early validation: its
  # status (400, or 426 with `sec-websocket-version: 13`), then close.
  defp upgrade_error?(%MuroPlug.WebSocket.UpgradeError{}), do: true
  defp upgrade_error?(%{__struct__: WebSockAdapter.UpgradeError}), do: true
  defp upgrade_error?(_), do: false

  defp upgrade_refused(error, req_bytes, socket, state) do
    status = Map.get(error, :plug_status, 400)
    message = Exception.message(error)

    data =
      HTTP.head(:"HTTP/1.1", status, Map.get(error, :headers, []), [
        {"content-type", "text/plain"},
        {"content-length", Integer.to_string(byte_size(message))},
        {"connection", "close"},
        {"date", HTTP.date()}
      ])

    resp_bytes =
      case Socket.send(socket, [data, message]) do
        :ok -> byte_size(message)
        {:error, _} -> 0
      end

    # The handshake was refused before a WebSocket span exists. The
    # request span stops with the status, not an exception.
    {:close,
     finish_request(state, socket, %{
       status: status,
       error: {:protocol, status},
       req_bytes: req_bytes,
       resp_bytes: resp_bytes
     })}
  end

  # The Plug upgraded: write the 101 with its response headers, then run
  # the WebSocket on this socket with the bytes past the request.
  defp websocket(
         conn,
         %Adapter{upgrade: {:websocket, {mod, ws_state, opts}, key}} = p,
         req_bytes,
         tail,
         socket,
         state
       ) do
    if Adapter.unread_body?(p) do
      Socket.send(socket, HTTP.status_close(400))

      {:close,
       finish_request(state, socket, %{
         status: 400,
         error: {:protocol, 400},
         req_bytes: req_bytes,
         resp_bytes: 0
       })}
    else
      tail = if p.leftover != <<>>, do: p.leftover, else: tail

      {tail, state} =
        if state.active do
          extra = drain_active(socket, state.ctx.tags)
          tail = if extra == <<>>, do: tail, else: <<tail::binary, extra::binary>>
          {tail, %{state | active: false}}
        else
          {tail, state}
        end

      :erlang.put(Adapter.sent_key(), true)
      {extension, compress} = negotiate_deflate(p.headers, opts)

      case Socket.send(socket, MuroPlug.WebSocket.handshake(key, conn.resp_headers, extension)) do
        :ok ->
          origin = span_context(state)

          _ =
            finish_request(state, socket, %{
              conn: %{conn | status: 101},
              status: 101,
              req_bytes: req_bytes,
              resp_bytes: 0
            })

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

          :erlang.process_flag(:min_heap_size, @default_min_heap_size)
          :erlang.garbage_collect()

          case Connection.init(ws, ws_state, tail, socket) do
            {:close, ws} -> {:close, ws}
            {_continue_or_linger, ws} -> {:continue, ws, {:persistent, ws.timeout}}
          end

        {:error, _} ->
          {:close,
           finish_request(state, socket, %{
             status: 101,
             error: :closed,
             req_bytes: req_bytes,
             resp_bytes: 0
           })}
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
  defp body_failed(
         {:status, code},
         {:out, _, _, _, _, _, _, _, _, _, _, _, hend, te, saw_cl, cl},
         _req_bytes,
         socket,
         state
       ) do
    act(Step.overStatus(code, hend, te, saw_cl, cl), socket, state, true)
  end

  defp body_failed({:abort, _reason}, _req, req_bytes, socket, state),
    do:
      {:close,
       finish_request(state, socket, %{error: :closed, req_bytes: req_bytes, resp_bytes: 0})}

  defp answered(resp, p, conn, req, req_bytes, tail, socket, state) do
    case resp do
      {:chunked, {:out, _, _, _, _, _, _, span, _, _, _, _, _, _, _, _} = out, resp_bytes,
       compressed?} ->
        {last, tail_size} = finish_chunked_tail(span, p.head, compressed?)

        case Socket.send(socket, last) do
          :ok ->
            done_at =
              Telemetry.stop_request_span(state.span, conn, req_bytes, resp_bytes + tail_size)

            wrote(out, p, tail, socket, done_at, %{state | span: nil, req_at: nil})

          {:error, _} ->
            state =
              finish_request(state, socket, %{
                conn: conn,
                status: conn.status,
                error: :closed,
                req_bytes: req_bytes,
                resp_bytes: resp_bytes
              })

            failed(out, socket, state)
        end

      {:failed, out} ->
        Adapter.close_compressor()

        state =
          finish_request(state, socket, %{
            conn: conn,
            status: conn.status,
            error: :closed,
            req_bytes: req_bytes,
            resp_bytes: 0
          })

        failed(out, socket, state)

      :unsent ->
        Adapter.close_compressor()
        Logger.error("MuroPlug: #{inspect(elem(state.ctx.plug, 0))} returned without a response")

        state =
          finish_request(state, socket, %{
            status: 500,
            error: :unsent,
            req_bytes: req_bytes,
            resp_bytes: 0
          })

        refuse(req, socket, state)
    end
  end

  defp finish_chunked_tail(span, head?, false) do
    {if(span == 4 and not head?, do: "0\r\n\r\n", else: <<>>), 0}
  end

  defp finish_chunked_tail(span, _head?, true) do
    case Adapter.take_compressor() do
      nil ->
        {if(span == 4, do: "0\r\n\r\n", else: <<>>), 0}

      compressor ->
        tail_bytes = Compress.finish_stream(compressor)
        tail_size = IO.iodata_length(tail_bytes)

        last =
          cond do
            span == 4 and tail_size > 0 ->
              [:erlang.integer_to_binary(tail_size, 16), "\r\n", tail_bytes, "\r\n0\r\n\r\n"]

            span == 4 ->
              "0\r\n\r\n"

            true ->
              tail_bytes
          end

        {last, tail_size}
    end
  end

  # A handler that did not answer: the book's `hand` with href 1 and
  # owe_status 1 shuts with code 500 (book phase 5). The host renders
  # that code as a closing status so the client sees an answer.
  defp refuse({:out, _, _, _, _, _, _, _, _, _, _, keep, hend, te, saw_cl, cl}, socket, state) do
    {:out, _, code, _, _, _, _, _, _, _, _, _, _, _, _, _} =
      Step.hand(keep, 0, 0, 1, 1, 0, 0, 0, 1, hend, te, saw_cl, cl)

    if code > 0, do: Socket.send(socket, HTTP.status_close(code))
    {:close, state}
  end

  defp wrote(out, %Adapter{} = p, tail, socket, done_at, state) do
    ctx = state.ctx
    cfg = ctx.cfg

    {:out, phase, _, _, _, want_read, _, _, cover, _, _, _, _, _, _, _} =
      next =
      book_step(Step.take(out), @fact_wrote, state.buf, cfg, 1, 1)

    # Fast common path: completed non-pipelined keep-alive request on an
    # active socket with default limits: one single state update.
    if tail == <<>> and p.leftover == <<>> and state.active and ctx.default_limits? and
         cover == 0 and want_read == 1 and phase not in [2, 5] and p.body == :done do
      {:continue,
       %{
         state
         | st: Step.take(next),
           buf: <<>>,
           cont_sent: false,
           req_at: nil,
           last_at: done_at,
           span: nil
       }}
    else
      # The response finished this request. A pipelined tail is a new one,
      # unless the server is already shutting down: then the tail is
      # discarded without starting a span, and the socket closes after
      # this response. A partial request (`req_at` set) is a different
      # case: `handle_shutdown/2` ends that span with `error: :shutdown`.
      state =
        if state.cont_sent,
          do: %{state | cont_sent: false, last_at: done_at},
          else: %{state | last_at: done_at}

      has_next? = tail != <<>> or p.leftover != <<>>

      cond do
        (has_next? or not state.active) and Shutdown.pending?() ->
          {:close, %{state | req_at: nil, span: nil}}

        phase in [2, 5] ->
          {:close, %{state | req_at: nil, span: nil}}

        Adapter.body_open?(p) ->
          {:close, %{state | req_at: nil, span: nil}}

        p.leftover != <<>> ->
          # A streamed body ended inside this read: the book is idle and
          # the leftover is the next request's first bytes.
          state = arm_request(%{state | st: Step.take(next)}, p.leftover)

          state.st
          |> book_step(@fact_bytes, state.buf, cfg)
          |> act(socket, state, true)

        true ->
          act(next, socket, arm_request(state, tail), true)
      end
    end
  end

  defp split_path("/"), do: []

  defp split_path(path) do
    for segment <- :binary.split(path, "/", [:global]), segment != "", do: segment
  end

  defp resolve_host_port(abs_host, host_val, ctx, state) do
    case abs_host || host_val do
      nil ->
        {ctx.sock_host, ctx.sock_port, state}

      v ->
        case state.host_cache do
          {^v, host, port} ->
            {host, port, state}

          _ ->
            {host, port} = parse_host_port(v, ctx.sock_port)
            {host, port, %{state | host_cache: {v, host, port}}}
        end
    end
  end

  defp build_conn(payload, views, headers, state) do
    ctx = state.ctx
    {host, port} = host_port(headers, views.abs_host, ctx)

    %Plug.Conn{
      adapter: {Adapter, payload},
      host: host,
      method: views.method,
      owner: self(),
      path_info: split_path(views.path),
      port: port,
      remote_ip: ctx.peer.address,
      query_string: views.query || "",
      req_headers: headers,
      request_path: views.path,
      scheme: ctx.scheme_atom
    }
  end

  defp host_port(headers, abs_host, ctx) do
    default = ctx.sock_port

    case abs_host do
      v when is_binary(v) ->
        parse_host_port(v, default)

      nil ->
        case List.keyfind(headers, "host", 0) do
          {_, v} -> parse_host_port(v, default)
          nil -> {ctx.sock_host, default}
        end
    end
  end

  defp parse_host_port("[" <> _ = v, default) do
    case :binary.split(v, "]:") do
      [h, p] -> {h <> "]", port(p, default)}
      [h] -> {h, default}
    end
  end

  defp parse_host_port(v, default) do
    case :binary.split(v, ":") do
      [h, p] -> {h, port(p, default)}
      [h] -> {h, default}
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

  defp flush_sent_once do
    receive do
      {:plug_conn, :sent} -> :ok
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
  defp note_request(%{req_at: at} = state, buf) when is_integer(at),
    do: %{state | buf: buf, last_at: :erlang.monotonic_time()}

  defp note_request(state, buf), do: arm_request(state, buf)

  defp arm_request(state, <<>>), do: %{state | buf: <<>>, span: nil, req_at: nil}

  defp arm_request(state, buf) do
    now = :erlang.monotonic_time()
    %{state | buf: buf, span: nil, req_at: now, last_at: now}
  end

  defp buffered_body({:cl, prefix, _rem}) when is_binary(prefix), do: byte_size(prefix)
  defp buffered_body(_body), do: 0

  defp version_of("HTTP/1.0"), do: :"HTTP/1.0"
  defp version_of(_version), do: :"HTTP/1.1"

  defp start_request(state, socket, extra) do
    measurements =
      if is_integer(state.req_at), do: %{monotonic_time: state.req_at}, else: %{}

    version = extra[:http_version] || version_of(request_version(state.buf))

    %{plug: state.ctx.plug, http_version: version}
    |> maybe_put(:conn, extra[:conn])
    |> maybe_put(:connection_telemetry_span_context, Telemetry.connection_context(socket))
    |> then(&Telemetry.start_span(:request, measurements, &1))
  end

  # End the open request span, or open-and-end one when the request
  # never reached the Plug. Nothing is emitted for an idle connection.
  # A connection that died inside `handle_connection`, before this
  # state existed, has no `:span` key. `terminate/2` must not raise
  # over the original error.
  defp finish_request(state, _socket, _extra) when not is_map_key(state, :span), do: state

  defp finish_request(%{span: nil, req_at: nil} = state, _socket, _extra), do: state

  defp finish_request(state, socket, extra) do
    {span, default_req} =
      case state.span do
        %Telemetry{} = span -> {span, Telemetry.req_bytes()}
        _ -> {start_request(state, socket, late_meta(state, extra)), 0}
      end

    meas = %{
      req_body_bytes: Map.get(extra, :req_bytes, default_req),
      resp_body_bytes: Map.get(extra, :resp_bytes, 0)
    }

    Telemetry.stop_span(span, meas, stop_meta(extra))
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
        headers = HTTP.headers(binary_part(buf, 0, hend), views.abs_host)

        ctx = state.ctx

        payload = %Adapter{
          socket: nil,
          cfg: ctx.cfg,
          req: %{hend: hend},
          peer: ctx.peer,
          sock: ctx.sock,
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
