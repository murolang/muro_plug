defmodule MuroPlug.H2.Session do
  @moduledoc false
  # An HTTP/2 connection inside the Thousand Island handler process.
  #
  # The handler process owns the socket and a `MuroPlug.H2.Connection`
  # (the pure protocol value). This module is the glue between the two:
  #
  #   * bytes from the socket go in, the bytes the connection queued are
  #     written, in the same turn;
  #   * a request event starts a `MuroPlug.H2.Worker` (linked), request
  #     body events are forwarded to it, a cancel stops it;
  #   * a worker's response write (`{:muro_h2, :send, ...}`) is applied to
  #     the connection, and the worker is answered once the frames are
  #     written (so a slow peer slows the worker that streams to it);
  #   * a worker's exit is told to the connection, which resets the
  #     stream if its response was not complete;
  #   * an idle timer closes a connection with no traffic and no open
  #     streams (and while draining on server shutdown, no running
  #     workers or open spans);
  #   * a supervisor `:shutdown` exit drains the connection via
  #     `Connection.drain/1`, finishing open streams, workers, and spans
  #     before closing (bounded by Thousand Island's `:shutdown_timeout`).

  alias MuroPlug.H2.{Connection, Worker}
  alias MuroPlug.{HTTP, Telemetry}
  alias ThousandIsland.Socket

  # See `MuroPlug.Hibernate`. False on OTP 27, where this loop must not
  # call `:erlang.hibernate/3`.
  @can_hibernate function_exported?(:erlang, :hibernate, 0)

  @max_batch 64
  @active_n 100

  defstruct [
    :conn,
    :socket,
    :plug,
    :scheme,
    :scheme_atom,
    :peer,
    :sock,
    :idle,
    :timer,
    :seen,
    :base_meta,
    # `{token, deadline_ms}` while a header block is incomplete on the
    # connection (`Connection.pending_header/1`), or `nil`.
    hdr_deadline: nil,
    compress: nil,
    # Milliseconds an idle connection (no open stream) waits with no
    # message before hibernating; `:infinity` disables it.
    hibernate_after: :infinity,
    # When true, a peer RST_STREAM does not stop the Plug. Writes after
    # the reset are discarded. Default false: the Plug is stopped.
    finish_on_rst: false,
    auth_cache: nil,
    workers: %{},
    sids: %{},
    # `%{sid => {span, req_octets, resp_octets, pending_async, stop_report}}`.
    # `resp_octets` is response body DATA the session has written.
    # `stop_report` is nil, `{:wait, pid, ref, conn, bytes, err}` while
    # the worker is blocked on the emit reply, or `{:defer, conn, bytes, err}`
    # after the worker was told to exit without emitting. The worker emits
    # `:start` and, normally, the one ending. The session emits the ending
    # when the worker was stopped halfway or an async write outlived it.
    spans: %{},
    # `%{pid => {event, span, measurements, metadata}}` for a worker that
    # was told to emit and has not confirmed it yet. An exit takes the
    # claim if the worker died first.
    closing: %{}
  ]

  @type t :: %__MODULE__{}

  @doc """
  Run an HTTP/2 connection in a dedicated receive loop with `{active, N}`
  reads and `:sys` support, returning `{:close, session}` or
  `{:error, reason, session}` for `ThousandIsland.Handler`.
  """
  @spec serve(Socket.t(), map(), binary()) :: {:close, t()} | {:error, term(), t()}
  def serve(socket, opts, data) do
    if socket.read_timer do
      _ = Process.cancel_timer(socket.read_timer)
    end

    case start(socket, opts, data) do
      {:close, session} ->
        {:close, session}

      {:continue, session} ->
        case Socket.setopts(socket, active: @active_n) do
          :ok ->
            tags =
              if Socket.secure?(socket),
                do: {:ssl, :ssl_closed, :ssl_error, :ssl_passive},
                else: {:tcp, :tcp_closed, :tcp_error, :tcp_passive}

            loop(socket, session, parent_pid(), socket.socket, tags)

          {:error, _} ->
            {:close, session}
        end
    end
  end

  defp parent_pid do
    case Process.get(:"$ancestors") do
      [pid | _] when is_pid(pid) -> pid
      [name | _] when is_atom(name) -> Process.whereis(name)
      _ -> nil
    end
  end

  defp loop(
         socket,
         %__MODULE__{} = s,
         parent,
         raw,
         tags
       ) do
    # An idle connection with no open stream hibernates once no message
    # has arrived for `hibernate_after` ms. `hibernate_h2/5` calls
    # `:erlang.hibernate/0`, which keeps this stack, so
    # `{:close, session}` and `{:error, reason, session}` still reach
    # Thousand Island, which runs `terminate/1`. On OTP 27 the plain
    # receive is kept.
    hib = s.hibernate_after

    if @can_hibernate and hib != :infinity and quiet?(s) and
         Connection.pending_header(s.conn) == nil do
      receive do
        msg ->
          loop_message(msg, socket, s, parent, raw, tags)
      after
        hib ->
          hibernate_h2(socket, s, parent, raw, tags)
      end
    else
      receive do
        msg ->
          loop_message(msg, socket, s, parent, raw, tags)
      end
    end
  end

  # The call in `loop/5` is compiled on OTP 27 too, so this clause
  # exists on every OTP and is reached only when `@can_hibernate` is
  # true. OTP 27 has no `:erlang.hibernate/0`. `apply/3` keeps that
  # missing BIF out of this build. The loop never calls it there.
  if @can_hibernate do
    # Suspended here, `process_info` reports this function. The call is
    # not a tail call, so the frames under `loop/5` stay in place.
    defp hibernate_h2(socket, s, parent, raw, tags) do
      :erlang.hibernate()
      loop(socket, s, parent, raw, tags)
    end
  else
    defp hibernate_h2(socket, s, parent, raw, tags) do
      apply(:erlang, :hibernate, [])
      loop(socket, s, parent, raw, tags)
    end
  end

  defp loop_message(
         msg,
         socket,
         %__MODULE__{} = s,
         parent,
         raw,
         {data_tag, closed_tag, error_tag, passive_tag} = tags
       ) do
    case msg do
      {^data_tag, ^raw, data} ->
        case flush(socket, %{s | conn: Connection.input(s.conn, data), seen: now()}) do
          {:continue, s} -> loop(socket, s, parent, raw, tags)
          {:close, s} -> {:close, s}
        end

      {:muro_h2, :send_async, sid, headers, data} ->
        s = s |> apply_send_async(sid, headers, data) |> drain_batch(@max_batch)

        case flush(socket, s) do
          {:continue, s} -> loop(socket, s, parent, raw, tags)
          {:close, s} -> {:close, s}
        end

      {:muro_h2, :span_stop, pid, sid, resp_conn, resp_bytes, err, ref} ->
        s = apply_span_stop(s, pid, sid, resp_conn, resp_bytes, err, ref)

        if s.conn.out == [] and s.conn.events == [] and not Connection.closing?(s.conn) do
          loop(socket, settle_waits(s), parent, raw, tags)
        else
          case flush(socket, s) do
            {:continue, s} -> loop(socket, s, parent, raw, tags)
            {:close, s} -> {:close, s}
          end
        end

      {:muro_h2, :send, from, sid, headers, data} ->
        s =
          %{s | conn: Connection.respond(s.conn, sid, headers, data, from)}
          |> drain_batch(@max_batch)

        case flush(socket, s) do
          {:continue, s} -> loop(socket, s, parent, raw, tags)
          {:close, s} -> {:close, s}
        end

      {:muro_h2, :consumed, sid, n} ->
        s = %{s | conn: Connection.consumed(s.conn, sid, n)} |> drain_batch(@max_batch)

        case flush(socket, s) do
          {:continue, s} -> loop(socket, s, parent, raw, tags)
          {:close, s} -> {:close, s}
        end

      {^passive_tag, ^raw} ->
        case Socket.setopts(socket, active: @active_n) do
          :ok -> loop(socket, s, parent, raw, tags)
          {:error, _} -> {:close, s}
        end

      {^closed_tag, ^raw} ->
        {:close, s}

      {^error_tag, ^raw, reason} ->
        {:error, reason, s}

      {:EXIT, ^parent, :shutdown} when parent != nil ->
        case flush(socket, %{s | conn: Connection.drain(s.conn)}) do
          {:continue, s} -> loop(socket, s, parent, raw, tags)
          {:close, s} -> {:close, s}
        end

      {:EXIT, ^parent, reason} when parent != nil ->
        {:error, reason, s}

      {:system, from, request} ->
        :sys.handle_system_msg(request, from, parent, __MODULE__, [], {socket, s, raw, tags})

      msg ->
        case handle_info(msg, socket, s) do
          {:noreply, s} -> loop(socket, s, parent, raw, tags)
          {:close, s} -> {:close, s}
        end
    end
  end

  @doc false
  def system_continue(parent, _debug, {socket, s, raw, tags}),
    do: loop(socket, s, parent, raw, tags)

  @doc false
  def system_terminate(reason, _parent, _debug, {socket, s, _raw, _tags}) do
    terminate(s)
    _ = Socket.close(socket)
    exit(reason)
  end

  @doc false
  def system_code_change(misc, _module, _old_vsn, _extra), do: {:ok, misc}

  @doc false
  def system_get_state({socket, s, _raw, _tags}), do: {:ok, {socket, s}}

  @doc false
  def system_replace_state(fun, {socket, s, raw, tags}) do
    {new_socket, new_s} = fun.({socket, s})
    {:ok, {new_socket, new_s}, {new_socket, new_s, raw, tags}}
  end

  @doc "A session for a connection whose first bytes (if any) are `data`."
  @spec start(Socket.t(), map(), binary()) :: {:continue | :close, t()}
  def start(socket, opts, data) do
    base_meta =
      case Telemetry.connection_context(socket) do
        nil -> %{plug: opts.plug, http_version: :"HTTP/2"}
        ctx -> %{plug: opts.plug, http_version: :"HTTP/2", connection_telemetry_span_context: ctx}
      end

    scheme_atom =
      case opts.scheme do
        "https" -> :https
        "http" -> :http
        other when is_binary(other) -> String.to_atom(other)
        other when is_atom(other) -> other
      end

    {finish_on_rst, http2} = Map.pop(Map.new(opts.http2), :finish_on_rst, false)
    cfg = Map.merge(%{idle: opts.idle_timeout}, http2)
    now_ms = now()

    session = %__MODULE__{
      conn: Connection.new(Map.drop(cfg, [:idle])),
      socket: socket,
      plug: opts.plug,
      scheme: opts.scheme,
      scheme_atom: scheme_atom,
      peer: opts.peer,
      sock: opts.sock,
      idle: cfg.idle,
      seen: now_ms,
      base_meta: base_meta,
      compress: Map.get(opts, :compress),
      hibernate_after: Map.get(opts, :hibernate_after, :infinity),
      finish_on_rst: finish_on_rst
    }

    session = arm(session, now_ms)

    case flush(socket, session) do
      {:continue, session} when data != <<>> -> handle_data(data, socket, session)
      other -> other
    end
  end

  @doc """
  Reject an invalid or incomplete cleartext preface: write the server's
  initial SETTINGS and a GOAWAY PROTOCOL_ERROR frame.
  """
  @spec reject_preface(Socket.t(), map()) :: :ok
  def reject_preface(socket, opts) do
    {out, _conn} =
      opts.http2
      |> Connection.new()
      |> Connection.preface_error()
      |> Connection.take_out()

    _ = Socket.send(socket, out)
    :ok
  end

  @doc "Bytes from the socket."
  @spec handle_data(binary(), Socket.t(), t()) :: {:continue | :close, t()}
  def handle_data(data, socket, %__MODULE__{} = s) do
    flush(socket, %{s | conn: Connection.input(s.conn, data), seen: now()})
  end

  @doc "A process message: a worker's call, a worker's exit, or the idle timer."
  @spec handle_info(term(), Socket.t(), t()) :: {:noreply | :close, t()}
  def handle_info({:muro_h2, :send_async, sid, headers, data}, socket, s) do
    s = s |> apply_send_async(sid, headers, data) |> drain_batch(@max_batch)
    noreply(socket, s)
  end

  def handle_info({:muro_h2, :send, from, sid, headers, data}, socket, s) do
    s =
      %{s | conn: Connection.respond(s.conn, sid, headers, data, from)} |> drain_batch(@max_batch)

    noreply(socket, s)
  end

  def handle_info({:muro_h2, :consumed, sid, n}, socket, s) do
    s = %{s | conn: Connection.consumed(s.conn, sid, n)} |> drain_batch(@max_batch)
    noreply(socket, s)
  end

  def handle_info({:muro_h2, :reset, sid, code}, socket, s) do
    # A Plug that raises after the response has started emits
    # `:exception` and then this reset. Absorb a report that is already
    # queued so the reset's cancel cannot end the span as `:stop`.
    s = absorb_span_for(s, sid)
    noreply(socket, %{s | conn: Connection.reset(s.conn, sid, code)})
  end

  def handle_info({:muro_h2, :span_stop, pid, sid, conn, resp_bytes, err, ref}, socket, s) do
    s = apply_span_stop(s, pid, sid, conn, resp_bytes, err, ref)

    if s.conn.out == [] and s.conn.events == [] and not Connection.closing?(s.conn),
      do: {:noreply, settle_waits(s)},
      else: noreply(socket, s)
  end

  def handle_info(
        {:muro_h2, :span_exception, pid, sid, kind, reason, stack, conn, ref},
        socket,
        s
      ) do
    s = apply_span_exception(s, pid, sid, kind, reason, stack, conn, ref)

    if s.conn.out == [] and s.conn.events == [] and not Connection.closing?(s.conn),
      do: {:noreply, s},
      else: noreply(socket, s)
  end

  def handle_info({:muro_h2, :span_emitted, pid, _sid}, _socket, s) do
    {:noreply, %{s | closing: Map.delete(s.closing, pid)}}
  end

  def handle_info({:EXIT, pid, reason}, socket, s) do
    s = finish_closing(s, pid)

    case Map.pop(s.sids, pid) do
      {nil, _} ->
        {:noreply, s}

      {sid, sids} ->
        s = %{s | sids: sids, workers: Map.delete(s.workers, sid)}

        # A stop or exception already queued ends the span. An exit with
        # the span still stored means the worker was killed or crashed
        # without reporting. If it never emitted `:start`, this process
        # emits `:start` and then the ending.
        s =
          if is_map_key(s.spans, sid) do
            s |> absorb_span_for(sid) |> finish_span_sid(sid, exit_ending(reason))
          else
            s
          end

        noreply(socket, %{s | conn: Connection.worker_exit(s.conn, sid, reason)})
    end
  end

  def handle_info({:muro_h2_idle, ref}, socket, %__MODULE__{timer: {_, ref}} = s) do
    now_ms = now()

    cond do
      header_expired?(s, now_ms) ->
        socket |> flush(%{s | timer: nil, conn: Connection.shutdown(s.conn)}) |> as_info()

      quiet?(s) and now_ms - s.seen >= s.idle ->
        socket |> flush(%{s | timer: nil, conn: Connection.shutdown(s.conn)}) |> as_info()

      true ->
        {:noreply, arm(%{s | timer: nil}, now_ms)}
    end
  end

  def handle_info(_other, _socket, s), do: {:noreply, s}

  @doc "The connection is over: end any open request span, then stop the workers."
  @spec terminate(t()) :: :ok
  def terminate(%__MODULE__{workers: workers} = s) do
    # Take every claim before the workers are killed. A worker blocked
    # on the emit reply then loses the claim and does not emit again.
    _ = s |> absorb_all_spans() |> close_open_spans()
    for {_sid, pid} <- workers, do: Process.exit(pid, {:shutdown, :closed})
    :ok
  end

  defp noreply(socket, s), do: socket |> flush(s) |> as_info()

  defp as_info({:continue, s}), do: {:noreply, s}
  defp as_info({:close, s}), do: {:close, s}

  ## Batching queued worker writes before flushing the socket

  defp drain_batch(s, 0), do: s

  defp drain_batch(%__MODULE__{conn: conn} = s, n) do
    if conn.out_size >= conn.cfg.out_pause or Connection.closing?(conn) do
      s
    else
      case Process.info(self(), :message_queue_len) do
        {:message_queue_len, 0} ->
          s

        _ ->
          receive do
            {:muro_h2, :send_async, sid, headers, data} ->
              drain_batch(apply_send_async(s, sid, headers, data), n - 1)

            {:muro_h2, :send, from, sid, headers, data} ->
              drain_batch(
                %{s | conn: Connection.respond(s.conn, sid, headers, data, from)},
                n - 1
              )

            {:muro_h2, :consumed, sid, bytes} ->
              drain_batch(%{s | conn: Connection.consumed(s.conn, sid, bytes)}, n - 1)

            {:muro_h2, :span_stop, pid, sid, conn_val, resp_bytes, err, ref} ->
              drain_batch(
                apply_span_stop(s, pid, sid, conn_val, resp_bytes, err, ref),
                n - 1
              )
          after
            0 -> s
          end
      end
    end
  end

  defp apply_send_async(s, sid, headers, data) do
    spans =
      case s.spans do
        %{^sid => {span, req, resp, pending, stop_report}} ->
          Map.put(s.spans, sid, {span, req, resp, pending + 1, stop_report})

        _ ->
          s.spans
      end

    %{s | spans: spans, conn: Connection.respond(s.conn, sid, headers, data, {:async, sid})}
  end

  defp apply_span_stop(s, pid, sid, resp_conn, resp_bytes, err, ref) do
    workers = Map.delete(s.workers, sid)
    sids = Map.delete(s.sids, pid)

    conn =
      if is_map_key(s.conn.streams, sid),
        do: Connection.worker_done(s.conn, sid),
        else: s.conn

    s = %{s | workers: workers, sids: sids, conn: conn}

    case s.spans do
      %{^sid => {span, req, resp, 0, _}} ->
        reply_emit_stop(s, pid, sid, ref, span, req, resp, resp_conn, resp_bytes, err)

      %{^sid => {span, req, resp, pending, _}} ->
        report = {:wait, pid, ref, resp_conn, resp_bytes, err}

        %{
          s
          | spans: Map.put(s.spans, sid, {span, req, resp, pending, report})
        }

      _ ->
        send(pid, {:muro_h2_span, ref, :defer})
        s
    end
  end

  defp apply_span_exception(s, pid, sid, kind, reason, stack, resp_conn, ref) do
    case Map.pop(s.spans, sid) do
      {nil, _} ->
        send(pid, {:muro_h2_span, ref, :defer})
        s

      {{span, req, resp, _pending, _report}, spans} ->
        meas = %{req_body_bytes: req, resp_body_bytes: resp}
        meta = exception_meta(span, kind, reason, stack, resp_conn)
        send(pid, {:muro_h2_span, ref, {:emit, meas, meta}})
        closing = Map.put(s.closing, pid, {:exception, span, meas, meta})
        %{s | spans: spans, closing: closing}
    end
  end

  ## Writing what the connection owes

  # Write the queue, answer the workers waiting on it, act on events, and
  # go again if the connection stopped for a full queue.
  defp flush(socket, %__MODULE__{} = s) do
    {events, out, resp_out, conn} = Connection.take_all(s.conn)
    {replies, s} = apply_events(events, [], %{s | conn: conn})

    # Every queued frame has at least its 9-octet header, so an empty
    # queue is the only empty write. Body octets count only after that
    # write succeeds, and before the workers waiting on it resume.
    wrote = out != []
    result = if wrote, do: Socket.send(socket, out), else: :ok
    s = if result == :ok and resp_out != [], do: note_resp(s, resp_out), else: s
    s = if replies != [], do: deliver_replies(replies, result, s), else: s

    cond do
      result != :ok ->
        {:close, s}

      Connection.paused?(s.conn) ->
        flush(socket, %{s | conn: Connection.resume(s.conn), seen: now()})

      true ->
        s = if wrote, do: %{s | seen: now()}, else: s

        # Events the workers' calls produced while this turn ran are
        # picked up on the next message; only a drained connection that
        # is closing ends here.
        if Connection.closing?(s.conn) and drained?(s) do
          linger(socket)
          {:close, s}
        else
          more(socket, s)
        end
    end
  end

  # Closing a socket that still has unread data resets the connection,
  # and a reset can discard the GOAWAY (or a response) the peer has not
  # read yet. That also happens after a GOAWAY the peer sent, when it
  # sent a frame behind it (RFC 9113 6.8 allows that). So whenever the
  # connection ends here, the write side is shut, and what the peer is
  # still sending is read for a moment (at most half a second) before
  # the close.
  defp linger(socket) do
    _ = Socket.setopts(socket, active: false)
    _ = Socket.shutdown(socket, :write)
    linger_read(socket, 5)
  end

  defp linger_read(_socket, 0), do: :ok

  defp linger_read(socket, n) do
    case Socket.recv(socket, 0, 100) do
      {:ok, _} -> linger_read(socket, n - 1)
      {:error, _} -> :ok
    end
  end

  # Any server-initiated GOAWAY (a connection error or an idle/header
  # timeout) ends the connection at once; a graceful drain or peer
  # GOAWAY waits until the session is quiet.
  defp drained?(%__MODULE__{conn: conn} = s), do: conn.goaway != nil or quiet?(s)

  # Outside server shutdown, a connection is quiet once no streams are
  # open (a Plug lingering after sending its response cannot hold an idle
  # or peer-GOAWAY connection open indefinitely). While draining on server
  # shutdown (bounded by `:shutdown_timeout`), also wait for open stream
  # workers and telemetry spans to finish cleanly.
  defp quiet?(%__MODULE__{conn: conn, workers: workers, spans: spans, closing: closing}) do
    if Connection.draining?(conn) do
      Connection.active(conn) == 0 and map_size(workers) == 0 and map_size(spans) == 0 and
        map_size(closing) == 0
    else
      Connection.active(conn) == 0
    end
  end

  # Take what the last step produced: nothing in the queue or the events
  # means the turn is done.
  defp more(socket, s) do
    if s.conn.events == [] and s.conn.out == [],
      do: {:continue, s |> sync_header_deadline() |> settle_waits()},
      else: flush(socket, s)
  end

  # Act on every event but the replies, in order; the replies wait for
  # the write and come back oldest first.
  defp apply_events([], [], s), do: {[], s}
  defp apply_events([], [single], s), do: {[single], s}
  defp apply_events([], replies, s), do: {:lists.reverse(replies), s}

  defp apply_events([{:reply, _, _} = r | rest], replies, s),
    do: apply_events(rest, [r | replies], s)

  defp apply_events([ev | rest], replies, s), do: apply_events(rest, replies, event(ev, s))

  defp deliver_replies([], _result, s), do: s

  defp deliver_replies([{:reply, {:async, sid}, _answer} | rest], :ok, s) do
    s =
      case s.spans do
        %{^sid => {span, req, resp, 1, {:wait, pid, ref, resp_conn, resp_bytes, err}}} ->
          reply_emit_stop(s, pid, sid, ref, span, req, resp, resp_conn, resp_bytes, err)

        %{^sid => {span, req, resp, 1, {:defer, resp_conn, resp_bytes, err}}} ->
          emit_stop_tuple(span, req, resp, resp_conn, resp_bytes, err)
          %{s | spans: Map.delete(s.spans, sid)}

        %{^sid => {span, req, resp, pending, stop_report}} when pending > 0 ->
          %{
            s
            | spans: Map.put(s.spans, sid, {span, req, resp, pending - 1, stop_report})
          }

        _ ->
          s
      end

    deliver_replies(rest, :ok, s)
  end

  defp deliver_replies([{:reply, {:async, _sid}, _answer} | rest], result, s),
    do: deliver_replies(rest, result, s)

  defp deliver_replies([{:reply, {pid, ref}, answer} | rest], result, s) do
    send(pid, {ref, if(result == :ok, do: answer, else: {:error, :closed})})
    deliver_replies(rest, result, s)
  end

  defp event({:request, req}, s) do
    {host, port, s} = resolve_host_port(s, req.authority)
    {date_sec, date} = HTTP.date_with_second()
    {mod, plug_opts} = s.plug
    sid = req.sid

    conn0 =
      Worker.open(
        req,
        self(),
        s.socket,
        s.peer,
        s.sock,
        s.scheme_atom,
        host,
        port,
        date_sec,
        date,
        s.compress
      )

    # The worker emits `:start` before the Plug. `start_time` is this
    # moment: the HEADERS block is complete and the Plug is about to
    # run. HTTP/1 backdates to the first accepted byte; HTTP/2 does not.
    span = Telemetry.prepare_request_span(Map.put(s.base_meta, :conn, conn0))
    pid = :erlang.spawn_link(Worker, :run, [conn0, mod, plug_opts, self(), sid, span])
    span = Telemetry.put_conn_owner(span, pid)

    %{
      s
      | workers: Map.put(s.workers, sid, pid),
        sids: Map.put(s.sids, pid, sid),
        spans: Map.put(s.spans, sid, {span, 0, 0, 0, nil})
    }
  end

  # CONNECT, which the connection answers with 501 and no worker.
  defp event({:rejected, _sid, status}, s) do
    span = Telemetry.start_span(:request, %{}, s.base_meta)

    Telemetry.stop_span(span, %{req_body_bytes: 0, resp_body_bytes: 0}, %{
      status: status,
      error: {:protocol, status}
    })

    s
  end

  defp event({:body, sid, msg}, s) do
    case Map.get(s.workers, sid) do
      pid when is_pid(pid) ->
        send(pid, {:muro_h2_body, sid, msg})
        count_req(s, sid, msg)

      _ ->
        s
    end
  end

  defp event({:cancel, sid}, s) do
    case Map.get(s.workers, sid) do
      pid when is_pid(pid) ->
        # A report already queued ends the span before this exit can.
        s = if is_map_key(s.spans, sid), do: absorb_span_for(s, sid), else: s

        if s.finish_on_rst do
          # The Plug keeps running. A blocked body read wakes with the
          # same error as a disconnect. Later writes see `rst_sent` and
          # are discarded. The worker emits the span itself.
          send(pid, {:muro_h2_body, sid, {:error, :reset}})
          s
        else
          Process.exit(pid, {:shutdown, :stream_reset})
          s
        end

      nil ->
        case s.spans do
          %{^sid => {_span, _req, _resp, pending, stop_report}}
          when pending > 0 or stop_report != nil ->
            # An async response's write and stop report are still being
            # flushed; `deliver_replies/3` ends the span after `note_resp/2`.
            s

          _ ->
            finish_span_sid(s, sid, {:stop, nil, 0, :closed})
        end
    end
  end

  defp resolve_host_port(%__MODULE__{auth_cache: {auth, host, port}} = s, auth),
    do: {host, port, s}

  defp resolve_host_port(s, auth) do
    {host, port} = Worker.host_port(auth, s.sock)
    {host, port, %{s | auth_cache: {auth, host, port}}}
  end

  defp count_req(s, sid, {:data, data}) when is_binary(data) do
    case s.spans do
      %{^sid => {span, req, resp, pending, stop_report}} ->
        %{
          s
          | spans:
              Map.put(s.spans, sid, {span, req + byte_size(data), resp, pending, stop_report})
        }

      _ ->
        s
    end
  end

  defp count_req(s, _sid, _msg), do: s

  # `resp_out` is what `Socket.send/2` just wrote. Attribute each DATA
  # payload to the stream's open span. A stream with no span (already
  # ended, or never started) keeps the write and drops the tally.
  defp note_resp(s, []), do: s

  defp note_resp(s, [{sid, n} | rest]) when is_integer(n) and n > 0 do
    s =
      case s.spans do
        %{^sid => {span, req, resp, pending, stop_report}} ->
          %{s | spans: Map.put(s.spans, sid, {span, req, resp + n, pending, stop_report})}

        _ ->
          s
      end

    note_resp(s, rest)
  end

  defp note_resp(s, [_other | rest]), do: note_resp(s, rest)

  defp finish_span_sid(s, sid, ending) do
    case Map.pop(s.spans, sid) do
      {nil, _} ->
        s

      {{span, req, resp, _pending, _stop_report}, spans} ->
        emit_ending(span, req, resp, ending)
        %{s | spans: spans}
    end
  end

  # `resp` is DATA payload `Socket.send/2` has written. A worker
  # tally can be smaller: `send_one/2` may write some DATA for a job and
  # `fail_job/3` then answer `{:error, :closed}` for the rest without
  # cancelling the worker, so the worker never counts those octets.
  # Once any DATA has been written, that session total is what `:stop`
  # and `:exception` report. Otherwise the worker's tally stands.
  defp emit_ending(span, req, resp, {:stop, resp_conn, resp_bytes, err}),
    do: emit_stop_tuple(span, req, resp, resp_conn, resp_bytes, err)

  defp emit_ending(span, req, resp, {:exception, kind, reason, stack, resp_conn}) do
    # The open flag lives in the worker. This process ends the span
    # through the shared claim, and emits `:start` first if the worker
    # never did.
    Telemetry.claim_start(span)

    Telemetry.claim_end(
      span,
      :exception,
      %{req_body_bytes: req, resp_body_bytes: resp},
      exception_meta(span, kind, reason, stack, resp_conn)
    )
  end

  defp emit_stop_tuple(span, req, resp, resp_conn, resp_bytes, err) do
    {meas, meta} = stop_payload(span, req, resp, resp_conn, resp_bytes, err)
    Telemetry.claim_start(span)
    Telemetry.claim_end(span, :stop, meas, meta)
  end

  defp stop_payload(span, req, resp, resp_conn, resp_bytes, err) do
    bytes = if resp > 0, do: resp, else: resp_bytes

    meta =
      span.metadata
      |> put_conn(resp_conn)
      |> put_status(resp_conn)
      |> put_error(err)

    {%{req_body_bytes: req, resp_body_bytes: bytes}, meta}
  end

  defp exception_meta(span, kind, reason, stack, resp_conn) do
    span.metadata
    |> Map.merge(%{kind: kind, exception: reason, stacktrace: stack})
    |> put_conn(resp_conn)
  end

  # Tell the worker to emit `:stop`, and remember the payload until it
  # does or dies. The worker's copy of the span carries the same claim.
  defp reply_emit_stop(s, pid, sid, ref, span, req, resp, resp_conn, resp_bytes, err) do
    {meas, meta} = stop_payload(span, req, resp, resp_conn, resp_bytes, err)
    send(pid, {:muro_h2_span, ref, {:emit, meas, meta}})
    closing = Map.put(s.closing, pid, {:stop, span, meas, meta})
    %{s | spans: Map.delete(s.spans, sid), closing: closing}
  end

  # A worker is still blocked on `:emit` and the async write did not
  # finish in this turn. Let it exit. The session emits later, when the
  # write completes, so the byte count is the octets actually written.
  defp settle_waits(%{spans: spans} = s) do
    Enum.reduce(spans, s, fn
      {sid, {span, req, resp, 0, {:wait, pid, ref, resp_conn, resp_bytes, err}}}, s ->
        reply_emit_stop(s, pid, sid, ref, span, req, resp, resp_conn, resp_bytes, err)

      {sid, {span, req, resp, pending, {:wait, pid, ref, resp_conn, resp_bytes, err}}}, s
      when pending > 0 ->
        send(pid, {:muro_h2_span, ref, :defer})
        report = {:defer, resp_conn, resp_bytes, err}
        put_span(s, sid, {span, req, resp, pending, report})

      _, s ->
        s
    end)
  end

  defp put_span(s, sid, entry), do: %{s | spans: Map.put(s.spans, sid, entry)}

  defp finish_closing(s, pid) do
    case Map.pop(s.closing, pid) do
      {nil, _} ->
        s

      {{event, span, meas, meta}, closing} ->
        Telemetry.claim_end(span, event, meas, meta)
        %{s | closing: closing}
    end
  end

  defp put_conn(meta, %Plug.Conn{} = conn), do: Map.put(meta, :conn, conn)
  defp put_conn(meta, _), do: meta

  defp put_status(meta, %Plug.Conn{status: status}) when is_integer(status),
    do: Map.put(meta, :status, status)

  defp put_status(meta, _), do: meta

  defp put_error(meta, nil), do: meta
  defp put_error(meta, error), do: Map.put(meta, :error, error)

  # `:normal` with the span still stored did not report. End it as a
  # stop so the span cannot stay open. A shutdown kill is the stream
  # or the connection ending. Anything else is a crash.
  defp exit_ending(:normal), do: {:stop, nil, 0, nil}
  defp exit_ending(:shutdown), do: {:stop, nil, 0, :closed}
  defp exit_ending({:shutdown, _}), do: {:stop, nil, 0, :closed}
  defp exit_ending(reason), do: {:exception, :exit, reason, [], nil}

  defp absorb_span_for(s, sid) do
    receive do
      {:muro_h2, :span_stop, pid, ^sid, conn, resp_bytes, err, ref} ->
        send(pid, {:muro_h2_span, ref, :defer})
        s |> finish_span_sid(sid, {:stop, conn, resp_bytes, err}) |> absorb_span_for(sid)

      {:muro_h2, :span_exception, pid, ^sid, kind, reason, stack, conn, ref} ->
        send(pid, {:muro_h2_span, ref, :defer})

        s
        |> finish_span_sid(sid, {:exception, kind, reason, stack, conn})
        |> absorb_span_for(sid)

      {:muro_h2, :span_emitted, pid, ^sid} ->
        absorb_span_for(%{s | closing: Map.delete(s.closing, pid)}, sid)
    after
      0 -> s
    end
  end

  defp absorb_all_spans(s) do
    receive do
      {:muro_h2, :span_stop, pid, sid, conn, resp_bytes, err, ref} ->
        send(pid, {:muro_h2_span, ref, :defer})
        s |> finish_span_sid(sid, {:stop, conn, resp_bytes, err}) |> absorb_all_spans()

      {:muro_h2, :span_exception, pid, sid, kind, reason, stack, conn, ref} ->
        send(pid, {:muro_h2_span, ref, :defer})

        s
        |> finish_span_sid(sid, {:exception, kind, reason, stack, conn})
        |> absorb_all_spans()

      {:muro_h2, :span_emitted, pid, _sid} ->
        absorb_all_spans(%{s | closing: Map.delete(s.closing, pid)})
    after
      0 -> s
    end
  end

  defp close_open_spans(%{spans: spans, closing: closing} = s) do
    Enum.each(spans, fn {_sid, {span, req, resp, _pending, _stop_report}} ->
      Telemetry.claim_start(span)

      Telemetry.claim_end(
        span,
        :stop,
        %{req_body_bytes: req, resp_body_bytes: resp},
        Map.put(span.metadata, :error, :closed)
      )
    end)

    Enum.each(closing, fn {_pid, {event, span, meas, meta}} ->
      Telemetry.claim_end(span, event, meas, meta)
    end)

    %{s | spans: %{}, closing: %{}}
  end

  ## The idle timer and header-completion deadline

  defp sync_header_deadline(%__MODULE__{idle: :infinity} = s), do: s

  defp sync_header_deadline(%__MODULE__{conn: %{expect: 0, inb: <<>>}, hdr_deadline: nil} = s),
    do: s

  defp sync_header_deadline(%__MODULE__{conn: conn, hdr_deadline: cur, idle: idle} = s) do
    case Connection.pending_header(conn) do
      nil ->
        if cur == nil, do: s, else: %{s | hdr_deadline: nil}

      token ->
        case cur do
          {^token, _deadline} -> s
          _ -> %{s | hdr_deadline: {token, s.seen + idle}}
        end
    end
  end

  defp header_expired?(%__MODULE__{hdr_deadline: {_token, deadline}}, now_ms),
    do: now_ms >= deadline

  defp header_expired?(_s, _now_ms), do: false

  defp arm(%__MODULE__{idle: :infinity} = s, _at), do: s

  defp arm(%__MODULE__{} = s, at) do
    ref = make_ref()

    left =
      case s.hdr_deadline do
        {_token, deadline} ->
          hdr_left = max(deadline - at, 0)

          if quiet?(s),
            do: min(hdr_left, max(s.idle - (at - s.seen), 0)),
            else: hdr_left

        nil ->
          if quiet?(s),
            do: max(s.idle - (at - s.seen), 0),
            else: max(s.idle, 1)
      end

    %{s | timer: {Process.send_after(self(), {:muro_h2_idle, ref}, left), ref}}
  end

  defp now, do: System.monotonic_time(:millisecond)
end
