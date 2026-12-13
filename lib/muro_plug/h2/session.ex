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
  #   * an idle timer closes a connection with no traffic and no streams.

  alias MuroPlug.H2.{Connection, Worker}
  alias MuroPlug.Telemetry
  alias ThousandIsland.Socket

  defstruct [
    :conn,
    :socket,
    :plug,
    :scheme,
    :peer,
    :sock,
    :idle,
    :timer,
    :seen,
    workers: %{},
    sids: %{},
    # `%{pid => %{span: span, req: octets, resp: octets}}`. `resp` is
    # response body DATA the session has written. The session emits the
    # request span's one ending. The worker only reports a normal stop.
    spans: %{}
  ]

  @type t :: %__MODULE__{}

  @doc "A session for a connection whose first bytes (if any) are `data`."
  @spec start(Socket.t(), map(), binary()) :: {:continue | :close, t()}
  def start(socket, opts, data) do
    cfg = Map.merge(%{idle: opts.idle_timeout}, Map.new(opts.http2))

    session = %__MODULE__{
      conn: Connection.new(Map.drop(cfg, [:idle])),
      socket: socket,
      plug: opts.plug,
      scheme: opts.scheme,
      peer: opts.peer,
      sock: opts.sock,
      idle: cfg.idle,
      seen: now()
    }

    session = arm(session)

    case flush(socket, session) do
      {:continue, session} when data != <<>> -> handle_data(data, socket, session)
      other -> other
    end
  end

  @doc "Bytes from the socket."
  @spec handle_data(binary(), Socket.t(), t()) :: {:continue | :close, t()}
  def handle_data(data, socket, %__MODULE__{} = s) do
    flush(socket, %{s | conn: Connection.input(s.conn, data), seen: now()})
  end

  @doc "A process message: a worker's call, a worker's exit, or the idle timer."
  @spec handle_info(term(), Socket.t(), t()) :: {:noreply | :close, t()}
  def handle_info({:muro_h2, :send, from, sid, headers, data}, socket, s),
    do: noreply(socket, %{s | conn: Connection.respond(s.conn, sid, headers, data, from)})

  def handle_info({:muro_h2, :consumed, sid, n}, socket, s),
    do: noreply(socket, %{s | conn: Connection.consumed(s.conn, sid, n)})

  def handle_info({:muro_h2, :reset, sid, code}, socket, s) do
    # A Plug that raises after the response has started sends
    # `:span_exception` and then this reset. Apply the exception before
    # the reset's cancel exits the worker, or that exit ends the span
    # as `:stop` with `error: :closed`.
    s = absorb_span_reports(s)
    noreply(socket, %{s | conn: Connection.reset(s.conn, sid, code)})
  end

  def handle_info({:muro_h2, :span_stop, pid, report}, _socket, s),
    do: {:noreply, finish_span(s, pid, {:stop, report})}

  def handle_info({:muro_h2, :span_exception, pid, kind, reason, stack, meta}, _socket, s),
    do: {:noreply, finish_span(s, pid, {:exception, kind, reason, stack, meta})}

  def handle_info({:EXIT, pid, reason}, socket, s) do
    # A stop or exception already queued ends the span. An exit with
    # the span still stored means the worker was killed or crashed
    # without reporting.
    s = s |> absorb_span_reports() |> finish_span(pid, exit_ending(reason))

    case Map.pop(s.sids, pid) do
      {nil, _} ->
        {:noreply, s}

      {sid, sids} ->
        s = %{s | sids: sids, workers: Map.delete(s.workers, sid)}
        noreply(socket, %{s | conn: Connection.worker_exit(s.conn, sid, reason)})
    end
  end

  def handle_info({:muro_h2_idle, ref}, socket, %__MODULE__{timer: {_, ref}} = s) do
    quiet = now() - s.seen

    cond do
      Connection.active(s.conn) > 0 or quiet < s.idle ->
        {:noreply, arm(%{s | timer: nil})}

      true ->
        socket |> flush(%{s | conn: Connection.shutdown(s.conn)}) |> as_info()
    end
  end

  def handle_info(_other, _socket, s), do: {:noreply, s}

  @doc "The server is stopping: GOAWAY, written if the socket still takes it."
  @spec handle_shutdown(Socket.t(), t()) :: :ok
  def handle_shutdown(socket, %__MODULE__{} = s) do
    # Keep the session `flush/2` returns. It has written the GOAWAY and
    # any DATA that left with it, including the per-stream byte counts
    # `close_open_spans/1` reports. The socket closes as soon as this
    # returns. A report already queued is used, and a worker still in
    # its Plug is `:closed`. GOAWAY itself is unchanged.
    s =
      case flush(socket, %{s | conn: Connection.shutdown(s.conn)}) do
        {_continue_or_close, s} -> s
      end

    _ = s |> absorb_span_reports() |> close_open_spans()
    :ok
  end

  @doc "The connection is over: end any open request span, then stop the workers."
  @spec terminate(t()) :: :ok
  def terminate(%__MODULE__{workers: workers} = s) do
    _ = s |> absorb_span_reports() |> close_open_spans()
    for {_sid, pid} <- workers, do: Process.exit(pid, {:shutdown, :closed})
    :ok
  end

  defp noreply(socket, s), do: socket |> flush(s) |> as_info()

  defp as_info({:continue, s}), do: {:noreply, s}
  defp as_info({:close, s}), do: {:close, s}

  ## Writing what the connection owes

  # Write the queue, answer the workers waiting on it, act on events, and
  # go again if the connection stopped for a full queue.
  defp flush(socket, %__MODULE__{} = s) do
    {events, conn} = Connection.take_events(s.conn)
    {out, conn} = Connection.take_out(conn)
    {resp_out, conn} = Connection.take_resp(conn)
    {replies, s} = apply_events(events, [], %{s | conn: conn})

    # Every queued frame has at least its 9-octet header, so an empty
    # queue is the only empty write. Body octets count only after that
    # write succeeds, and before the workers waiting on it resume.
    wrote = out != []
    result = if wrote, do: Socket.send(socket, out), else: :ok
    s = if result == :ok, do: note_resp(s, resp_out), else: s
    reply(replies, result)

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
        if Connection.closing?(s.conn) and drained?(s.conn) do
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

  # A connection error (GOAWAY with a code) ends the connection at once;
  # a graceful end waits for the streams still in the table.
  defp drained?(conn), do: conn.goaway not in [nil, 0] or Connection.active(conn) == 0

  # Take what the last step produced: nothing in the queue or the events
  # means the turn is done.
  defp more(socket, s) do
    if s.conn.events == [] and s.conn.out == [], do: {:continue, s}, else: flush(socket, s)
  end

  # Act on every event but the replies, in order; the replies wait for
  # the write and come back oldest first.
  defp apply_events([], replies, s), do: {:lists.reverse(replies), s}

  defp apply_events([{:reply, _, _} = r | rest], replies, s),
    do: apply_events(rest, [r | replies], s)

  defp apply_events([ev | rest], replies, s), do: apply_events(rest, replies, event(ev, s))

  defp reply(replies, result) do
    for {:reply, {pid, ref}, answer} <- replies do
      send(pid, {ref, if(result == :ok, do: answer, else: {:error, :closed})})
    end

    :ok
  end

  defp event({:request, req}, s) do
    args = %{
      req: req,
      plug: s.plug,
      scheme: s.scheme,
      peer: s.peer,
      sock: s.sock,
      session: self(),
      socket: s.socket
    }

    # The child blocks until `:muro_h2_go`, so the span is stored
    # before the Plug can finish. A body message that races ahead of
    # `:go` stays queued for the worker's selective receive.
    pid =
      spawn_link(fn ->
        receive do
          {:muro_h2_go, run_args} -> Worker.run(run_args)
        end
      end)

    conn = Worker.open(pid, args)

    # `:monotonic_time` is this moment: the HEADERS block is complete
    # and the Plug is about to run. HTTP/1 backdates to the first
    # accepted byte; HTTP/2 does not.
    span =
      Telemetry.start_span(:request, %{}, request_meta(s, %{conn: conn}))

    send(pid, {:muro_h2_go, Map.put(args, :conn, conn)})

    %{
      s
      | workers: Map.put(s.workers, req.sid, pid),
        sids: Map.put(s.sids, pid, req.sid),
        spans: Map.put(s.spans, pid, %{span: span, req: 0, resp: 0})
    }
  end

  # CONNECT, which the connection answers with 501 and no worker.
  defp event({:rejected, _sid, status}, s) do
    span = Telemetry.start_span(:request, %{}, request_meta(s, %{}))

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
        count_req(s, pid, msg)

      _ ->
        s
    end
  end

  defp event({:cancel, sid}, s) do
    # A report already queued (the worker's `:span_exception` before
    # its reset) ends the span before this exit can.
    s = absorb_span_reports(s)

    with pid when is_pid(pid) <- Map.get(s.workers, sid),
         do: Process.exit(pid, {:shutdown, :stream_reset})

    s
  end

  defp count_req(s, pid, {:data, data}) when is_binary(data) do
    case s.spans do
      %{^pid => info} ->
        %{s | spans: Map.put(s.spans, pid, %{info | req: info.req + byte_size(data)})}

      _ ->
        s
    end
  end

  defp count_req(s, _pid, _msg), do: s

  # `resp_out` is what `Socket.send/2` just wrote. Attribute each DATA
  # payload to the stream's open span. A stream with no span (already
  # ended, or never started) keeps the write and drops the tally.
  defp note_resp(s, []), do: s

  defp note_resp(s, [{sid, n} | rest]) when is_integer(n) and n > 0 do
    s =
      case s.workers do
        %{^sid => pid} -> add_span_resp(s, pid, n)
        _ -> s
      end

    note_resp(s, rest)
  end

  defp note_resp(s, [_other | rest]), do: note_resp(s, rest)

  defp add_span_resp(s, pid, n) do
    case s.spans do
      %{^pid => info} ->
        %{s | spans: Map.put(s.spans, pid, %{info | resp: info.resp + n})}

      _ ->
        s
    end
  end

  defp request_meta(s, extra) do
    meta =
      case Telemetry.connection_context(s.socket) do
        nil -> %{plug: s.plug, http_version: :"HTTP/2"}
        ctx -> %{plug: s.plug, http_version: :"HTTP/2", connection_telemetry_span_context: ctx}
      end

    Map.merge(meta, extra)
  end

  defp finish_span(s, pid, ending) do
    case Map.pop(s.spans, pid) do
      {nil, _} ->
        s

      {info, spans} ->
        emit_saved(info, ending_with_bytes(info, ending))
        %{s | spans: spans}
    end
  end

  # `info.resp` is DATA payload `Socket.send/2` has written. A worker
  # tally can be smaller: `send_one/2` may write some DATA for a job and
  # `fail_job/3` then answer `{:error, :closed}` for the rest without
  # cancelling the worker, so the worker never counts those octets.
  # Once any DATA has been written, that session total is what `:stop`
  # and `:exception` report. Otherwise the worker's tally stands.
  defp ending_with_bytes(info, {:stop, report}) do
    {:stop, Map.put(report, :resp_body_bytes, resp_total(info, report))}
  end

  defp ending_with_bytes(info, {:exception, kind, reason, stack, meta}) do
    {:exception, kind, reason, stack, Map.put(meta, :resp_body_bytes, resp_total(info, meta))}
  end

  defp resp_total(info, report) do
    session = resp_of(info)

    if session > 0 do
      session
    else
      case report_resp(report) do
        n when is_integer(n) and n >= 0 -> n
        _ -> 0
      end
    end
  end

  defp report_resp(%{resp_body_bytes: n}), do: n
  defp report_resp(_report), do: 0

  defp resp_of(%{resp: n}) when is_integer(n) and n >= 0, do: n
  defp resp_of(_info), do: 0

  defp emit_saved(info, {:stop, report}) do
    conn = report[:conn]

    meta =
      %{}
      |> put_conn(conn)
      |> put_status(conn)
      |> put_error(report[:error])

    Telemetry.stop_span(
      info.span,
      %{
        req_body_bytes: info.req,
        resp_body_bytes: report[:resp_body_bytes] || 0
      },
      meta
    )
  end

  defp emit_saved(info, {:exception, kind, reason, stack, meta}) do
    {resp, meta} = Map.pop(meta, :resp_body_bytes, 0)

    Telemetry.span_exception(
      info.span,
      kind,
      reason,
      stack,
      put_conn(%{}, meta[:conn]),
      %{req_body_bytes: info.req, resp_body_bytes: resp}
    )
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
  defp exit_ending(:normal), do: {:stop, %{}}
  defp exit_ending(:shutdown), do: {:stop, %{error: :closed}}
  defp exit_ending({:shutdown, _}), do: {:stop, %{error: :closed}}
  defp exit_ending(reason), do: {:exception, :exit, reason, [], %{}}

  defp absorb_span_reports(s) do
    receive do
      {:muro_h2, :span_stop, pid, report} ->
        s |> finish_span(pid, {:stop, report}) |> absorb_span_reports()

      {:muro_h2, :span_exception, pid, kind, reason, stack, meta} ->
        s |> finish_span(pid, {:exception, kind, reason, stack, meta}) |> absorb_span_reports()
    after
      0 -> s
    end
  end

  defp close_open_spans(%{spans: spans} = s) do
    Enum.each(spans, fn {_pid, info} ->
      Telemetry.stop_span(
        info.span,
        %{req_body_bytes: info.req, resp_body_bytes: resp_of(info)},
        %{error: :closed}
      )
    end)

    %{s | spans: %{}}
  end

  ## The idle timer

  defp arm(%__MODULE__{idle: :infinity} = s), do: s

  defp arm(%__MODULE__{} = s) do
    ref = make_ref()
    left = max(s.idle - (now() - s.seen), 0)
    %{s | timer: {Process.send_after(self(), {:muro_h2_idle, ref}, left), ref}}
  end

  defp now, do: System.monotonic_time(:millisecond)
end
