defmodule MuroPlug.H2.Worker do
  @moduledoc false
  # One HTTP/2 stream's Plug call, in its own process linked to the
  # session. The session owns the socket; this process reads its request
  # body from messages and writes its response through
  # `MuroPlug.H2.Adapter`.

  require Logger

  alias MuroPlug.H2.Adapter
  alias MuroPlug.Telemetry

  @doc """
  The `Plug.Conn` for a request, before `owner` is bound to the worker pid.

  Built in the session process so the request span can carry the conn from
  the moment it starts.
  """
  @spec open(
          map(),
          pid(),
          term(),
          map(),
          map(),
          atom(),
          binary(),
          :inet.port_number(),
          integer(),
          binary(),
          MuroPlug.Compress.t() | nil
        ) :: Plug.Conn.t()
  def open(
        req,
        session,
        socket,
        peer,
        sock,
        scheme_atom,
        host,
        port,
        date_sec,
        date,
        compress \\ nil
      ) do
    payload = %Adapter{
      session: session,
      sid: req.sid,
      socket: socket,
      peer: peer,
      sock: sock,
      compress: compress,
      req_headers: if(compress != nil, do: req.headers, else: []),
      method: req.method,
      head: req.method == "HEAD",
      body: if(req.end_stream, do: :done, else: :open),
      date_sec: date_sec,
      date: date
    }

    {path, query} = split_target(req.path)

    %Plug.Conn{
      adapter: {Adapter, payload},
      host: host,
      method: req.method,
      path_info: split_path(path),
      port: port,
      remote_ip: peer.address,
      query_string: query,
      req_headers: req.headers,
      request_path: path,
      scheme: scheme_atom
    }
  end

  @doc "Run the Plug for a conn the session already built. Emits the span here."
  @spec run(Plug.Conn.t(), module(), term(), pid(), pos_integer(), Telemetry.t()) :: :ok
  def run(conn0, mod, opts, session, sid, span) do
    conn = %{conn0 | owner: self()}
    # `:start` runs in this process, before the Plug, so a handler can
    # leave a value here for the Plug to find.
    span = Telemetry.put_conn_owner(span, self())
    Telemetry.claim_start(span)

    try do
      case call(conn, mod, opts) do
        {:ok, %Plug.Conn{state: :sent} = resp_conn} ->
          report_stop(session, sid, span, resp_conn, nil)

        {:ok, resp_conn} ->
          unsent = is_struct(resp_conn, Plug.Conn) and resp_conn.state in [:unset, :upgraded]
          resp_conn = finish(resp_conn, payload(conn))
          err = if unsent, do: :unsent, else: nil
          report_stop(session, sid, span, resp_conn, err)

        {:raised, kind, reason, stack} ->
          Adapter.close_compressor()
          {kind, reason, stack} = unwrap(kind, reason, stack)
          # Emit before `failed/4`. A response that has already started
          # resets the stream, and the session may then exit this process.
          report_exception(session, sid, span, kind, reason, stack, conn)
          failed(payload(conn), kind, reason, stack)
      end
    catch
      kind, reason ->
        Adapter.close_compressor()
        {kind, reason, stack} = unwrap(kind, reason, __STACKTRACE__)
        report_exception(session, sid, span, kind, reason, stack, conn)
        :erlang.raise(kind, reason, stack)
    end

    :ok
  end

  # The session replies with the authoritative byte counts. `:emit`
  # means this process ends the span. `:defer` means an async write is
  # still parked, so this process exits and the session ends the span
  # once the write finishes (the worker is already gone by then).
  defp report_stop(session, sid, span, resp_conn, err) do
    ref = make_ref()

    send(
      session,
      {:muro_h2, :span_stop, self(), sid, resp_conn, Telemetry.resp_bytes(), err, ref}
    )

    case await_span(session, ref) do
      {:emit, measurements, metadata} ->
        Telemetry.claim_end(span, :stop, measurements, metadata)
        send(session, {:muro_h2, :span_emitted, self(), sid})

      :defer ->
        :ok
    end

    Process.unlink(session)
  end

  defp report_exception(session, sid, span, kind, reason, stack, conn) do
    ref = make_ref()

    send(
      session,
      {:muro_h2, :span_exception, self(), sid, kind, reason, stack, conn, ref}
    )

    case await_span(session, ref) do
      {:emit, measurements, metadata} ->
        Telemetry.claim_end(span, :exception, measurements, metadata)
        send(session, {:muro_h2, :span_emitted, self(), sid})

      :defer ->
        :ok
    end
  end

  defp await_span(session, ref) do
    receive do
      {:muro_h2_span, ^ref, reply} -> reply
    after
      60_000 ->
        # The session is gone or stuck. Do not emit: it may already
        # have ended the span while stopping the connection.
        _ = session
        :defer
    end
  end

  defp payload(%Plug.Conn{adapter: {Adapter, payload}}), do: payload

  defp call(conn, mod, opts) do
    {:ok, mod.call(conn, opts)}
  catch
    kind, reason -> {:raised, kind, reason, __STACKTRACE__}
  end

  # The Plug returned. An unsent response is sent, a chunked one ends.
  # The conn that comes back is the one the span's `:stop` carries.
  defp finish(%Plug.Conn{state: :set} = conn, payload),
    do: conn |> Plug.Conn.send_resp() |> finish(payload)

  defp finish(%Plug.Conn{state: :chunked, adapter: {Adapter, p}} = conn, _payload) do
    _ = Adapter.finish_chunked(p)
    conn
  end

  defp finish(%Plug.Conn{state: :sent} = conn, _payload), do: conn

  defp finish(%Plug.Conn{state: :file} = conn, _payload), do: conn

  defp finish(%Plug.Conn{state: :upgraded} = conn, payload) do
    # `upgrade/3` is refused by the adapter, so this is a Plug that set
    # the state by hand: nothing was sent.
    reply_status(payload, 500)
    %{conn | status: 500, state: :sent}
  end

  defp finish(%Plug.Conn{state: :unset} = conn, payload) do
    Logger.error("MuroPlug: a Plug returned without sending a response")
    reply_status(payload, 500)
    %{conn | status: 500, state: :sent}
  end

  defp finish(other, payload) do
    Logger.error("MuroPlug: a Plug returned #{inspect(other)}, not a Plug.Conn")
    reply_status(payload, 500)
    other
  end

  # The Plug raised, threw, or exited.
  defp failed(payload, kind, reason, stack) do
    {kind, reason, stack} = unwrap(kind, reason, stack)
    error = Process.get(Adapter.body_error_key())
    status = status_of(kind, reason)

    began = Process.get(Adapter.sent_key())

    # An exception whose status is 500 or more is a server error even
    # when the Plug (Phoenix, Plug.ErrorHandler) already sent the error
    # page and raised again so the server would log it. A 4xx and a
    # body error stay quiet. HTTP/1.1 logs on the same rule.
    if error == nil and status >= 500 do
      Logger.error(Exception.format(kind, reason, stack), crash_reason: {reason, stack})
    end

    cond do
      # The response had begun: all that is left is to reset the stream.
      began ->
        send(payload.session, {:muro_h2, :reset, payload.sid, 2})

      match?({:status, _}, error) ->
        {:status, code} = error
        reply_status(payload, code)

      match?({:abort, _}, error) ->
        send(payload.session, {:muro_h2, :reset, payload.sid, 2})

      true ->
        reply_status(payload, status)
    end
  end

  defp unwrap(_kind, %Plug.Conn.WrapperError{kind: kind, reason: reason, stack: stack}, _),
    do: unwrap(kind, reason, stack)

  defp unwrap(kind, reason, stack), do: {kind, reason, stack}

  defp status_of(:error, reason), do: Plug.Exception.status(reason)
  defp status_of(_, _), do: 500

  # A bare status answer: no body.
  defp reply_status(payload, status) do
    _ = Adapter.send_resp(payload, status, [], "")
    :ok
  end

  ## Plug.Conn

  # `:path` is the request target (RFC 9113 8.3.1): `*` for OPTIONS, else
  # an absolute path with an optional query.
  defp split_target("/"), do: {"/", ""}

  defp split_target(target) do
    case :binary.split(target, "?") do
      [path] -> {path, ""}
      [path, query] -> {path, query}
    end
  end

  defp split_path("/"), do: []

  defp split_path(path) do
    for segment <- :binary.split(path, "/", [:global]), segment != "", do: segment
  end

  @doc false
  def host_port(nil, sock), do: {sock.address |> :inet.ntoa() |> to_string(), sock.port}

  def host_port("[" <> _ = v, sock) do
    case :binary.split(v, "]:") do
      [h, p] -> {h <> "]", port(p, sock.port)}
      [h] -> {h, sock.port}
    end
  end

  def host_port(v, sock) do
    case :binary.split(v, ":") do
      [h, p] -> {h, port(p, sock.port)}
      [h] -> {h, sock.port}
    end
  end

  defp port(p, default) do
    case Integer.parse(p) do
      {n, ""} -> n
      _ -> default
    end
  end
end
