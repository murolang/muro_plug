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
  The `Plug.Conn` for `args`, owned by `pid`.

  Called in the session process before the worker runs, so the request
  span can carry the conn from the moment it starts.
  """
  @spec open(pid(), map()) :: Plug.Conn.t()
  def open(pid, %{req: req} = args) when is_pid(pid) do
    payload = %Adapter{
      session: args.session,
      sid: req.sid,
      socket: args.socket,
      peer: args.peer,
      sock: args.sock,
      method: req.method,
      head: req.method == "HEAD",
      body: if(req.end_stream, do: :done, else: :open)
    }

    build_conn(payload, req, args, pid)
  end

  @doc "Run the Plug for a conn the session already built. Reports the span back."
  @spec run(map()) :: :ok
  def run(%{conn: conn, plug: {mod, opts}, session: session}) do
    Telemetry.reset_bytes()

    try do
      case call(conn, mod, opts) do
        {:ok, conn} ->
          unsent = conn.state in [:unset, :upgraded]
          conn = finish(conn, payload(conn))
          report = stop_report(conn)
          report = if unsent, do: Map.put(report, :error, :unsent), else: report
          send(session, {:muro_h2, :span_stop, self(), report})

        {:raised, kind, reason, stack} ->
          {kind, reason, stack} = unwrap(kind, reason, stack)

          # Report before `failed/4`. A response that has already started
          # resets the stream, and the session then exits this process.
          # The exception has to be in the session's mailbox first, or
          # that exit ends the span as `:stop` with `error: :closed`.
          send(
            session,
            {:muro_h2, :span_exception, self(), kind, reason, stack, %{conn: conn}}
          )

          failed(payload(conn), kind, reason, stack)
      end
    catch
      kind, reason ->
        {kind, reason, stack} = unwrap(kind, reason, __STACKTRACE__)

        send(
          session,
          {:muro_h2, :span_exception, self(), kind, reason, stack, %{conn: conn}}
        )

        :erlang.raise(kind, reason, stack)
    end

    :ok
  end

  defp payload(%Plug.Conn{adapter: {Adapter, payload}}), do: payload

  defp stop_report(%Plug.Conn{} = conn) do
    %{conn: conn, resp_body_bytes: Telemetry.resp_bytes()}
  end

  defp stop_report(_other) do
    %{resp_body_bytes: Telemetry.resp_bytes()}
  end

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
    flush_sent()
    conn
  end

  defp finish(%Plug.Conn{state: :sent} = conn, _payload) do
    flush_sent()
    conn
  end

  defp finish(%Plug.Conn{state: :file} = conn, _payload) do
    flush_sent()
    conn
  end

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

    cond do
      error != nil or status < 500 ->
        :ok

      # The response had begun, so the stream is reset. That is the
      # expected outcome, not a server error worth an [error] line.
      began ->
        Logger.debug(Exception.format(kind, reason, stack), crash_reason: {reason, stack})

      true ->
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
    flush_sent()
  end

  defp flush_sent do
    receive do
      {:plug_conn, :sent} -> flush_sent()
    after
      0 -> :ok
    end
  end

  ## Plug.Conn

  defp build_conn(payload, req, args, owner) do
    {host, port} = host_port(req.authority, args.sock)
    {path, query} = split_target(req.path)

    uri = %URI{scheme: args.scheme, host: host, port: port, path: path, query: query}

    {Adapter, payload}
    |> Plug.Conn.Adapter.conn(req.method, uri, args.peer.address, req.headers)
    |> Map.put(:owner, owner)
  end

  # `:path` is the request target (RFC 9113 8.3.1): `*` for OPTIONS, else
  # an absolute path with an optional query.
  defp split_target(target) do
    case :binary.split(target, "?") do
      [path] -> {path, ""}
      [path, query] -> {path, query}
    end
  end

  defp host_port(nil, sock), do: {sock.address |> :inet.ntoa() |> to_string(), sock.port}

  defp host_port("[" <> _ = v, sock) do
    case :binary.split(v, "]:") do
      [h, p] -> {h <> "]", port(p, sock.port)}
      [h] -> {h, sock.port}
    end
  end

  defp host_port(v, sock) do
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
