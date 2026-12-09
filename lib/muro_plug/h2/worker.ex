defmodule MuroPlug.H2.Worker do
  @moduledoc false
  # One HTTP/2 stream's Plug call, in its own process linked to the
  # session. The session owns the socket; this process reads its request
  # body from messages and writes its response through
  # `MuroPlug.H2.Adapter`.

  require Logger

  alias MuroPlug.H2.Adapter

  @doc "Start the worker for `req` (a `{:request, req}` event of the connection)."
  @spec start(map()) :: pid()
  def start(%{} = args), do: spawn_link(fn -> run(args) end)

  defp run(%{req: req, plug: {mod, opts}} = args) do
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

    conn = build_conn(payload, req, args)

    case call(conn, mod, opts) do
      {:ok, conn} -> finish(conn, payload)
      {:raised, kind, reason, stack} -> failed(payload, kind, reason, stack)
    end
  end

  defp call(conn, mod, opts) do
    {:ok, mod.call(conn, opts)}
  catch
    kind, reason -> {:raised, kind, reason, __STACKTRACE__}
  end

  # The Plug returned. An unsent response is sent, a chunked one ends.
  defp finish(%Plug.Conn{state: :set} = conn, payload),
    do: conn |> Plug.Conn.send_resp() |> finish(payload)

  defp finish(%Plug.Conn{state: :chunked, adapter: {Adapter, p}}, _payload) do
    _ = Adapter.finish_chunked(p)
    flush_sent()
  end

  defp finish(%Plug.Conn{state: :sent}, _payload), do: flush_sent()

  defp finish(%Plug.Conn{state: :file}, _payload), do: flush_sent()

  defp finish(%Plug.Conn{state: :upgraded}, payload) do
    # `upgrade/3` is refused by the adapter, so this is a Plug that set
    # the state by hand: nothing was sent.
    reply_status(payload, 500)
  end

  defp finish(%Plug.Conn{state: :unset}, payload) do
    Logger.error("MuroPlug: a Plug returned without sending a response")
    reply_status(payload, 500)
  end

  defp finish(other, payload) do
    Logger.error("MuroPlug: a Plug returned #{inspect(other)}, not a Plug.Conn")
    reply_status(payload, 500)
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

  defp build_conn(payload, req, args) do
    {host, port} = host_port(req.authority, args.sock)
    {path, query} = split_target(req.path)

    uri = %URI{scheme: args.scheme, host: host, port: port, path: path, query: query}

    {Adapter, payload}
    |> Plug.Conn.Adapter.conn(req.method, uri, args.peer.address, req.headers)
    |> Map.put(:owner, self())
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
