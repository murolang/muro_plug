defmodule MuroPlug.Adapter do
  @moduledoc """
  The `Plug.Conn.Adapter` for `MuroPlug`.

  The payload is one request on one Thousand Island socket. Response
  framing is not decided here: every `send_*` call first asks the
  book (`hand` in step.muro, through `MuroPlug.Book.hand/2`) which span
  to write (2 buffered, 3 content-length pull, 4 chunked, 5
  close-delimited) and whether the connection is kept. This module
  then renders exactly that.

  Request and response bodies are binaries or iodata of binaries. A
  body is never a list of octets.

  `upgrade/3` takes a `:websocket` upgrade (`WebSock`), see
  `MuroPlug.WebSocket`.

  Over TLS the same calls go through `ThousandIsland.Transports.SSL`.
  `send_file/6` uses `ThousandIsland.Socket.sendfile/4`, which is the
  kernel's `:file.sendfile` on TCP and, on SSL, `:file.pread` of up to
  1 MiB at a time written with `:ssl.send`, so a file body is the same
  bytes on either transport.
  """

  @behaviour Plug.Conn.Adapter

  alias MuroPlug.{Chunked, Compress, HTTP, Shutdown, Step, Telemetry}
  alias ThousandIsland.Socket

  defstruct [
    :socket,
    :cfg,
    :req,
    :peer,
    :sock,
    compress: nil,
    method: "GET",
    headers: [],
    upgrade: nil,
    http11: true,
    head: false,
    body: :done,
    leftover: <<>>,
    resp: :unsent
  ]

  @type t :: %__MODULE__{}

  @sent_key {__MODULE__, :sent}
  @body_error_key {__MODULE__, :body_error}
  @compressor_key {__MODULE__, :compressor}

  @doc false
  def sent_key, do: @sent_key

  @doc false
  def close_compressor do
    case :erlang.erase(@compressor_key) do
      :undefined -> :ok
      compressor -> Compress.close_stream(compressor)
    end
  end

  @doc false
  def take_compressor do
    case :erlang.erase(@compressor_key) do
      :undefined -> nil
      compressor -> compressor
    end
  end

  @doc false
  # How a streamed request body failed during this request, if it did:
  # `{:status, 400 | 413}` or `{:abort, reason}`. The Plug contract's
  # `{:error, reason}` carries no payload, so the handler reads it here.
  def body_error_key, do: @body_error_key

  defp body_error(e), do: :erlang.put(@body_error_key, e)

  defp status_of(:too_large), do: 413
  defp status_of(_bad_chunk), do: 400

  ## Responses

  @flat_body_limit 4_096

  @impl true
  def send_resp(%__MODULE__{} = p, status, headers, body) do
    size = if is_binary(body), do: byte_size(body), else: :erlang.iolist_size(body)

    {headers, body, size} =
      if p.compress == nil,
        do: {headers, body, size},
        else: Compress.compress_resp(p.compress, p.headers, status, headers, body, size, p.head)

    {close?, has_date?, has_conn?} = scan_resp_headers(headers, false, false, false)
    {:out, _, _, _, _, _, _, _, _, _, _, keep, _, _, _, _} = out = hand(p, status, close?, 0)
    bodyless = bodyless?(status)
    omit_cl? = bodyless or size == nil
    drop_conn? = keep == 1 and has_conn?

    data =
      build_resp_data(
        HTTP.status_line(p.http11, status),
        omit_cl?,
        p.head,
        size || 0,
        has_date?,
        keep == 1,
        drop_conn?,
        headers,
        body
      )

    :erlang.put(@sent_key, true)

    case Socket.send(p.socket, data) do
      :ok ->
        resp_bytes = if bodyless or p.head, do: 0, else: size
        {:ok, nil, %{p | resp: {:done, out, resp_bytes}}}

      {:error, _} ->
        {:ok, nil, %{p | resp: {:failed, out}}}
    end
  end

  @impl true
  def send_file(%__MODULE__{} = p, status, headers, path, offset, length) do
    length =
      case length do
        # An offset past the end of the file is an empty body.
        :all -> max(File.stat!(path).size - offset, 0)
        n when is_integer(n) -> n
      end

    {close?, has_date?, has_conn?} = scan_resp_headers(headers, false, false, false)
    {:out, _, _, _, _, _, _, _, _, _, _, keep, _, _, _, _} = out = hand(p, status, close?, 1)

    head =
      build_resp_data(
        HTTP.status_line(p.http11, status),
        false,
        true,
        length,
        has_date?,
        keep == 1,
        keep == 1 and has_conn?,
        headers,
        <<>>
      )

    :erlang.put(@sent_key, true)

    case Socket.send(p.socket, head) do
      :ok when length > 0 ->
        if p.head or bodyless?(status) do
          {:ok, nil, %{p | resp: {:done, out, 0}}}
        else
          case Socket.sendfile(p.socket, path, offset, length) do
            {:ok, _} ->
              {:ok, nil, %{p | resp: {:done, out, length}}}

            {:error, _} ->
              {:ok, nil, %{p | resp: {:failed, out}}}
          end
        end

      :ok ->
        {:ok, nil, %{p | resp: {:done, out, 0}}}

      # A header write that failed stays failed: the handler feeds the
      # book a write failure and closes. Nothing more is sent.
      {:error, _} ->
        {:ok, nil, %{p | resp: {:failed, out}}}
    end
  end

  @impl true
  def send_chunked(%__MODULE__{} = p, status, headers) do
    {encoding, headers} =
      case Compress.prepare_chunked(p.compress, p.headers, status, headers, p.head) do
        {:compress, enc, headers} -> {enc, headers}
        {:headers, headers} -> {nil, headers}
        :none -> {nil, headers}
      end

    {close?, has_date?, has_conn?} = scan_resp_headers(headers, false, false, false)
    {:out, _, _, _, _, _, _, span, _, _, _, keep, _, _, _, _} = out = hand(p, status, close?, 2)
    drop_conn? = keep == 1 and has_conn?

    prefix =
      IO.iodata_to_binary([
        HTTP.status_line(p.http11, status),
        if(span == 4, do: "transfer-encoding: chunked\r\n", else: <<>>),
        if(has_date?, do: <<>>, else: HTTP.date_line()),
        if(keep == 1, do: "connection: close\r\n", else: <<>>)
      ])

    head = append_headers_bin(headers, drop_conn?, prefix) <> "\r\n"

    :erlang.put(@sent_key, true)

    case Socket.send(p.socket, head) do
      :ok ->
        compressed? =
          if encoding != nil do
            :erlang.put(@compressor_key, Compress.open_stream(encoding, p.compress))
            true
          else
            false
          end

        {:ok, nil, %{p | resp: {:chunked, out, 0, compressed?}}}

      {:error, _} ->
        {:ok, nil, %{p | resp: {:failed, out}}}
    end
  end

  @impl true
  def chunk(%__MODULE__{resp: {:chunked, out, resp_bytes, false}} = p, body) do
    size = if is_binary(body), do: byte_size(body), else: :erlang.iolist_size(body)

    cond do
      size == 0 or p.head ->
        {:ok, nil, p}

      true ->
        {:out, _, _, _, _, _, _, span, _, _, _, _, _, _, _, _} = out

        data =
          if span == 4,
            do: [:erlang.integer_to_binary(size, 16), "\r\n", body, "\r\n"],
            else: body

        case Socket.send(p.socket, data) do
          :ok -> {:ok, nil, %{p | resp: {:chunked, out, resp_bytes + size, false}}}
          {:error, reason} -> {:error, reason}
        end
    end
  end

  def chunk(%__MODULE__{resp: {:chunked, out, resp_bytes, true}} = p, body) do
    size = if is_binary(body), do: byte_size(body), else: :erlang.iolist_size(body)

    cond do
      size == 0 or p.head ->
        {:ok, nil, p}

      true ->
        case :erlang.get(@compressor_key) do
          :undefined ->
            {:error, :closed}

          compressor ->
            {wire_body, compressor} = Compress.stream_chunk(compressor, body)
            :erlang.put(@compressor_key, compressor)
            wire_size = IO.iodata_length(wire_body)

            if wire_size == 0 do
              {:ok, nil, p}
            else
              {:out, _, _, _, _, _, _, span, _, _, _, _, _, _, _, _} = out

              data =
                if span == 4,
                  do: [:erlang.integer_to_binary(wire_size, 16), "\r\n", wire_body, "\r\n"],
                  else: wire_body

              case Socket.send(p.socket, data) do
                :ok ->
                  {:ok, nil, %{p | resp: {:chunked, out, resp_bytes + wire_size, true}}}

                {:error, reason} ->
                  close_compressor()
                  {:error, reason}
              end
            end
        end
    end
  end

  def chunk(%__MODULE__{}, _body), do: {:error, :not_chunked}

  @impl true
  def inform(%__MODULE__{http11: true} = p, status, headers) do
    case Socket.send(p.socket, HTTP.head(:"HTTP/1.1", status, normalize(headers), [])) do
      :ok -> :ok
      {:error, reason} -> {:error, reason}
    end
  end

  def inform(%__MODULE__{}, _status, _headers), do: {:error, :not_supported}

  @doc """
  `Plug.Conn.upgrade_adapter(conn, :websocket, {websock, state, opts})`,
  the tuple `WebSockAdapter.upgrade/4` passes to every server but Cowboy.

  The request must be an RFC 6455 opening handshake
  (`MuroPlug.WebSocket.check/3`); if not, this raises
  `MuroPlug.WebSocket.UpgradeError` (400, or 426 for a version other
  than 13). Bad option values raise `ArgumentError` before anything is
  written. The spec is kept on the payload; after the Plug returns,
  `MuroPlug.Handler` writes the 101 and runs the WebSocket on this
  socket. Other protocols are `{:error, :not_supported}`.
  """
  @impl true
  def upgrade(%__MODULE__{} = p, :websocket, {websock, _state, opts} = spec)
      when is_atom(websock) and is_list(opts) do
    :ok = MuroPlug.WebSocket.Connection.validate_opts!(opts)

    case MuroPlug.WebSocket.check(p.method, p.http11, p.headers) do
      {:ok, key} ->
        {:ok, %{p | upgrade: {:websocket, spec, key}}}

      {:error, status, message, headers} ->
        raise MuroPlug.WebSocket.UpgradeError,
          message: message,
          plug_status: status,
          headers: headers
    end
  end

  def upgrade(%__MODULE__{}, :websocket, spec) do
    raise ArgumentError,
          "MuroPlug: a :websocket upgrade takes {websock_module, state, opts}, got: " <>
            inspect(spec)
  end

  def upgrade(_payload, _protocol, _opts), do: {:error, :not_supported}

  @impl true
  def push(_payload, _path, _headers), do: {:error, :not_supported}

  ## Request body

  @impl true
  def read_req_body(%__MODULE__{body: :done} = p, _opts), do: {:ok, <<>>, p}

  def read_req_body(%__MODULE__{body: {:buffered, b}} = p, opts) do
    len = Keyword.get(opts, :length, 8_000_000)

    if byte_size(b) <= len do
      {:ok, b, %{p | body: :done}}
    else
      <<h::binary-size(^len), t::binary>> = b
      {:more, h, %{p | body: {:buffered, t}}}
    end
  end

  def read_req_body(%__MODULE__{body: {:cl, prefix, rem}} = p, opts) do
    len = Keyword.get(opts, :length, 8_000_000)
    step = Keyword.get(opts, :read_length, 1_000_000)
    timeout = Keyword.get(opts, :read_timeout, 15_000)
    read_cl(p, [prefix], byte_size(prefix), rem, len, step, timeout)
  end

  def read_req_body(%__MODULE__{body: {:chunked, dec, pending}} = p, opts) do
    len = Keyword.get(opts, :length, 8_000_000)
    timeout = Keyword.get(opts, :read_timeout, 15_000)
    read_chunked(p, Chunked.feed(dec, pending), [], 0, len, timeout)
  end

  # Decoded chunked octets held back because one read may return at most
  # `:length` bytes. They were counted in `Telemetry.add_req/1` when they
  # were decoded, so handing them out does not count them again.
  def read_req_body(%__MODULE__{body: {:chunked_tail, rest, more}} = p, opts) do
    len = Keyword.get(opts, :length, 8_000_000)

    cond do
      byte_size(rest) > len ->
        <<h::binary-size(^len), t::binary>> = rest
        {:more, h, %{p | body: {:chunked_tail, t, more}}}

      more == :done ->
        {:ok, rest, %{p | body: :done}}

      true ->
        {:more, rest, %{p | body: more}}
    end
  end

  defp read_cl(p, acc, got, 0, len, _step, _timeout) when got > len do
    <<h::binary-size(^len), t::binary>> = IO.iodata_to_binary(acc)
    {:more, h, %{p | body: {:buffered, t}}}
  end

  defp read_cl(p, acc, _got, 0, _len, _step, _timeout),
    do: {:ok, IO.iodata_to_binary(acc), %{p | body: :done}}

  defp read_cl(p, acc, got, rem, len, _step, _timeout) when got > len do
    <<h::binary-size(^len), t::binary>> = IO.iodata_to_binary(acc)
    {:more, h, %{p | body: {:cl, t, rem}}}
  end

  defp read_cl(p, acc, got, rem, len, _step, _timeout) when got >= len,
    do: {:more, IO.iodata_to_binary(acc), %{p | body: {:cl, <<>>, rem}}}

  defp read_cl(p, acc, got, rem, len, step, timeout) do
    case Socket.recv(p.socket, min(rem, step), timeout) do
      {:ok, data} ->
        k = byte_size(data)
        Telemetry.add_req(k)
        read_cl(p, [acc | data], got + k, rem - k, len, step, timeout)

      {:error, reason} ->
        body_error({:abort, reason})
        {:error, reason}
    end
  end

  defp read_chunked(p, {:done, data, rest}, acc, _got, len, _timeout) do
    Telemetry.add_req(IO.iodata_length(data))
    all = IO.iodata_to_binary([acc | data])

    if byte_size(all) > len do
      <<h::binary-size(^len), t::binary>> = all
      {:more, h, %{p | body: {:chunked_tail, t, :done}, leftover: rest}}
    else
      {:ok, all, %{p | body: :done, leftover: rest}}
    end
  end

  # Bad framing or a total past max on a streamed body: the handler
  # owes the book's overStatus (400 or 413) when nothing was sent.
  defp read_chunked(_p, {:error, reason}, _acc, _got, _len, _timeout) do
    body_error({:status, status_of(reason)})
    {:error, reason}
  end

  defp read_chunked(p, {:more, data, dec}, acc, got, len, timeout) do
    n = IO.iodata_length(data)
    Telemetry.add_req(n)
    acc = [acc | data]
    got = got + n

    if got > len do
      <<h::binary-size(^len), t::binary>> = IO.iodata_to_binary(acc)
      {:more, h, %{p | body: {:chunked_tail, t, {:chunked, dec, <<>>}}}}
    else
      if got >= len do
        {:more, IO.iodata_to_binary(acc), %{p | body: {:chunked, dec, <<>>}}}
      else
        case Socket.recv(p.socket, 0, timeout) do
          {:ok, bytes} ->
            read_chunked(p, Chunked.feed(dec, bytes), acc, got, len, timeout)

          {:error, reason} ->
            body_error({:abort, reason})
            {:error, reason}
        end
      end
    end
  end

  ## Connection data

  @impl true
  def get_peer_data(%__MODULE__{peer: peer}), do: peer

  @impl true
  def get_sock_data(%__MODULE__{sock: sock}), do: sock

  @impl true
  def get_ssl_data(%__MODULE__{socket: socket}) do
    with true <- Socket.secure?(socket),
         {:ok, info} <- Socket.connection_information(socket) do
      info
    else
      _ -> nil
    end
  end

  @impl true
  def get_http_protocol(%__MODULE__{http11: true}), do: :"HTTP/1.1"
  def get_http_protocol(%__MODULE__{}), do: :"HTTP/1.0"

  ## Helpers

  @doc false
  # True while request body bytes are still on the wire.
  def body_open?(%__MODULE__{body: {:cl, _, rem}}), do: rem > 0
  def body_open?(%__MODULE__{body: {:chunked, _, _}}), do: true
  # A decoded tail held back by the `:length` cap. When the decoder has
  # finished (`:done`) the whole body is in memory and `leftover` holds
  # the bytes after it, so an unread tail does not keep the body open.
  def body_open?(%__MODULE__{body: {:chunked_tail, _, :done}}), do: false
  def body_open?(%__MODULE__{body: {:chunked_tail, _, _}}), do: true
  def body_open?(%__MODULE__{}), do: false

  @doc false
  # A WebSocket upgrade must not leave a request body unread: a streamed
  # body still on the wire, or a fully-buffered non-empty body the Plug
  # never read. An empty `{:buffered, ""}` or an already-read body is
  # fine.
  def unread_body?(%__MODULE__{body: {:buffered, body}}), do: byte_size(body) > 0
  def unread_body?(%__MODULE__{body: {:chunked_tail, tail, _}}), do: byte_size(tail) > 0
  def unread_body?(p), do: body_open?(p)

  # Ask the book how to frame this response.
  defp hand(
         %__MODULE__{req: {:out, _, _, _, _, _, _, _, _, _, _, keep, hend, te, saw_cl, cl}} = p,
         status,
         close?,
         pull
       ) do
    close = if close? or body_open?(p) or Shutdown.pending?(), do: 1, else: 0
    bad = if status >= 400 and status <= 599, do: 1, else: 0
    http11 = if p.http11, do: 1, else: 0
    head = if p.head, do: 1, else: 0
    Step.hand(keep, close, bad, 1, 0, pull, http11, head, 1, hend, te, saw_cl, cl)
  end

  defp hand(%__MODULE__{req: %{} = req} = p, status, close?, pull) do
    close = if close? or body_open?(p) or Shutdown.pending?(), do: 1, else: 0
    bad = if status >= 400 and status <= 599, do: 1, else: 0
    http11 = if p.http11, do: 1, else: 0
    head = if p.head, do: 1, else: 0

    Step.hand(
      req.keep,
      close,
      bad,
      1,
      0,
      pull,
      http11,
      head,
      1,
      req.hend,
      req.te,
      req.saw_cl,
      req.cl
    )
  end

  defp scan_resp_headers([{k, v} | rest], close?, has_date?, has_conn?) do
    case k do
      "date" ->
        scan_resp_headers(rest, close?, true, has_conn?)

      "connection" ->
        scan_resp_headers(rest, close? or close_value?(v), has_date?, true)

      _ when byte_size(k) == 10 ->
        if String.downcase(k, :ascii) == "connection",
          do: scan_resp_headers(rest, close? or close_value?(v), has_date?, true),
          else: scan_resp_headers(rest, close?, has_date?, has_conn?)

      _ ->
        scan_resp_headers(rest, close?, has_date?, has_conn?)
    end
  end

  defp scan_resp_headers([], close?, has_date?, has_conn?), do: {close?, has_date?, has_conn?}

  # Fast common paths: 200-class status with binary body <= 4 KiB, keep-alive,
  # host Date header. Single-shot binary construction for 0-3 response headers
  # avoids intermediate binary allocations and multi-fragment iovecs on TCP/TLS.
  defp build_resp_data(
         status_line,
         false,
         false,
         size,
         false,
         false,
         false,
         [],
         body
       )
       when is_binary(status_line) and is_binary(body) and size <= @flat_body_limit do
    cl = :erlang.integer_to_binary(size)
    date_line = HTTP.date_line()

    <<status_line::binary, "content-length: ", cl::binary, "\r\n", date_line::binary, "\r\n",
      body::binary>>
  end

  defp build_resp_data(
         status_line,
         false,
         false,
         size,
         false,
         false,
         false,
         [{k1, v1}],
         body
       )
       when is_binary(status_line) and is_binary(body) and size <= @flat_body_limit and
              k1 != "content-length" and k1 != "transfer-encoding" do
    cl = :erlang.integer_to_binary(size)
    date_line = HTTP.date_line()

    <<status_line::binary, "content-length: ", cl::binary, "\r\n", date_line::binary, k1::binary,
      ": ", v1::binary, "\r\n\r\n", body::binary>>
  end

  defp build_resp_data(
         status_line,
         false,
         false,
         size,
         false,
         false,
         false,
         [{k1, v1}, {k2, v2}],
         body
       )
       when is_binary(status_line) and is_binary(body) and size <= @flat_body_limit and
              k1 != "content-length" and k1 != "transfer-encoding" and
              k2 != "content-length" and k2 != "transfer-encoding" do
    cl = :erlang.integer_to_binary(size)
    date_line = HTTP.date_line()

    <<status_line::binary, "content-length: ", cl::binary, "\r\n", date_line::binary, k1::binary,
      ": ", v1::binary, "\r\n", k2::binary, ": ", v2::binary, "\r\n\r\n", body::binary>>
  end

  defp build_resp_data(
         status_line,
         false,
         false,
         size,
         false,
         false,
         false,
         [{k1, v1}, {k2, v2}, {k3, v3}],
         body
       )
       when is_binary(status_line) and is_binary(body) and size <= @flat_body_limit and
              k1 != "content-length" and k1 != "transfer-encoding" and
              k2 != "content-length" and k2 != "transfer-encoding" and
              k3 != "content-length" and k3 != "transfer-encoding" do
    cl = :erlang.integer_to_binary(size)
    date_line = HTTP.date_line()

    <<status_line::binary, "content-length: ", cl::binary, "\r\n", date_line::binary, k1::binary,
      ": ", v1::binary, "\r\n", k2::binary, ": ", v2::binary, "\r\n", k3::binary, ": ",
      v3::binary, "\r\n\r\n", body::binary>>
  end

  defp build_resp_data(
         status_line,
         false,
         false,
         size,
         false,
         false,
         false,
         headers,
         body
       )
       when is_binary(status_line) and is_binary(body) and size <= @flat_body_limit do
    cl = :erlang.integer_to_binary(size)
    date_line = HTTP.date_line()
    prefix = <<status_line::binary, "content-length: ", cl::binary, "\r\n", date_line::binary>>
    head = append_headers_bin(headers, false, prefix)
    <<head::binary, "\r\n", body::binary>>
  end

  defp build_resp_data(
         status_line,
         bodyless,
         head?,
         size,
         has_date?,
         close?,
         drop_conn?,
         headers,
         body
       ) do
    status_bin =
      if is_binary(status_line), do: status_line, else: IO.iodata_to_binary(status_line)

    prefix =
      if bodyless do
        status_bin
      else
        cl = :erlang.integer_to_binary(size)
        <<status_bin::binary, "content-length: ", cl::binary, "\r\n">>
      end

    prefix = if has_date?, do: prefix, else: <<prefix::binary, HTTP.date_line()::binary>>
    prefix = if close?, do: <<prefix::binary, "connection: close\r\n">>, else: prefix
    head_bin = append_headers_bin(headers, drop_conn?, prefix)

    cond do
      bodyless or head? ->
        <<head_bin::binary, "\r\n">>

      is_binary(body) and size <= @flat_body_limit ->
        <<head_bin::binary, "\r\n", body::binary>>

      true ->
        [<<head_bin::binary, "\r\n">>, body]
    end
  end

  defp append_headers_bin([{k, v} | rest], false, acc) do
    case k do
      "content-length" ->
        append_headers_bin(rest, false, acc)

      "transfer-encoding" ->
        append_headers_bin(rest, false, acc)

      _ ->
        append_headers_bin(rest, false, <<acc::binary, k::binary, ": ", v::binary, "\r\n">>)
    end
  end

  defp append_headers_bin([{k, v} | rest], true, acc) do
    if k in ["content-length", "transfer-encoding"] or connection_name?(k) do
      append_headers_bin(rest, true, acc)
    else
      append_headers_bin(rest, true, <<acc::binary, k::binary, ": ", v::binary, "\r\n">>)
    end
  end

  defp append_headers_bin([], _drop_conn?, acc), do: acc

  defp close_value?("close"), do: true
  defp close_value?("keep-alive"), do: false

  defp close_value?(v) do
    :binary.match(String.downcase(v, :ascii), "close") != :nomatch
  end

  # Plug writes lowercase names, so the common case is a plain match.
  defp connection_name?("connection"), do: true
  defp connection_name?(k) when byte_size(k) == 10, do: String.downcase(k, :ascii) == "connection"
  defp connection_name?(_), do: false

  defp bodyless?(status), do: status in 100..199 or status in [204, 304]

  defp normalize(headers), do: Enum.map(headers, fn {k, v} -> {to_string(k), to_string(v)} end)
end
