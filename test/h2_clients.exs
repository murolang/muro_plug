defmodule MuroPlug.H2Raw do
  @moduledoc false
  # A raw HTTP/2 client over :gen_tcp or :ssl, so tests see the exact
  # frames. HPACK is HPAX, an implementation independent of the server's.

  @preface "PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n"
  @types %{
    0 => :data,
    1 => :headers,
    2 => :priority,
    3 => :rst_stream,
    4 => :settings,
    5 => :push_promise,
    6 => :ping,
    7 => :goaway,
    8 => :window_update,
    9 => :continuation
  }
  @type_ids Map.new(@types, fn {k, v} -> {v, k} end)

  defstruct [:sock, :enc, :dec, buf: <<>>, server_settings: [], auto_window: true]

  def preface, do: @preface

  # Connect, send the preface and `settings`, and read the server's
  # SETTINGS (which are acknowledged).
  def connect(port, opts \\ []) do
    sock =
      case Keyword.get(opts, :tls) do
        nil ->
          {:ok, s} = :gen_tcp.connect(~c"127.0.0.1", port, [:binary, active: false, packet: :raw])
          {:tcp, s}

        tls ->
          {:tls, s} =
            MuroPlug.TestClient.connect_tls(
              port,
              [alpn_advertised_protocols: ["h2"]] ++ tls
            )

          {:ssl, s}
      end

    c = %__MODULE__{sock: sock, enc: HPAX.new(4096), dec: HPAX.new(4096)}
    settings = Keyword.get(opts, :settings, [])

    :ok = tx(c, [@preface, frame(:settings, 0, 0, settings_payload(settings))])

    if Keyword.get(opts, :handshake, true) do
      {{:settings, 0, 0, entries}, c} = next(c)
      :ok = send_frame(c, :settings, 1, 0, <<>>)
      %{c | server_settings: entries}
    else
      c
    end
  end

  def settings_payload(settings),
    do: for({id, v} <- settings, into: <<>>, do: <<id::16, v::32>>)

  def frame(type, flags, sid, payload) do
    payload = IO.iodata_to_binary(payload)
    <<byte_size(payload)::24, Map.fetch!(@type_ids, type)::8, flags::8, 0::1, sid::31>> <> payload
  end

  def tx(%{sock: {:tcp, s}}, data), do: :gen_tcp.send(s, data)
  def tx(%{sock: {:ssl, s}}, data), do: :ssl.send(s, data)

  def send_frame(c, type, flags, sid, payload), do: tx(c, frame(type, flags, sid, payload))

  def settings(c, entries), do: send_frame(c, :settings, 0, 0, settings_payload(entries))
  def ping(c, data \\ "12345678"), do: send_frame(c, :ping, 0, 0, data)
  def window_update(c, sid, n), do: send_frame(c, :window_update, 0, sid, <<0::1, n::31>>)
  def rst_stream(c, sid, code), do: send_frame(c, :rst_stream, 0, sid, <<code::32>>)

  def goaway(c, last, code),
    do: send_frame(c, :goaway, 0, 0, <<0::1, last::31, code::32>>)

  def data(c, sid, bin, end_stream \\ false),
    do: send_frame(c, :data, if(end_stream, do: 1, else: 0), sid, bin)

  # Send a request's HEADERS. Returns the client (its HPACK table moved).
  # Options: `:end_stream`, `:split` (the block goes in HEADERS plus
  # CONTINUATION frames of that many octets), `:end_headers` (false
  # leaves the block open).
  def headers(c, sid, fields, opts \\ []) do
    {block, enc} = HPAX.encode(Enum.map(fields, fn {n, v} -> {:store, n, v} end), c.enc)
    block = IO.iodata_to_binary(block)
    es = if Keyword.get(opts, :end_stream, false), do: 1, else: 0
    c = %{c | enc: enc}

    case Keyword.get(opts, :split) do
      nil ->
        eh = if Keyword.get(opts, :end_headers, true), do: 4, else: 0
        :ok = send_frame(c, :headers, es + eh, sid, block)

      n ->
        [first | rest] = chunk(block, n)
        :ok = send_frame(c, :headers, es, sid, first)

        rest
        |> Enum.with_index(1)
        |> Enum.each(fn {part, i} ->
          flags = if i == length(rest), do: 4, else: 0
          # The server may already have refused the block and closed.
          _ = send_frame(c, :continuation, flags, sid, part)
        end)
    end

    c
  end

  defp chunk(bin, n) when byte_size(bin) <= n, do: [bin]

  defp chunk(bin, n) do
    [binary_part(bin, 0, n) | chunk(binary_part(bin, n, byte_size(bin) - n), n)]
  end

  def get_fields(path, extra \\ [], opts \\ []) do
    [
      {":method", Keyword.get(opts, :method, "GET")},
      {":scheme", "http"},
      {":authority", "localhost"},
      {":path", path}
    ] ++ extra
  end

  # The next frame: `{{type, flags, sid, payload}, c}`; a HEADERS block
  # (with its CONTINUATIONs) is decoded: `{{:headers, flags, sid, fields}, c}`.
  # `{:closed, c}` or `{:timeout, c}` when there is none.
  def next(c, timeout \\ 2_000) do
    case read_frame(c, timeout) do
      {{:headers, flags, sid, block}, c} ->
        {block, flags, c} = continue_block(c, flags, sid, block, timeout)
        block = strip(block, flags)
        {:ok, fields, dec} = HPAX.decode(block, c.dec)
        {{:headers, flags, sid, fields}, %{c | dec: dec}}

      {{:data, flags, sid, payload}, c} ->
        {{:data, flags, sid, unpad(payload, flags)}, c}

      other ->
        other
    end
  end

  defp strip(block, flags) do
    block = unpad(block, flags)

    if Bitwise.band(flags, 0x20) != 0,
      do: binary_part(block, 5, byte_size(block) - 5),
      else: block
  end

  defp unpad(payload, flags) do
    if Bitwise.band(flags, 8) != 0 do
      <<pad, rest::binary>> = payload
      binary_part(rest, 0, byte_size(rest) - pad)
    else
      payload
    end
  end

  defp continue_block(c, flags, _sid, block, _timeout) when Bitwise.band(flags, 4) != 0,
    do: {block, flags, c}

  defp continue_block(c, flags, sid, block, timeout) do
    {{:continuation, f, ^sid, more}, c} = read_frame(c, timeout)

    continue_block(
      c,
      Bitwise.bor(Bitwise.band(flags, 0xFB), Bitwise.band(f, 4)),
      sid,
      block <> more,
      timeout
    )
  end

  defp read_frame(%{buf: <<len::24, type, flags, _::1, sid::31, rest::binary>>} = c, _t)
       when byte_size(rest) >= len do
    payload = binary_part(rest, 0, len)
    rest = binary_part(rest, len, byte_size(rest) - len)
    {{Map.get(@types, type, type), flags, sid, payload}, %{c | buf: rest}}
  end

  defp read_frame(c, timeout) do
    case recv(c, timeout) do
      {:ok, data} -> read_frame(%{c | buf: c.buf <> data}, timeout)
      {:error, :timeout} -> {:timeout, c}
      {:error, _} -> {:closed, c}
    end
  end

  defp recv(%{sock: {:tcp, s}}, t), do: :gen_tcp.recv(s, 0, t)
  defp recv(%{sock: {:ssl, s}}, t), do: :ssl.recv(s, 0, t)

  # Skip frames until `fun` accepts one (SETTINGS acks, PINGs, and
  # WINDOW_UPDATEs are skipped unless `fun` wants them).
  def await(c, fun, timeout \\ 2_000) do
    case next(c, timeout) do
      {f, c} when is_tuple(f) ->
        if fun.(f), do: {f, c}, else: await(c, fun, timeout)

      {other, c} ->
        {other, c}
    end
  end

  # A whole response on `sid`: `{:ok, %{status, headers, body, trailers}, c}`
  # or `{:rst, code, c}`, `{:goaway, code, c}`, `{:closed, c}`, `{:timeout, c}`.
  # DATA is acknowledged with WINDOW_UPDATEs unless `auto_window: false`.
  def response(c, sid, timeout \\ 2_000), do: response(c, sid, timeout, nil, [], [])

  defp response(c, sid, timeout, head, body, trailers) do
    case next(c, timeout) do
      {{:headers, flags, ^sid, fields}, c} ->
        {head, trailers} = if head == nil, do: {fields, trailers}, else: {head, fields}

        if Bitwise.band(flags, 1) != 0,
          do: done(c, head, body, trailers),
          else: response(c, sid, timeout, head, body, trailers)

      {{:data, flags, ^sid, payload}, c} ->
        if c.auto_window and byte_size(payload) > 0 do
          window_update(c, 0, byte_size(payload))
          window_update(c, sid, byte_size(payload))
        end

        body = [body, payload]

        if Bitwise.band(flags, 1) != 0,
          do: done(c, head, body, trailers),
          else: response(c, sid, timeout, head, body, trailers)

      {{:rst_stream, _, ^sid, <<code::32>>}, c} ->
        {:rst, code, c}

      {{:goaway, _, 0, <<_::32, code::32, _::binary>>}, c} ->
        {:goaway, code, c}

      {{_type, _, _, _}, c} ->
        response(c, sid, timeout, head, body, trailers)

      {other, c} ->
        {other, c}
    end
  end

  defp done(c, head, body, trailers) do
    {"" <> status, headers} =
      List.keytake(head, ":status", 0) |> then(fn {{_, s}, h} -> {s, h} end)

    {:ok,
     %{
       status: String.to_integer(status),
       headers: headers,
       body: IO.iodata_to_binary(body),
       trailers: trailers
     }, c}
  end

  # Read until the peer closes; the frames seen come back in order.
  def drain(c, acc \\ [], timeout \\ 2_000) do
    case next(c, timeout) do
      {:closed, c} -> {:closed, Enum.reverse(acc), c}
      {:timeout, c} -> {:timeout, Enum.reverse(acc), c}
      {f, c} -> drain(c, [f | acc], timeout)
    end
  end

  def goaway_code(frames) do
    Enum.find_value(frames, fn
      {:goaway, _, 0, <<_::32, code::32, _::binary>>} -> code
      _ -> nil
    end)
  end

  def close(%{sock: {:tcp, s}}), do: :gen_tcp.close(s)
  def close(%{sock: {:ssl, s}}), do: :ssl.close(s)
end

defmodule MuroPlug.MintClient do
  @moduledoc false
  # A Mint HTTP/2 connection with the responses it has seen, so tests can
  # have several requests in flight and read them in any order.

  defstruct [:conn, resp: %{}]

  def connect(port, opts \\ []) do
    {scheme, opts} = Keyword.pop(opts, :scheme, :http)

    {:ok, conn} =
      Mint.HTTP.connect(
        scheme,
        "127.0.0.1",
        port,
        [protocols: [:http2], mode: :active] ++ opts
      )

    %__MODULE__{conn: conn}
  end

  def protocol(%{conn: conn}), do: Mint.HTTP.protocol(conn)

  # Send a request; a binary body streams as the windows allow.
  def request(c, method, path, headers \\ [], body \\ nil)

  def request(c, method, path, headers, nil) do
    {:ok, conn, ref} = Mint.HTTP.request(c.conn, method, path, headers, nil)
    {%{c | conn: conn, resp: Map.put(c.resp, ref, new())}, ref}
  end

  def request(c, method, path, headers, body) when is_binary(body) do
    {:ok, conn, ref} =
      Mint.HTTP.request(c.conn, method, path, headers, :stream)

    c = %{c | conn: conn, resp: Map.put(c.resp, ref, new())}
    {upload(c, ref, body), ref}
  end

  defp new,
    do: %{status: nil, headers: [], body: [], trailers: [], done: false, error: nil, head: false}

  defp upload(c, ref, <<>>) do
    {:ok, conn} = Mint.HTTP.stream_request_body(c.conn, ref, :eof)
    %{c | conn: conn}
  end

  defp upload(c, ref, body) do
    window =
      min(
        Mint.HTTP2.get_window_size(c.conn, :connection),
        Mint.HTTP2.get_window_size(c.conn, {:request, ref})
      )

    if window <= 0 do
      {:ok, c} = pump(c, 5_000)
      upload(c, ref, body)
    else
      n = min(window, byte_size(body))
      part = binary_part(body, 0, n)
      rest = binary_part(body, n, byte_size(body) - n)
      {:ok, conn} = Mint.HTTP.stream_request_body(c.conn, ref, part)
      upload(%{c | conn: conn}, ref, rest)
    end
  end

  # Process one socket message. Anything else stays in the mailbox:
  # a catch-all receive would drop telemetry and other test messages
  # that arrive while the response is still in flight.
  def pump(c, timeout) do
    receive do
      {:tcp, _, _} = msg -> stream_msg(c, msg, timeout)
      {:tcp_closed, _} = msg -> stream_msg(c, msg, timeout)
      {:tcp_error, _, _} = msg -> stream_msg(c, msg, timeout)
      {:ssl, _, _} = msg -> stream_msg(c, msg, timeout)
      {:ssl_closed, _} = msg -> stream_msg(c, msg, timeout)
      {:ssl_error, _, _} = msg -> stream_msg(c, msg, timeout)
    after
      timeout -> :timeout
    end
  end

  defp stream_msg(c, msg, timeout) do
    case Mint.HTTP.stream(c.conn, msg) do
      {:ok, conn, responses} ->
        {:ok, Enum.reduce(responses, %{c | conn: conn}, &add/2)}

      {:error, conn, error, responses} ->
        c = Enum.reduce(responses, %{c | conn: conn}, &add/2)
        {:ok, %{c | resp: Map.new(c.resp, fn {r, v} -> {r, %{v | error: error}} end)}}

      :unknown ->
        pump(c, timeout)
    end
  end

  defp add({:status, ref, status}, c), do: upd(c, ref, &%{&1 | status: status})

  defp add({:headers, ref, hs}, c),
    do:
      upd(c, ref, fn r ->
        if r.head, do: %{r | trailers: r.trailers ++ hs}, else: %{r | headers: hs, head: true}
      end)

  defp add({:data, ref, d}, c), do: upd(c, ref, &%{&1 | body: [&1.body, d]})
  defp add({:done, ref}, c), do: upd(c, ref, &%{&1 | done: true})
  defp add({:error, ref, e}, c), do: upd(c, ref, &%{&1 | error: e, done: true})
  defp add(_other, c), do: c

  defp upd(c, ref, f), do: %{c | resp: Map.update!(c.resp, ref, f)}

  # Wait for `ref` to finish: `{c, %{status, headers, body, trailers, error}}`.
  def await(c, ref, timeout \\ 5_000) do
    case c.resp[ref] do
      %{done: true} = r ->
        {c, %{r | body: IO.iodata_to_binary(r.body)}}

      _ ->
        case pump(c, timeout) do
          {:ok, c} -> await(c, ref, timeout)
          :timeout -> raise "timed out waiting for #{inspect(ref)}: #{inspect(c.resp[ref])}"
        end
    end
  end

  def close(c), do: Mint.HTTP.close(c.conn)
end
