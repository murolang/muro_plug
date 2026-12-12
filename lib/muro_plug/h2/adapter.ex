defmodule MuroPlug.H2.Adapter do
  @moduledoc """
  The `Plug.Conn.Adapter` for one HTTP/2 stream on `MuroPlug`.

  A stream's Plug runs in its own process (MuroPlug.H2.Worker), so a
  slow request never holds up another stream of the connection. The
  connection's process owns the socket, the stream table, the HPACK
  table, and the flow-control windows. This module talks to it with
  messages:

    * a request body is read from `{:muro_h2_body, sid, ...}` messages,
      and each read tells the connection how many octets were consumed,
      so the peer's stream window opens as the Plug reads, not before;
    * a response is one `:muro_h2` message per `send_*` or `chunk` call.
      The call returns once the frames are written, which is after the
      peer's windows let the data go. A Plug that streams a large body
      therefore waits for a slow peer.

  A response's header block is checked with the `h2sem` book
  (`fieldStep` and `blockEnd` in response mode) before it is encoded.
  Headers HTTP/2 forbids (`connection`, `keep-alive`, `proxy-connection`,
  `transfer-encoding`, `upgrade`) are dropped, names are lowercased, and
  `content-length` is the length of the body this adapter writes. A
  header the book refuses answers 500 with no body.

  `upgrade/3` and `push/3` are `{:error, :not_supported}`; WebSockets
  stay on HTTP/1.1 (RFC 8441 is not served).
  """

  @behaviour Plug.Conn.Adapter

  alias MuroPlug.H2.{Headers, Sem}
  alias MuroPlug.{HTTP, Telemetry}
  alias ThousandIsland.Socket

  defstruct [
    :session,
    :sid,
    :socket,
    :peer,
    :sock,
    method: "GET",
    head: false,
    body: :done,
    buffered: <<>>,
    ended: false
  ]

  @type t :: %__MODULE__{}

  @sent_key {__MODULE__, :sent}
  @body_error_key {__MODULE__, :body_error}
  @file_slice 65_536
  @forbidden ["connection", "keep-alive", "proxy-connection", "transfer-encoding", "upgrade"]

  @doc false
  # True once this stream's process has begun a response.
  def sent_key, do: @sent_key

  @doc false
  # How the request body failed in this process, if it did: `{:status, 413}`
  # or `{:abort, reason}`. The Plug contract's `{:error, reason}` carries no
  # payload, so the worker reads it here.
  def body_error_key, do: @body_error_key

  ## Responses

  @impl true
  def send_resp(%__MODULE__{} = p, status, headers, body) do
    size = IO.iodata_length(body)
    bodyless = bodyless?(status)
    length = if status in 100..199 or status in [204, 304], do: [], else: [content_length(size)]

    case block(status, headers, length) do
      {:ok, block} ->
        end_stream = bodyless or p.head or size == 0
        data = if end_stream, do: nil, else: {body, true}
        deliver(p, {:headers, block, end_stream}, data)

      {:error, fault} ->
        refuse(p, fault)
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

    bodyless = bodyless?(status)
    # Match send_resp/4: 1xx/204/304 omit content-length; HEAD and
    # ordinary statuses keep the length of the file (and send no body
    # for HEAD or a zero-length file).
    extra = if bodyless, do: [], else: [content_length(length)]

    case block(status, headers, extra) do
      {:ok, block} when bodyless or length == 0 or p.head ->
        deliver(p, {:headers, block, true}, nil)

      {:ok, block} ->
        file_response(p, block, path, offset, length)

      {:error, fault} ->
        refuse(p, fault)
    end
  end

  @impl true
  def send_chunked(%__MODULE__{} = p, status, headers) do
    case block(status, headers, []) do
      {:ok, block} ->
        end_stream = bodyless?(status) or p.head
        deliver(p, {:headers, block, end_stream}, nil)

      {:error, fault} ->
        refuse(p, fault)
    end
  end

  @impl true
  def chunk(%__MODULE__{ended: true}, _body), do: :ok

  def chunk(%__MODULE__{} = p, body) do
    case IO.iodata_length(body) do
      0 ->
        {:ok, nil, p}

      _ ->
        case call(p, nil, {body, false}) do
          :ok ->
            Telemetry.add_resp(IO.iodata_length(body))
            {:ok, nil, p}

          {:error, reason} ->
            {:error, reason}
        end
    end
  end

  @impl true
  def inform(%__MODULE__{} = p, status, headers) when status in 100..199 do
    case block(status, headers, []) do
      {:ok, block} -> call(p, {:inform, block}, nil)
      {:error, _fault} -> {:error, :invalid_header}
    end
  end

  def inform(%__MODULE__{}, _status, _headers), do: {:error, :not_supported}

  @doc false
  # The end of a response that was sent in chunks.
  def finish_chunked(%__MODULE__{ended: true}), do: :ok
  def finish_chunked(%__MODULE__{} = p), do: call(p, nil, {<<>>, true})

  @impl true
  def upgrade(%__MODULE__{}, _protocol, _opts), do: {:error, :not_supported}

  @impl true
  def push(_payload, _path, _headers), do: {:error, :not_supported}

  # A file body leaves in slices, each written before the next is read.
  defp file_response(p, block, path, offset, length) do
    case File.open(path, [:read, :raw, :binary]) do
      {:ok, io} ->
        try do
          send_slices(p, io, block, offset, length)
        after
          File.close(io)
        end

      {:error, _} = error ->
        raise File.Error, reason: elem(error, 1), action: "open", path: path
    end
  end

  defp send_slices(p, io, block, offset, length) do
    case slice(io, offset, length) do
      {:ok, data} ->
        last = byte_size(data) == length
        Process.put(@sent_key, true)

        case call(p, {:headers, block, false}, {data, last}) do
          :ok when last ->
            Telemetry.add_resp(byte_size(data))
            {:ok, nil, %{p | ended: true}}

          :ok ->
            Telemetry.add_resp(byte_size(data))
            send_rest(p, io, offset + byte_size(data), length - byte_size(data))

          {:error, _} ->
            {:ok, nil, %{p | ended: true}}
        end

      :short ->
        reset(p, 2)
        {:ok, nil, %{p | ended: true}}
    end
  end

  defp send_rest(p, io, offset, left) do
    case slice(io, offset, left) do
      {:ok, data} ->
        last = byte_size(data) == left

        case call(p, nil, {data, last}) do
          :ok when last ->
            Telemetry.add_resp(byte_size(data))
            {:ok, nil, %{p | ended: true}}

          :ok ->
            Telemetry.add_resp(byte_size(data))
            send_rest(p, io, offset + byte_size(data), left - byte_size(data))

          {:error, _} ->
            {:ok, nil, %{p | ended: true}}
        end

      :short ->
        reset(p, 2)
        {:ok, nil, %{p | ended: true}}
    end
  end

  # The file ended before the length it was promised: the response cannot
  # be completed, so the stream is reset.
  defp slice(io, offset, left) do
    case :file.pread(io, offset, min(left, @file_slice)) do
      {:ok, data} -> {:ok, data}
      _ -> :short
    end
  end

  defp deliver(p, headers, data) do
    Process.put(@sent_key, true)

    case call(p, headers, data) do
      :ok ->
        # After the session has written the frames. A refused block
        # sends an empty 500 through here with no body, and a failed
        # write does not count.
        count_written(data)
        {:ok, nil, %{p | ended: ended?(headers, data)}}

      {:error, _} ->
        {:ok, nil, %{p | ended: true}}
    end
  end

  defp count_written({body, _end}) do
    n = IO.iodata_length(body)
    if n > 0, do: Telemetry.add_resp(n), else: :ok
  end

  defp count_written(_data), do: :ok

  defp ended?({:headers, _, true}, _data), do: true
  defp ended?(_headers, {_, true}), do: true
  defp ended?(_headers, _data), do: false

  # A header block the book refused: 500, no body. The Plug sees a sent
  # response, and the reason is logged.
  defp refuse(p, fault) do
    require Logger
    Logger.error("MuroPlug: response header refused by the HTTP/2 book (fault #{fault})")
    {:ok, block} = block(500, [], [content_length(0)])
    deliver(p, {:headers, block, true}, nil)
  end

  defp content_length(n), do: {"content-length", Integer.to_string(n)}

  defp bodyless?(status), do: status in 100..199 or status in [204, 304]

  ## The header block

  # Judge `:status`, the Plug's headers, and the host's with the h2sem
  # book (response mode), and encode them.
  defp block(status, headers, extra) do
    fields =
      [{":status", Integer.to_string(status)}] ++
        clean(headers) ++ extra ++ date(headers)

    hs =
      Enum.reduce(fields, Sem.hsInit(), fn {n, v}, hs -> Sem.fieldStep(:mResponse, hs, n, v) end)

    hs = Sem.blockEnd(:mResponse, hs)

    case Sem.hsFault(hs) do
      0 -> {:ok, Headers.encode(fields)}
      fault -> {:error, fault}
    end
  end

  defp clean(headers) do
    for {name, value} <- headers,
        name = downcase(name),
        name not in @forbidden and name != "content-length",
        do: {name, to_string(value)}
  end

  defp date(headers) do
    if Enum.any?(headers, fn {n, _} -> downcase(n) == "date" end),
      do: [],
      else: [{"date", HTTP.date()}]
  end

  # `String.downcase/1`, without its Unicode walk for a name that is
  # already lowercase ASCII (what Plug writes).
  defp downcase(name) when is_binary(name) do
    if lower_ascii?(name), do: name, else: String.downcase(name)
  end

  defp downcase(name), do: name |> to_string() |> String.downcase()

  defp lower_ascii?(<<c, rest::binary>>) when c < ?A or (c > ?Z and c < 128),
    do: lower_ascii?(rest)

  defp lower_ascii?(<<>>), do: true
  defp lower_ascii?(_), do: false

  ## A call to the connection

  # One response write, answered once its frames are written.
  defp call(%__MODULE__{session: session, sid: sid}, headers, data) do
    ref = make_ref()
    send(session, {:muro_h2, :send, {self(), ref}, sid, headers, data})

    receive do
      {^ref, reply} -> reply
    end
  end

  defp reset(%__MODULE__{session: session, sid: sid}, code),
    do: send(session, {:muro_h2, :reset, sid, code})

  ## Request body

  @impl true
  def read_req_body(%__MODULE__{body: :done, buffered: <<>>} = p, _opts), do: {:ok, <<>>, p}

  def read_req_body(%__MODULE__{} = p, opts) do
    length = Keyword.get(opts, :length, 8_000_000)
    timeout = Keyword.get(opts, :read_timeout, 15_000)
    read(p, p.buffered, length, timeout)
  end

  # Collect DATA until `length` octets are held or the body ends.
  defp read(p, acc, length, _timeout) when byte_size(acc) >= length do
    head = binary_part(acc, 0, length)
    rest = binary_part(acc, length, byte_size(acc) - length)

    if rest == <<>> and p.body == :done,
      do: {:ok, head, %{p | buffered: <<>>}},
      else: {:more, head, %{p | buffered: rest}}
  end

  defp read(%__MODULE__{body: :done} = p, acc, _length, _timeout),
    do: {:ok, acc, %{p | buffered: <<>>}}

  defp read(%__MODULE__{sid: sid, session: session} = p, acc, length, timeout) do
    receive do
      {:muro_h2_body, ^sid, {:data, data}} ->
        send(session, {:muro_h2, :consumed, sid, byte_size(data)})
        read(p, <<acc::binary, data::binary>>, length, timeout)

      {:muro_h2_body, ^sid, :eof} ->
        read(%{p | body: :done}, acc, length, timeout)

      {:muro_h2_body, ^sid, {:error, :too_large}} ->
        Process.put(@body_error_key, {:status, 413})
        {:error, :too_large}
    after
      timeout ->
        Process.put(@body_error_key, {:abort, :timeout})
        {:error, :timeout}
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
  def get_http_protocol(%__MODULE__{}), do: :"HTTP/2"
end
