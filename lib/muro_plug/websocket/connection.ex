defmodule MuroPlug.WebSocket.Connection do
  @moduledoc false
  # One upgraded connection: RFC 6455 frames in and out of the
  # ThousandIsland.Socket, and the WebSock callbacks. MuroPlug.Handler
  # delegates every socket event and process message here once the 101
  # is written. Each function returns
  #
  #   {:continue, conn}  keep reading
  #   {:linger, conn}    the server sent a close: read until the client's
  #                      close or `close_timeout`, then drop the socket
  #   {:close, conn}     drop the socket now
  #
  # `terminate/2` runs at most once. :zlib streams opened for
  # permessage-deflate are closed there too.

  require Logger

  alias MuroPlug.Telemetry
  alias MuroPlug.WebSocket.{Frame, PerMessageDeflate}
  alias ThousandIsland.Socket

  defstruct [
    :handler,
    :hstate,
    :max_frame,
    :max_message,
    :timeout,
    :close_timeout,
    :compress,
    utf8: true,
    control?: false,
    terminate?: false,
    buf: <<>>,
    frag: nil,
    # Bytes of a text code point split across fragments or across TCP
    # chops of one frame. At most three. A prefix that cannot continue
    # a valid UTF-8 sequence closes with 1007 before the rest arrives.
    utf_rest: <<>>,
    # A data frame whose header is in hand and whose payload is not:
    # `{fin, opcode, rsv1, len, key, got, plain}`. `got` octets are
    # already unmasked into the `plain` iolist. Each new chop is
    # unmasked once, at offset `got`, and checked once.
    part: nil,
    # Octets of the current payload already accepted by `feed_utf8`.
    # The finished frame must not scan those bytes again.
    utf_fed: 0,
    phase: :open,
    # `{{:recv | :send, opcode}, {count, payload_bytes}}` for the
    # WebSocket span's `:stop` measurements. `:close` is reported as
    # `connection_close`.
    counts: %{},
    span: nil
  ]

  @type t :: %__MODULE__{}
  @type result :: {:continue, t()} | {:linger, t()} | {:close, t()}

  @close_timer {__MODULE__, :close_timeout}
  @coalesce 1024

  @doc """
  Check the upgrade's options before the 101 is written. Unknown keys
  (Phoenix passes its whole socket config) are ignored; a known key
  with a bad value raises `ArgumentError`.
  """
  @spec validate_opts!(keyword()) :: :ok
  def validate_opts!(opts) when is_list(opts) do
    Enum.each(opts, fn
      {key, value} when key in [:timeout, :max_frame_size, :max_message_size] ->
        unless value == :infinity or (is_integer(value) and value >= 0),
          do: bad_opt!(key, value, "a non-negative integer or :infinity")

      {:close_timeout, value} ->
        unless is_integer(value) and value >= 0,
          do: bad_opt!(:close_timeout, value, "a non-negative integer (milliseconds)")

      {:validate_utf8, value} ->
        unless is_boolean(value), do: bad_opt!(:validate_utf8, value, "a boolean")

      {:compress, value} ->
        unless is_boolean(value) or PerMessageDeflate.valid_deflate_opts?(value),
          do: bad_opt!(:compress, value, "a boolean or a keyword list of deflate options")

      {key, value} when key in [:deflate_options, :deflate_opts] ->
        unless value == [] or PerMessageDeflate.valid_deflate_opts?(value),
          do: bad_opt!(key, value, "a keyword list of deflate options")

      {key, nil} when key in [:fullsweep_after, :max_heap_size] ->
        :ok

      {:fullsweep_after, value} ->
        unless is_integer(value) and value >= 0,
          do: bad_opt!(:fullsweep_after, value, "a non-negative integer")

      {:max_heap_size, value} ->
        unless valid_max_heap_size?(value),
          do:
            bad_opt!(
              :max_heap_size,
              value,
              "a non-negative integer or a map with :size (a non-negative integer) and optional :kill, :error_logger, :include_shared_binaries booleans"
            )

      _other ->
        :ok
    end)
  end

  def validate_opts!(opts),
    do:
      raise(
        ArgumentError,
        "MuroPlug: WebSocket options must be a keyword list, got: #{inspect(opts)}"
      )

  defp valid_max_heap_size?(n) when is_integer(n) and n >= 0, do: true

  defp valid_max_heap_size?(map) when is_map(map) do
    allowed = [:size, :kill, :error_logger, :include_shared_binaries]
    Map.has_key?(map, :size) and Map.keys(map) -- allowed == [] and heap_fields?(map)
  end

  defp valid_max_heap_size?(_), do: false

  defp heap_fields?(map) do
    heap_ok?(map, :size, &(is_integer(&1) and &1 >= 0)) and
      heap_ok?(map, :kill, &is_boolean/1) and
      heap_ok?(map, :error_logger, &is_boolean/1) and
      heap_ok?(map, :include_shared_binaries, &is_boolean/1)
  end

  defp heap_ok?(map, key, pred) do
    case Map.fetch(map, key) do
      :error -> key != :size
      {:ok, value} -> pred.(value)
    end
  end

  defp bad_opt!(key, value, expected) do
    raise ArgumentError,
          "MuroPlug: WebSocket option #{inspect(key)} must be #{expected}, got: #{inspect(value)}"
  end

  @doc "The connection for `{handler, state, opts}` before `init/1` runs."
  @spec new(module(), keyword(), PerMessageDeflate.params() | nil) :: t()
  def new(handler, opts, compress \\ nil) do
    Code.ensure_loaded(handler)
    max_frame = Keyword.get(opts, :max_frame_size, 10_000_000)

    for flag <- [:fullsweep_after, :max_heap_size], value = opts[flag], value != nil do
      Process.flag(flag, value)
    end

    %__MODULE__{
      handler: handler,
      max_frame: max_frame,
      max_message: Keyword.get(opts, :max_message_size, max_frame),
      timeout: Keyword.get(opts, :timeout, 60_000),
      close_timeout: Keyword.get(opts, :close_timeout, 5_000),
      utf8: Keyword.get(opts, :validate_utf8, true),
      control?: function_exported?(handler, :handle_control, 2),
      terminate?: function_exported?(handler, :terminate, 2),
      compress: if(compress, do: PerMessageDeflate.open(compress, opts))
    }
  end

  @doc """
  `handler.init(state)`, then any bytes the client sent after the
  upgrade request (a first frame pipelined in the same packet).
  """
  @spec init(t(), term(), binary(), Socket.t()) :: result()
  def init(conn, state, tail, socket) do
    case callback(conn, :init, [state]) |> result(socket, conn) do
      {:continue, conn} when tail != <<>> -> handle_data(tail, socket, conn)
      other -> other
    end
  end

  ## Socket events

  @spec handle_data(binary(), Socket.t(), t()) :: result()
  def handle_data(data, socket, conn), do: frames(socket, %{conn | buf: conn.buf <> data})

  @spec handle_info(term(), Socket.t(), t()) :: result()
  def handle_info(@close_timer, _socket, %__MODULE__{phase: :closing} = conn), do: {:close, conn}

  def handle_info(_msg, _socket, %__MODULE__{phase: phase} = conn) when phase != :open,
    do: {:continue, conn}

  def handle_info(msg, socket, conn),
    do: callback(conn, :handle_info, [msg]) |> result(socket, conn)

  @doc "No client data for `timeout`: close with 1001. The socket closes after."
  def handle_timeout(socket, %__MODULE__{phase: :open} = conn) do
    conn = send_close(socket, conn, 1001)
    terminate(conn, :timeout)
  end

  def handle_timeout(_socket, conn), do: conn

  @doc "The server is shutting down: close with 1001."
  def handle_shutdown(socket, %__MODULE__{phase: :open} = conn) do
    conn = send_close(socket, conn, 1001)
    terminate(conn, :shutdown)
  end

  def handle_shutdown(_socket, conn), do: conn

  @doc "The client dropped the socket (or it errored) without a close handshake."
  def handle_close(conn), do: terminate(conn, {:error, :closed})
  def handle_error(reason, conn), do: terminate(conn, {:error, reason})

  ## Frames

  defp frames(socket, %{part: part} = conn) when is_tuple(part),
    do: more_payload(socket, conn)

  defp frames(socket, conn) do
    case Frame.parse(conn.buf, conn.max_frame) do
      :more ->
        open_partial(socket, conn)

      {:error, code, reason} ->
        fail(code, reason, socket, conn)

      {:ok, frame, rest} ->
        case frame(frame, socket, %{conn | buf: rest}) do
          {:continue, conn} -> frames(socket, conn)
          other -> other
        end
    end
  end

  # The header is complete and the payload is short. Uncompressed text
  # (and a continuation of uncompressed text) is unmasked and checked
  # now. Everything else stays buffered until `Frame.parse/2` can
  # return the whole frame: binary, `validate_utf8: false`, and
  # compressed text, which is checked after inflate.
  defp open_partial(socket, conn) do
    case Frame.partial(conn.buf, conn.max_frame) do
      {:ok, {fin, op, rsv1, len, key, have}} ->
        if utf_partial?(op, rsv1, conn) and have != <<>> do
          take_payload(socket, %{conn | buf: <<>>}, {fin, op, rsv1, len, key, 0, []}, have)
        else
          {:continue, conn}
        end

      {:error, code, reason} ->
        fail(code, reason, socket, conn)

      :more ->
        {:continue, conn}
    end
  end

  defp more_payload(socket, %{part: {fin, op, rsv1, len, key, got, plain}, buf: buf} = conn) do
    take_payload(
      socket,
      %{conn | part: nil, buf: <<>>},
      {fin, op, rsv1, len, key, got, plain},
      buf
    )
  end

  defp take_payload(_socket, conn, part, <<>>) do
    {:continue, %{conn | part: part}}
  end

  defp take_payload(socket, conn, {fin, op, rsv1, len, key, got, plain}, masked) do
    need = len - got
    take = min(need, byte_size(masked))
    <<chunk::binary-size(^take), rest::binary>> = masked
    plain_chunk = Frame.unmask_at(chunk, key, got)
    got = got + take
    done? = got == len

    case feed_utf8(conn, plain_chunk, fin and done?) do
      :error ->
        fail(1007, :invalid_utf8, socket, conn)

      {:ok, conn} ->
        plain = [plain, plain_chunk]

        if done? do
          data = IO.iodata_to_binary(plain)

          case frame({fin, op, data, rsv1}, socket, %{
                 conn
                 | part: nil,
                   buf: rest,
                   utf_fed: byte_size(data)
               }) do
            {:continue, conn} -> frames(socket, conn)
            other -> other
          end
        else
          {:continue, %{conn | part: {fin, op, rsv1, len, key, got, plain}, buf: rest}}
        end
    end
  end

  defp utf_partial?(:text, false, %{utf8: true, phase: :open, frag: nil}), do: true

  defp utf_partial?(
         :continuation,
         false,
         %{utf8: true, phase: :open, frag: {:text, _, _, _, false}}
       ),
       do: true

  defp utf_partial?(_op, _rsv1, _conn), do: false

  # Count the finished frame, then dispatch. Partial assembly calls
  # this once, with the unmasked payload, when the frame is complete.
  defp frame({_fin, op, data, _rsv1} = frame, socket, conn) do
    do_frame(frame, socket, tally(conn, :recv, op, data))
  end

  # After the server's close only the client's close matters (§5.5.1).
  defp do_frame({_fin, :close, _, _}, _socket, %__MODULE__{phase: :closing} = conn),
    do: {:close, conn}

  defp do_frame(_frame, _socket, %__MODULE__{phase: :closing} = conn), do: {:continue, conn}

  # RSV1 is only legal on the first frame of a data message, and only
  # when permessage-deflate was negotiated (RFC 7692 §7.2.3).
  defp do_frame({_fin, op, _data, true}, socket, conn)
       when op in [:continuation, :close, :ping, :pong] or is_nil(conn.compress),
       do: fail(1002, :reserved_bits, socket, conn)

  defp do_frame({_fin, op, _, _}, socket, %__MODULE__{frag: {_, _, _, _, _}} = conn)
       when op in [:text, :binary],
       do: fail(1002, :data_frame_mid_message, socket, conn)

  defp do_frame({true, op, data, rsv1}, socket, conn) when op in [:text, :binary],
    do: message(op, data, rsv1, socket, conn)

  defp do_frame({false, op, data, rsv1}, socket, conn) when op in [:text, :binary],
    do: fragment(op, data, rsv1, socket, conn)

  defp do_frame({_fin, :continuation, _, _}, socket, %__MODULE__{frag: nil} = conn),
    do: fail(1002, :unexpected_continuation, socket, conn)

  defp do_frame(
         {fin, :continuation, data, _rsv1},
         socket,
         %__MODULE__{frag: {op, chunks, n, size, rsv1}} = conn
       ) do
    size = size + byte_size(data)

    cond do
      too_big?(size, conn.max_message) ->
        fail(1009, :message_too_big, socket, conn)

      true ->
        case accept_text(op, data, rsv1, fin, conn) do
          :error ->
            fail(1007, :invalid_utf8, socket, conn)

          {:ok, conn} ->
            if fin do
              message(op, IO.iodata_to_binary(Enum.reverse([data | chunks])), rsv1, socket, %{
                conn
                | frag: nil,
                  utf_rest: <<>>
              })
            else
              {:continue, %{conn | frag: chunk(op, [data | chunks], n + 1, size, rsv1)}}
            end
        end
    end
  end

  defp do_frame({_fin, :ping, data, _}, socket, conn) do
    case Socket.send(socket, Frame.encode(:pong, data)) do
      :ok -> control(:ping, data, socket, tally(conn, :send, :pong, data))
      {:error, reason} -> {:close, terminate(conn, {:error, reason})}
    end
  end

  defp do_frame({_fin, :pong, data, _}, socket, conn), do: control(:pong, data, socket, conn)

  # The client's close: echo its code (§5.5.1), then drop the socket.
  defp do_frame({_fin, :close, payload, _}, socket, conn) do
    case Frame.close_payload(payload, conn.utf8) do
      {:ok, code, _reason} ->
        conn = send_close(socket, conn, if(code, do: code, else: :empty))
        {:close, terminate(conn, :remote)}

      {:error, code, reason} ->
        fail(code, reason, socket, conn)
    end
  end

  # Uncompressed text is checked as each fragment arrives and as the
  # payload bytes of a frame arrive. A trailing code point that can
  # still be valid UTF-8 stays in `utf_rest` (at most three bytes). A
  # prefix that cannot be valid UTF-8 fails here, so the peer does not
  # wait for the rest of the frame. Bytes already fed (`utf_fed`) are
  # not fed again. Compressed text is inflated with the finished
  # message, then checked in `check_utf8`.
  defp accept_text(op, data, rsv1, fin?, %{utf_fed: fed} = conn) do
    if op == :text and rsv1 == false and conn.utf8 do
      fresh =
        cond do
          fed <= 0 -> data
          fed >= byte_size(data) -> <<>>
          true -> binary_part(data, fed, byte_size(data) - fed)
        end

      feed_utf8(%{conn | utf_fed: 0}, fresh, fin?)
    else
      {:ok, %{conn | utf_fed: 0}}
    end
  end

  defp feed_utf8(%{utf_rest: rest} = conn, data, fin?) do
    input = if rest == <<>>, do: data, else: <<rest::binary, data::binary>>

    case :unicode.characters_to_binary(input, :utf8, :utf8) do
      bin when is_binary(bin) ->
        {:ok, %{conn | utf_rest: <<>>}}

      {:incomplete, _good, tail} ->
        cond do
          fin? -> :error
          valid_utf8_prefix?(tail) -> {:ok, %{conn | utf_rest: tail}}
          true -> :error
        end

      {:error, _good, _rest} ->
        :error
    end
  end

  # `:unicode` reports `F4 90`, `E0 80`, `ED A0`, and `C0` as
  # incomplete. RFC 3629 says none of those can be completed, so the
  # close is 1007 on that prefix.
  defp valid_utf8_prefix?(<<b>>) when b in 0xC2..0xDF, do: true
  defp valid_utf8_prefix?(<<0xE0>>), do: true
  defp valid_utf8_prefix?(<<b>>) when b in 0xE1..0xEC, do: true
  defp valid_utf8_prefix?(<<0xED>>), do: true
  defp valid_utf8_prefix?(<<b>>) when b in 0xEE..0xEF, do: true
  defp valid_utf8_prefix?(<<0xF0>>), do: true
  defp valid_utf8_prefix?(<<b>>) when b in 0xF1..0xF3, do: true
  defp valid_utf8_prefix?(<<0xF4>>), do: true
  defp valid_utf8_prefix?(<<0xE0, b>>) when b in 0xA0..0xBF, do: true
  defp valid_utf8_prefix?(<<b, c>>) when b in 0xE1..0xEC and c in 0x80..0xBF, do: true
  defp valid_utf8_prefix?(<<0xED, b>>) when b in 0x80..0x9F, do: true
  defp valid_utf8_prefix?(<<b, c>>) when b in 0xEE..0xEF and c in 0x80..0xBF, do: true
  defp valid_utf8_prefix?(<<0xF0, b>>) when b in 0x90..0xBF, do: true
  defp valid_utf8_prefix?(<<b, c>>) when b in 0xF1..0xF3 and c in 0x80..0xBF, do: true
  defp valid_utf8_prefix?(<<0xF4, b>>) when b in 0x80..0x8F, do: true
  defp valid_utf8_prefix?(<<0xF0, b, c>>) when b in 0x90..0xBF and c in 0x80..0xBF, do: true

  defp valid_utf8_prefix?(<<b, c, d>>)
       when b in 0xF1..0xF3 and c in 0x80..0xBF and d in 0x80..0xBF,
       do: true

  defp valid_utf8_prefix?(<<0xF4, b, c>>) when b in 0x80..0x8F and c in 0x80..0xBF, do: true
  defp valid_utf8_prefix?(_), do: false

  defp fragment(op, data, rsv1, socket, conn) do
    cond do
      too_big?(byte_size(data), conn.max_message) ->
        fail(1009, :message_too_big, socket, conn)

      true ->
        case accept_text(op, data, rsv1, false, conn) do
          {:ok, conn} ->
            {:continue, %{conn | frag: {op, [data], 1, byte_size(data), rsv1}}}

          :error ->
            fail(1007, :invalid_utf8, socket, conn)
        end
    end
  end

  # A fragmented message is {opcode, chunks newest first, chunk count,
  # octets, rsv1}. Every @coalesce chunks fold into one binary, so many
  # tiny fragments cost binaries, not a cons cell (and a refc binary) each.
  defp chunk(op, chunks, n, size, rsv1) when n >= @coalesce,
    do: {op, [IO.iodata_to_binary(Enum.reverse(chunks))], 1, size, rsv1}

  defp chunk(op, chunks, n, size, rsv1), do: {op, chunks, n, size, rsv1}

  defp message(op, data, rsv1, socket, conn) do
    case expand(op, data, rsv1, conn) do
      {:ok, data, conn} ->
        callback(conn, :handle_in, [{data, opcode: op}]) |> result(socket, conn)

      {:error, code, reason, conn} ->
        fail(code, reason, socket, conn)
    end
  end

  defp expand(op, data, false, conn) do
    if too_big?(byte_size(data), conn.max_message),
      do: {:error, 1009, :message_too_big, conn},
      else: check_utf8(op, data, conn)
  end

  # The opcode is still text or binary after inflate; UTF-8 is checked
  # on the decompressed text payload.
  defp expand(op, data, true, conn) do
    if too_big?(byte_size(data), conn.max_message) do
      {:error, 1009, :message_too_big, conn}
    else
      case PerMessageDeflate.inflate(data, conn.compress, conn.max_message) do
        {:ok, data, compress} ->
          check_utf8(op, data, %{conn | compress: compress})

        {:error, :message_too_big} ->
          {:error, 1009, :message_too_big, conn}

        {:error, _reason} ->
          {:error, 1007, :bad_deflate, conn}
      end
    end
  end

  # `utf_fed` covers this payload. `feed_utf8` already accepted it
  # with the frame's FIN bit, so a trailing incomplete sequence has
  # already failed. Do not scan those bytes again.
  defp check_utf8(:text, data, %{utf8: true, utf_fed: fed} = conn)
       when is_integer(fed) and fed > 0 and fed == byte_size(data) do
    {:ok, data, %{conn | utf_fed: 0, utf_rest: <<>>}}
  end

  defp check_utf8(:text, data, %{utf8: true} = conn) do
    if String.valid?(data),
      do: {:ok, data, %{conn | utf_fed: 0}},
      else: {:error, 1007, :invalid_utf8, conn}
  end

  defp check_utf8(_op, data, conn), do: {:ok, data, %{conn | utf_fed: 0}}

  defp control(op, data, socket, %__MODULE__{control?: true} = conn),
    do: callback(conn, :handle_control, [{data, opcode: op}]) |> result(socket, conn)

  defp control(_op, _data, _socket, conn), do: {:continue, conn}

  defp too_big?(_size, :infinity), do: false
  defp too_big?(size, max), do: size > max

  # Fail the connection (§7.1.7): a close frame with `code`, then drop it.
  defp fail(code, reason, socket, conn) do
    conn = send_close(socket, conn, code)
    {:close, terminate(%{conn | phase: :closed}, {:error, reason})}
  end

  ## WebSock results

  # init/1 takes the upgrade state; the others take the current state last.
  defp callback(conn, :init, [state]), do: call(conn.handler, :init, [state])
  defp callback(conn, fun, [arg]), do: call(conn.handler, fun, [arg, conn.hstate])

  defp call(mod, fun, args) do
    {:ok, apply(mod, fun, args)}
  catch
    kind, reason -> {:raised, kind, reason, __STACKTRACE__}
  end

  defp result({:ok, {:ok, state}}, _socket, conn), do: {:continue, %{conn | hstate: state}}

  defp result({:ok, {:push, msgs, state}}, socket, conn),
    do: push(msgs, socket, %{conn | hstate: state})

  defp result({:ok, {:reply, _term, msgs, state}}, socket, conn),
    do: push(msgs, socket, %{conn | hstate: state})

  defp result({:ok, {:stop, reason, state}}, socket, conn),
    do: stop(reason, code_for(reason), [], socket, %{conn | hstate: state})

  defp result({:ok, {:stop, reason, detail, state}}, socket, conn),
    do: stop(reason, detail, [], socket, %{conn | hstate: state})

  defp result({:ok, {:stop, reason, detail, msgs, state}}, socket, conn),
    do: stop(reason, detail, msgs, socket, %{conn | hstate: state})

  defp result({:ok, other}, socket, conn) do
    error = {:bad_return, other}
    Logger.error("MuroPlug: #{inspect(conn.handler)} returned #{inspect(other)}")
    conn = send_close(socket, conn, 1011)
    {:close, terminate(%{conn | phase: :closed}, {:error, error})}
  end

  defp result({:raised, kind, reason, stack}, socket, conn) do
    Logger.error(Exception.format(kind, reason, stack), crash_reason: {reason, stack})
    # The span ends as an exception, not a stop. `terminate/2` sees no span.
    conn = exception_span(conn, kind, reason, stack)
    _ = Socket.send(socket, close_frame(1011))
    {:close, terminate(%{conn | phase: :closed}, {:error, reason})}
  end

  defp push(msgs, socket, conn) do
    case encode_all(msgs, conn) do
      {:ok, data, tallies, conn} ->
        case Socket.send(socket, data) do
          :ok -> {:continue, commit_send(conn, tallies)}
          {:error, reason} -> {:close, terminate(%{conn | phase: :closed}, {:error, reason})}
        end

      {:error, reason, conn} ->
        conn = send_close(socket, conn, 1011)
        {:close, terminate(%{conn | phase: :closed}, {:error, reason})}
    end
  end

  # Encode while the :zlib streams are still open, write, then
  # `terminate/2` (which emits `:stop` and runs `WebSock.terminate/2`).
  # Outgoing data frames and the close payload count only after that
  # write succeeds, so a failed write does not inflate `:stop`. A failed
  # write on a clean stop becomes the span's `:error`; an error stop
  # keeps the reason the callback is given.
  defp stop(reason, detail, msgs, socket, conn) do
    close_reason = if reason == :normal, do: :normal, else: {:error, reason}

    case encode_all(msgs, conn) do
      {:ok, data, tallies, conn} ->
        finish_stop(socket, conn, [data, close_frame(detail)], tallies, detail, close_reason)

      {:error, _reason, conn} ->
        finish_stop(socket, conn, close_frame(detail), [], detail, close_reason)
    end
  end

  defp finish_stop(socket, conn, data, tallies, detail, close_reason) do
    case Socket.send(socket, data) do
      :ok ->
        conn = conn |> commit_send(tallies) |> tally_close(detail) |> terminate(close_reason)
        Process.send_after(self(), @close_timer, conn.close_timeout)
        {:linger, %{conn | phase: :closing}}

      {:error, write_reason} ->
        conn = terminate(%{conn | phase: :closed}, stop_reason(close_reason, write_reason))
        {:close, conn}
    end
  end

  defp stop_reason(:normal, write_reason), do: {:error, write_reason}
  defp stop_reason({:error, _} = error, _write_reason), do: error

  defp code_for(:normal), do: 1000
  defp code_for(:shutdown), do: 1000
  defp code_for({:shutdown, :restart}), do: 1012
  defp code_for({:shutdown, _}), do: 1000
  defp code_for(_), do: 1011

  # Tallies are `{opcode, payload}` for frames not yet written.
  # `push/3` and `stop/5` commit them only after `Socket.send/2`
  # returns `:ok`. The payload is the bytes on the wire, compressed
  # when permessage-deflate is in use.
  defp encode_all(msgs, conn) when is_list(msgs) do
    Enum.reduce_while(msgs, {:ok, [], [], conn}, fn msg, {:ok, acc, tallies, conn} ->
      case encode_one(msg, conn) do
        {:ok, data, tally, conn} -> {:cont, {:ok, [acc, data], [tally | tallies], conn}}
        {:error, reason, conn} -> {:halt, {:error, reason, conn}}
      end
    end)
    |> unwrap_encode()
  end

  defp encode_all(msg, conn) do
    case encode_one(msg, conn) do
      {:ok, data, tally, conn} -> {:ok, data, [tally], conn}
      {:error, reason, conn} -> {:error, reason, conn}
    end
  end

  defp unwrap_encode({:ok, data, tallies, conn}), do: {:ok, data, Enum.reverse(tallies), conn}
  defp unwrap_encode(other), do: other

  defp encode_one({op, nil}, conn) when op in [:text, :binary, :ping, :pong],
    do: encode_one({op, <<>>}, conn)

  defp encode_one({op, data}, conn) when op in [:text, :binary] do
    case maybe_deflate(data, conn) do
      {:ok, data, rsv1?, conn} ->
        {:ok, Frame.encode(op, data, rsv1: rsv1?), {op, data}, conn}

      {:error, reason, conn} ->
        {:error, reason, conn}
    end
  end

  defp encode_one({op, data}, conn) when op in [:ping, :pong],
    do: {:ok, Frame.encode(op, data), {op, data}, conn}

  defp commit_send(conn, tallies) do
    Enum.reduce(tallies, conn, fn {op, data}, conn -> tally(conn, :send, op, data) end)
  end

  defp maybe_deflate(data, %__MODULE__{compress: nil} = conn), do: {:ok, data, false, conn}

  defp maybe_deflate(data, %__MODULE__{compress: compress} = conn) do
    case PerMessageDeflate.deflate(data, compress) do
      {:ok, data, compress} -> {:ok, data, true, %{conn | compress: compress}}
      {:error, reason} -> {:error, reason, conn}
    end
  end

  defp close_frame(:empty), do: Frame.encode(:close, <<>>)
  defp close_frame(code) when is_integer(code), do: Frame.encode(:close, <<code::16>>)
  defp close_frame({code, nil}), do: close_frame(code)
  defp close_frame({code, reason}), do: Frame.encode(:close, [<<code::16>>, reason])

  defp terminate(conn, reason) do
    conn = conn |> close_compress() |> end_span(reason)

    if conn.terminate? do
      try do
        conn.handler.terminate(reason, conn.hstate)
      catch
        kind, error ->
          Logger.error(Exception.format(kind, error, __STACKTRACE__))
      end

      %{conn | terminate?: false, phase: closed_phase(conn)}
    else
      %{conn | phase: closed_phase(conn)}
    end
  end

  defp close_compress(%__MODULE__{compress: compress} = conn) do
    PerMessageDeflate.close(compress)
    %{conn | compress: nil}
  end

  defp closed_phase(%__MODULE__{phase: :open}), do: :closed
  defp closed_phase(%__MODULE__{phase: phase}), do: phase

  defp tally(conn, dir, op, data) do
    counts = conn.counts || %{}
    n = IO.iodata_length(data)
    {c, b} = Map.get(counts, {dir, op}, {0, 0})
    %{conn | counts: Map.put(counts, {dir, op}, {c + 1, b + n})}
  end

  # The close payload is the status code (2 octets) plus the reason,
  # not the frame header. `:empty` is a close with no code.
  defp send_close(socket, conn, spec) do
    case Socket.send(socket, close_frame(spec)) do
      :ok -> tally_close(conn, spec)
      {:error, _} -> conn
    end
  end

  defp tally_close(conn, :empty), do: tally(conn, :send, :close, <<>>)
  defp tally_close(conn, code) when is_integer(code), do: tally(conn, :send, :close, <<0::16>>)

  defp tally_close(conn, {code, nil}) when is_integer(code),
    do: tally(conn, :send, :close, <<0::16>>)

  defp tally_close(conn, {code, reason}) when is_integer(code),
    do: tally(conn, :send, :close, [<<code::16>>, reason])

  defp exception_span(%{span: nil} = conn, _kind, _reason, _stack), do: conn

  defp exception_span(%{span: span} = conn, kind, reason, stack) do
    Telemetry.span_exception(span, kind, reason, stack)
    %{conn | span: nil}
  end

  defp end_span(%{span: nil} = conn, _reason), do: conn

  defp end_span(%{span: span} = conn, reason) do
    meta =
      case reason do
        {:error, _} = error -> %{error: error}
        _ -> %{}
      end

    Telemetry.stop_span(span, Telemetry.websocket_measurements(conn.counts || %{}), meta)
    %{conn | span: nil}
  end
end
