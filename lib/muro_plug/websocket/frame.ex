defmodule MuroPlug.WebSocket.Frame do
  @moduledoc false
  # RFC 6455 §5 framing on top of the generated `MuroPlug.Ws.Frame`
  # (`ws/frame.muro`) and `MuroPlug.Ws.Utf8` (`ws/utf8.muro`) books.
  #
  # The books decide every frame header check (opcode, RSV, MASK,
  # control-frame rules, minimal 16/64-bit lengths, 64-bit MSB, frame
  # size cap), Close payload rules, and strict RFC 3629 UTF-8.
  # Host code keeps payload unmasking (`:crypto.exor`), outgoing server
  # header encoding (using the book's `opWord`), RFC 7692 RSV1
  # passthrough on compressed data start frames, and the three IANA
  # close codes (1012..1014) outside RFC 6455 §7.4.1.

  alias MuroPlug.Ws.Frame, as: WsFrame
  alias MuroPlug.Ws.Utf8, as: WsUtf8

  @type opcode :: :continuation | :text | :binary | :close | :ping | :pong
  @type frame :: {fin :: boolean(), opcode(), payload :: binary(), rsv1 :: boolean()}
  @type error :: {:error, 1002 | 1009, atom()}

  # Maximum 63-bit RFC 6455 payload length, used when max_frame_size is :infinity.
  @max_u63 0x7FFFFFFFFFFFFFFF
  @max_header 14
  @non_ascii for b <- 128..255, do: <<b>>

  @doc """
  One client frame from the front of `buf`: `{:ok, frame, rest}` with
  the payload unmasked, `:more` when the frame is not all here yet, or
  `{:error, close_code, reason}` as soon as the header shows a
  violation (before its payload arrives).

  Options:
    * `:allow_rsv1` — whether RSV1 (`0x40`) may be accepted on a data
      start frame for RFC 7692 `permessage-deflate` (default `true`).
  """
  @spec parse(binary(), non_neg_integer() | :infinity, keyword()) ::
          {:ok, frame(), binary()} | :more | error()
  def parse(buf, max, opts \\ []) do
    allow_rsv1? = Keyword.get(opts, :allow_rsv1, true)

    case header(buf, max, allow_rsv1?) do
      {:ok, fin, opcode, rsv1, len, key, have} when byte_size(have) >= len ->
        <<payload::binary-size(^len), tail::binary>> = have
        {:ok, {fin, opcode, unmask(payload, key), rsv1}, tail}

      {:ok, _, _, _, _, _, _} ->
        :more

      other ->
        other
    end
  end

  @doc """
  The header is complete and the payload is not. `have` is the masked
  payload octets present, shorter than `len`. The mask `key` cycles
  from payload offset 0.
  """
  @spec partial(binary(), non_neg_integer() | :infinity, keyword()) ::
          {:ok, {boolean(), opcode(), boolean(), non_neg_integer(), <<_::32>>, binary()}}
          | :more
          | error()
  def partial(buf, max, opts \\ []) do
    allow_rsv1? = Keyword.get(opts, :allow_rsv1, true)

    case header(buf, max, allow_rsv1?) do
      {:ok, fin, opcode, rsv1, len, key, have} when byte_size(have) < len ->
        {:ok, {fin, opcode, rsv1, len, key, have}}

      {:ok, _, _, _, _, _, _} ->
        :more

      other ->
        other
    end
  end

  defp header(<<b0, b1, _::binary>> = buf, max, allow_rsv1?) do
    rsv1? = Bitwise.band(b0, 0x40) != 0
    head_len = min(byte_size(buf), @max_header)
    raw_head = binary_part(buf, 0, head_len)

    # ws/frame.muro models RFC 6455 without extensions, so rsvZero rejects
    # RSV1-3. For RFC 7692 permessage-deflate, RSV1 is allowed only on a
    # data start frame when compression is enabled; clearing only RSV1
    # lets parseHead validate RSV2/RSV3 and every other RFC 6455 rule.
    head =
      if allow_rsv1? and rsv1? and WsFrame.isStart(WsFrame.opOf(Bitwise.band(b0, 0x0F))) do
        <<Bitwise.band(b0, 0xBF), binary_part(raw_head, 1, head_len - 1)::binary>>
      else
        raw_head
      end

    case WsFrame.parseHead(head, :roleServer, max_u64(max)) do
      {:frame, 0, _code, fin, op_word, len, hlen, _masked} ->
        key = binary_part(buf, hlen - 4, 4)
        have = binary_part(buf, hlen, byte_size(buf) - hlen)
        {:ok, fin == 1, opcode_of(WsFrame.opOf(op_word)), rsv1?, len, key, have}

      {:frame, 1, _code, _fin, _op, _len, _hlen, _masked} ->
        :more

      {:frame, 2, code, _fin, _op, _len, _hlen, _masked} ->
        head_b0 = :binary.at(head, 0)
        {:error, code, fault_reason(code, head_b0, b1)}
    end
  end

  defp header(buf, max, _allow_rsv1?) do
    case WsFrame.parseHead(buf, :roleServer, max_u64(max)) do
      {:frame, 1, _code, _fin, _op, _len, _hlen, _masked} -> :more
      {:frame, 2, code, _fin, _op, _len, _hlen, _masked} -> {:error, code, :bad_header}
    end
  end

  defp fault_reason(code, _b0, _b1) when code == 1009, do: :frame_too_big

  defp fault_reason(_code, b0, b1) do
    fault =
      WsFrame.headFault(
        WsFrame.finOf(b0),
        WsFrame.rsvZero(b0),
        WsFrame.opOf(Bitwise.band(b0, 0x0F)),
        WsFrame.maskedOf(b1),
        :roleServer,
        WsFrame.formOf(Bitwise.band(b1, 0x7F))
      )

    case fault do
      :hfRsv -> :reserved_bits
      :hfOpcode -> :reserved_opcode
      :hfMask -> :unmasked_frame
      :hfControlFin -> :fragmented_control
      :hfControlLen -> :oversized_control
      :hfNone -> :bad_length
    end
  end

  defp max_u64(:infinity), do: @max_u63
  defp max_u64(n) when is_integer(n) and n > @max_u63, do: @max_u63
  defp max_u64(n) when is_integer(n) and n >= 0, do: n

  defp opcode_of(:opCont), do: :continuation
  defp opcode_of(:opText), do: :text
  defp opcode_of(:opBinary), do: :binary
  defp opcode_of(:opClose), do: :close
  defp opcode_of(:opPing), do: :ping
  defp opcode_of(:opPong), do: :pong

  @doc false
  def book_op(:continuation), do: :opCont
  def book_op(:text), do: :opText
  def book_op(:binary), do: :opBinary
  def book_op(:close), do: :opClose
  def book_op(:ping), do: :opPing
  def book_op(:pong), do: :opPong

  @doc "XOR `payload` with the 4-octet `key` repeated (masking is its own inverse)."
  @spec unmask(binary(), <<_::32>>) :: binary()
  def unmask(<<>>, _key), do: <<>>

  def unmask(payload, <<_::32>> = key) do
    unmask_at(payload, key, 0)
  end

  @doc """
  XOR `payload` with the 4-octet `key`, starting at payload offset `at`.
  The key cycles, so octet `at + i` uses `key` octet `rem(at + i, 4)`.
  """
  @spec unmask_at(binary(), <<_::32>>, non_neg_integer()) :: binary()
  def unmask_at(<<>>, _key, _at), do: <<>>

  def unmask_at(payload, <<a, b, c, d>>, at) do
    key =
      case rem(at, 4) do
        0 -> <<a, b, c, d>>
        1 -> <<b, c, d, a>>
        2 -> <<c, d, a, b>>
        3 -> <<d, a, b, c>>
      end

    n = byte_size(payload)
    :crypto.exor(payload, binary_part(:binary.copy(key, div(n + 3, 4)), 0, n))
  end

  @doc "An unmasked, final server frame. Set `rsv1: true` for a compressed data frame."
  @spec encode(opcode(), iodata(), keyword()) :: iodata()
  def encode(opcode, payload, opts \\ []) do
    rsv1 = if Keyword.get(opts, :rsv1, false), do: 1, else: 0
    op_word = WsFrame.opWord(book_op(opcode))
    [<<1::1, rsv1::1, 0::2, op_word::4>>, length_bytes(IO.iodata_length(payload)), payload]
  end

  defp length_bytes(n) when n < 126, do: <<0::1, n::7>>
  defp length_bytes(n) when n < 65_536, do: <<0::1, 126::7, n::16>>
  defp length_bytes(n), do: <<0::1, 127::7, n::64>>

  @doc """
  A close frame's payload (§5.5.1, §7.4): `{:ok, nil, ""}` for none,
  `{:ok, code, reason}`, or an error for a 1-octet body, a code that
  must not be sent, or (when `utf8?`) a reason that is not UTF-8.
  """
  @spec close_payload(binary(), boolean()) ::
          {:ok, nil | 1000..4999, binary()} | {:error, 1002 | 1007, atom()}
  def close_payload(payload, utf8?) when is_binary(payload) do
    len = byte_size(payload)

    {code, reason} =
      if len >= 2,
        do: {close_code_of(payload), binary_part(payload, 2, len - 2)},
        else: {0, <<>>}

    reason_ok = not utf8? or WsUtf8.utf8Check(reason) == :textOk
    kind = WsFrame.closeKind(len, code, reason_ok)

    case kind do
      :closeEmpty ->
        {:ok, nil, <<>>}

      :closeOk ->
        {:ok, code, reason}

      :closeShort ->
        {:error, WsFrame.closeReply(kind, code), :bad_close_payload}

      :closeReason ->
        {:error, WsFrame.closeReply(kind, code), :bad_close_reason}

      :closeCode when code in 1012..1014 ->
        # ws/frame.muro validCode covers RFC 6455 §7.4.1 (1000..1003,
        # 1007..1011, 3000..4999). IANA registered 1012..1014 later;
        # keep accepting them here (1012 is also sent on restart).
        if reason_ok,
          do: {:ok, code, reason},
          else: {:error, WsFrame.closeReply(:closeReason, code), :bad_close_reason}

      :closeCode ->
        {:error, WsFrame.closeReply(kind, code), :bad_close_code}
    end
  end

  defp close_code_of(<<code::16, _::binary>>), do: code

  @doc "Close codes a peer may send (§7.4.1 and the IANA registry; 3000-4999 private)."
  @spec valid_close_code?(integer()) :: boolean()
  def valid_close_code?(code) when is_integer(code) and code >= 0 and code <= 0xFFFF do
    WsFrame.validCode(code) or code in 1012..1014
  end

  def valid_close_code?(_code), do: false

  @doc false
  # Feed `bin` through `MuroPlug.Ws.Utf8.utf8Step/2`. From `:uAccept`,
  # ASCII runs (< 0x80) are skipped with `:binary.match/3`:
  # `ascii-keeps-accept` in ws/utf8.muro proves `utf8Next(:uAccept, :cAscii)`
  # is `:uAccept`. `:uReject` absorbs (`reject-absorbs`), so scanning stops
  # at the first invalid octet.
  def utf8_feed(:uReject, _bin), do: :uReject
  def utf8_feed(state, <<>>), do: state

  def utf8_feed(state, bin) when is_binary(bin) do
    utf8_walk(state, bin, 0, byte_size(bin))
  end

  defp utf8_walk(:uReject, _bin, _pos, _size), do: :uReject
  defp utf8_walk(state, _bin, pos, size) when pos >= size, do: state

  defp utf8_walk(:uAccept, bin, pos, size) do
    b = :binary.at(bin, pos)

    cond do
      b >= 128 ->
        utf8_walk(WsUtf8.utf8Step(:uAccept, b), bin, pos + 1, size)

      pos + 1 >= size ->
        :uAccept

      true ->
        case :binary.match(bin, non_ascii_pattern(), scope: {pos + 1, size - pos - 1}) do
          :nomatch ->
            :uAccept

          {at, 1} ->
            utf8_walk(WsUtf8.utf8Step(:uAccept, :binary.at(bin, at)), bin, at + 1, size)
        end
    end
  end

  defp utf8_walk(state, bin, pos, size) do
    st = WsUtf8.utf8Step(state, :binary.at(bin, pos))
    utf8_walk(st, bin, pos + 1, size)
  end

  defp non_ascii_pattern do
    case :persistent_term.get({__MODULE__, :non_ascii}, nil) do
      nil ->
        pat = :binary.compile_pattern(@non_ascii)
        :persistent_term.put({__MODULE__, :non_ascii}, pat)
        pat

      pat ->
        pat
    end
  end
end
