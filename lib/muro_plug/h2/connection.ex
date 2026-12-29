defmodule MuroPlug.H2.Connection do
  @moduledoc false
  # One HTTP/2 connection (RFC 9113) as a value: bytes in, frames and
  # events out. It reads no socket and starts no process.
  #
  # Every protocol decision is the book's:
  #
  #   * `MuroPlug.H2.Frame` (`h2.muro`): the connection preface, each
  #     frame's structure (`checkFrame`), the open header block
  #     (`nextExpect`), the stream state table (`next` and `fault`), the
  #     SETTINGS rules, and the octets of every frame header written.
  #   * `MuroPlug.H2.Sem` (`h2sem.muro`): the flow-control windows
  #     (`windowUpdate`, `dataSend`, `dataRecv`, `initialUpdate`), each
  #     decoded field and block (`fieldStep`, `blockEnd`), and the DATA
  #     octets against `content-length` (`dataStep`, `finishStream`).
  #   * `MuroPlug.H2.Hpack` (`hpack.muro`) through `MuroPlug.H2.Headers`.
  #
  # This module keeps what the books leave to a host: the buffers, the
  # stream table, the dynamic table's strings, and the queue of frames.
  # It follows `c/host_h2.c` of muro-http, except that a request starts
  # when its headers are complete and its body is a stream of events, not
  # a buffer, and that a response body leaves as the windows allow.
  #
  # `input/2` and the response functions return the next `t()`. What the
  # caller owes comes out of `take_out/1` (bytes to write) and
  # `take_events/1`:
  #
  #   * `{:request, req}` a request's headers are complete
  #   * `{:body, sid, {:data, bin} | :eof | {:error, :too_large}}`
  #   * `{:cancel, sid}` the stream is over; stop its handler
  #   * `{:rejected, sid, status}` the connection answered a request
  #     itself (CONNECT is 501) and no worker runs
  #   * `{:reply, from, :ok | {:error, :closed}}` an answer to a
  #     `respond/5` call, to send once the bytes are written

  alias MuroPlug.H2.{Frame, Headers, Sem}

  @mask 0xFFFFFFFFFFFFFFFF

  @data 0
  @headers 1
  @priority 2
  @rst_stream 3
  @settings 4
  @ping 6
  @goaway_frame 7
  @window_update 8
  @continuation 9

  @no_error 0
  @protocol_error 1
  @internal_error 2
  @refused_stream 7
  @enhance_your_calm 11

  @rst_window_ms 10_000
  @rst_limit 1_000
  @ping_limit 64
  @settings_limit 64
  @max_settings_params 64
  @empty_limit 32
  # RFC 9113 6.5.2: SETTINGS_HEADER_TABLE_SIZE.
  @set_header_table 1
  # RFC 9113 6.9: a WINDOW_UPDATE increment is a 31-bit integer.
  @max_window 0x7FFFFFFF

  defmodule Strm do
    @moduledoc false
    defstruct id: 0,
              st: :ssIdle,
              send_win: 0,
              recv_win: 0,
              hdr: [],
              hdr_len: 0,
              hdr_conts: 0,
              hdr_es: false,
              fields: nil,
              headers_done: false,
              end_recv: false,
              end_sent: false,
              rst_sent: false,
              rst_recv: false,
              block_drop: false,
              has_len: 0,
              length: 0,
              got: 0,
              discard: false,
              total: 0,
              pending_wu: 0,
              job: nil,
              worker_done: false
  end

  alias __MODULE__.Strm

  defstruct cfg: nil,
            inb: <<>>,
            skip: 0,
            preface_ok: false,
            saw_settings: false,
            goaway: nil,
            draining: nil,
            peer_goaway: false,
            closing: false,
            paused: false,
            expect: 0,
            hdr_seq: 0,
            last_sid: 0,
            peer_max_frame: 16_384,
            peer_init_window: 65_535,
            send_conn: 65_535,
            recv_conn: 65_535,
            conn_pending: 0,
            dec: nil,
            enc: nil,
            streams: %{},
            active_streams: 0,
            closed_sids: [],
            jobs: [],
            out: [],
            out_size: 0,
            # `{sid, octets}` of response DATA queued in `out` and not yet
            # handed to the session. Payload only: the 9-octet frame
            # header is not a body byte. Cleared by `take_resp/1`.
            resp_out: [],
            events: [],
            rsts: {0, nil},
            pings: {0, nil},
            settings_frames: {0, nil},
            consec_empty: 0

  @type t :: %__MODULE__{}

  @defaults %{
    max_body: 8_000_000,
    max_concurrent_streams: 100,
    header_table_size: 4_096,
    initial_window_size: 65_535,
    max_frame_size: 16_384,
    connection_window: 1_048_576,
    max_header_block: 65_536,
    max_fields: 128,
    max_header_continuations: 32,
    out_pause: 1_048_576
  }

  @doc "The options of `new/1` with their defaults filled in."
  @spec config(map() | keyword()) :: map()
  def config(opts), do: Map.merge(@defaults, Map.new(opts))

  @doc "A new connection with the server's first SETTINGS queued."
  @spec new(map() | keyword()) :: t()
  def new(opts \\ %{}) do
    cfg = config(opts)

    %__MODULE__{
      cfg: cfg,
      dec: Headers.new_table(cfg.header_table_size),
      enc: Headers.new_enc_table(4_096)
    }
    |> put_frame(@settings, 0, 0, settings_payload(cfg))
  end

  # The server's SETTINGS: header table, push off, concurrency, and the
  # window and frame size when they are not the defaults.
  defp settings_payload(cfg) do
    entries =
      [{1, cfg.header_table_size}, {2, 0}, {3, cfg.max_concurrent_streams}] ++
        if(cfg.initial_window_size != 65_535, do: [{4, cfg.initial_window_size}], else: []) ++
        if(cfg.max_frame_size != 16_384, do: [{5, cfg.max_frame_size}], else: [])

    for {id, v} <- entries, into: <<>>, do: <<id::16, v::32>>
  end

  ## What the caller reads

  @doc "The frames queued so far, as iodata, and the connection with an empty queue."
  @spec take_out(t()) :: {iodata(), t()}
  def take_out(%__MODULE__{out: []} = c), do: {[], c}
  def take_out(%__MODULE__{out: out} = c), do: {rev_fast(out), %{c | out: [], out_size: 0}}

  @doc """
  Response DATA payload octets queued since the last take, oldest first.

  One `{stream_id, octets}` per DATA frame that was placed in the queue
  `take_out/1` returns. The session counts these only after that write
  succeeds. An empty DATA frame (end of stream, no payload) is omitted.
  """
  @spec take_resp(t()) :: {[{pos_integer(), non_neg_integer()}], t()}
  def take_resp(%__MODULE__{resp_out: []} = c), do: {[], c}
  def take_resp(%__MODULE__{resp_out: resp} = c), do: {rev_fast(resp), %{c | resp_out: []}}

  @doc "The events so far, oldest first."
  @spec take_events(t()) :: {list(), t()}
  def take_events(%__MODULE__{events: []} = c), do: {[], c}
  def take_events(%__MODULE__{events: ev} = c), do: {rev_fast(ev), %{c | events: []}}

  @doc false
  @spec take_all(t()) :: {list(), iodata(), [{pos_integer(), non_neg_integer()}], t()}
  def take_all(%__MODULE__{events: [], out: [], resp_out: []} = c), do: {[], [], [], c}

  def take_all(%__MODULE__{events: ev, out: out, resp_out: resp} = c) do
    {rev_fast(ev), rev_fast(out), rev_fast(resp),
     %{c | events: [], out: [], out_size: 0, resp_out: []}}
  end

  defp rev_fast([]), do: []
  defp rev_fast([a]), do: [a]
  defp rev_fast([b, a]), do: [a, b]
  defp rev_fast(list), do: :lists.reverse(list)

  @doc "True when the connection will send nothing more after the queue is written."
  @spec closing?(t()) :: boolean()
  def closing?(%__MODULE__{goaway: g, closing: closing}), do: g != nil or closing

  @doc "True when graceful server shutdown has queued GOAWAY NO_ERROR and refuses new streams."
  @spec draining?(t()) :: boolean()
  def draining?(%__MODULE__{draining: sid}), do: sid != nil

  @doc "True when work was left because the queue was full; call `resume/1` after writing it."
  @spec paused?(t()) :: boolean()
  def paused?(%__MODULE__{paused: p}), do: p

  @doc "The number of streams still in the table."
  @spec active(t()) :: non_neg_integer()
  def active(%__MODULE__{streams: streams}), do: map_size(streams)

  @doc """
  Returns a token identifying an incomplete header block currently in
  progress on the connection, or `nil` when no header block is pending.

  A header block is pending while waiting for `CONTINUATION` frames
  (`expect != 0`) or while an incomplete `HEADERS` frame is buffered in
  `inb`. The token stays constant across trickled bytes and intermediate
  `CONTINUATION` frames for the same block and changes only after a
  block finishes with `END_HEADERS`.
  """
  @spec pending_header(t()) :: non_neg_integer() | nil
  def pending_header(%__MODULE__{goaway: g}) when g != nil, do: nil
  def pending_header(%__MODULE__{expect: expect, hdr_seq: seq}) when expect != 0, do: seq

  def pending_header(%__MODULE__{
        preface_ok: true,
        skip: 0,
        inb: <<_::24, @headers, _::binary>>,
        hdr_seq: seq
      }),
      do: seq

  def pending_header(%__MODULE__{}), do: nil

  ## What happens to the connection

  @doc "Plaintext bytes from the peer."
  @spec input(t(), binary()) :: t()
  def input(%__MODULE__{goaway: g} = c, _data) when g != nil, do: c
  def input(%__MODULE__{inb: <<>>} = c, data), do: drive(%{c | inb: data})
  def input(%__MODULE__{} = c, data), do: drive(%{c | inb: <<c.inb::binary, data::binary>>})

  @doc "Continue after the queue was written."
  @spec resume(t()) :: t()
  def resume(%__MODULE__{} = c), do: drive(%{c | paused: false})

  @doc "The server is going away, or the connection was idle for too long: GOAWAY NO_ERROR."
  @spec shutdown(t()) :: t()
  def shutdown(%__MODULE__{} = c), do: %{goaway(c, @no_error) | closing: true}

  @doc """
  Graceful server shutdown (RFC 9113 6.8): queue GOAWAY NO_ERROR with the
  highest stream id accepted so far, keep serving streams already open,
  refuse new streams above that id, and close once no streams remain.

  Uses a single-step GOAWAY rather than RFC 9113 6.8's two-step
  `2^31 - 1` + PING sequence: the listen socket is already closed and
  shutdown is bounded by `:shutdown_timeout`, so skipping the extra
  round trip avoids delaying idle closes while any in-flight request
  already on the wire receives `REFUSED_STREAM` and is safe to retry.
  """
  @spec drain(t()) :: t()
  def drain(%__MODULE__{goaway: g} = c) when g != nil, do: %{c | closing: true}
  def drain(%__MODULE__{draining: sid} = c) when sid != nil, do: maybe_close(c)

  def drain(%__MODULE__{} = c) do
    c = put_frame(c, @goaway_frame, 0, 0, <<0::1, c.last_sid::31, @no_error::32>>)
    maybe_close(%{c | draining: c.last_sid})
  end

  @doc "An invalid or unfinished connection preface: GOAWAY PROTOCOL_ERROR."
  @spec preface_error(t()) :: t()
  def preface_error(%__MODULE__{} = c), do: %{goaway(c, @protocol_error) | closing: true}

  @doc """
  A handler wrote part of a response on stream `sid`, and `from` is told
  when the bytes are queued.

  `headers` is `{:headers, block, end_stream?}`, `{:inform, block}`, or
  nil. `data` is `{iodata, end_stream?}` or nil. The data leaves as the
  connection and stream windows allow; `from` hears `:ok` once all of it
  is queued, or `{:error, :closed}` if the stream or connection ends first.
  """
  @spec respond(t(), pos_integer(), tuple() | nil, {iodata(), boolean()} | nil, term()) :: t()
  def respond(%__MODULE__{} = c, sid, headers, data, from) do
    c =
      case Map.get(c.streams, sid) do
        nil -> reply(c, from, {:error, :closed})
        %Strm{rst_sent: true} -> reply(c, from, {:error, :closed})
        %Strm{end_sent: true} -> reply(c, from, {:error, :closed})
        %Strm{} = s -> respond_headers(c, s, headers, data, from)
      end

    drive_out(c)
  end

  defp respond_headers(c, s, nil, data, from), do: respond_data(c, s, data, from)

  defp respond_headers(c, s, {:inform, block}, data, from) do
    case send_event(s, :evSendHeaders) do
      {:ok, _st} -> c |> put_block(s.id, block, false) |> respond_data(s, data, from)
      :error -> reply(c, from, {:error, :closed})
    end
  end

  defp respond_headers(c, s, {:inform_fields, fields}, data, from) do
    case send_event(s, :evSendHeaders) do
      {:ok, _st} ->
        {enc, block} = Headers.encode_with_table(c.enc, fields)
        %{c | enc: enc} |> put_block(s.id, block, false) |> respond_data(s, data, from)

      :error ->
        reply(c, from, {:error, :closed})
    end
  end

  defp respond_headers(c, s, {:headers, block, es}, data, from) do
    ev = if es, do: :evSendHeadersEnd, else: :evSendHeaders

    case send_event(s, ev) do
      {:ok, st} ->
        finish_respond_headers(c, s, st, block, es, data, from)

      :error ->
        reply(c, from, {:error, :closed})
    end
  end

  defp respond_headers(c, s, {:headers_fields, fields, es}, data, from) do
    ev = if es, do: :evSendHeadersEnd, else: :evSendHeaders

    case send_event(s, ev) do
      {:ok, st} ->
        {enc, block} = Headers.encode_with_table(c.enc, fields)
        finish_respond_headers(%{c | enc: enc}, s, st, block, es, data, from)

      :error ->
        reply(c, from, {:error, :closed})
    end
  end

  defp finish_respond_headers(c, s, st, block, true, _data, from) do
    s = %{s | st: st, end_sent: true}

    c
    |> put_block(s.id, block, true)
    |> finish_or_put_stream(s)
    |> reply(from, :ok)
  end

  defp finish_respond_headers(
         %__MODULE__{jobs: [], goaway: nil, peer_max_frame: max} = c,
         s,
         st,
         block,
         false,
         {body, true} = data,
         from
       )
       when is_binary(body) and byte_size(block) <= max and byte_size(body) <= 256 and
              byte_size(body) <= max and c.out_size < c.cfg.out_pause do
    n = byte_size(body)
    a = Sem.dataSend(wrap(c.send_conn), wrap(s.send_win), max, n)

    with 0 <- Sem.acctClass(a),
         {:ok, st2} <- send_event(%{s | st: st}, :evSendDataEnd) do
      blen = byte_size(block)
      sid = s.id
      hflags = Frame.flagEndHeaders()
      dflags = Frame.flagEndStream()

      wire =
        <<Frame.encOctet(blen, @headers, hflags, sid, 0),
          Frame.encOctet(blen, @headers, hflags, sid, 1),
          Frame.encOctet(blen, @headers, hflags, sid, 2),
          Frame.encOctet(blen, @headers, hflags, sid, 3),
          Frame.encOctet(blen, @headers, hflags, sid, 4),
          Frame.encOctet(blen, @headers, hflags, sid, 5),
          Frame.encOctet(blen, @headers, hflags, sid, 6),
          Frame.encOctet(blen, @headers, hflags, sid, 7),
          Frame.encOctet(blen, @headers, hflags, sid, 8), block::binary,
          Frame.encOctet(n, @data, dflags, sid, 0), Frame.encOctet(n, @data, dflags, sid, 1),
          Frame.encOctet(n, @data, dflags, sid, 2), Frame.encOctet(n, @data, dflags, sid, 3),
          Frame.encOctet(n, @data, dflags, sid, 4), Frame.encOctet(n, @data, dflags, sid, 5),
          Frame.encOctet(n, @data, dflags, sid, 6), Frame.encOctet(n, @data, dflags, sid, 7),
          Frame.encOctet(n, @data, dflags, sid, 8), body::binary>>

      c =
        %{c | send_conn: signed(Sem.acctConn(a))}
        |> push(wire, 18 + blen + n)
        |> note_resp_out(sid, n)

      s = %{s | send_win: signed(Sem.acctStream(a)), st: st2, end_sent: true}

      c
      |> finish_or_put_stream(s)
      |> reply(from, :ok)
    else
      _ ->
        s = %{s | st: st, end_sent: false}
        c |> put_block(s.id, block, false) |> respond_data_direct(s, data, from)
    end
  end

  defp finish_respond_headers(c, s, st, block, false, data, from) do
    s = %{s | st: st, end_sent: false}
    c |> put_block(s.id, block, false) |> respond_data_direct(s, data, from)
  end

  defp respond_data(c, _s, nil, from), do: reply(c, from, :ok)

  defp respond_data(c, s, {data, es}, from) do
    s = fetch(c, s.id)
    respond_data_direct(c, s, {data, es}, from)
  end

  defp respond_data_direct(c, s, nil, from), do: c |> put_stream(s) |> reply(from, :ok)

  defp respond_data_direct(c, nil, _data, from), do: reply(c, from, {:error, :closed})

  defp respond_data_direct(c, %Strm{rst_sent: true}, _data, from),
    do: reply(c, from, {:error, :closed})

  defp respond_data_direct(c, s, {data, es}, from) do
    bin = if is_binary(data), do: data, else: IO.iodata_to_binary(data)
    n = byte_size(bin)

    cond do
      n == 0 and not es ->
        c |> put_stream(s) |> reply(from, :ok)

      c.jobs == [] and n <= c.peer_max_frame and c.out_size < c.cfg.out_pause and
          c.goaway == nil ->
        a = Sem.dataSend(wrap(c.send_conn), wrap(s.send_win), c.peer_max_frame, n)

        if Sem.acctClass(a) == 0 do
          ev = if es, do: :evSendDataEnd, else: :evSendData

          case send_event(s, ev) do
            {:ok, st} ->
              flags = if es, do: Frame.flagEndStream(), else: 0

              c =
                %{c | send_conn: signed(Sem.acctConn(a))}
                |> push(frame(@data, flags, s.id, bin, n), 9 + n)
                |> note_resp_out(s.id, n)

              s = %{s | send_win: signed(Sem.acctStream(a)), st: st, end_sent: s.end_sent or es}

              c
              |> finish_or_put_stream(s)
              |> reply(from, :ok)

            :error ->
              c |> put_stream(s) |> reply(from, {:error, :closed})
          end
        else
          enqueue_data(c, s, bin, es, from)
        end

      true ->
        enqueue_data(c, s, bin, es, from)
    end
  end

  defp enqueue_data(c, s, bin, es, from) do
    job = %{data: bin, off: 0, es: es, from: from}
    put_stream(%{c | jobs: c.jobs ++ [s.id]}, %{s | job: job})
  end

  @doc "A handler completed cleanly while its stream may still be open."
  @spec worker_done(t(), pos_integer()) :: t()
  def worker_done(%__MODULE__{} = c, sid) do
    case Map.get(c.streams, sid) do
      nil ->
        c

      %Strm{rst_sent: true} ->
        c

      %Strm{job: job} = s when job != nil ->
        put_stream(c, %{s | worker_done: true})

      %Strm{} = s ->
        c
        |> finish_worker_done(%{s | worker_done: true})
        |> drive_out()
    end
  end

  @doc """
  A handler consumed `n` request body octets on stream `sid`: the peer
  may send that many more.
  """
  @spec consumed(t(), pos_integer(), non_neg_integer()) :: t()
  def consumed(%__MODULE__{} = c, sid, n) do
    case Map.get(c.streams, sid) do
      nil -> c
      s -> c |> credit_stream(s, n) |> drive_out()
    end
  end

  @doc "A handler ended; if its response is not finished, the stream is reset."
  @spec worker_exit(t(), pos_integer(), term()) :: t()
  def worker_exit(%__MODULE__{} = c, sid, reason) do
    case Map.get(c.streams, sid) do
      nil ->
        c

      %Strm{rst_sent: true} ->
        c

      %Strm{} = s ->
        c =
          cond do
            not clean_exit?(reason) -> stream_rst(c, s, @internal_error)
            not s.end_sent -> stream_rst(c, s, @internal_error)
            # The response is complete while the request body is not: the
            # peer may stop sending it (RFC 9113 8.1).
            not s.end_recv -> stream_rst(c, s, @no_error)
            true -> c
          end

        drive_out(c)
    end
  end

  defp clean_exit?(:normal), do: true
  defp clean_exit?(:shutdown), do: true
  defp clean_exit?({:shutdown, _}), do: true
  defp clean_exit?(_), do: false

  @doc "A handler asks to reset its stream with `code`."
  @spec reset(t(), pos_integer(), non_neg_integer()) :: t()
  def reset(%__MODULE__{} = c, sid, code) do
    c =
      case Map.get(c.streams, sid) do
        nil -> c
        s -> stream_rst(c, s, code)
      end

    drive_out(c)
  end

  defp drive_out(c), do: c |> pump() |> release_done() |> maybe_close()

  ## Frames in

  defp drive(c) do
    c = process(c)
    c = if c.goaway == nil, do: pump(c), else: c
    c |> release_done() |> maybe_close()
  end

  defp process(%__MODULE__{goaway: g} = c) when g != nil, do: c

  defp process(%__MODULE__{out_size: n, cfg: %{out_pause: pause}} = c) when n >= pause,
    do: %{c | paused: true}

  defp process(c) do
    case step(c) do
      {:cont, c} -> process(c)
      {:wait, c} -> c
    end
  end

  # Skip the rest of a refused frame's payload.
  defp step(%__MODULE__{skip: skip, inb: inb} = c) when skip > 0 do
    n = min(skip, byte_size(inb))
    rest = binary_part(inb, n, byte_size(inb) - n)
    c = %{c | skip: skip - n, inb: rest}
    if c.skip > 0 or rest == <<>>, do: {:wait, c}, else: {:cont, c}
  end

  defp step(%__MODULE__{preface_ok: false, inb: inb} = c) do
    case Frame.checkPreface(inb) do
      :prefacePartial ->
        {:wait, c}

      :prefaceBad ->
        {:cont, goaway(c, @protocol_error)}

      :prefaceOk ->
        n = Frame.prefaceLen()
        c = %{c | inb: binary_part(inb, n, byte_size(inb) - n), preface_ok: true}
        {:cont, send_connection_window(c, max(c.cfg.connection_window - 65_535, 0))}
    end
  end

  defp step(%__MODULE__{inb: inb} = c) when byte_size(inb) < 9, do: {:wait, c}

  defp step(%__MODULE__{inb: inb} = c) do
    verdict = Frame.checkFrame(inb, c.cfg.max_frame_size, :roleServer, c.expect)
    {:verdict, _, code} = verdict
    cls = Frame.classOf(verdict)

    if cls == :clsMore do
      {:wait, c}
    else
      len = Frame.hdrLen(inb)
      ty = Frame.hdrType(inb)
      flags = Frame.hdrFlags(inb)
      sid = Frame.hdrSid(inb)
      total = 9 + len

      if byte_size(inb) < total do
        partial(c, cls, ty, flags, sid, code, total)
      else
        payload = binary_part(inb, 9, len)
        rem_size = byte_size(inb) - total
        next_inb = if rem_size == 0, do: <<>>, else: binary_part(inb, total, rem_size)
        c = %{c | inb: next_inb}
        c = handle_frame(c, cls, code, ty, flags, sid, payload)

        c =
          if c.goaway == nil do
            next_expect = Frame.nextExpect(ty, flags, sid, c.expect)

            hdr_seq =
              if (ty == @headers or ty == @continuation) and
                   Frame.has(flags, Frame.flagEndHeaders()),
                 do: c.hdr_seq + 1,
                 else: c.hdr_seq

            %{c | expect: next_expect, hdr_seq: hdr_seq}
          else
            c
          end

        if c.inb == <<>>, do: {:wait, c}, else: {:cont, c}
      end
    end
  end

  # The header refused the frame before its payload arrived.
  defp partial(c, :clsConn, _ty, _flags, _sid, code, _total), do: {:cont, goaway(c, code)}

  defp partial(c, :clsStream, ty, flags, sid, code, total)
       when ty not in [@headers, @continuation] do
    case state_recv(c, ty, flags, sid) do
      {:conn, ecode, c, _s} ->
        {:cont, goaway(c, ecode)}

      {_, _ecode, c, s} ->
        skip = total - byte_size(c.inb)
        c = if s, do: stream_rst(c, s, code), else: emit_rst(c, sid, code)
        {:cont, %{c | skip: skip, inb: <<>>}}
    end
  end

  # A header block is read whole so that a stream error still moves the
  # HPACK table.
  defp partial(c, _cls, _ty, _flags, _sid, _code, _total), do: {:wait, c}

  # The book's verdict, then the frame's own handling.
  defp handle_frame(c, cls, code, ty, flags, sid, payload) do
    cond do
      not c.saw_settings and (ty != @settings or Frame.has(flags, Frame.flagAck())) ->
        goaway(c, @protocol_error)

      # Only a client's HEADERS names a new stream, so its id must be odd.
      ty == @headers and sid != 0 and rem(sid, 2) == 0 ->
        goaway(c, @protocol_error)

      cls == :clsConn ->
        goaway(c, code)

      cls == :clsIgnore ->
        count_empty_frame(c)

      cls == :clsStream ->
        stream_error_frame(c, ty, flags, sid, code, payload)

      true ->
        dispatch(c, ty, flags, sid, payload)
    end
  end

  # The book calls the frame a stream error. A HEADERS still opens its
  # stream, and its block still moves the HPACK table.
  defp stream_error_frame(c, ty, flags, sid, code, payload) do
    case state_recv(c, ty, flags, sid) do
      {:conn, ecode, c, _s} ->
        goaway(c, ecode)

      {_, _ecode, c, s} ->
        headers? = ty == @headers

        c =
          if headers? and s == nil and sid > c.last_sid do
            c = put_stream(%{c | last_sid: sid}, new_stream(c, sid))
            {_, _, c, _} = state_recv(c, ty, flags, sid)
            c
          else
            c
          end

        s = fetch(c, sid)

        c =
          cond do
            s != nil -> stream_rst(c, s, code)
            sid != 0 -> emit_rst(c, sid, code)
            true -> c
          end

        if headers? and s != nil,
          do: c |> put_block_drop(sid) |> take_hdr_frag(sid, flags, payload, true),
          else: c
    end
  end

  defp dispatch(c, @settings, flags, _sid, payload), do: on_settings(c, flags, payload)

  defp dispatch(c, @ping, flags, _sid, payload) do
    if Frame.has(flags, Frame.flagAck()) do
      c
    else
      c = count_rate(c, :pings, @ping_limit)

      if c.goaway != nil,
        do: c,
        else: c |> reset_empty() |> put_frame(@ping, Frame.flagAck(), 0, payload)
    end
  end

  defp dispatch(c, @goaway_frame, _flags, _sid, _payload), do: %{c | peer_goaway: true}

  defp dispatch(c, @window_update, _flags, 0, payload) do
    case wu_apply(0, c.send_conn, Frame.wordAt(payload, 0)) do
      {:ok, w} -> reset_empty(%{c | send_conn: w})
      {_, code} -> goaway(c, code)
    end
  end

  defp dispatch(c, @window_update, flags, sid, payload) do
    incr = Frame.wordAt(payload, 0)

    case state_recv(c, @window_update, flags, sid) do
      {:conn, code, c, _s} ->
        goaway(c, code)

      {:stream, code, c, nil} ->
        emit_rst(c, sid, code)

      {:stream, code, c, s} ->
        stream_rst(c, s, code)

      {:ok, _, c, nil} ->
        c

      {:ok, _, c, s} ->
        case wu_apply(sid, s.send_win, incr) do
          {:ok, w} -> c |> reset_empty() |> put_stream(%{s | send_win: w})
          {:conn, code} -> goaway(c, code)
          {:stream, code} -> stream_rst(c, s, code)
        end
    end
  end

  defp dispatch(c, @headers, flags, sid, payload) do
    case Map.get(c.streams, sid) do
      nil -> open_stream(c, flags, sid, payload)
      s -> continue_stream(c, s, flags, payload)
    end
  end

  defp dispatch(c, @continuation, flags, sid, payload) do
    case Map.get(c.streams, sid) do
      nil -> goaway(c, @protocol_error)
      _ -> take_hdr_frag(c, sid, flags, payload, false)
    end
  end

  defp dispatch(c, @data, flags, sid, payload) do
    case state_recv(c, @data, flags, sid) do
      {:conn, code, c, _s} ->
        goaway(c, code)

      {:stream, code, c, s} ->
        # Count the frame against the connection window, then reset.
        c = on_data(c, s, sid, flags, payload)

        cond do
          c.goaway != nil -> c
          s != nil -> frame_rst(c, s, code)
          true -> emit_rst(c, sid, code)
        end

      {:ok, _, c, s} ->
        on_data(c, s, sid, flags, payload)
    end
  end

  defp dispatch(c, @rst_stream, flags, sid, _payload) do
    case state_recv(c, @rst_stream, flags, sid) do
      {:conn, code, c, _s} ->
        goaway(c, code)

      {_, _, c, nil} ->
        count_reset(c)

      {_, _, c, s} ->
        c = count_reset(c)
        s = fetch(c, s.id)

        c
        |> reset_empty()
        |> fail_job(s, {:error, :closed})
        |> put_stream_update(s.id, &%{&1 | rst_sent: true, rst_recv: true, job: nil})
        |> event({:cancel, s.id})
    end
  end

  defp dispatch(c, @priority, flags, sid, _payload) do
    case state_recv(c, @priority, flags, sid) do
      {:conn, code, c, _s} -> goaway(c, code)
      {:stream, code, c, nil} -> emit_rst(c, sid, code)
      {:stream, code, c, s} -> stream_rst(c, s, code)
      {:ok, _, c, _s} -> c
    end
  end

  defp dispatch(c, _ty, _flags, _sid, _payload), do: c

  ## SETTINGS

  defp on_settings(c, flags, payload) do
    case Frame.settingsCode(:roleServer, payload) do
      0 ->
        cond do
          Frame.has(flags, Frame.flagAck()) ->
            c

          byte_size(payload) > @max_settings_params * 6 ->
            goaway(c, @enhance_your_calm)

          true ->
            c = count_rate(c, :settings_frames, @settings_limit)

            if c.goaway != nil do
              c
            else
              case apply_settings(c, payload) do
                {:ok, c} ->
                  %{c | saw_settings: true}
                  |> reset_empty()
                  |> put_frame(@settings, Frame.flagAck(), 0, <<>>)

                {:error, c} ->
                  c
              end
            end
        end

      err ->
        goaway(c, err)
    end
  end

  defp apply_settings(c, <<>>), do: {:ok, c}

  defp apply_settings(c, <<id::16, val::32, rest::binary>>) do
    case apply_setting(c, id, val) do
      {:ok, c} -> apply_settings(c, rest)
      {:error, c} -> {:error, c}
    end
  end

  defp apply_setting(c, id, val) do
    cond do
      # A new initial window moves every stream's send window (6.9.2).
      id == Frame.setInitialWindow() ->
        result =
          Enum.reduce_while(c.streams, {:ok, c.streams}, fn {sid, s}, {:ok, acc} ->
            w = Sem.initialUpdate(c.peer_init_window, val, wrap(s.send_win))

            case Sem.winClass(w) do
              3 -> {:halt, {:error, Sem.winCode(w)}}
              0 -> {:cont, {:ok, Map.put(acc, sid, %{s | send_win: signed(Sem.winValue(w))})}}
              _ -> {:cont, {:ok, acc}}
            end
          end)

        case result do
          {:ok, streams} -> {:ok, %{c | streams: streams, peer_init_window: val}}
          {:error, code} -> {:error, goaway(c, code)}
        end

      id == Frame.setMaxFrame() ->
        if Frame.maxFrameOk(val), do: {:ok, %{c | peer_max_frame: val}}, else: {:ok, c}

      id == @set_header_table ->
        {:ok, %{c | enc: Headers.resize_enc_table(c.enc, val)}}

      true ->
        # Push, concurrency and the rest do not bind a server.
        {:ok, c}
    end
  end

  ## HEADERS, CONTINUATION, and the request they make

  defp open_stream(c, flags, sid, payload) do
    es = Frame.has(flags, Frame.flagEndStream())
    ev = if es, do: :evRecvHeadersEnd, else: :evRecvHeaders
    st0 = implied_state(c, sid, nil)

    # A new stream: the book says whether a HEADERS may open it.
    case Frame.fault(st0, ev) do
      :fNone ->
        too_many =
          c.active_streams >= c.cfg.max_concurrent_streams or c.peer_goaway or c.draining != nil

        st1 = Frame.next(st0, ev)
        s = %{new_stream(c, sid) | st: st1, hdr_es: es}
        c = %{c | last_sid: max(sid, c.last_sid)}

        cond do
          too_many ->
            c = c |> put_stream(s) |> stream_rst(s, @refused_stream)
            c |> put_block_drop(sid) |> take_hdr_frag(sid, flags, payload, true)

          Frame.has(flags, Frame.flagEndHeaders()) ->
            open_complete_headers(c, s, flags, payload, es)

          true ->
            c |> put_stream(s) |> take_hdr_frag(sid, flags, payload, true)
        end

      f ->
        code = code_of(Frame.faultCode(f))
        if Frame.faultClass(f) == :clsConn, do: goaway(c, code), else: emit_rst(c, sid, code)
    end
  end

  defp open_complete_headers(c, s, flags, payload, es) do
    case fragment(payload, flags, true) do
      :error ->
        goaway(c, @protocol_error)

      {:ok, frag} when byte_size(frag) > c.cfg.max_header_block ->
        goaway(c, @enhance_your_calm)

      {:ok, frag} ->
        case Headers.decode(c.dec, frag, :mRequest, true, c.cfg.max_fields) do
          {:error, code} ->
            goaway(c, code)

          {:ok, table, fields, hs} ->
            c = %{c | dec: table}
            hs = Sem.blockEnd(:mRequest, hs)

            case Sem.hsFault(hs) do
              0 ->
                s = %{
                  s
                  | has_len: Sem.hsHasLength(hs),
                    length: Sem.hsLength(hs),
                    headers_done: true
                }

                start_new_request(reset_empty(c), s, fields, es)

              _fault ->
                c |> put_stream(s) |> stream_rst(s, Sem.hsCode(hs))
            end
        end
    end
  end

  defp start_new_request(c, s, fields, es) do
    {method, scheme, authority, path, headers} = extract_request(fields)

    if method == "CONNECT" do
      c |> put_stream(s) |> reject(s, 501)
    else
      req = %{
        sid: s.id,
        method: method,
        scheme: scheme,
        authority: authority,
        path: path,
        headers: headers,
        content_length: if(s.has_len == 1, do: s.length),
        end_stream: es
      }

      cond do
        es ->
          s = %{s | end_recv: true}

          case Sem.finishStream(s.has_len, s.length, 0) do
            0 ->
              c |> put_new_stream(s) |> event({:request, req})

            fault ->
              c
              |> put_new_stream(s)
              |> event({:request, req})
              |> stream_rst(s, Sem.faultCode(fault))
          end

        s.has_len == 1 and s.length > c.cfg.max_body ->
          # The body cannot fit: say so now, and drop what follows.
          c
          |> put_new_stream(%{s | discard: true})
          |> event({:request, req})
          |> event({:body, s.id, {:error, :too_large}})

        true ->
          c |> put_new_stream(s) |> event({:request, req})
      end
    end
  end

  defp continue_stream(c, s, flags, payload) do
    case state_recv(c, @headers, flags, s.id) do
      {:conn, code, c, _s} ->
        goaway(c, code)

      {:stream, code, c, s2} ->
        c = frame_rst(c, s2 || s, code)
        c |> put_block_drop(s.id) |> take_hdr_frag(s.id, flags, payload, true)

      {:ok, _, c, s2} ->
        continue(c, s2, flags, payload, false)
    end
  end

  defp continue(c, s, flags, payload, too_many) do
    if too_many or s.rst_sent do
      c = stream_rst(c, s, @refused_stream)
      c |> put_block_drop(s.id) |> take_hdr_frag(s.id, flags, payload, true)
    else
      take_hdr_frag(c, s.id, flags, payload, true)
    end
  end

  defp put_block_drop(c, sid), do: put_stream_update(c, sid, &%{&1 | block_drop: true})

  # Add a HEADERS or CONTINUATION fragment; END_HEADERS finishes the block.
  defp take_hdr_frag(%__MODULE__{goaway: g} = c, _sid, _flags, _payload, _headers_frame?)
       when g != nil,
       do: c

  defp take_hdr_frag(c, sid, flags, payload, headers_frame?) do
    case fragment(payload, flags, headers_frame?) do
      :error ->
        goaway(c, @protocol_error)

      {:ok, frag} ->
        s = fetch(c, sid)

        {s, conts} =
          if headers_frame?,
            do: {%{s | hdr_es: Frame.has(flags, Frame.flagEndStream())}, 0},
            else: {s, s.hdr_conts + 1}

        size = s.hdr_len + byte_size(frag)

        if conts > c.cfg.max_header_continuations or size > c.cfg.max_header_block do
          goaway(c, @enhance_your_calm)
        else
          c = put_stream(c, %{s | hdr: [frag | s.hdr], hdr_len: size, hdr_conts: conts})
          if Frame.has(flags, Frame.flagEndHeaders()), do: finish_block(c, sid), else: c
        end
    end
  end

  # The field block fragment of a frame (RFC 9113 6.2: padding and the
  # priority fields are not part of it). A CONTINUATION is all fragment.
  defp fragment(payload, _flags, false), do: {:ok, payload}

  defp fragment(payload, flags, true) do
    padded? = Frame.has(flags, Frame.flagPadded())

    with {:ok, pad, rest} <- strip_pad(payload, padded?) do
      skip =
        if Frame.has(flags, Frame.flagPriority()),
          do: Frame.prioNeed(Frame.flagPriority()),
          else: 0

      if skip + pad > byte_size(rest),
        do: :error,
        else: {:ok, binary_part(rest, skip, byte_size(rest) - skip - pad)}
    end
  end

  defp strip_pad(payload, false), do: {:ok, 0, payload}
  defp strip_pad(<<pad, rest::binary>>, true), do: {:ok, pad, rest}
  defp strip_pad(<<>>, true), do: :error

  defp finish_block(c, sid) do
    s = fetch(c, sid)
    drop = s.block_drop or s.rst_sent
    # A second block is the trailers (RFC 9113 8.1): it must end the stream.
    trailer = s.headers_done and not drop

    block =
      case s.hdr do
        [single] -> single
        parts -> parts |> :lists.reverse() |> IO.iodata_to_binary()
      end

    s = %{s | hdr: [], hdr_len: 0, hdr_conts: 0, block_drop: false}
    c = put_stream(c, s)

    if trailer and not s.hdr_es do
      case decode_block(c, s, block, :mTrailer, true) do
        {:ok, c} -> if c.goaway == nil, do: stream_rst(c, fetch(c, sid), @protocol_error), else: c
        {:error, c} -> c
      end
    else
      case decode_block(c, s, block, if(trailer, do: :mTrailer, else: :mRequest), not drop) do
        {:error, c} ->
          c

        {:ok, c} ->
          s = fetch(c, sid)
          if c.goaway != nil or s.rst_sent or drop, do: c, else: block_accepted(c, s, trailer)
      end
    end
  end

  defp block_accepted(c, s, trailer) do
    c = reset_empty(c)
    c = if trailer, do: c, else: start_request(c, s)
    s = fetch(c, s.id)

    cond do
      c.goaway != nil or s.rst_sent -> c
      s.hdr_es -> end_of_request(c, s, trailer)
      true -> c
    end
  end

  # END_STREAM arrived: the DATA octets must be what content-length said.
  # The request's end is an event unless the headers alone ended it.
  defp end_of_request(c, s, announce?) do
    s = %{s | end_recv: true}
    c = put_stream(c, s)

    case Sem.finishStream(s.has_len, s.length, s.got) do
      0 -> if announce?, do: event(c, {:body, s.id, :eof}), else: c
      fault -> stream_rst(c, s, Sem.faultCode(fault))
    end
  end

  # Decode and judge one complete block. keep is false for a discarded
  # block: the table moves, nothing is judged.
  defp decode_block(c, s, block, mode, keep) do
    case Headers.decode(c.dec, block, mode, keep, c.cfg.max_fields) do
      {:error, code} ->
        {:error, goaway(c, code)}

      {:ok, table, fields, hs} ->
        c = %{c | dec: table}

        if keep do
          hs = Sem.blockEnd(mode, hs)

          case Sem.hsFault(hs) do
            0 -> {:ok, put_stream(c, accept(s, mode, fields, hs))}
            _fault -> {:ok, stream_rst(c, s, Sem.hsCode(hs))}
          end
        else
          {:ok, c}
        end
    end
  end

  defp accept(s, :mRequest, fields, hs) do
    %{
      s
      | has_len: Sem.hsHasLength(hs),
        length: Sem.hsLength(hs),
        headers_done: true,
        fields: fields
    }
  end

  defp accept(s, :mTrailer, _fields, _hs), do: s

  defp start_request(c, s) do
    {method, scheme, authority, path, headers} = extract_request(s.fields)
    s = %{s | fields: nil}
    c = put_stream(c, s)

    if method == "CONNECT" do
      reject(c, s, 501)
    else
      req = %{
        sid: s.id,
        method: method,
        scheme: scheme,
        authority: authority,
        path: path,
        headers: headers,
        content_length: if(s.has_len == 1, do: s.length),
        end_stream: s.hdr_es
      }

      c = event(c, {:request, req})

      if s.has_len == 1 and s.length > c.cfg.max_body and not s.hdr_es do
        # The body cannot fit: say so now, and drop what follows.
        c |> put_stream(%{s | discard: true}) |> event({:body, s.id, {:error, :too_large}})
      else
        c
      end
    end
  end

  # Single pass over decoded fields: extract pseudo-headers, join cookies
  # (RFC 9113 8.2.3), and add `:authority` as `host` when none is present.
  defp extract_request(fields),
    do: extract_fields(fields, nil, nil, nil, nil, [], false, [])

  defp extract_fields([{":method", v} | rest], _m, sc, au, pa, ck, hh, reg),
    do: extract_fields(rest, v, sc, au, pa, ck, hh, reg)

  defp extract_fields([{":scheme", v} | rest], m, _sc, au, pa, ck, hh, reg),
    do: extract_fields(rest, m, v, au, pa, ck, hh, reg)

  defp extract_fields([{":authority", v} | rest], m, sc, _au, pa, ck, hh, reg),
    do: extract_fields(rest, m, sc, v, pa, ck, hh, reg)

  defp extract_fields([{":path", v} | rest], m, sc, au, _pa, ck, hh, reg),
    do: extract_fields(rest, m, sc, au, v, ck, hh, reg)

  defp extract_fields([{"cookie", v} | rest], m, sc, au, pa, ck, hh, reg),
    do: extract_fields(rest, m, sc, au, pa, [v | ck], hh, reg)

  defp extract_fields([{"host", _} = pair | rest], m, sc, au, pa, ck, _hh, reg),
    do: extract_fields(rest, m, sc, au, pa, ck, true, [pair | reg])

  defp extract_fields([pair | rest], m, sc, au, pa, ck, hh, reg),
    do: extract_fields(rest, m, sc, au, pa, ck, hh, [pair | reg])

  defp extract_fields([], m, sc, au, pa, ck, hh, reg) do
    others =
      case ck do
        [] -> :lists.reverse(reg)
        [one] -> :lists.reverse([{"cookie", one} | reg])
        many -> :lists.reverse([{"cookie", many |> :lists.reverse() |> Enum.join("; ")} | reg])
      end

    headers =
      if au not in [nil, ""] and not hh,
        do: [{"host", au} | others],
        else: others

    {m, sc, au, pa, headers}
  end

  ## DATA

  defp on_data(c, s, sid, flags, payload) do
    flen = byte_size(payload)

    case unpad(payload, flags) do
      :error ->
        goaway(c, @protocol_error)

      {:ok, data, pad} ->
        c = count_empty_data(c, data, flags)

        if c.goaway != nil do
          c
        else
          sw = if s, do: s.recv_win, else: Sem.defaultWindow()
          acct = Sem.dataRecv(wrap(c.recv_conn), wrap(sw), flen)

          case Sem.acctClass(acct) do
            3 ->
              goaway(c, Sem.acctCode(acct))

            2 ->
              # Past the stream's window only: the connection window still
              # paid for the octets.
              c = %{c | recv_conn: signed(Sem.acctConn(acct))} |> conn_credit(flen)

              cond do
                c.goaway != nil -> c
                s != nil -> stream_rst(c, s, Sem.acctCode(acct))
                true -> emit_rst(c, sid, Sem.acctCode(acct))
              end

            _ ->
              c = %{c | recv_conn: signed(Sem.acctConn(acct))} |> conn_credit(flen)

              if s == nil or c.goaway != nil do
                c
              else
                s = %{fetch(c, sid) | recv_win: signed(Sem.acctStream(acct))}
                body_data(put_stream(c, s), s, flags, data, pad)
              end
          end
        end
    end
  end

  defp unpad(payload, flags) do
    if Frame.has(flags, Frame.flagPadded()) do
      case payload do
        <<pad, rest::binary>> when pad <= byte_size(rest) ->
          {:ok, binary_part(rest, 0, byte_size(rest) - pad), pad + 1}

        _ ->
          :error
      end
    else
      {:ok, payload, 0}
    end
  end

  defp body_data(c, s, flags, data, pad) do
    n = byte_size(data)
    # Padding is never delivered, so its window is returned at once.
    c = credit_stream(c, s, pad)
    s = fetch(c, s.id)

    if s.rst_sent do
      c
    else
      b = Sem.dataStep(s.has_len, s.length, s.got, n)

      case Sem.bodyFault(b) do
        0 ->
          s = %{s | got: Sem.bodyGot(b)}
          c = c |> put_stream(s) |> deliver(s, data, n)
          end_data(c, fetch(c, s.id), flags)

        fault ->
          stream_rst(c, s, Sem.faultCode(fault))
      end
    end
  end

  # Hand the octets to the request, unless the body is past `max_body`
  # or the headers never made a request.
  defp deliver(c, %Strm{discard: true} = s, _data, n), do: credit_stream(c, s, n)
  defp deliver(c, %Strm{headers_done: false} = s, _data, n), do: credit_stream(c, s, n)
  defp deliver(c, _s, _data, 0), do: c

  defp deliver(c, s, data, n) do
    if s.total + n > c.cfg.max_body do
      c
      |> put_stream(%{s | discard: true})
      |> credit_stream(s, n)
      |> event({:body, s.id, {:error, :too_large}})
    else
      c
      |> put_stream(%{s | total: s.total + n})
      |> event({:body, s.id, {:data, data}})
    end
  end

  defp end_data(c, s, flags) do
    cond do
      not Frame.has(flags, Frame.flagEndStream()) -> c
      not s.headers_done or s.rst_sent or s.end_recv -> c
      s.discard -> put_stream(c, %{s | end_recv: true})
      true -> end_of_request(c, s, true)
    end
  end

  ## Windows

  defp wu_apply(sid, w, incr) do
    r = Sem.windowUpdate(sid, wrap(w), incr)

    case Sem.winClass(r) do
      0 -> {:ok, signed(Sem.winValue(r))}
      3 -> {:conn, Sem.winCode(r)}
      _ -> {:stream, Sem.winCode(r)}
    end
  end

  defp send_connection_window(c, incr) when incr <= 0, do: c

  defp send_connection_window(c, incr) do
    case wu_apply(0, c.recv_conn, incr) do
      {:ok, w} -> put_window_updates(%{c | recv_conn: w}, 0, incr)
      {_, code} -> goaway(c, code)
    end
  end

  # Encode one or more WINDOW_UPDATE frames. An increment past 2^31-1 is
  # split so `<<0::1, incr::31>>` can never raise ArgumentError.
  defp put_window_updates(c, sid, incr) when is_integer(incr) and incr > 0 do
    {chunk, rest} =
      if incr > @max_window, do: {@max_window, incr - @max_window}, else: {incr, 0}

    c = put_frame(c, @window_update, 0, sid, <<0::1, chunk::31>>)
    if rest > 0, do: put_window_updates(c, sid, rest), else: c
  end

  defp put_window_updates(c, _sid, _incr), do: c

  # Octets the peer sent on the connection are paid back in batches.
  defp conn_credit(c, n) do
    pending = c.conn_pending + n

    if pending >= 16_384 and c.goaway == nil,
      do: send_connection_window(%{c | conn_pending: 0}, pending),
      else: %{c | conn_pending: pending}
  end

  defp credit_stream(c, %Strm{} = s0, n) do
    s = fetch(c, s0.id) || s0
    pending = s.pending_wu + n
    threshold = max(1, min(16_384, div(c.cfg.initial_window_size, 4)))

    cond do
      n == 0 or s.rst_sent or s.end_recv or c.goaway != nil ->
        c

      pending >= threshold ->
        case wu_apply(s.id, s.recv_win, pending) do
          {:ok, w} ->
            c
            |> put_stream(%{s | recv_win: w, pending_wu: 0})
            |> put_window_updates(s.id, pending)

          {:conn, code} ->
            goaway(c, code)

          {:stream, code} ->
            stream_rst(c, s, code)
        end

      true ->
        put_stream(c, %{s | pending_wu: pending})
    end
  end

  ## Sending

  # HEADERS, then CONTINUATION as the peer's frame size needs, with
  # nothing between them (RFC 9113 4.3).
  defp put_block(%__MODULE__{peer_max_frame: max} = c, sid, block, es)
       when byte_size(block) <= max do
    flags =
      if es,
        do: Frame.flagEndHeaders() + Frame.flagEndStream(),
        else: Frame.flagEndHeaders()

    len = byte_size(block)
    push(c, frame(@headers, flags, sid, block, len), 9 + len)
  end

  defp put_block(c, sid, block, es) do
    chunks = chunk_block(block, c.peer_max_frame)
    last = length(chunks) - 1

    frames =
      chunks
      |> Enum.with_index()
      |> Enum.map(fn {chunk, i} ->
        ty = if i == 0, do: @headers, else: @continuation
        flags = if i == last, do: Frame.flagEndHeaders(), else: 0
        flags = if i == 0 and es, do: flags + Frame.flagEndStream(), else: flags
        frame(ty, flags, sid, chunk)
      end)

    push(c, frames, byte_size(block) + 9 * length(chunks))
  end

  defp chunk_block(block, max) when byte_size(block) <= max, do: [block]

  defp chunk_block(block, max) do
    <<head::binary-size(^max), rest::binary>> = block
    [head | chunk_block(rest, max)]
  end

  defp pump(%__MODULE__{jobs: []} = c), do: c
  defp pump(%__MODULE__{goaway: g} = c) when g != nil, do: c

  defp pump(c) do
    {c, progress} =
      Enum.reduce(c.jobs, {c, false}, fn sid, {c, progress} ->
        if c.out_size >= c.cfg.out_pause or c.goaway != nil,
          do: {c, progress},
          else: send_one(c, sid, progress)
      end)

    cond do
      c.jobs == [] or c.goaway != nil or not progress -> c
      c.out_size >= c.cfg.out_pause -> %{c | paused: true}
      true -> pump(c)
    end
  end

  # One DATA frame of a stream's pending response body.
  defp send_one(c, sid, progress) do
    case fetch(c, sid) do
      %Strm{job: %{data: data, off: off, es: es, from: from} = job} = s ->
        left = byte_size(data) - off
        room = Sem.sendable(wrap(c.send_conn), wrap(s.send_win), c.peer_max_frame)
        n = min(room, left)

        if n == 0 and left > 0 do
          {c, progress}
        else
          a = Sem.dataSend(wrap(c.send_conn), wrap(s.send_win), c.peer_max_frame, n)
          last = off + n == byte_size(data)
          ev = if last and es, do: :evSendDataEnd, else: :evSendData

          with 0 <- Sem.acctClass(a),
               {:ok, st} <- send_event(s, ev) do
            flags = if last and es, do: Frame.flagEndStream(), else: 0
            payload = binary_part(data, off, n)

            c =
              %{c | send_conn: signed(Sem.acctConn(a))}
              |> push(frame(@data, flags, sid, payload), 9 + n)
              |> note_resp_out(sid, n)

            s = %{s | send_win: signed(Sem.acctStream(a)), st: st}

            if last do
              s = %{s | job: nil, end_sent: s.end_sent or es}
              c = c |> put_stream(s) |> drop_job(sid) |> finish_worker_done(s)
              {reply(c, from, :ok), true}
            else
              {put_stream(c, %{s | job: %{job | off: off + n}}), true}
            end
          else
            _ ->
              c = fail_job(c, s, {:error, :closed})
              c = finish_worker_done(c, fetch(c, sid))
              {c, progress}
          end
        end

      _ ->
        {drop_job(c, sid), progress}
    end
  end

  defp drop_job(c, sid), do: %{c | jobs: List.delete(c.jobs, sid)}

  # A zero-length DATA frame ends the stream and carries no body octets.
  defp note_resp_out(c, _sid, 0), do: c
  defp note_resp_out(c, sid, n), do: %{c | resp_out: [{sid, n} | c.resp_out]}

  defp fail_job(c, %Strm{job: nil}, _result), do: c

  defp fail_job(c, %Strm{job: %{from: from}, id: sid}, result) do
    c |> drop_job(sid) |> put_stream_update(sid, &%{&1 | job: nil}) |> reply(from, result)
  end

  defp finish_worker_done(c, %Strm{worker_done: true, rst_sent: false} = s) do
    cond do
      not s.end_sent -> stream_rst(c, s, @internal_error)
      not s.end_recv -> stream_rst(c, s, @no_error)
      true -> c
    end
  end

  defp finish_worker_done(c, _s), do: c

  ## Streams

  defp new_stream(c, sid),
    do: %Strm{id: sid, send_win: c.peer_init_window, recv_win: c.cfg.initial_window_size}

  defp put_new_stream(c, %Strm{id: id, st: new_st} = s) do
    active_streams = if active_state?(new_st), do: c.active_streams + 1, else: c.active_streams

    closed_sids =
      if new_st == :ssClosed and s.job == nil and s.hdr == [] and not s.block_drop,
        do: [id | c.closed_sids],
        else: c.closed_sids

    %{
      c
      | streams: Map.put(c.streams, id, s),
        active_streams: active_streams,
        closed_sids: closed_sids
    }
  end

  defp put_stream(c, %Strm{id: id, st: new_st} = s) do
    old_active =
      case Map.get(c.streams, id) do
        %Strm{st: old_st} -> active_state?(old_st)
        nil -> false
      end

    new_active = active_state?(new_st)

    active_streams =
      case {old_active, new_active} do
        {false, true} -> c.active_streams + 1
        {true, false} -> c.active_streams - 1
        _ -> c.active_streams
      end

    closed_sids =
      if new_st == :ssClosed and s.job == nil and s.hdr == [] and not s.block_drop,
        do: [id | c.closed_sids],
        else: c.closed_sids

    %{
      c
      | streams: Map.put(c.streams, id, s),
        active_streams: active_streams,
        closed_sids: closed_sids
    }
  end

  defp finish_or_put_stream(
         %__MODULE__{expect: 0} = c,
         %Strm{id: id, st: :ssClosed, job: nil, hdr: [], block_drop: false}
       ) do
    delete_stream(c, id)
  end

  defp finish_or_put_stream(c, s), do: put_stream(c, s)

  defp delete_stream(c, sid) do
    case Map.pop(c.streams, sid) do
      {nil, _} ->
        c

      {%Strm{st: st}, streams} ->
        active_streams = if active_state?(st), do: c.active_streams - 1, else: c.active_streams
        %{c | streams: streams, active_streams: active_streams}
    end
  end

  defp active_state?(:ssOpen), do: true
  defp active_state?(:ssHalfClosedLocal), do: true
  defp active_state?(:ssHalfClosedRemote), do: true
  defp active_state?(:ssReservedLocal), do: true
  defp active_state?(:ssReservedRemote), do: true
  defp active_state?(_), do: false

  defp put_stream_update(c, sid, fun) do
    case Map.get(c.streams, sid) do
      nil -> c
      s -> put_stream(c, fun.(s))
    end
  end

  defp fetch(c, sid), do: Map.get(c.streams, sid)

  # A stream that is not in the table is idle above the highest id seen
  # and closed at or below it (RFC 9113 5.1.1).
  defp implied_state(_c, _sid, %Strm{st: st}), do: st
  defp implied_state(c, sid, nil), do: if(sid > c.last_sid, do: :ssIdle, else: :ssClosed)

  # The stream event a received frame is (RFC 9113 5.1), if it is one.
  defp recv_event(@data, flags, _sid),
    do: if(Frame.has(flags, Frame.flagEndStream()), do: :evRecvDataEnd, else: :evRecvData)

  defp recv_event(@headers, flags, _sid),
    do: if(Frame.has(flags, Frame.flagEndStream()), do: :evRecvHeadersEnd, else: :evRecvHeaders)

  defp recv_event(@priority, _flags, _sid), do: :evRecvPriority
  defp recv_event(@rst_stream, _flags, _sid), do: :evRecvRst
  defp recv_event(@window_update, _flags, sid) when sid != 0, do: :evRecvWindow
  defp recv_event(_ty, _flags, _sid), do: nil

  # Apply a received frame to its stream's state: {:ok | :stream | :conn,
  # code, conn, stream}. The book's `fault` decides what is refused.
  defp state_recv(c, ty, flags, sid) do
    s = fetch(c, sid)

    case recv_event(ty, flags, sid) do
      nil ->
        {:ok, 0, c, s}

      ev ->
        st = implied_state(c, sid, s)

        case Frame.fault(st, ev) do
          :fNone when s != nil ->
            s = %{s | st: Frame.next(st, ev)}
            {:ok, 0, put_stream(c, s), s}

          :fNone ->
            {:ok, 0, c, nil}

          f ->
            code = code_of(Frame.faultCode(f))
            {if(Frame.faultClass(f) == :clsConn, do: :conn, else: :stream), code, c, s}
        end
    end
  end

  # A frame this server sends, against the stream state.
  defp send_event(%Strm{st: st}, ev) do
    case Frame.fault(st, ev) do
      :fNone -> {:ok, Frame.next(st, ev)}
      _ -> :error
    end
  end

  # The stream error a received frame earns. A frame on a stream the peer
  # reset is a STREAM_CLOSED error (RFC 9113 5.1, "closed"), and the peer
  # is told whether or not the stream is still in the table. Its own
  # RST_STREAM must not hide the answer: `stream_rst/3` stays quiet on a
  # stream that is already reset.
  defp frame_rst(c, %Strm{} = s0, code) do
    s = fetch(c, s0.id) || s0

    if s.rst_recv and c.goaway == nil, do: emit_rst(c, s.id, code), else: stream_rst(c, s, code)
  end

  # RST_STREAM. From idle or closed the book refuses the event, but a
  # stream error on such a stream still goes on the wire (RFC 9113 5.4.2).
  defp stream_rst(c, %Strm{} = s0, code) do
    s = fetch(c, s0.id) || s0

    if s.rst_sent or c.goaway != nil do
      c
    else
      st =
        case Frame.fault(s.st, :evSendRst) do
          :fNone -> Frame.next(s.st, :evSendRst)
          :fSend when s.st == :ssIdle -> :ssClosed
          _ -> s.st
        end

      s = %{s | st: st, rst_sent: true}

      c
      |> put_stream(s)
      |> fail_job(s, {:error, :closed})
      |> emit_rst(s.id, code)
      |> event({:cancel, s.id})
    end
  end

  defp emit_rst(c, sid, code) do
    c = if code == @no_error, do: c, else: count_reset(c)
    if c.goaway != nil, do: c, else: put_frame(c, @rst_stream, 0, sid, <<code::32>>)
  end

  # Drop finished streams. Their ids stay closed through `last_sid`. An
  # open header block keeps every slot: its fields must still reach the
  # HPACK table.
  defp release_done(%__MODULE__{expect: expect} = c) when expect != 0, do: c
  defp release_done(%__MODULE__{closed_sids: []} = c), do: c

  defp release_done(%__MODULE__{closed_sids: sids} = c) do
    %{c | streams: release_sids(sids, c.streams), closed_sids: []}
  end

  defp release_sids([], streams), do: streams

  defp release_sids([sid | rest], streams) do
    streams =
      case Map.get(streams, sid) do
        %Strm{st: :ssClosed, job: nil, hdr: [], block_drop: false} -> Map.delete(streams, sid)
        _ -> streams
      end

    release_sids(rest, streams)
  end

  defp maybe_close(%__MODULE__{peer_goaway: true, streams: streams, closing: false} = c)
       when map_size(streams) == 0,
       do: %{c | closing: true}

  defp maybe_close(%__MODULE__{draining: sid, streams: streams, closing: false} = c)
       when sid != nil and map_size(streams) == 0,
       do: %{c | closing: true}

  defp maybe_close(c), do: c

  # Rapid reset (CVE-2023-44487) and MadeYouReset (CVE-2025-8671):
  # too many peer RST_STREAMs or server error RST_STREAMs in a window.
  defp count_reset(c), do: count_rate(c, :rsts, @rst_limit)

  defp count_rate(c, field, limit) do
    now = System.monotonic_time(:millisecond)
    {n, start} = Map.fetch!(c, field)

    {n, start} =
      if start == nil or now - start > @rst_window_ms, do: {0, now}, else: {n, start}

    c = Map.put(c, field, {n + 1, start})
    if n + 1 > limit, do: goaway(c, @enhance_your_calm), else: c
  end

  defp count_empty_data(c, data, flags) do
    if byte_size(data) == 0 and not Frame.has(flags, Frame.flagEndStream()) do
      count_empty_frame(c)
    else
      reset_empty(c)
    end
  end

  defp count_empty_frame(%__MODULE__{consec_empty: n} = c) do
    n = n + 1
    if n > @empty_limit, do: goaway(c, @enhance_your_calm), else: %{c | consec_empty: n}
  end

  defp reset_empty(%__MODULE__{consec_empty: 0} = c), do: c
  defp reset_empty(c), do: %{c | consec_empty: 0}

  ## Output

  defp goaway(%__MODULE__{goaway: nil, draining: drain_sid} = c, code) do
    if code == @no_error and drain_sid != nil do
      %{c | goaway: code}
    else
      # RFC 9113 6.8: a subsequent GOAWAY must not increase last_stream_id
      # (`last_sid` is monotonic, so `drain_sid` is always <= `c.last_sid`).
      sid = drain_sid || c.last_sid
      c = put_frame(c, @goaway_frame, 0, 0, <<0::1, sid::31, code::32>>)
      %{c | goaway: code}
    end
  end

  defp goaway(c, _code), do: c

  # A response of the connection's own: a status and no body.
  # `{:rejected, sid, status}` is how the session hears about it. The
  # pure connection does not emit telemetry itself.
  defp reject(c, s, status) do
    c = event(c, {:rejected, s.id, status})

    case send_event(s, :evSendHeadersEnd) do
      {:ok, st} ->
        fields = [
          {":status", Integer.to_string(status)},
          {"content-length", "0"},
          {"date", MuroPlug.HTTP.date()}
        ]

        {enc, block} = Headers.encode_with_table(c.enc, fields)
        s = %{s | st: st, end_sent: true}
        c = %{c | enc: enc} |> put_stream(s) |> put_block(s.id, block, true)
        if s.end_recv, do: c, else: stream_rst(c, s, @no_error)

      :error ->
        stream_rst(c, s, @protocol_error)
    end
  end

  defp event(c, ev), do: %{c | events: [ev | c.events]}
  defp reply(c, nil, _result), do: c
  defp reply(c, from, result), do: event(c, {:reply, from, result})

  defp frame(type, flags, sid, payload),
    do: frame(type, flags, sid, payload, IO.iodata_length(payload))

  # The nine octets of the header are the book's `encOctet`, in order.
  defp frame(type, flags, sid, payload, len) when is_binary(payload) and len <= 256 do
    <<Frame.encOctet(len, type, flags, sid, 0), Frame.encOctet(len, type, flags, sid, 1),
      Frame.encOctet(len, type, flags, sid, 2), Frame.encOctet(len, type, flags, sid, 3),
      Frame.encOctet(len, type, flags, sid, 4), Frame.encOctet(len, type, flags, sid, 5),
      Frame.encOctet(len, type, flags, sid, 6), Frame.encOctet(len, type, flags, sid, 7),
      Frame.encOctet(len, type, flags, sid, 8), payload::binary>>
  end

  defp frame(type, flags, sid, payload, len) do
    hdr =
      <<Frame.encOctet(len, type, flags, sid, 0), Frame.encOctet(len, type, flags, sid, 1),
        Frame.encOctet(len, type, flags, sid, 2), Frame.encOctet(len, type, flags, sid, 3),
        Frame.encOctet(len, type, flags, sid, 4), Frame.encOctet(len, type, flags, sid, 5),
        Frame.encOctet(len, type, flags, sid, 6), Frame.encOctet(len, type, flags, sid, 7),
        Frame.encOctet(len, type, flags, sid, 8)>>

    [hdr, payload]
  end

  defp put_frame(c, type, flags, sid, payload) do
    len = IO.iodata_length(payload)
    push(c, frame(type, flags, sid, payload, len), 9 + len)
  end

  defp push(c, iodata, size), do: %{c | out: [iodata | c.out], out_size: c.out_size + size}

  ## Words

  # Windows are signed here, and the books' I64 words are 64 bits.
  defp wrap(w), do: Bitwise.band(w, @mask)
  defp signed(w) when w >= 0x8000000000000000, do: w - 0x10000000000000000
  defp signed(w), do: w

  @error_codes %{
    noError: 0,
    protocolError: 1,
    internalError: 2,
    flowControlError: 3,
    settingsTimeout: 4,
    streamClosed: 5,
    frameSizeError: 6,
    refusedStream: 7,
    cancel: 8,
    compressionError: 9,
    connectError: 10,
    enhanceYourCalm: 11,
    inadequateSecurity: 12,
    http11Required: 13
  }

  # The wire code of the book's `ErrCode`.
  defp code_of(err), do: Map.fetch!(@error_codes, err)
end
