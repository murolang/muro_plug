defmodule MuroPlug.H2ConnectionTest do
  use ExUnit.Case, async: true

  alias MuroPlug.H2.{Connection, Frame, Headers, Hpack, Huffman}
  alias MuroPlug.H2Raw

  # The pure connection value: bytes in, bytes and events out.

  defp frames(bin) do
    for <<len::24, type, flags, _::1, sid::31, payload::binary-size(len) <- bin>>,
      do: {type, flags, sid, payload}
  end

  defp out(c) do
    {iodata, c} = Connection.take_out(c)
    {frames(IO.iodata_to_binary(iodata)), c}
  end

  defp request_block(path) do
    {block, _} =
      HPAX.encode(
        for({n, v} <- H2Raw.get_fields(path), do: {:store, n, v}),
        HPAX.new(4096)
      )

    IO.iodata_to_binary(block)
  end

  test "a new connection has its SETTINGS queued and nothing else" do
    {[{4, 0, 0, payload}], c} = out(Connection.new())
    assert for(<<id::16, v::32 <- payload>>, do: {id, v}) == [{1, 4096}, {2, 0}, {3, 100}]
    assert {[], _} = out(c)
    refute Connection.closing?(c)
    assert Connection.active(c) == 0
  end

  test "config/1 fills in the defaults" do
    assert %{max_concurrent_streams: 100, max_body: 8_000_000, max_header_continuations: 32} =
             Connection.config(%{})

    assert Connection.config(max_concurrent_streams: 3).max_concurrent_streams == 3
    assert Connection.config(max_header_continuations: 8).max_header_continuations == 8
  end

  test "the preface and a SETTINGS are acknowledged" do
    c = Connection.new()
    {_, c} = out(c)
    c = Connection.input(c, H2Raw.preface() <> H2Raw.frame(:settings, 0, 0, <<>>))
    {fs, c} = out(c)
    assert {4, 1, 0, <<>>} in fs
    # The connection window grows from 65 535 to :connection_window.
    assert {8, 0, 0, <<1_048_576 - 65_535::32>>} in fs
    assert c.recv_conn == 1_048_576
  end

  test "bytes may arrive one at a time" do
    c = Connection.new()
    {_, c} = out(c)

    bytes =
      H2Raw.preface() <>
        H2Raw.frame(:settings, 0, 0, <<>>) <> H2Raw.frame(:ping, 0, 0, "12345678")

    c = for <<b <- bytes>>, reduce: c, do: (c -> Connection.input(c, <<b>>))
    {fs, _} = out(c)
    assert {6, 1, 0, "12345678"} in fs
    assert {4, 1, 0, <<>>} in fs
  end

  test "a wrong preface is a connection error" do
    c = Connection.new()
    {_, c} = out(c)
    c = Connection.input(c, "GET / HTTP/1.1\r\nHost: x\r\n\r\nxxxxxxxxxxxxxxxxxxxxxx")
    assert Connection.closing?(c)
  end

  test "a request's headers are one :request event; a body is :body events" do
    c = Connection.new()
    {_, c} = out(c)
    block = request_block("/p?q=1")

    c =
      Connection.input(
        c,
        H2Raw.preface() <>
          H2Raw.frame(:settings, 0, 0, <<>>) <>
          H2Raw.frame(:headers, 4, 1, block) <>
          H2Raw.frame(:data, 1, 1, "abc")
      )

    {events, c} = Connection.take_events(c)

    assert [{:request, req}, {:body, 1, {:data, "abc"}}, {:body, 1, :eof}] = events
    assert %{sid: 1, method: "GET", scheme: "http", path: "/p?q=1", end_stream: false} = req
    assert Connection.active(c) == 1
  end

  test "respond/5 on a stream that is not open is answered {:error, :closed}" do
    c = Connection.new()
    c = Connection.respond(c, 99, {:headers, "x", true}, nil, :from)
    assert {[{:reply, :from, {:error, :closed}}], _} = Connection.take_events(c)
  end

  test "a response is queued as HEADERS and DATA, and the stream is released" do
    c = Connection.new()
    {_, c} = out(c)

    c =
      Connection.input(
        c,
        H2Raw.preface() <>
          H2Raw.frame(:settings, 0, 0, <<>>) <>
          H2Raw.frame(:headers, 5, 1, request_block("/"))
      )

    {_, c} = out(c)
    {_, c} = Connection.take_events(c)
    block = Headers.encode([{":status", "200"}, {"content-length", "2"}])
    c = Connection.respond(c, 1, {:headers, block, false}, {"ok", true}, :from)
    {fs, c} = out(c)
    assert [{1, 4, 1, ^block}, {0, 1, 1, "ok"}] = fs
    assert {[{:reply, :from, :ok}], c} = Connection.take_events(c)
    assert Connection.active(c) == 0
  end

  test "shutdown/1 queues GOAWAY NO_ERROR and closes" do
    c = Connection.new()
    {_, c} = out(c)
    c = Connection.shutdown(c)
    assert Connection.closing?(c)
    assert {[{7, 0, 0, <<0::32, 0::32>>}], _} = out(c)
  end

  test "drain/1 on an idle connection queues GOAWAY NO_ERROR and closes immediately" do
    c = Connection.new()
    {_, c} = out(c)
    c = Connection.drain(c)
    assert Connection.draining?(c)
    assert Connection.closing?(c)
    assert {[{7, 0, 0, <<0::32, 0::32>>}], c} = out(c)

    # Repeat drain/1 or shutdown/1 does not queue a second GOAWAY NO_ERROR.
    c = c |> Connection.drain() |> Connection.shutdown()
    assert {[], _} = out(c)
  end

  test "drain/1 keeps open streams running, refuses new streams, and closes once drained" do
    c = Connection.new()
    {_, c} = out(c)

    c =
      Connection.input(
        c,
        H2Raw.preface() <>
          H2Raw.frame(:settings, 0, 0, <<>>) <>
          H2Raw.frame(:headers, 4, 1, request_block("/upload"))
      )

    {_, c} = out(c)
    {[{:request, %{sid: 1}}], c} = Connection.take_events(c)

    # Server begins draining with stream 1 still open.
    c = Connection.drain(c)
    assert Connection.draining?(c)
    refute Connection.closing?(c)
    assert {[{7, 0, 0, <<1::32, 0::32>>}], c} = out(c)

    # A new stream above last_sid (stream 3) is refused with REFUSED_STREAM
    # without emitting a :request event.
    c = Connection.input(c, H2Raw.frame(:headers, 5, 3, request_block("/new")))
    {fs, c} = out(c)
    assert {3, 0, 3, <<7::32>>} in fs
    assert {[{:cancel, 3}], c} = Connection.take_events(c)
    assert Connection.active(c) == 1
    refute Connection.closing?(c)

    # In-flight DATA on stream 1 still arrives and finishes the request body.
    c = Connection.input(c, H2Raw.frame(:data, 1, 1, "body"))
    assert {[{:body, 1, {:data, "body"}}, {:body, 1, :eof}], c} = Connection.take_events(c)

    # Stream 1 responds; once closed, the connection marks itself closing.
    block = Headers.encode([{":status", "200"}, {"content-length", "2"}])
    c = Connection.respond(c, 1, {:headers, block, false}, {"ok", true}, :from)
    {fs, c} = out(c)
    assert [{1, 4, 1, ^block}, {0, 1, 1, "ok"}] = fs
    assert {[{:reply, :from, :ok}], c} = Connection.take_events(c)
    assert Connection.active(c) == 0
    assert Connection.closing?(c)
  end

  test "a protocol error during draining never raises GOAWAY last_stream_id" do
    c = Connection.new()
    {_, c} = out(c)

    c =
      Connection.input(
        c,
        H2Raw.preface() <>
          H2Raw.frame(:settings, 0, 0, <<>>) <>
          H2Raw.frame(:headers, 5, 1, request_block("/"))
      )

    {_, c} = out(c)
    {_, c} = Connection.take_events(c)

    c = Connection.drain(c)
    assert {[{7, 0, 0, <<1::32, 0::32>>}], c} = out(c)

    # Stream 3 is refused (updating last_sid to 3), then a protocol error
    # (PING on stream 1) triggers an error GOAWAY whose last_stream_id must
    # stay <= 1 per RFC 9113 6.8.
    c =
      Connection.input(
        c,
        H2Raw.frame(:headers, 5, 3, request_block("/late")) <>
          H2Raw.frame(:ping, 0, 1, "12345678")
      )

    {fs, c} = out(c)
    assert {7, 0, 0, <<1::32, 1::32>>} in fs
    assert Connection.closing?(c)
  end

  test "preface_error/1 queues GOAWAY PROTOCOL_ERROR after SETTINGS and closes" do
    c = Connection.new() |> Connection.preface_error()
    assert Connection.closing?(c)
    assert [{4, 0, 0, _}, {7, 0, 0, <<0::32, 1::32>>}] = elem(out(c), 0)
  end

  test "Frame.clearOpen/4 matches the h2.muro cleartext opening equations" do
    # These equations are skipped in test/h2_frame_book_test.exs because
    # their U64 counter arguments normalize to machine terms.
    assert Frame.clearOpen(:prefaceBad, 0, 0, :polShared) == :openHttp1
    assert Frame.clearOpen(:prefaceBad, 0, 0, :polH2Only) == :openH2Err
    assert Frame.clearOpen(:prefacePartial, 0, 0, :polShared) == :openWait
    assert Frame.clearOpen(:prefacePartial, 0, 0, :polH2Only) == :openWait
    assert Frame.clearOpen(:prefacePartial, 1, 0, :polShared) == :openHttp1
    assert Frame.clearOpen(:prefacePartial, 1, 0, :polH2Only) == :openH2Err
    assert Frame.clearOpen(:prefacePartial, 0, 1, :polShared) == :openHttp1
    assert Frame.clearOpen(:prefacePartial, 0, 1, :polH2Only) == :openH2Err
    assert Frame.clearOpen(:prefaceOk, 0, 0, :polShared) == :openHttp2
    assert Frame.clearOpen(:prefaceOk, 1, 1, :polH2Only) == :openHttp2

    # Every strict prefix of the preface classifies as :prefacePartial.
    preface = H2Raw.preface()

    for n <- 0..(byte_size(preface) - 1) do
      pre = Frame.checkPreface(binary_part(preface, 0, n))
      assert pre == :prefacePartial
      assert Frame.clearOpen(pre, 0, 0, :polShared) == :openWait
      assert Frame.clearOpen(pre, 0, 0, :polH2Only) == :openWait
      assert Frame.clearOpen(pre, 1, 0, :polShared) == :openHttp1
      assert Frame.clearOpen(pre, 1, 0, :polH2Only) == :openH2Err
      assert Frame.clearOpen(pre, 0, 1, :polShared) == :openHttp1
      assert Frame.clearOpen(pre, 0, 1, :polH2Only) == :openH2Err
    end
  end

  test "a WINDOW_UPDATE increment past 2^31-1 does not raise ArgumentError" do
    # A host option this large is refused at startup; Connection.new/1
    # is still reachable and must not raise when encoding the increment.
    handshake = H2Raw.preface() <> H2Raw.frame(:settings, 0, 0, <<>>)
    c = Connection.new(connection_window: 5_000_000_000)
    {_, c} = out(c)
    c = Connection.input(c, handshake)
    {fs, _} = out(c)
    windows = for {8, _, _, <<0::1, incr::31>>} <- fs, do: incr
    assert Enum.all?(windows, &(&1 <= 0x7FFFFFFF))
  end

  describe "MuroPlug.H2.Headers" do
    test "encode/1 is decoded by an independent HPACK implementation" do
      fields = [
        {":status", "200"},
        {"content-type", "text/plain"},
        {"x-custom", String.duplicate("v", 300)},
        {"set-cookie", "a=1"},
        {"set-cookie", "b=2"},
        {"content-length", "0"}
      ]

      {:ok, decoded, _} = HPAX.decode(Headers.encode(fields), HPAX.new(4096))
      assert Enum.map(decoded, fn {n, v} -> {n, v} end) == fields
    end

    test "decode/5 follows another encoder's dynamic table across blocks, with Huffman" do
      {b1, enc} =
        HPAX.encode(
          for({n, v} <- H2Raw.get_fields("/a", [{"x-k", "a-long-value"}]), do: {:store, n, v}),
          HPAX.new(4096)
        )

      {b2, _} =
        HPAX.encode(
          for({n, v} <- H2Raw.get_fields("/b", [{"x-k", "a-long-value"}]), do: {:store, n, v}),
          enc
        )

      t = Headers.new_table(4096)
      assert {:ok, t, f1, _} = Headers.decode(t, IO.iodata_to_binary(b1), :mRequest, true, 128)
      assert {":path", "/a"} in f1
      assert {:ok, _t, f2, _} = Headers.decode(t, IO.iodata_to_binary(b2), :mRequest, true, 128)
      assert {":path", "/b"} in f2
      assert {"x-k", "a-long-value"} in f2
    end

    test "decode/5 reads a full block of Huffman strings in few reductions" do
      value = String.duplicate("0", 52_000)
      fields = [{"x", value}, {"y", value}]
      {block, _} = HPAX.encode(:no_store, fields, HPAX.new(4096, huffman_encoding: :always))
      block = IO.iodata_to_binary(block)

      {:reductions, before} = Process.info(self(), :reductions)
      result = Headers.decode(Headers.new_table(4096), block, :mRequest, true, 128)
      {:reductions, later} = Process.info(self(), :reductions)

      assert {:ok, _table, ^fields, _} = result
      assert later - before < 20 * byte_size(block)
    end

    test "Huffman.decode/1 answers as the book does" do
      book = fn coded ->
        if Hpack.huffCheck(coded) == 0, do: {:ok, Hpack.huffDecode(coded)}, else: :error
      end

      pairs = for a <- 0..255, b <- 0..255, do: <<a, b>>
      symbols = for s <- 0..255, do: Hpack.huffEncode(<<s, s>>)
      :rand.seed(:exsss, {1, 2, 3})

      strings =
        for _ <- 1..500,
            coded = Hpack.huffEncode(:rand.bytes(:rand.uniform(40))),
            variant <- [coded, binary_part(coded, 0, byte_size(coded) - 1), coded <> <<255, 255>>],
            do: variant

      for coded <- pairs ++ symbols ++ strings do
        assert Huffman.decode(coded) == book.(coded)
      end
    end

    test "decode/5 refuses an index outside the tables" do
      assert {:error, 9} =
               Headers.decode(
                 Headers.new_table(4096),
                 <<0xFF, 0xFF, 0xFF, 0x7F>>,
                 :mRequest,
                 true,
                 128
               )
    end

    test "decode/5 caps dynamic table size updates and enforces max_fields on dropped blocks" do
      # 9 consecutive Dynamic Table Size Updates (0x20 = size 0) exceed the cap of 8.
      assert {:error, 11} =
               Headers.decode(
                 Headers.new_table(4096),
                 :binary.copy(<<0x20>>, 9),
                 :mRequest,
                 true,
                 128
               )

      assert {:error, 11} =
               Headers.decode(
                 Headers.new_table(4096),
                 :binary.copy(<<0x20>>, 9),
                 :mRequest,
                 false,
                 128
               )

      # Up to 8 size updates are allowed.
      assert {:ok, _, [], _} =
               Headers.decode(
                 Headers.new_table(4096),
                 :binary.copy(<<0x20>>, 8),
                 :mRequest,
                 true,
                 128
               )

      # Dropped blocks (keep = false) still enforce max_fields.
      assert {:error, 11} =
               Headers.decode(
                 Headers.new_table(4096),
                 :binary.copy(<<0x82>>, 5),
                 :mRequest,
                 false,
                 4
               )

      assert {:ok, _, [], _} =
               Headers.decode(
                 Headers.new_table(4096),
                 :binary.copy(<<0x82>>, 4),
                 :mRequest,
                 false,
                 4
               )
    end

    test "encode_with_table/2 indexes repeated fields and stays in sync with HPAX" do
      fields = [
        {":status", "200"},
        {"cache-control", "max-age=0, private, must-revalidate"},
        {"content-type", "text/plain; charset=utf-8"},
        {"content-length", "2"},
        {"date", "Tue, 16 Dec 2026 06:00:00 GMT"}
      ]

      enc = Headers.new_enc_table(4096)
      dec = HPAX.new(4096)

      {enc, b1} = Headers.encode_with_table(enc, fields)
      {:ok, d1, dec} = HPAX.decode(b1, dec)
      assert d1 == fields

      {enc, b2} = Headers.encode_with_table(enc, fields)
      {:ok, d2, _dec} = HPAX.decode(b2, dec)
      assert d2 == fields
      # On a warm table all 5 fields encode as single-byte indexed entries.
      assert byte_size(b2) == 5
      assert byte_size(b2) < byte_size(b1)
      assert enc.count == 4
    end

    test "encode_with_table/2 never indexes sensitive headers and evicts cleanly" do
      enc = Headers.new_enc_table(160)
      dec = HPAX.new(160)

      f1 = [
        {":status", "200"},
        {"set-cookie", "sid=secret"},
        {"authorization", "Bearer tok"},
        {"x-a", String.duplicate("a", 40)},
        {"x-b", String.duplicate("b", 40)},
        {"x-c", String.duplicate("c", 40)}
      ]

      {enc, b1} = Headers.encode_with_table(enc, f1)
      {:ok, d1, dec} = HPAX.decode(b1, dec)
      assert d1 == f1
      refute Map.has_key?(enc.by_pair, {"set-cookie", "sid=secret"})
      refute Map.has_key?(enc.by_pair, {"authorization", "Bearer tok"})
      assert enc.used <= 160

      # Second block still decodes cleanly after earlier entries evicted.
      f2 = [{":status", "200"}, {"x-c", String.duplicate("c", 40)}, {"x-a", "fresh"}]
      {enc, b2} = Headers.encode_with_table(enc, f2)
      {:ok, d2, _dec} = HPAX.decode(b2, dec)
      assert d2 == f2
      assert enc.used <= 160
    end

    test "resize_enc_table/2 emits RFC 7541 size updates on shrink, zero, and shrink-then-grow" do
      enc = Headers.new_enc_table(4096)
      dec = HPAX.new(4096)

      f1 = [{":status", "200"}, {"x-k", "value-1"}, {"x-m", "value-2"}]
      {enc, b1} = Headers.encode_with_table(enc, f1)
      {:ok, ^f1, dec} = HPAX.decode(b1, dec)

      # Shrink to 64, then grow to 512 before the next block: must emit 64 then 512.
      enc = enc |> Headers.resize_enc_table(64) |> Headers.resize_enc_table(512)
      dec = HPAX.resize(dec, 512)
      f2 = [{":status", "200"}, {"x-k", "value-1"}, {"x-n", "value-3"}]
      {enc, b2} = Headers.encode_with_table(enc, f2)
      {:ok, ^f2, dec} = HPAX.decode(b2, dec)
      assert enc.cap == 512
      assert enc.cap_dirty == false

      # Shrink to 0: table empties and nothing is indexed.
      enc = Headers.resize_enc_table(enc, 0)
      dec = HPAX.resize(dec, 0)
      {enc, b3} = Headers.encode_with_table(enc, f2)
      {:ok, ^f2, dec} = HPAX.decode(b3, dec)
      assert enc.count == 0
      assert enc.used == 0

      # Grow back to 4096 from 0: must emit size update 4096 and resume indexing.
      enc = Headers.resize_enc_table(enc, 4096)
      dec = HPAX.resize(dec, 4096)
      {enc, b4} = Headers.encode_with_table(enc, f2)
      {:ok, ^f2, _dec} = HPAX.decode(b4, dec)
      assert enc.count == 2
    end
  end

  test "SETTINGS_HEADER_TABLE_SIZE updates the connection's response encoder table" do
    c = Connection.new()
    {_, c} = out(c)

    c =
      Connection.input(
        c,
        H2Raw.preface() <>
          H2Raw.frame(:settings, 0, 0, <<1::16, 0::32>>) <>
          H2Raw.frame(:headers, 5, 1, request_block("/"))
      )

    {_, c} = out(c)
    {_, c} = Connection.take_events(c)

    fields = [{":status", "200"}, {"content-length", "2"}, {"x-custom", "abc"}]
    c = Connection.respond(c, 1, {:headers_fields, fields, false}, {"ok", true}, :from)
    {[{1, 4, 1, block}, {0, 1, 1, "ok"}], c} = out(c)
    assert c.enc.cap == 0
    assert c.enc.count == 0
    assert {:ok, ^fields, _} = HPAX.decode(block, HPAX.new(0))
  end

  defp queued_worker_done_stream(req_end_stream) do
    c = Connection.new()
    {_, c} = out(c)
    flags = if req_end_stream, do: 5, else: 4

    c =
      Connection.input(
        c,
        H2Raw.preface() <>
          H2Raw.frame(:settings, 0, 0, <<4::16, 4::32>>) <>
          H2Raw.frame(:headers, flags, 1, request_block("/"))
      )

    {_, c} = out(c)
    {_, c} = Connection.take_events(c)

    block = Headers.encode([{":status", "200"}, {"content-length", "8"}])
    c = Connection.respond(c, 1, {:headers, block, false}, {"01234567", true}, {:async, 1})
    {[{1, 4, 1, ^block}, {0, 0, 1, "0123"}], c} = out(c)
    {[], c} = Connection.take_events(c)

    c = Connection.worker_done(c, 1)
    assert {[], c} = out(c)
    assert Connection.active(c) == 1
    assert c.streams[1].worker_done
    assert c.streams[1].job != nil
    c
  end

  test "send_one failure after worker_done resets with INTERNAL_ERROR when end_sent is false" do
    c = queued_worker_done_stream(true)
    streams = Map.update!(c.streams, 1, &%{&1 | st: :ssHalfClosedLocal})
    c = Connection.input(%{c | streams: streams}, H2Raw.frame(:window_update, 0, 1, <<100::32>>))

    {fs, c} = out(c)
    assert {3, 0, 1, <<2::32>>} in fs
    {events, c} = Connection.take_events(c)
    assert {:reply, {:async, 1}, {:error, :closed}} in events
    assert {:cancel, 1} in events
    assert Connection.active(c) == 0
  end

  test "send_one failure after worker_done resets with NO_ERROR when end_sent is true and body open" do
    c = queued_worker_done_stream(false)
    streams = Map.update!(c.streams, 1, &%{&1 | st: :ssHalfClosedLocal, end_sent: true})
    c = Connection.input(%{c | streams: streams}, H2Raw.frame(:window_update, 0, 1, <<100::32>>))

    {fs, c} = out(c)
    assert {3, 0, 1, <<0::32>>} in fs
    {events, c} = Connection.take_events(c)
    assert {:reply, {:async, 1}, {:error, :closed}} in events
    assert {:cancel, 1} in events
    assert Connection.active(c) == 0
  end

  test "peer RST_STREAM while worker_done is set fails the job without echoing RST_STREAM" do
    c = queued_worker_done_stream(true)
    c = Connection.input(c, H2Raw.frame(:rst_stream, 0, 1, <<8::32>>))

    {fs, c} = out(c)
    refute Enum.any?(fs, &match?({3, _, 1, _}, &1))
    {events, c} = Connection.take_events(c)
    assert {:reply, {:async, 1}, {:error, :closed}} in events
    assert {:cancel, 1} in events
    assert Connection.active(c) == 0
  end

  describe "CONTINUATION flood and frame-flood limits" do
    defp ready_conn(opts \\ %{}) do
      c = Connection.new(opts)
      {_, c} = out(c)
      c = Connection.input(c, H2Raw.preface() <> H2Raw.frame(:settings, 0, 0, <<>>))
      {_, c} = out(c)
      c
    end

    defp goaway_code(frames) do
      Enum.find_value(frames, fn
        {7, 0, 0, <<_::32, code::32>>} -> code
        _ -> nil
      end)
    end

    defp encode_fields(fields) do
      {block, _} =
        HPAX.encode(for({n, v} <- fields, do: {:no_store, n, v}), HPAX.new(4096))

      IO.iodata_to_binary(block)
    end

    test "0-byte CONTINUATION flood without END_HEADERS trips GOAWAY ENHANCE_YOUR_CALM" do
      c = ready_conn()
      c = Connection.input(c, H2Raw.frame(:headers, 0, 1, <<>>))
      refute Connection.closing?(c)

      # Up to the default cap (32) stays open.
      c =
        Connection.input(
          c,
          for(_ <- 1..32, into: <<>>, do: H2Raw.frame(:continuation, 0, 1, <<>>))
        )

      refute Connection.closing?(c)

      # The 33rd empty CONTINUATION triggers GOAWAY ENHANCE_YOUR_CALM (11).
      c = Connection.input(c, H2Raw.frame(:continuation, 0, 1, <<>>))
      assert Connection.closing?(c)
      {fs, _} = out(c)
      assert goaway_code(fs) == 11
    end

    test "tiny non-empty CONTINUATION frames past the cap trip GOAWAY ENHANCE_YOUR_CALM" do
      c = ready_conn(max_header_continuations: 4)
      block = request_block("/tiny")
      <<first::binary-size(1), rest::binary>> = block

      # Even though total bytes are tiny (<< max_header_block), 5 CONTINUATIONs > 4.
      frames =
        [H2Raw.frame(:headers, 1, 1, first)] ++
          for i <- 0..3 do
            H2Raw.frame(:continuation, 0, 1, binary_part(rest, i, 1))
          end ++
          [H2Raw.frame(:continuation, 4, 1, binary_part(rest, 4, byte_size(rest) - 4))]

      c = Connection.input(c, IO.iodata_to_binary(frames))
      assert Connection.closing?(c)
      {fs, _} = out(c)
      assert goaway_code(fs) == 11
    end

    test "max_header_continuations: 0 accepts single-frame HEADERS and rejects any CONTINUATION" do
      c = ready_conn(max_header_continuations: 0)
      c = Connection.input(c, H2Raw.frame(:headers, 5, 1, request_block("/single")))
      refute Connection.closing?(c)
      assert {[{:request, %{sid: 1, path: "/single"}}], c} = Connection.take_events(c)

      c =
        Connection.input(
          c,
          H2Raw.frame(:headers, 1, 3, <<>>) <>
            H2Raw.frame(:continuation, 4, 3, request_block("/x"))
        )

      assert Connection.closing?(c)
      {fs, _} = out(c)
      assert goaway_code(fs) == 11
    end

    test "multi-frame HEADERS and trailers with CONTINUATIONs within the cap succeed" do
      c = ready_conn(max_header_continuations: 4)
      req_block = encode_fields(H2Raw.get_fields("/trail", [], method: "POST"))

      <<r0::binary-size(2), r1::binary-size(2), r2::binary-size(2), r3::binary-size(2),
        r4::binary>> = req_block

      # 1 HEADERS + 4 CONTINUATIONs (exact cap) with END_HEADERS on the 4th.
      c =
        Connection.input(
          c,
          H2Raw.frame(:headers, 0, 1, r0) <>
            H2Raw.frame(:continuation, 0, 1, r1) <>
            H2Raw.frame(:continuation, 0, 1, r2) <>
            H2Raw.frame(:continuation, 0, 1, r3) <>
            H2Raw.frame(:continuation, 4, 1, r4) <>
            H2Raw.frame(:data, 0, 1, "payload")
        )

      refute Connection.closing?(c)

      assert {[{:request, %{sid: 1, path: "/trail"}}, {:body, 1, {:data, "payload"}}], c} =
               Connection.take_events(c)

      # Trailers on the same stream using 4 CONTINUATIONs (counter must have reset).
      tr_block = encode_fields([{"x-checksum", "deadbeef"}])

      <<t0::binary-size(2), t1::binary-size(2), t2::binary-size(2), t3::binary-size(2),
        t4::binary>> = tr_block

      c =
        Connection.input(
          c,
          H2Raw.frame(:headers, 1, 1, t0) <>
            H2Raw.frame(:continuation, 0, 1, t1) <>
            H2Raw.frame(:continuation, 0, 1, t2) <>
            H2Raw.frame(:continuation, 0, 1, t3) <>
            H2Raw.frame(:continuation, 4, 1, t4)
        )

      refute Connection.closing?(c)
      assert {[{:body, 1, :eof}], _c} = Connection.take_events(c)
    end

    test "trailers exceeding max_header_continuations trip GOAWAY ENHANCE_YOUR_CALM" do
      c = ready_conn(max_header_continuations: 2)
      req_block = encode_fields(H2Raw.get_fields("/trail-flood", [], method: "POST"))

      c =
        Connection.input(
          c,
          H2Raw.frame(:headers, 4, 1, req_block) <> H2Raw.frame(:data, 0, 1, "hi")
        )

      refute Connection.closing?(c)
      {_, c} = Connection.take_events(c)

      c =
        Connection.input(
          c,
          H2Raw.frame(:headers, 1, 1, <<>>) <>
            H2Raw.frame(:continuation, 0, 1, <<>>) <>
            H2Raw.frame(:continuation, 0, 1, <<>>) <>
            H2Raw.frame(:continuation, 0, 1, <<>>)
        )

      assert Connection.closing?(c)
      {fs, _} = out(c)
      assert goaway_code(fs) == 11
    end

    test "continuation counter resets between blocks across multiple streams" do
      c = ready_conn(max_header_continuations: 3)
      block = encode_fields(H2Raw.get_fields("/seq"))
      <<p0::binary-size(2), p1::binary-size(2), p2::binary-size(2), p3::binary>> = block

      # 5 streams x 3 CONTINUATIONs each = 15 CONTINUATIONs total (> cap of 3), all succeed.
      c =
        Enum.reduce([1, 3, 5, 7, 9], c, fn sid, c ->
          c =
            Connection.input(
              c,
              H2Raw.frame(:headers, 1, sid, p0) <>
                H2Raw.frame(:continuation, 0, sid, p1) <>
                H2Raw.frame(:continuation, 0, sid, p2) <>
                H2Raw.frame(:continuation, 4, sid, p3)
            )

          refute Connection.closing?(c)
          assert {[{:request, %{sid: ^sid, path: "/seq"}}], c} = Connection.take_events(c)
          c
        end)

      assert Connection.active(c) == 5
    end

    test "block_drop path (refused stream) enforces max_header_continuations" do
      c = ready_conn(max_concurrent_streams: 1, max_header_continuations: 3)
      c = Connection.input(c, H2Raw.frame(:headers, 5, 1, request_block("/open")))
      {_, c} = out(c)
      {_, c} = Connection.take_events(c)

      # Stream 3 is refused (block_drop: true) and flooded with empty CONTINUATIONs.
      c =
        Connection.input(
          c,
          H2Raw.frame(:headers, 1, 3, <<>>) <>
            for(_ <- 1..4, into: <<>>, do: H2Raw.frame(:continuation, 0, 3, <<>>))
        )

      assert Connection.closing?(c)
      {fs, _} = out(c)
      assert {3, 0, 3, <<7::32>>} in fs
      assert goaway_code(fs) == 11
    end

    test "block_drop path (stream error HEADERS) enforces max_header_continuations" do
      c = ready_conn(max_header_continuations: 2)
      # PRIORITY flag (0x20) with self-dependency (sid 1 depends on sid 1) -> stream error.
      bad_headers = H2Raw.frame(:headers, 0x20, 1, <<0::1, 1::31, 0>>)

      c =
        Connection.input(
          c,
          bad_headers <>
            for(_ <- 1..3, into: <<>>, do: H2Raw.frame(:continuation, 0, 1, <<>>))
        )

      assert Connection.closing?(c)
      {fs, _} = out(c)
      assert goaway_code(fs) == 11
    end

    test "empty DATA flood without END_STREAM trips GOAWAY ENHANCE_YOUR_CALM" do
      c = ready_conn()
      c = Connection.input(c, H2Raw.frame(:headers, 4, 1, request_block("/post")))
      {_, c} = out(c)

      # 32 empty DATA frames are tolerated, and a non-empty DATA frame resets the streak.
      c =
        Connection.input(
          c,
          for(_ <- 1..32, into: <<>>, do: H2Raw.frame(:data, 0, 1, <<>>)) <>
            H2Raw.frame(:data, 0, 1, "x")
        )

      refute Connection.closing?(c)

      # 33 consecutive empty DATA frames trigger GOAWAY ENHANCE_YOUR_CALM.
      c =
        Connection.input(
          c,
          for(_ <- 1..33, into: <<>>, do: H2Raw.frame(:data, 0, 1, <<>>))
        )

      assert Connection.closing?(c)
      {fs, _} = out(c)
      assert goaway_code(fs) == 11
    end

    defp priority_update(sid, value \\ "u=3") do
      payload = <<0::1, sid::31, value::binary>>
      <<byte_size(payload)::24, 0x10, 0, 0::32, payload::binary>>
    end

    test "interleaved PRIORITY_UPDATE and WINDOW_UPDATE frames beyond 32 do not trip GOAWAY" do
      c = ready_conn()
      c = Connection.input(c, H2Raw.frame(:headers, 4, 1, request_block("/stream")))
      {_, c} = out(c)
      {_, c} = Connection.take_events(c)

      # 100 ignored PRIORITY_UPDATE frames (type 0x10) interleaved with
      # nonzero connection and stream WINDOW_UPDATE frames stay well below
      # the consecutive cap because each WINDOW_UPDATE resets consec_empty.
      interleaved =
        for i <- 1..100, into: <<>> do
          wu_sid = if rem(i, 2) == 0, do: 0, else: 1
          priority_update(1) <> H2Raw.frame(:window_update, 0, wu_sid, <<1::32>>)
        end

      c = Connection.input(c, interleaved)
      refute Connection.closing?(c)
      assert c.goaway == nil
      assert c.consec_empty == 0
      {fs, c} = out(c)
      assert goaway_code(fs) == nil

      # Stream 1 is still healthy and accepts DATA afterward.
      c = Connection.input(c, H2Raw.frame(:data, 1, 1, "done"))
      assert {[{:body, 1, {:data, "done"}}, {:body, 1, :eof}], _} = Connection.take_events(c)
    end

    test "33 consecutive ignored frames trip GOAWAY ENHANCE_YOUR_CALM" do
      c = ready_conn()

      # 32 consecutive PRIORITY_UPDATE frames stay open.
      c = Connection.input(c, for(_ <- 1..32, into: <<>>, do: priority_update(1)))
      refute Connection.closing?(c)
      assert c.consec_empty == 32

      # The 33rd consecutive ignored frame triggers GOAWAY ENHANCE_YOUR_CALM (11).
      c = Connection.input(c, priority_update(1))
      assert Connection.closing?(c)
      {fs, _} = out(c)
      assert goaway_code(fs) == 11
    end

    test "real-work frames reset consec_empty while no-op frames do not" do
      c = ready_conn()
      c = Connection.input(c, H2Raw.frame(:headers, 4, 1, request_block("/work")))
      {_, c} = out(c)

      # Non-ACK PING resets consec_empty.
      c = Connection.input(c, for(_ <- 1..32, into: <<>>, do: priority_update(1)))
      assert c.consec_empty == 32
      c = Connection.input(c, H2Raw.frame(:ping, 0, 0, "12345678"))
      assert c.consec_empty == 0
      refute Connection.closing?(c)

      # Non-ACK SETTINGS resets consec_empty.
      c = Connection.input(c, for(_ <- 1..32, into: <<>>, do: priority_update(1)))
      assert c.consec_empty == 32
      c = Connection.input(c, H2Raw.frame(:settings, 0, 0, <<>>))
      assert c.consec_empty == 0
      refute Connection.closing?(c)

      # RST_STREAM on an open stream resets consec_empty.
      c = Connection.input(c, for(_ <- 1..32, into: <<>>, do: priority_update(1)))
      assert c.consec_empty == 32
      c = Connection.input(c, H2Raw.frame(:rst_stream, 0, 1, <<8::32>>))
      assert c.consec_empty == 0
      refute Connection.closing?(c)

      # No-op frames (PING ACK, SETTINGS ACK, PRIORITY, WINDOW_UPDATE on a
      # closed stream) do not reset consec_empty, so a 33rd ignored frame trips it.
      for noop <- [
            H2Raw.frame(:ping, 1, 0, "12345678"),
            H2Raw.frame(:settings, 1, 0, <<>>),
            H2Raw.frame(:priority, 0, 3, <<0::32, 10>>),
            H2Raw.frame(:window_update, 0, 1, <<1::32>>)
          ] do
        c2 =
          c
          |> Connection.input(for(_ <- 1..32, into: <<>>, do: priority_update(3)))
          |> Connection.input(noop)

        refute Connection.closing?(c2)
        assert c2.consec_empty == 32

        c2 = Connection.input(c2, priority_update(3))
        assert Connection.closing?(c2)
        assert goaway_code(elem(out(c2), 0)) == 11
      end
    end

    test "pending_header/1 tracks partial HEADERS and CONTINUATION blocks without resetting mid-block" do
      c = ready_conn()
      assert Connection.pending_header(c) == nil

      # Partial HEADERS frame (9-byte header + 1 byte of payload).
      block = request_block("/split")
      <<b1::binary-size(2), b2::binary-size(2), b3::binary>> = block
      hdr_frame = H2Raw.frame(:headers, 0, 1, b1)
      c = Connection.input(c, binary_part(hdr_frame, 0, 9))
      token1 = Connection.pending_header(c)
      assert is_integer(token1)

      # Finishing the HEADERS frame (without END_HEADERS) keeps the same token.
      c = Connection.input(c, binary_part(hdr_frame, 9, byte_size(hdr_frame) - 9))
      assert Connection.pending_header(c) == token1

      # Intermediate CONTINUATION (and partial CONTINUATION bytes) keep the same token.
      cont1 = H2Raw.frame(:continuation, 0, 1, b2)
      c = Connection.input(c, binary_part(cont1, 0, 5))
      assert Connection.pending_header(c) == token1
      c = Connection.input(c, binary_part(cont1, 5, byte_size(cont1) - 5))
      assert Connection.pending_header(c) == token1

      # Completing the block with END_HEADERS clears pending_header.
      c = Connection.input(c, H2Raw.frame(:continuation, 4, 1, b3))
      assert Connection.pending_header(c) == nil

      # Finishing one block and immediately starting a trailer block in one read
      # advances the token so the new header block gets its own deadline.
      c = Connection.input(c, H2Raw.frame(:headers, 0, 3, b1))
      token2 = Connection.pending_header(c)
      assert is_integer(token2) and token2 != token1

      c =
        Connection.input(
          c,
          H2Raw.frame(:continuation, 4, 3, b2 <> b3) <> H2Raw.frame(:headers, 1, 3, <<>>)
        )

      token3 = Connection.pending_header(c)
      assert is_integer(token3) and token3 != token2
    end

    test "PING flood, SETTINGS flood, oversized SETTINGS, and MadeYouReset trip ENHANCE_YOUR_CALM" do
      # PING flood (> 64 non-ACK PINGs).
      c = ready_conn()

      c =
        Connection.input(c, for(_ <- 1..65, into: <<>>, do: H2Raw.frame(:ping, 0, 0, "12345678")))

      assert Connection.closing?(c)
      assert goaway_code(elem(out(c), 0)) == 11

      # SETTINGS flood (> 64 non-ACK SETTINGS).
      c = ready_conn()

      c =
        Connection.input(c, for(_ <- 1..65, into: <<>>, do: H2Raw.frame(:settings, 0, 0, <<>>)))

      assert Connection.closing?(c)
      assert goaway_code(elem(out(c), 0)) == 11

      # SETTINGS with > 64 parameters (65 x 6 = 390 bytes).
      c = ready_conn()
      many_params = for _ <- 1..65, into: <<>>, do: <<4::16, 65_535::32>>
      c = Connection.input(c, H2Raw.frame(:settings, 0, 0, many_params))
      assert Connection.closing?(c)
      assert goaway_code(elem(out(c), 0)) == 11

      # MadeYouReset: > 1,000 server-emitted error RST_STREAMs (via malformed PRIORITY).
      c = ready_conn()

      bad_prios =
        for i <- 1..1_001, into: <<>>, do: H2Raw.frame(:priority, 0, 2 * i - 1, <<0, 0, 0, 0>>)

      c = Connection.input(c, bad_prios)
      assert Connection.closing?(c)
      assert goaway_code(elem(out(c), 0)) == 11
    end
  end
end
