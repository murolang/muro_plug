defmodule MuroPlug.H2WireTest do
  use ExUnit.Case, async: true

  import MuroPlug.TestClient, only: [serve: 2]

  alias MuroPlug.{H2App, H2Raw}
  alias MuroPlug.H2Raw, as: R

  @moduletag :capture_log
  @big 2_621_440

  setup_all do
    big = Path.join(MuroPlug.TestCert.dir(), "h2_wire_big.bin")
    File.write!(big, :crypto.strong_rand_bytes(@big))
    {:ok, big: big}
  end

  setup %{big: big} do
    port = serve({H2App, test: self(), big: big}, [])
    {:ok, port: port, big: big}
  end

  defp connect(%{port: port}, opts \\ []), do: R.connect(port, opts)

  defp get(c, sid, path, extra \\ []) do
    c = R.headers(c, sid, R.get_fields(path, extra), end_stream: true)
    R.response(c, sid)
  end

  defp settings(payload), do: for(<<id::16, v::32 <- payload>>, do: {id, v})
  defp header(r, name), do: r.headers |> List.keyfind(name, 0) |> then(&(&1 && elem(&1, 1)))

  # The connection ends with this GOAWAY code.
  defp goaway_code!(c) do
    {_, frames, _} = R.drain(c)
    R.goaway_code(frames) || flunk("no GOAWAY in #{inspect(frames)}")
  end

  describe "the connection" do
    test "the server's SETTINGS: push off, 100 streams, header table", ctx do
      c = connect(ctx)
      s = settings_of(c)
      assert s[1] == 4096
      assert s[2] == 0
      assert s[3] == 100
    end

    defp settings_of(c), do: Map.new(settings(c.server_settings |> settings_bin()))
    defp settings_bin(entries), do: entries

    test "our SETTINGS are acknowledged", ctx do
      c = connect(ctx)
      assert {{:settings, 1, 0, <<>>}, _} = R.await(c, &match?({:settings, 1, 0, _}, &1))
    end

    test "PING is answered with the same payload and the ACK flag", ctx do
      c = connect(ctx)
      :ok = R.ping(c, "abcdefgh")
      assert {{:ping, 1, 0, "abcdefgh"}, _} = R.await(c, &match?({:ping, _, _, _}, &1))
    end

    test "a PING ACK is not answered", ctx do
      c = connect(ctx)
      :ok = R.send_frame(c, :ping, 1, 0, "abcdefgh")
      :ok = R.ping(c, "second!!")
      {{:ping, 1, 0, payload}, _} = R.await(c, &match?({:ping, _, _, _}, &1))
      assert payload == "second!!"
    end

    test "a client GOAWAY ends the connection once its streams are done", ctx do
      c = connect(ctx)
      {:ok, r, c} = get(c, 1, "/hello")
      assert r.body == "hello"
      :ok = R.goaway(c, 1, 0)
      assert {:closed, _, _} = R.drain(c)
    end

    test "PRIORITY frames are accepted and ignored", ctx do
      c = connect(ctx)
      :ok = R.send_frame(c, :priority, 0, 1, <<0::32, 10>>)
      {:ok, r, _} = get(c, 1, "/hello")
      assert r.body == "hello"
    end

    test "a new connection's streams do not touch another's", ctx do
      a = connect(ctx)
      b = connect(ctx)
      {:ok, ra, _} = get(a, 1, "/hello")
      {:ok, rb, _} = get(b, 1, "/status/418")
      assert {ra.status, rb.status} == {200, 418}
    end

    test "a bad preface on a plain port is a PROTOCOL_ERROR GOAWAY", %{port: port} do
      {:ok, s} = :gen_tcp.connect(~c"127.0.0.1", port, [:binary, active: false])
      :ok = :gen_tcp.send(s, "PRI * HTTP/2.0\r\n\r\nXX\r\n\r\n")
      # SETTINGS, then GOAWAY (last stream 0, code 1), then the close.
      assert <<0, 0, 18, 4, 0::40, _::144, 0, 0, 8, 7, 0, 0::32, 0::32, 1::32>> =
               drain_tcp(s) |> binary_part(0, 9 + 18 + 9 + 8)
    end

    defp drain_tcp(s, acc \\ <<>>) do
      case :gen_tcp.recv(s, 0, 1_000) do
        {:ok, d} -> drain_tcp(s, acc <> d)
        {:error, _} -> acc
      end
    end
  end

  describe "SETTINGS errors" do
    test "ENABLE_PUSH other than 0 or 1: PROTOCOL_ERROR", ctx do
      c = connect(ctx)
      R.settings(c, [{2, 2}])
      assert goaway_code!(c) == 1
    end

    test "INITIAL_WINDOW_SIZE past 2^31-1: FLOW_CONTROL_ERROR", ctx do
      c = connect(ctx)
      R.settings(c, [{4, 0x80000000}])
      assert goaway_code!(c) == 3
    end

    test "MAX_FRAME_SIZE out of range: PROTOCOL_ERROR", ctx do
      c = connect(ctx)
      R.settings(c, [{5, 100}])
      assert goaway_code!(c) == 1
      c = connect(ctx)
      R.settings(c, [{5, 0x1000000}])
      assert goaway_code!(c) == 1
    end

    test "a SETTINGS payload that is not a multiple of 6: FRAME_SIZE_ERROR", ctx do
      c = connect(ctx)
      :ok = R.send_frame(c, :settings, 0, 0, <<1, 2, 3>>)
      assert goaway_code!(c) == 6
    end

    test "a SETTINGS ACK with a payload: FRAME_SIZE_ERROR", ctx do
      c = connect(ctx)
      :ok = R.send_frame(c, :settings, 1, 0, <<0, 2, 0, 0, 0, 0>>)
      assert goaway_code!(c) == 6
    end

    test "SETTINGS on a stream: PROTOCOL_ERROR", ctx do
      c = connect(ctx)
      :ok = R.send_frame(c, :settings, 0, 1, <<>>)
      assert goaway_code!(c) == 1
    end

    test "a first frame that is not SETTINGS: PROTOCOL_ERROR", %{port: port} do
      {:ok, s} = :gen_tcp.connect(~c"127.0.0.1", port, [:binary, active: false])
      :ok = :gen_tcp.send(s, [R.preface(), R.frame(:ping, 0, 0, "12345678")])
      c = %R{sock: {:tcp, s}, enc: HPAX.new(4096), dec: HPAX.new(4096)}
      assert goaway_code!(c) == 1
    end

    test "PING of the wrong length: FRAME_SIZE_ERROR; on a stream: PROTOCOL_ERROR", ctx do
      c = connect(ctx)
      :ok = R.send_frame(c, :ping, 0, 0, "short")
      assert goaway_code!(c) == 6
      c = connect(ctx)
      :ok = R.send_frame(c, :ping, 0, 1, "12345678")
      assert goaway_code!(c) == 1
    end

    test "an unknown frame type is ignored", ctx do
      c = connect(ctx)
      :ok = R.tx(c, <<3::24, 0xFA, 0, 0::32, 1, 2, 3>>)
      {:ok, r, _} = get(c, 1, "/hello")
      assert r.body == "hello"
    end

    test "a smaller INITIAL_WINDOW_SIZE is applied to the next response", ctx do
      c = connect(ctx, settings: [{4, 10}])
      c = R.headers(c, 1, R.get_fields("/status/200"), end_stream: true)
      c = %{c | auto_window: false}
      {{:headers, _, 1, _}, c} = R.await(c, &match?({:headers, _, 1, _}, &1))
      {{:data, 0, 1, d}, c} = R.await(c, &match?({:data, _, 1, _}, &1))
      assert d == "ignored bo"
      # Nothing more until the window opens.
      assert {:timeout, c} = R.await(c, &match?({:data, _, 1, _}, &1), 300)
      :ok = R.window_update(c, 1, 100)
      {{:data, flags, 1, d}, _} = R.await(c, &match?({:data, _, 1, _}, &1))
      assert {d, Bitwise.band(flags, 1)} == {"dy", 1}
    end
  end

  describe "streams" do
    test "a response is HEADERS then DATA with END_STREAM", ctx do
      c = connect(ctx)
      c = R.headers(c, 1, R.get_fields("/hello"), end_stream: true)
      {{:headers, hflags, 1, fields}, c} = R.await(c, &match?({:headers, _, 1, _}, &1))
      assert {":status", "200"} = hd(fields)
      assert Bitwise.band(hflags, 4) == 4
      assert Bitwise.band(hflags, 1) == 0
      {{:data, dflags, 1, "hello"}, _} = R.await(c, &match?({:data, _, 1, _}, &1))
      assert Bitwise.band(dflags, 1) == 1
    end

    test "HEAD: END_STREAM on the HEADERS", ctx do
      c = connect(ctx)
      c = R.headers(c, 1, R.get_fields("/hello", [], method: "HEAD"), end_stream: true)
      {{:headers, hflags, 1, fields}, _} = R.await(c, &match?({:headers, _, 1, _}, &1))
      assert Bitwise.band(hflags, 1) == 1
      assert List.keyfind(fields, "content-length", 0) == {"content-length", "5"}
    end

    test "a header block in HEADERS and CONTINUATION frames", ctx do
      c = connect(ctx)
      fields = R.get_fields("/headers", [{"x-long", String.duplicate("v", 500)}, {"x-b", "2"}])
      c = R.headers(c, 1, fields, end_stream: true, split: 40)
      {:ok, r, _} = R.response(c, 1)
      assert r.body =~ "x-long: #{String.duplicate("v", 500)}"
      assert r.body =~ "x-b: 2"
    end

    test "the HPACK table carries over between requests", ctx do
      c = connect(ctx)

      {c, bodies} =
        Enum.reduce([1, 3, 5, 7], {c, []}, fn sid, {c, acc} ->
          {:ok, r, c} = get(c, sid, "/headers", [{"x-repeated", "same-value"}, {"x-n", "#{sid}"}])
          {c, [r.body | acc]}
        end)

      assert Enum.all?(bodies, &(&1 =~ "x-repeated: same-value"))
      assert Enum.any?(bodies, &(&1 =~ "x-n: 7"))
      R.close(c)
    end

    test "a request with a body in several DATA frames and trailers", ctx do
      c = connect(ctx)
      c = R.headers(c, 1, R.get_fields("/echo", [], method: "POST"))
      :ok = R.data(c, 1, "part one, ")
      :ok = R.data(c, 1, "part two")
      c = R.headers(c, 1, [{"x-trailer", "t"}], end_stream: true)
      {:ok, r, _} = R.response(c, 1)
      assert r.body == "part one, part two"
    end

    test "padded DATA and HEADERS are accepted", ctx do
      c = connect(ctx)

      {block, enc} =
        HPAX.encode(
          for({n, v} <- R.get_fields("/echo", [], method: "POST"), do: {:store, n, v}),
          c.enc
        )

      block = IO.iodata_to_binary(block)
      c = %{c | enc: enc}
      :ok = R.send_frame(c, :headers, 4 + 8, 1, <<3, block::binary, 0, 0, 0>>)
      :ok = R.send_frame(c, :data, 8 + 1, 1, <<2, "padded", 0, 0>>)
      {:ok, r, _} = R.response(c, 1)
      assert r.body == "padded"
    end

    test "a response header block past the frame size uses CONTINUATION", ctx do
      c = connect(ctx)
      c = R.headers(c, 1, R.get_fields("/big_header"), end_stream: true)
      {:ok, r, _} = R.response(c, 1)
      assert header(r, "x-big") == String.duplicate("a", 40_000)
    end

    test "CONNECT is 501", ctx do
      c = connect(ctx)
      fields = [{":method", "CONNECT"}, {":authority", "example.test:443"}]
      c = R.headers(c, 1, fields, end_stream: true)
      {:ok, r, _} = R.response(c, 1)
      assert r.status == 501
    end

    test "a stream error leaves the connection usable", ctx do
      c = connect(ctx)

      c =
        R.headers(
          c,
          1,
          [{":method", "GET"}, {":scheme", "http"}, {":path", "/x"}, {"Upper", "case"}],
          end_stream: true
        )

      assert {:rst, 1, c} = R.response(c, 1)
      {:ok, r, _} = get(c, 3, "/hello")
      assert r.body == "hello"
    end
  end

  describe "malformed requests (RFC 9113 8.2, 8.3)" do
    defp rst_code(ctx, fields, opts \\ []) do
      c = connect(ctx)
      c = R.headers(c, 1, fields, Keyword.merge([end_stream: true], opts))
      {:rst, code, c} = R.response(c, 1)
      {:ok, r, _} = get(c, 3, "/hello")
      assert r.body == "hello"
      code
    end

    @base [{":method", "GET"}, {":scheme", "http"}, {":authority", "h"}, {":path", "/x"}]

    test("an uppercase field name", ctx, do: assert(rst_code(ctx, @base ++ [{"X-Up", "1"}]) == 1))

    test "a connection-specific field", ctx do
      for h <- ~w(connection keep-alive proxy-connection transfer-encoding upgrade) do
        assert rst_code(ctx, @base ++ [{h, "x"}]) == 1, h
      end
    end

    test "TE other than trailers", ctx do
      assert rst_code(ctx, @base ++ [{"te", "gzip"}]) == 1
    end

    test "TE: trailers is accepted", ctx do
      c = connect(ctx)
      c = R.headers(c, 1, @base ++ [{"te", "trailers"}], end_stream: true)
      {:ok, r, _} = R.response(c, 1)
      assert r.status == 200
    end

    test "a missing pseudo-header", ctx do
      assert rst_code(ctx, List.keydelete(@base, ":path", 0)) == 1
      assert rst_code(ctx, List.keydelete(@base, ":method", 0)) == 1
      assert rst_code(ctx, List.keydelete(@base, ":scheme", 0)) == 1
    end

    test "a repeated pseudo-header", ctx do
      assert rst_code(ctx, @base ++ [{":method", "GET"}]) == 1
    end

    test "a pseudo-header after a regular field", ctx do
      assert rst_code(ctx, [{"x-a", "1"} | @base]) == 1
    end

    test "an unknown or response pseudo-header", ctx do
      assert rst_code(ctx, @base ++ [{":nope", "1"}]) == 1
      assert rst_code(ctx, @base ++ [{":status", "200"}]) == 1
    end

    test "an empty :path", ctx do
      assert rst_code(ctx, List.keyreplace(@base, ":path", 0, {":path", ""})) == 1
    end

    test "a content-length that the DATA does not match", ctx do
      # Hold the Plug so it cannot answer 200 before the mismatched DATA
      # is judged (a GET that returns at once would race the RST).
      c = connect(ctx)
      c = R.headers(c, 1, R.get_fields("/hold/short", [{"content-length", "10"}], method: "POST"))
      assert_receive {:hold, "short", _}
      :ok = R.data(c, 1, "short", true)
      assert {:rst, 1, _} = R.response(c, 1)

      c = connect(ctx)
      c = R.headers(c, 1, R.get_fields("/hold/long", [{"content-length", "3"}], method: "POST"))
      assert_receive {:hold, "long", _}
      :ok = R.data(c, 1, "too long", false)
      assert {:rst, 1, _} = R.response(c, 1)
    end

    test "trailers with a pseudo-header", ctx do
      c = connect(ctx)
      c = R.headers(c, 1, R.get_fields("/echo", [], method: "POST"))
      :ok = R.data(c, 1, "x")
      c = R.headers(c, 1, [{":path", "/z"}], end_stream: true)
      assert {:rst, 1, _} = R.response(c, 1)
    end

    test "trailers without END_STREAM", ctx do
      c = connect(ctx)
      c = R.headers(c, 1, R.get_fields("/echo", [], method: "POST"))
      :ok = R.data(c, 1, "x")
      c = R.headers(c, 1, [{"x-t", "1"}], end_stream: false)
      assert {:rst, 1, _} = R.response(c, 1)
    end
  end

  describe "connection errors" do
    test "HEADERS on stream 0, DATA on stream 0: PROTOCOL_ERROR", ctx do
      c = connect(ctx)
      :ok = R.send_frame(c, :headers, 5, 0, <<0x82>>)
      assert goaway_code!(c) == 1
      c = connect(ctx)
      :ok = R.send_frame(c, :data, 0, 0, "x")
      assert goaway_code!(c) == 1
    end

    test "an even stream id from the client: PROTOCOL_ERROR", ctx do
      c = connect(ctx)
      c = R.headers(c, 2, R.get_fields("/hello"), end_stream: true)
      assert goaway_code!(c) == 1
    end

    test "a stream id below one already used was closed implicitly: STREAM_CLOSED", ctx do
      c = connect(ctx)
      {:ok, _, c} = get(c, 5, "/hello")
      c = R.headers(c, 3, R.get_fields("/hello"), end_stream: true)
      assert goaway_code!(c) == 5
    end

    test "HEADERS on a finished stream: STREAM_CLOSED", ctx do
      c = connect(ctx)
      {:ok, _, c} = get(c, 1, "/hello")
      c = R.headers(c, 1, R.get_fields("/hello"), end_stream: true)
      assert goaway_code!(c) == 5
    end

    test "DATA on an idle stream: PROTOCOL_ERROR", ctx do
      c = connect(ctx)
      :ok = R.data(c, 1, "x")
      assert goaway_code!(c) == 1
    end

    test "RST_STREAM on an idle stream: PROTOCOL_ERROR; on stream 0; of the wrong size", ctx do
      c = connect(ctx)
      :ok = R.rst_stream(c, 1, 0)
      assert goaway_code!(c) == 1
      c = connect(ctx)
      :ok = R.rst_stream(c, 0, 0)
      assert goaway_code!(c) == 1
      c = connect(ctx)
      c = R.headers(c, 1, R.get_fields("/hold/x"), end_stream: false)
      :ok = R.send_frame(c, :rst_stream, 0, 1, <<0, 0>>)
      assert goaway_code!(c) == 6
    end

    test "a zero WINDOW_UPDATE: PROTOCOL_ERROR on the connection, a reset on a stream", ctx do
      c = connect(ctx)
      :ok = R.window_update(c, 0, 0)
      assert goaway_code!(c) == 1
      c = connect(ctx)
      c = R.headers(c, 1, R.get_fields("/hold/x"), end_stream: false)
      :ok = R.window_update(c, 1, 0)
      assert {:rst, 1, _} = R.response(c, 1)
    end

    test "a WINDOW_UPDATE past 2^31-1: FLOW_CONTROL_ERROR", ctx do
      c = connect(ctx)
      :ok = R.window_update(c, 0, 0x7FFFFFFF)
      assert goaway_code!(c) == 3
      c = connect(ctx)
      c = R.headers(c, 1, R.get_fields("/hold/x"), end_stream: false)
      :ok = R.window_update(c, 1, 0x7FFFFFFF)
      assert {:rst, 3, _} = R.response(c, 1)
    end

    test "a frame past MAX_FRAME_SIZE: FRAME_SIZE_ERROR (a stream error for DATA)", ctx do
      c = connect(ctx)
      c = R.headers(c, 1, R.get_fields("/echo", [], method: "POST"))
      :ok = R.data(c, 1, :binary.copy("a", 16_385))
      assert {:rst, 6, c} = R.response(c, 1)
      {:ok, r, _} = get(c, 3, "/hello")
      assert r.body == "hello"
    end

    test "a HEADERS frame past MAX_FRAME_SIZE is a connection error", ctx do
      c = connect(ctx)
      :ok = R.send_frame(c, :headers, 5, 1, :binary.copy(<<0x82>>, 16_385))
      assert goaway_code!(c) == 6
    end

    test "a HEADERS block that is not followed by CONTINUATION: PROTOCOL_ERROR", ctx do
      c = connect(ctx)
      c = R.headers(c, 1, R.get_fields("/hello"), end_stream: true, end_headers: false)
      :ok = R.ping(c)
      assert goaway_code!(c) == 1
    end

    test "a CONTINUATION with no open block: PROTOCOL_ERROR", ctx do
      c = connect(ctx)
      :ok = R.send_frame(c, :continuation, 4, 1, <<0x82>>)
      assert goaway_code!(c) == 1
    end

    test "an HPACK block that cannot be decoded: COMPRESSION_ERROR", ctx do
      c = connect(ctx)
      :ok = R.send_frame(c, :headers, 5, 1, <<0xFF, 0xFF, 0xFF, 0x7F>>)
      assert goaway_code!(c) == 9
    end

    test "a PUSH_PROMISE from the client: PROTOCOL_ERROR", ctx do
      c = connect(ctx)
      :ok = R.send_frame(c, :push_promise, 4, 1, <<0::32, 0x82>>)
      assert goaway_code!(c) == 1
    end

    test "rapid reset: too many RST_STREAMs is ENHANCE_YOUR_CALM", ctx do
      c = connect(ctx)

      c =
        Enum.reduce(1..1_100, c, fn i, c ->
          sid = 2 * i - 1
          c = R.headers(c, sid, R.get_fields("/hello"), end_stream: true)
          :ok = R.rst_stream(c, sid, 8)
          c
        end)

      assert goaway_code!(c) == 11
    end
  end

  describe "flow control" do
    test "the Plug's reads open the request window, not the arrival of the data", ctx do
      c = connect(ctx)
      c = R.headers(c, 1, R.get_fields("/read_wait", [], method: "POST"))
      assert_receive {:read_wait, plug}

      # The whole stream window (65 535 octets) in four frames.
      for n <- [16_384, 16_384, 16_384, 16_383], do: :ok = R.data(c, 1, :binary.copy("a", n))
      assert {:timeout, c} = R.await(c, &match?({:window_update, _, 1, _}, &1), 300)

      send(plug, :read)
      # The Plug reads until the end, so end the body after it started.
      {{:window_update, _, 1, <<_::1, inc::31>>}, c} =
        R.await(c, &match?({:window_update, _, 1, _}, &1))

      assert inc > 0
      :ok = R.data(c, 1, "", true)
      {:ok, r, _} = R.response(c, 1)
      assert r.body == "65535"
    end

    test "a stream that sends past its window: FLOW_CONTROL_ERROR on the stream", ctx do
      c = connect(ctx)
      c = R.headers(c, 1, R.get_fields("/read_wait", [], method: "POST"))
      assert_receive {:read_wait, _plug}
      for _ <- 1..5, do: R.data(c, 1, :binary.copy("a", 16_384))
      assert {:rst, 3, _} = R.response(c, 1)
    end

    test "the response waits for the stream and connection windows", ctx do
      c = connect(ctx)
      c = %{c | auto_window: false}
      c = R.headers(c, 1, R.get_fields("/big_body"), end_stream: true)
      {total, c} = data_until_quiet(c, 1, 0)
      # The default connection window is 65 535 octets.
      assert total == 65_535
      :ok = R.window_update(c, 0, 1_000_000)
      :ok = R.window_update(c, 1, 1_000_000)
      {total2, _c} = data_until_quiet(c, 1, 0)
      assert total2 == 1_000_000
    end

    defp data_until_quiet(c, sid, total) do
      case R.await(c, &match?({:data, _, ^sid, _}, &1), 300) do
        {{:data, _, ^sid, d}, c} -> data_until_quiet(c, sid, total + byte_size(d))
        {_, c} -> {total, c}
      end
    end

    test "the whole 2.5 MiB response arrives with WINDOW_UPDATEs", %{big: big} = ctx do
      c = connect(ctx)
      c = R.headers(c, 1, R.get_fields("/big_body"), end_stream: true)
      {:ok, r, _} = R.response(c, 1, 10_000)
      assert r.body == File.read!(big)
    end

    test "the peer's MAX_FRAME_SIZE sizes the DATA frames", ctx do
      c = connect(ctx, settings: [{5, 65_536}])
      c = R.headers(c, 1, R.get_fields("/big_body"), end_stream: true)
      sizes = frame_sizes(c, 1, [])
      assert Enum.max(sizes) > 16_384
      assert Enum.max(sizes) <= 65_536
    end

    defp frame_sizes(c, sid, acc) do
      case R.next(c, 5_000) do
        {{:data, flags, ^sid, d}, c} ->
          R.window_update(c, 0, byte_size(d))
          R.window_update(c, sid, byte_size(d))
          acc = [byte_size(d) | acc]
          if Bitwise.band(flags, 1) == 1, do: acc, else: frame_sizes(c, sid, acc)

        {{_, _, _, _}, c} ->
          frame_sizes(c, sid, acc)

        {other, _} ->
          flunk("got #{inspect(other)}")
      end
    end

    test "RST_STREAM in the middle of a download stops it and frees the connection", ctx do
      c = connect(ctx)
      c = %{c | auto_window: false}
      c = R.headers(c, 1, R.get_fields("/big_body"), end_stream: true)
      {_total, c} = data_until_quiet(c, 1, 0)
      :ok = R.rst_stream(c, 1, 8)
      :ok = R.window_update(c, 0, 1_000_000)
      {:ok, r, _} = get(%{c | auto_window: true}, 3, "/hello")
      assert r.body == "hello"
    end

    test "a stalled stream does not stall the others", ctx do
      c = connect(ctx)
      c = %{c | auto_window: false}
      c = R.headers(c, 1, R.get_fields("/big_body"), end_stream: true)
      {_, c} = data_until_quiet(c, 1, 0)
      c = R.headers(c, 3, R.get_fields("/hello"), end_stream: true)
      # Stream 3's HEADERS (and DATA, once the connection window allows).
      {{:headers, _, 3, [{":status", "200"} | _]}, c} =
        R.await(c, &match?({:headers, _, 3, _}, &1))

      :ok = R.window_update(c, 0, 100)
      {{:data, _, 3, "hello"}, _} = R.await(c, &match?({:data, _, 3, _}, &1))
    end
  end

  describe "limits" do
    test "more streams than SETTINGS_MAX_CONCURRENT_STREAMS: REFUSED_STREAM", %{big: big} do
      port = serve({H2App, test: self(), big: big}, http2_options: [max_concurrent_streams: 2])
      c = R.connect(port)
      c = R.headers(c, 1, R.get_fields("/hold/a"), end_stream: true)
      c = R.headers(c, 3, R.get_fields("/hold/b"), end_stream: true)
      c = R.headers(c, 5, R.get_fields("/hello"), end_stream: true)
      assert {:rst, 7, c} = R.response(c, 5)
      assert_receive {:hold, "a", a}
      assert_receive {:hold, "b", b}
      # One at a time: `response/3` skips frames of other streams.
      send(a, :go)
      {:ok, ra, c} = R.response(c, 1)
      send(b, :go)
      {:ok, rb, c} = R.response(c, 3)
      assert {ra.body, rb.body} == {"a", "b"}
      {:ok, r, _} = get(c, 7, "/hello")
      assert r.body == "hello"
    end

    test "the server's SETTINGS carry :http2_options", %{big: big} do
      port =
        serve({H2App, test: self(), big: big},
          http2_options: [
            max_concurrent_streams: 7,
            initial_window_size: 100_000,
            max_frame_size: 32_768
          ]
        )

      c = R.connect(port)
      s = Map.new(settings_list(c))
      assert {s[3], s[4], s[5]} == {7, 100_000, 32_768}
    end

    defp settings_list(c), do: for(<<id::16, v::32 <- c.server_settings>>, do: {id, v})

    test "a header block past :max_header_block: ENHANCE_YOUR_CALM", %{big: big} do
      port = serve({H2App, test: self(), big: big}, http2_options: [max_header_block: 200])
      c = R.connect(port)
      fields = R.get_fields("/hello", [{"x-big", String.duplicate("z", 1_000)}])
      c = R.headers(c, 1, fields, end_stream: true, split: 100)
      assert goaway_code!(c) == 11
    end

    test "more fields than :max_fields: a connection error", %{big: big} do
      port = serve({H2App, test: self(), big: big}, http2_options: [max_fields: 8])
      c = R.connect(port)
      extra = for i <- 1..20, do: {"x-#{i}", "v"}
      c = R.headers(c, 1, R.get_fields("/hello", extra), end_stream: true)
      assert goaway_code!(c) in [9, 11]
    end

    test "0-byte CONTINUATION flood over TCP answers GOAWAY ENHANCE_YOUR_CALM and leaves server healthy",
         %{big: big} do
      port = serve({H2App, test: self(), big: big}, [])
      c = R.connect(port)

      burst =
        [R.frame(:headers, 0, 1, <<>>)] ++
          for(_ <- 1..40, do: R.frame(:continuation, 0, 1, <<>>))

      _ = R.tx(c, burst)
      assert goaway_code!(c) == 11

      # The listener stays healthy for other clients.
      healthy = R.connect(port)
      {:ok, r, _} = get(healthy, 1, "/hello")
      assert r.body == "hello"
    end

    test ":max_header_continuations tunes the per-block CONTINUATION cap", %{big: big} do
      port = serve({H2App, test: self(), big: big}, http2_options: [max_header_continuations: 3])

      # 3 CONTINUATION frames succeed.
      c = R.connect(port)

      {block, enc} =
        HPAX.encode(for({n, v} <- R.get_fields("/hello"), do: {:store, n, v}), c.enc)

      block = IO.iodata_to_binary(block)
      c = %{c | enc: enc}
      <<p0::binary-size(2), p1::binary-size(2), p2::binary-size(2), p3::binary>> = block

      :ok =
        R.tx(c, [
          R.frame(:headers, 1, 1, p0),
          R.frame(:continuation, 0, 1, p1),
          R.frame(:continuation, 0, 1, p2),
          R.frame(:continuation, 4, 1, p3)
        ])

      assert {:ok, %{status: 200, body: "hello"}, c} = R.response(c, 1)

      # 4 CONTINUATION frames exceed the cap -> GOAWAY ENHANCE_YOUR_CALM (11).
      _ =
        R.tx(
          c,
          [R.frame(:headers, 1, 3, <<>>)] ++
            for(_ <- 1..4, do: R.frame(:continuation, 0, 3, <<>>))
        )

      assert goaway_code!(c) == 11
    end

    test "interleaved PRIORITY_UPDATE and WINDOW_UPDATE frames keep a streaming connection alive",
         %{big: big} do
      port = serve({H2App, test: self(), big: big}, [])
      c = R.connect(port)
      c = R.headers(c, 1, R.get_fields("/hold/keep"), end_stream: true)
      assert_receive {:hold, "keep", plug}

      # 50 ignored PRIORITY_UPDATE frames (type 0x10) interleaved with
      # WINDOW_UPDATE frames must not trip the 32-frame consecutive cap.
      for i <- 1..50 do
        payload = <<0::1, 1::31, "u=3">>
        :ok = R.tx(c, <<byte_size(payload)::24, 0x10, 0, 0::32, payload::binary>>)
        :ok = R.window_update(c, if(rem(i, 2) == 0, do: 0, else: 1), 16)
      end

      send(plug, :go)
      assert {:ok, %{status: 200, body: "keep"}, c} = R.response(c, 1)

      # 33 consecutive PRIORITY_UPDATE frames still trip GOAWAY ENHANCE_YOUR_CALM (11).
      burst =
        for _ <- 1..33 do
          payload = <<0::1, 3::31, "u=3">>
          <<byte_size(payload)::24, 0x10, 0, 0::32, payload::binary>>
        end

      _ = R.tx(c, burst)
      assert goaway_code!(c) == 11
    end
  end

  describe "idle and shutdown" do
    test "an idle connection is sent GOAWAY NO_ERROR and closed", %{big: big} do
      port = serve({H2App, test: self(), big: big}, idle_timeout: 300)
      c = R.connect(port)
      {:closed, frames, _} = R.drain(c, [], 3_000)
      assert R.goaway_code(frames) == 0
    end

    test "a header block without END_HEADERS closes after idle_timeout", %{big: big} do
      port = serve({H2App, test: self(), big: big}, idle_timeout: 250)
      c = R.connect(port)
      c = R.headers(c, 1, R.get_fields("/hello"), end_stream: true, end_headers: false)
      assert {:closed, frames, _} = R.drain(c, [], 3_000)
      assert R.goaway_code(frames) == 0
    end

    test "trickling CONTINUATION frames cannot keep an unfinished header block open past idle_timeout",
         %{big: big} do
      port = serve({H2App, test: self(), big: big}, idle_timeout: 250)
      c = R.connect(port)
      :ok = R.send_frame(c, :headers, 0, 1, <<>>)

      assert {code, rounds} =
               trickle_until_closed(c, 15, 70, fn c ->
                 R.send_frame(c, :continuation, 0, 1, <<>>)
               end)

      assert code == 0
      # Must close around idle_timeout (250 ms), well before 15 * 70 ms (1050 ms).
      assert rounds < 12
    end

    test "trickling a partial HEADERS frame cannot keep a connection open past idle_timeout",
         %{big: big} do
      port = serve({H2App, test: self(), big: big}, idle_timeout: 250)
      c = R.connect(port)
      # 9-byte HEADERS header declaring 500 bytes of payload (END_HEADERS set).
      :ok = R.tx(c, <<500::24, 1, 4, 0::1, 1::31>>)

      assert {code, rounds} =
               trickle_until_closed(c, 15, 70, fn c ->
                 R.tx(c, <<0x82>>)
               end)

      assert code == 0
      assert rounds < 12
    end

    test "an unfinished header block times out even while another stream is open", %{big: big} do
      port = serve({H2App, test: self(), big: big}, idle_timeout: 250)
      c = R.connect(port)
      c = R.headers(c, 1, R.get_fields("/hold/open"), end_stream: true)
      assert_receive {:hold, "open", plug}
      mon = Process.monitor(plug)

      # Stream 3 starts a header block without END_HEADERS and stalls.
      c = R.headers(c, 3, R.get_fields("/hello"), end_stream: true, end_headers: false)
      assert {:closed, frames, _} = R.drain(c, [], 3_000)
      assert R.goaway_code(frames) == 0
      assert_receive {:DOWN, ^mon, :process, ^plug, {:shutdown, :closed}}, 2_000
    end

    test "unfinished trailers without END_HEADERS close after idle_timeout", %{big: big} do
      port = serve({H2App, test: self(), big: big}, idle_timeout: 250)
      c = R.connect(port)
      c = R.headers(c, 1, R.get_fields("/echo", [], method: "POST"))
      :ok = R.data(c, 1, "part")
      # Trailer HEADERS without END_HEADERS stalls the stream and connection.
      c = R.headers(c, 1, [{"x-trailer", "1"}], end_stream: true, end_headers: false)
      assert {:closed, frames, _} = R.drain(c, [], 3_000)
      assert R.goaway_code(frames) == 0
    end

    test "a header block that completes before idle_timeout does not close an open stream",
         %{big: big} do
      port = serve({H2App, test: self(), big: big}, idle_timeout: 300)
      c = R.connect(port)

      {block, enc} =
        HPAX.encode(for({n, v} <- R.get_fields("/hold/finish"), do: {:store, n, v}), c.enc)

      block = IO.iodata_to_binary(block)
      c = %{c | enc: enc}
      <<first::binary-size(4), rest::binary>> = block

      :ok = R.send_frame(c, :headers, 1, 1, first)
      Process.sleep(80)
      :ok = R.send_frame(c, :continuation, 4, 1, rest)

      assert_receive {:hold, "finish", plug}, 2_000
      # Once headers finished, the open stream is not subject to idle_timeout.
      Process.sleep(500)
      send(plug, :go)
      assert {:ok, %{status: 200, body: "finish"}, _} = R.response(c, 1)
    end

    test "idle_timeout: :infinity leaves an unfinished header block open until END_HEADERS",
         %{big: big} do
      port = serve({H2App, test: self(), big: big}, idle_timeout: :infinity)
      c = R.connect(port)

      {block, enc} =
        HPAX.encode(for({n, v} <- R.get_fields("/hello"), do: {:store, n, v}), c.enc)

      block = IO.iodata_to_binary(block)
      c = %{c | enc: enc}
      <<first::binary-size(4), rest::binary>> = block

      :ok = R.send_frame(c, :headers, 1, 1, first)
      Process.sleep(250)
      :ok = R.send_frame(c, :continuation, 4, 1, rest)
      assert {:ok, %{status: 200, body: "hello"}, _} = R.response(c, 1)
    end

    defp trickle_until_closed(c, max_rounds, step_ms, send_fn) do
      trickle_until_closed(c, 1, max_rounds, step_ms, send_fn, nil)
    end

    defp trickle_until_closed(_c, round, max_rounds, _step_ms, _send_fn, code)
         when round > max_rounds do
      {code, round}
    end

    defp trickle_until_closed(c, round, max_rounds, step_ms, send_fn, code) do
      _ = send_fn.(c)

      case drain_window(c, step_ms, code) do
        {:closed, final_code} ->
          {final_code, round}

        {:open, c, next_code} ->
          trickle_until_closed(c, round + 1, max_rounds, step_ms, send_fn, next_code)
      end
    end

    defp drain_window(c, wait_ms, code) do
      case R.next(c, wait_ms) do
        {:timeout, c} ->
          {:open, c, code}

        {:closed, _c} ->
          {:closed, code}

        {{:goaway, _, 0, <<_::32, gcode::32, _::binary>>}, c} ->
          {:closed, _frames, _} = R.drain(c, [], 2_000)
          {:closed, gcode}

        {{_, _, _, _}, c} ->
          drain_window(c, wait_ms, code)
      end
    end

    test "a connection with a stream open is not idle", %{big: big} do
      port = serve({H2App, test: self(), big: big}, idle_timeout: 300)
      c = R.connect(port)
      c = R.headers(c, 1, R.get_fields("/hold/slow"), end_stream: true)
      assert_receive {:hold, "slow", plug}
      Process.sleep(800)
      send(plug, :go)
      {:ok, r, _} = R.response(c, 1)
      assert r.body == "slow"
    end

    test "traffic keeps a connection alive", %{big: big} do
      port = serve({H2App, test: self(), big: big}, idle_timeout: 400)
      c = R.connect(port)

      c =
        Enum.reduce([1, 3, 5, 7, 9], c, fn sid, c ->
          Process.sleep(150)
          {:ok, r, c} = get(c, sid, "/hello")
          assert r.body == "hello"
          c
        end)

      assert {:closed, frames, _} = R.drain(c, [], 3_000)
      assert R.goaway_code(frames) == 0
    end

    test "stopping the server sends GOAWAY", %{big: big} do
      id = make_ref()

      pid =
        start_supervised!({MuroPlug, plug: {H2App, test: self(), big: big}, port: 0, id: id},
          id: id
        )

      {:ok, {_, port}} = ThousandIsland.listener_info(pid)
      c = R.connect(port)
      {:ok, r, c} = get(c, 1, "/hello")
      assert r.body == "hello"
      :ok = stop_supervised(id)
      {_, frames, _} = R.drain(c, [], 3_000)
      assert R.goaway_code(frames) == 0
    end
  end

  test "H2Raw's own frame builder agrees with RFC 9113 4.1" do
    assert H2Raw.frame(:ping, 1, 0, "12345678") ==
             <<0, 0, 8, 6, 1, 0, 0, 0, 0, "12345678">>
  end
end
