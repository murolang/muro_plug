defmodule MuroPlug.H1LoopTest do
  use ExUnit.Case, async: true

  import MuroPlug.TestClient

  alias MuroPlug.TestCert

  defmodule App do
    import Plug.Conn

    def init(opts), do: opts

    def call(conn, opts), do: route(conn.method, conn.path_info, conn, opts)

    defp route("GET", ["ping"], conn, _opts), do: send_resp(conn, 200, "pong")

    defp route("GET", ["host"], conn, _opts),
      do: send_resp(conn, 200, "#{conn.host}:#{conn.port}")

    defp route("GET", ["slow"], conn, _opts) do
      Process.sleep(220)
      send_resp(conn, 200, "slow-ok")
    end

    defp route("POST", ["once"], conn, _opts) do
      # Let the rest of the body and the pipelined follow-up arrive so
      # the switch to passive mode drains them in one window.
      Process.sleep(100)
      {tag, data, conn} = read_body(conn, length: 1_000)
      send_resp(conn, 200, "#{tag}:#{byte_size(data)}")
    end

    defp route("POST", ["ws_once"], conn, opts) do
      Process.sleep(100)
      {:more, _data, conn} = read_body(conn, length: 1_000)
      WebSockAdapter.upgrade(conn, MuroPlug.H1LoopTest.EchoWS, opts[:test], [])
    end

    defp route("POST", ["reads"], conn, _opts) do
      {chunks, conn} = read_chunks(conn, [])
      body = IO.iodata_to_binary(chunks)
      hash = :crypto.hash(:sha256, body) |> Base.encode16(case: :lower)
      sizes = Enum.map_join(chunks, ",", &byte_size/1)
      send_resp(conn, 200, "#{sizes}|#{byte_size(body)}:#{hash}")
    end

    defp route("POST", ["size"], conn, _opts) do
      {:ok, body, conn} = read_all(conn, [])
      hash = :crypto.hash(:sha256, body) |> Base.encode16(case: :lower)
      send_resp(conn, 200, "#{byte_size(body)}:#{hash}")
    end

    defp route("GET", ["hdrs", n], conn, _opts) do
      count = String.to_integer(n)

      conn =
        Enum.reduce(1..count//1, conn, fn i, c ->
          put_resp_header(c, "x-h#{i}", "v#{i}")
        end)

      # Replace Plug's default cache-control so the header count is exact.
      conn = %{
        conn
        | resp_headers: Enum.reject(conn.resp_headers, &(elem(&1, 0) == "cache-control"))
      }

      send_resp(conn, 200, "h=#{count}")
    end

    defp route("GET", ["large"], conn, _opts), do: send_resp(conn, 200, :binary.copy("L", 8_192))

    defp route("GET", ["iodata"], conn, _opts), do: send_resp(conn, 200, ["a", ["b", "c"], "d"])

    defp route("GET", ["custom_status"], conn, _opts), do: send_resp(conn, 299, "custom")

    defp route("GET", ["custom_date"], conn, _opts) do
      conn
      |> put_resp_header("date", "Wed, 21 Oct 2015 07:28:00 GMT")
      |> send_resp(200, "dated")
    end

    defp route("GET", ["close_dup"], conn, _opts) do
      conn
      |> put_resp_header("connection", "close")
      |> send_resp(200, "closing")
    end

    defp route("GET", ["ws"], conn, opts) do
      WebSockAdapter.upgrade(conn, MuroPlug.H1LoopTest.EchoWS, opts[:test], [])
    end

    defp read_chunks(conn, acc) do
      case read_body(conn, length: 1_000) do
        {:ok, data, conn} -> {Enum.reverse([data | acc]), conn}
        {:more, data, conn} -> read_chunks(conn, [data | acc])
      end
    end

    defp read_all(conn, acc) do
      case read_body(conn, length: 10_000) do
        {:ok, data, conn} -> {:ok, IO.iodata_to_binary([acc, data]), conn}
        {:more, data, conn} -> read_all(conn, [acc, data])
      end
    end
  end

  defmodule EchoWS do
    @behaviour WebSock

    @impl true
    def init(test_pid) do
      {:garbage_collection, gc} = Process.info(self(), :garbage_collection)
      if test_pid, do: send(test_pid, {:ws_min_heap, Keyword.fetch!(gc, :min_heap_size)})
      {:ok, test_pid}
    end

    @impl true
    def handle_in({data, opcode: opcode}, state), do: {:push, {opcode, data}, state}

    @impl true
    def handle_info(_msg, state), do: {:ok, state}
  end

  describe "active-N re-arming across >100 keep-alive requests" do
    for http2 <- [true, false] do
      test "plain TCP handles 220 keep-alive requests (http2: #{http2})" do
        port = serve(App, http2: unquote(http2))
        s = connect(port)

        Enum.reduce(1..220, <<>>, fn _i, buf ->
          :ok = send_bytes(s, "GET /ping HTTP/1.1\r\nHost: 127.0.0.1\r\n\r\n")
          {:ok, r, rest} = read(s, buf)
          assert {r.status, r.body} == {200, "pong"}
          rest
        end)

        close(s)
      end

      test "TLS HTTP/1.1 handles 220 keep-alive requests (http2: #{http2})" do
        port = serve(App, [scheme: :https, http2: unquote(http2)] ++ TestCert.server_options())
        s = connect_tls(port, alpn_advertised_protocols: ["http/1.1"])

        Enum.reduce(1..220, <<>>, fn _i, buf ->
          :ok = send_bytes(s, "GET /ping HTTP/1.1\r\nHost: 127.0.0.1\r\n\r\n")
          {:ok, r, rest} = read(s, buf)
          assert {r.status, r.body} == {200, "pong"}
          rest
        end)

        close(s)
      end
    end
  end

  describe "host_cache updates across keep-alive requests" do
    test "Host changes and HTTP/1.0 omission invalidate the cached host/port" do
      port = serve(App, http2: false)
      s = connect(port)

      :ok = send_bytes(s, "GET /host HTTP/1.1\r\nHost: one.test:1111\r\n\r\n")
      {:ok, r1, rest} = read(s)
      assert {r1.status, r1.body} == {200, "one.test:1111"}

      :ok = send_bytes(s, "GET /host HTTP/1.1\r\nHost: two.test:2222\r\n\r\n")
      {:ok, r2, rest} = read(s, rest)
      assert {r2.status, r2.body} == {200, "two.test:2222"}

      :ok = send_bytes(s, "GET /host HTTP/1.1\r\nHost: [::1]:3333\r\n\r\n")
      {:ok, r3, rest} = read(s, rest)
      assert {r3.status, r3.body} == {200, "[::1]:3333"}

      :ok = send_bytes(s, "GET /host HTTP/1.0\r\n\r\n")
      {:ok, r4, _rest} = read(s, rest)
      assert {r4.status, r4.body} == {200, "127.0.0.1:#{port}"}
      close(s)
    end
  end

  describe "active-to-passive drain on streamed bodies" do
    test "TCP streamed Content-Length body with pipelined follow-up in queued packets" do
      port = serve(App, http2: false)
      s = connect(port)

      body = :crypto.strong_rand_bytes(24_000)

      expected =
        "#{byte_size(body)}:#{:crypto.hash(:sha256, body) |> Base.encode16(case: :lower)}"

      # Split the body across multiple packets and immediately pipeline a
      # follow-up request so packets are queued in the active mailbox when
      # the handler switches to passive mode.
      <<p1::binary-size(4_000), p2::binary-size(10_000), p3::binary>> = body

      head = "POST /size HTTP/1.1\r\nHost: h\r\nContent-Length: #{byte_size(body)}\r\n\r\n"
      :ok = send_bytes(s, head <> p1)
      :ok = send_bytes(s, p2)
      :ok = send_bytes(s, p3 <> "GET /ping HTTP/1.1\r\nHost: h\r\n\r\n")

      {:ok, r1, rest} = read(s)
      assert {r1.status, r1.body} == {200, expected}

      {:ok, r2, rest} = read(s, rest)
      assert {r2.status, r2.body} == {200, "pong"}

      # Connection returned to active mode and serves a 3rd request.
      :ok = send_bytes(s, "GET /ping HTTP/1.1\r\nHost: h\r\n\r\n")
      {:ok, r3, _rest} = read(s, rest)
      assert {r3.status, r3.body} == {200, "pong"}
      close(s)
    end

    test "TLS streamed Content-Length body with pipelined follow-up" do
      port = serve(App, [scheme: :https, http2: false] ++ TestCert.server_options())
      s = connect_tls(port, alpn_advertised_protocols: ["http/1.1"])

      body = :crypto.strong_rand_bytes(24_000)

      expected =
        "#{byte_size(body)}:#{:crypto.hash(:sha256, body) |> Base.encode16(case: :lower)}"

      <<p1::binary-size(4_000), p2::binary>> = body

      head = "POST /size HTTP/1.1\r\nHost: h\r\nContent-Length: #{byte_size(body)}\r\n\r\n"
      :ok = send_bytes(s, head <> p1)
      :ok = send_bytes(s, p2 <> "GET /ping HTTP/1.1\r\nHost: h\r\n\r\n")

      {:ok, r1, rest} = read(s)
      assert {r1.status, r1.body} == {200, expected}

      {:ok, r2, rest} = read(s, rest)
      assert {r2.status, r2.body} == {200, "pong"}

      :ok = send_bytes(s, "GET /ping HTTP/1.1\r\nHost: h\r\n\r\n")
      {:ok, r3, _rest} = read(s, rest)
      assert {r3.status, r3.body} == {200, "pong"}
      close(s)
    end

    test "streamed chunked body across multiple packets followed by keep-alive" do
      port = serve(App, http2: false)
      s = connect(port)

      chunk1 = :binary.copy("A", 10_000)
      chunk2 = :binary.copy("B", 10_000)
      full = chunk1 <> chunk2

      expected =
        "#{byte_size(full)}:#{:crypto.hash(:sha256, full) |> Base.encode16(case: :lower)}"

      :ok = send_bytes(s, "POST /size HTTP/1.1\r\nHost: h\r\nTransfer-Encoding: chunked\r\n\r\n")
      :ok = send_bytes(s, "#{Integer.to_string(byte_size(chunk1), 16)}\r\n#{chunk1}\r\n")
      :ok = send_bytes(s, "#{Integer.to_string(byte_size(chunk2), 16)}\r\n#{chunk2}\r\n0\r\n\r\n")

      {:ok, r1, rest} = read(s)
      assert {r1.status, r1.body} == {200, expected}

      :ok = send_bytes(s, "GET /ping HTTP/1.1\r\nHost: h\r\n\r\n")
      {:ok, r2, _rest} = read(s, rest)
      assert {r2.status, r2.body} == {200, "pong"}
      close(s)
    end
  end

  describe "lazy idle timer" do
    test "keep-alive activity extends the idle deadline and then times out when idle" do
      port = serve(App, idle_timeout: 200, http2: false)
      s = connect(port)

      # 3 requests spaced 100 ms apart span >300 ms (> idle_timeout) and all succeed.
      rest =
        Enum.reduce(1..3, <<>>, fn _, buf ->
          Process.sleep(100)
          :ok = send_bytes(s, "GET /ping HTTP/1.1\r\nHost: h\r\n\r\n")
          {:ok, r, rest} = read(s, buf)
          assert {r.status, r.body} == {200, "pong"}
          rest
        end)

      assert rest == <<>>
      assert closed?(s, 600)
      close(s)
    end

    test "a slow Plug exceeding idle_timeout does not prematurely close keep-alive" do
      port = serve(App, idle_timeout: 150, http2: false)
      s = connect(port)

      :ok = send_bytes(s, "GET /slow HTTP/1.1\r\nHost: h\r\n\r\n")
      {:ok, r1, rest} = read(s, <<>>, timeout: 1_000)
      assert {r1.status, r1.body} == {200, "slow-ok"}

      # Follow-up arrives within the fresh idle window after the slow response.
      Process.sleep(50)
      :ok = send_bytes(s, "GET /ping HTTP/1.1\r\nHost: h\r\n\r\n")
      {:ok, r2, _rest} = read(s, rest, timeout: 1_000)
      assert {r2.status, r2.body} == {200, "pong"}
      close(s)
    end
  end

  describe "WebSocket upgrade from active-N loop" do
    test "drains active packets into WebSocket and resets min_heap_size" do
      port = serve({App, test: self()}, http2: false)
      s = connect(port)

      # First do a normal keep-alive HTTP/1.1 request in active-N mode.
      :ok = send_bytes(s, "GET /ping HTTP/1.1\r\nHost: h\r\n\r\n")
      {:ok, r1, rest} = read(s)
      assert {r1.status, r1.body} == {200, "pong"}

      # Upgrade to WebSocket and send a masked text frame right behind it.
      upgrade =
        "GET /ws HTTP/1.1\r\n" <>
          "Host: h\r\n" <>
          "Upgrade: websocket\r\n" <>
          "Connection: Upgrade\r\n" <>
          "Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n" <>
          "Sec-WebSocket-Version: 13\r\n\r\n"

      # Masked client text frame carrying "hi" with mask <<1, 2, 3, 4>>.
      frame = <<0x81, 0x82, 1, 2, 3, 4, Bitwise.bxor(?h, 1), Bitwise.bxor(?i, 2)>>

      :ok = send_bytes(s, upgrade)
      :ok = send_bytes(s, frame)

      {:ok, r2, rest} = read(s, rest)
      assert r2.status == 101

      assert_receive {:ws_min_heap, 233}, 1_000

      # Server echoes unmasked text frame <<0x81, 2, "hi">>.
      echo =
        if byte_size(rest) >= 4 do
          rest
        else
          {:ok, more} = recv(s, 4 - byte_size(rest), 1_000)
          rest <> more
        end

      assert <<0x81, 2, "hi", _::binary>> = echo
      close(s)
    end
  end

  describe "response builder paths" do
    test "0, 1, 2, 3, and 5 headers, large body, iodata, custom status, explicit date, close" do
      port = serve(App, http2: false)

      for n <- [0, 1, 2, 3, 5] do
        r = request(port, "GET /hdrs/#{n} HTTP/1.1\r\nHost: h\r\n\r\n")
        assert {r.status, r.body} == {200, "h=#{n}"}

        for i <- 1..n//1 do
          assert header(r, "x-h#{i}") == "v#{i}"
        end

        assert header(r, "date") != nil
      end

      r_large = request(port, "GET /large HTTP/1.1\r\nHost: h\r\n\r\n")
      assert {r_large.status, r_large.body} == {200, :binary.copy("L", 8_192)}

      r_io = request(port, "GET /iodata HTTP/1.1\r\nHost: h\r\n\r\n")
      assert {r_io.status, r_io.body} == {200, "abcd"}

      r_custom = request(port, "GET /custom_status HTTP/1.1\r\nHost: h\r\n\r\n")
      assert {r_custom.status, r_custom.body} == {299, "custom"}

      r_date = request(port, "GET /custom_date HTTP/1.1\r\nHost: h\r\n\r\n")
      assert {r_date.status, r_date.body} == {200, "dated"}
      assert header(r_date, "date") == "Wed, 21 Oct 2015 07:28:00 GMT"

      s = connect(port)
      :ok = send_bytes(s, "GET /close_dup HTTP/1.1\r\nHost: h\r\n\r\n")
      {:ok, r_close, _rest} = read(s)
      assert {r_close.status, r_close.body} == {200, "closing"}
      assert Enum.count(r_close.headers, &(elem(&1, 0) == "connection")) == 1
      assert header(r_close, "connection") == "close"
      assert closed?(s)
      close(s)
    end
  end

  describe "read_body/2 :length cap after the active-mode drain" do
    defmodule ReadsApp do
      def init(opts), do: opts
      def call(conn, opts), do: App.call(conn, opts)
    end

    defp attach_stop(port_plug) do
      test_pid = self()
      id = "h1-reads-#{inspect(make_ref())}"

      :ok =
        :telemetry.attach(
          id,
          [:muro_plug, :request, :stop],
          fn _event, meas, meta, _ ->
            if match?({^port_plug, _}, meta[:plug]), do: send(test_pid, {:stop_meas, meas})
          end,
          nil
        )

      on_exit(fn -> :telemetry.detach(id) end)
    end

    defp check_reads(r, body) do
      [sizes, total] = String.split(r.body, "|", parts: 2)
      sizes = sizes |> String.split(",", trim: true) |> Enum.map(&String.to_integer/1)
      hash = :crypto.hash(:sha256, body) |> Base.encode16(case: :lower)
      assert total == "#{byte_size(body)}:#{hash}"
      assert Enum.all?(sizes, &(&1 <= 1_000)), "a read exceeded length: 1000: #{inspect(sizes)}"
      assert length(sizes) >= 10
    end

    test "content-length body drained in one window is read in :length pieces" do
      attach_stop(ReadsApp)
      port = serve(MuroPlug.H1LoopTest.ReadsApp, http2: false)
      s = connect(port)
      body = :crypto.strong_rand_bytes(24_000)
      head = "POST /reads HTTP/1.1\r\nHost: h\r\nContent-Length: #{byte_size(body)}\r\n\r\n"
      # Only part of the body is sent first, so the drain leaves the
      # content-length body streamed (`rem > 0`) with more than
      # `length: 1_000` bytes already queued.
      <<part::binary-size(20_000), tail::binary>> = body
      :ok = send_bytes(s, head <> part)
      Process.sleep(150)
      :ok = send_bytes(s, tail <> "GET /ping HTTP/1.1\r\nHost: h\r\n\r\n")

      {:ok, r1, rest} = read(s)
      assert r1.status == 200
      check_reads(r1, body)
      assert_receive {:stop_meas, %{req_body_bytes: req}}, 2_000
      assert req == byte_size(body)

      {:ok, r2, _rest} = read(s, rest)
      assert {r2.status, r2.body} == {200, "pong"}
      close(s)
    end

    test "chunked body drained in one window is read in :length pieces" do
      attach_stop(ReadsApp)
      port = serve(MuroPlug.H1LoopTest.ReadsApp, http2: false)
      s = connect(port)
      body = :crypto.strong_rand_bytes(24_000)
      <<c1::binary-size(9_000), c2::binary-size(9_000), c3::binary>> = body

      chunked =
        Enum.map_join([c1, c2, c3], "", fn c ->
          Integer.to_string(byte_size(c), 16) <> "\r\n" <> c <> "\r\n"
        end) <> "0\r\n\r\n"

      head = "POST /reads HTTP/1.1\r\nHost: h\r\nTransfer-Encoding: chunked\r\n\r\n"
      :ok = send_bytes(s, head <> chunked <> "GET /ping HTTP/1.1\r\nHost: h\r\n\r\n")

      {:ok, r1, rest} = read(s)
      assert r1.status == 200
      check_reads(r1, body)
      assert_receive {:stop_meas, %{req_body_bytes: req}}, 2_000
      assert req == byte_size(body)

      {:ok, r2, _rest} = read(s, rest)
      assert {r2.status, r2.body} == {200, "pong"}
      close(s)
    end
  end

  describe "early stop after a :length-capped read" do
    defp chunked_encode(body) do
      Integer.to_string(byte_size(body), 16) <> "\r\n" <> body <> "\r\n0\r\n\r\n"
    end

    test "finished chunked body with a pipelined follow-up stays keep-alive" do
      port = serve(MuroPlug.H1LoopTest.ReadsApp, http2: false)
      s = connect(port)
      body = :crypto.strong_rand_bytes(24_000)
      head = "POST /once HTTP/1.1\r\nHost: h\r\nTransfer-Encoding: chunked\r\n\r\n"

      :ok =
        send_bytes(s, head <> chunked_encode(body) <> "GET /ping HTTP/1.1\r\nHost: h\r\n\r\n")

      {:ok, r1, rest} = read(s)
      assert {r1.status, r1.body} == {200, "more:1000"}
      refute header(r1, "connection") == "close"

      {:ok, r2, _rest} = read(s, rest)
      assert {r2.status, r2.body} == {200, "pong"}
      close(s)
    end

    test "finished content-length body with a pipelined follow-up stays keep-alive" do
      port = serve(MuroPlug.H1LoopTest.ReadsApp, http2: false)
      s = connect(port)
      body = :crypto.strong_rand_bytes(24_000)
      head = "POST /once HTTP/1.1\r\nHost: h\r\nContent-Length: #{byte_size(body)}\r\n\r\n"
      # Headers first, then the whole body with the follow-up in one
      # write, so the body is complete before the Plug reads it.
      :ok = send_bytes(s, head)
      Process.sleep(50)
      :ok = send_bytes(s, body <> "GET /ping HTTP/1.1\r\nHost: h\r\n\r\n")

      {:ok, r1, rest} = read(s)
      assert {r1.status, r1.body} == {200, "more:1000"}
      refute header(r1, "connection") == "close"

      {:ok, r2, _rest} = read(s, rest)
      assert {r2.status, r2.body} == {200, "pong"}
      close(s)
    end

    test "unfinished chunked body with an early stop closes the connection" do
      port = serve(MuroPlug.H1LoopTest.ReadsApp, http2: false)
      s = connect(port)
      part = :binary.copy("C", 20_000)

      head = "POST /once HTTP/1.1\r\nHost: h\r\nTransfer-Encoding: chunked\r\n\r\n"
      :ok = send_bytes(s, head <> "4e20\r\n" <> part <> "\r\n")

      {:ok, r1, _rest} = read(s)
      assert {r1.status, r1.body} == {200, "more:1000"}
      assert header(r1, "connection") == "close"
      assert closed?(s)
    end

    test "a WebSocket upgrade with an unread finished chunked tail gets 400" do
      port = serve({MuroPlug.H1LoopTest.ReadsApp, test: self()}, http2: false)
      s = connect(port)
      body = :binary.copy("W", 24_000)

      head =
        "POST /ws_once HTTP/1.1\r\nHost: h\r\nTransfer-Encoding: chunked\r\n" <>
          "Upgrade: websocket\r\nConnection: Upgrade\r\n" <>
          "Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Version: 13\r\n\r\n"

      :ok = send_bytes(s, head <> chunked_encode(body))
      {:ok, r1, _rest} = read(s)
      assert r1.status == 400
      assert closed?(s)
      refute_receive {:ws_min_heap, _}, 200
      close(s)
    end
  end
end
