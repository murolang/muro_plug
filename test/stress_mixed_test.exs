defmodule MuroPlug.StressMixedTest do
  # One listener, three protocols at once: keep-alive HTTP/1.1 clients,
  # multiplexed HTTP/2 clients, and WebSocket sessions, in cleartext and
  # over TLS (ALPN picks h2 or http/1.1; the WebSocket is an HTTP/1.1
  # upgrade). The second test adds peers that misbehave on every protocol
  # at the same time.
  use ExUnit.Case,
    async: true,
    parameterize: [%{scheme: :plain}, %{scheme: :tls}]

  import MuroPlug.StressWS

  alias MuroPlug.{H2Raw, Stress, TestClient, WSClient}

  @moduletag :capture_log
  @moduletag :stress
  @moduletag timeout: 60_000

  setup %{scheme: scheme} do
    {:ok,
     server:
       Stress.serve(
         scheme,
         [test: self(), ws: [timeout: 30_000]],
         thousand_island_options: [shutdown_timeout: 500]
       )}
  end

  ## HTTP/1.1

  defp get(path), do: "GET #{path} HTTP/1.1\r\nHost: localhost\r\n\r\n"

  defp post(path, body),
    do:
      "POST #{path} HTTP/1.1\r\nHost: localhost\r\nContent-Length: #{byte_size(body)}\r\n\r\n" <>
        body

  # `n` requests on one keep-alive connection: single, with a body,
  # chunked response, and three pipelined at once.
  defp h1_client(server, id, n) do
    s = Stress.h1(server)

    rest =
      Enum.reduce(1..n, <<>>, fn i, rest ->
        seed = id * 1_000 + i

        case rem(i, 4) do
          0 ->
            :ok = TestClient.send_bytes(s, get("/bytes/#{seed}/#{i * 997}"))
            {:ok, r, rest} = Stress.read(s, rest)
            assert {r.status, r.body} == {200, Stress.pattern(seed, i * 997)}
            rest

          1 ->
            body = Stress.pattern(seed, i * 1_501)
            :ok = TestClient.send_bytes(s, post("/hash", body))
            {:ok, r, rest} = Stress.read(s, rest)
            assert {r.status, r.body} == {200, "#{byte_size(body)}:#{Stress.hash(body)}"}
            rest

          2 ->
            :ok = TestClient.send_bytes(s, get("/stream/#{seed}/12/#{i * 211}"))
            {:ok, r, rest} = Stress.read(s, rest)
            {_, _, _, expected} = Stress.spec({:stream, seed, 12, i * 211})
            assert {r.status, r.body} == {200, expected}
            rest

          3 ->
            :ok =
              TestClient.send_bytes(s, [get("/hello"), get("/bytes/#{seed}/20000"), get("/hello")])

            {:ok, %{body: "hello"}, rest} = Stress.read(s, rest)
            {:ok, r, rest} = Stress.read(s, rest)
            assert r.body == Stress.pattern(seed, 20_000)
            {:ok, %{body: "hello"}, rest} = Stress.read(s, rest)
            rest
        end
      end)

    assert rest == <<>>
    TestClient.close(s)
    :ok
  end

  defp h2_client(server, id, n) do
    c = Stress.mint(server)
    c = Stress.run_specs(c, Stress.mixed_specs(id, n))
    MuroPlug.MintClient.close(c)
    :ok
  end

  defp ws_client(server, id, rounds) do
    session(server, id, rounds)
    :ok
  end

  defp run_all(jobs) do
    jobs
    |> Task.async_stream(& &1.(), max_concurrency: length(jobs), timeout: 45_000)
    |> Enum.map(fn {:ok, r} -> r end)
  end

  test "keep-alive HTTP/1.1, multiplexed HTTP/2 and WebSockets on one listener", %{
    server: server
  } do
    jobs =
      for id <- 1..Stress.scale(10) do
        [
          fn -> h1_client(server, id, 24) end,
          fn -> h2_client(server, id, 40) end,
          fn -> ws_client(server, id, 3) end
        ]
      end
      |> List.flatten()

    assert Enum.all?(run_all(jobs), &(&1 == :ok))
    Stress.settle(server, ws: Stress.scale(10))
  end

  test "the same, with cancelled streams, dropped sockets and half-sent requests", %{
    server: server
  } do
    healthy =
      for id <- 1..Stress.scale(6) do
        [
          fn -> h1_client(server, id, 16) end,
          fn -> h2_client(server, id, 32) end,
          fn -> ws_client(server, id, 2) end
        ]
      end
      |> List.flatten()

    rude =
      for id <- 1..Stress.scale(6) do
        [
          # HTTP/2: park streams and a streaming response, then RST them all.
          fn ->
            c = Stress.raw(server)

            {c, sids} =
              Enum.reduce(1..8, {c, []}, fn n, {c, sids} ->
                sid = 2 * n - 1
                path = Enum.at(["/hold", "/endless"], rem(n, 2))
                {H2Raw.headers(c, sid, H2Raw.get_fields(path), end_stream: true), [sid | sids]}
              end)

            for sid <- sids, do: :ok = H2Raw.rst_stream(c, sid, 8)
            # An unfinished upload, then the connection goes away.
            c = H2Raw.headers(c, 17, H2Raw.get_fields("/upload_wait", [], method: "POST"))
            :ok = H2Raw.data(c, 17, Stress.pattern(id, 5_000))
            H2Raw.close(c)
            :ok
          end,
          # WebSocket: a join, a burst unread, then a hard drop.
          fn ->
            topic = "lv:rude#{id}"
            conn = open(server)
            {_, conn} = join(conn, topic)
            {_ref, conn} = event(conn, topic, "burst", %{"n" => 300})
            frame = WSClient.frame(:binary, Stress.pattern(id, 70_000))
            :ok = TestClient.send_bytes(conn.s, binary_part(frame, 0, 30_000))
            TestClient.close(conn.s)
            :ok
          end,
          # HTTP/1.1: a body promised and not sent, a head cut short.
          fn ->
            s = Stress.h1(server)

            :ok =
              TestClient.send_bytes(
                s,
                "POST /hash HTTP/1.1\r\nHost: localhost\r\nContent-Length: 100000\r\n\r\n"
              )

            :ok = TestClient.send_bytes(s, Stress.pattern(id, 30_000))
            TestClient.close(s)

            s = Stress.h1(server)
            :ok = TestClient.send_bytes(s, "GET /hello HTTP/1.1\r\nHost: loc")
            TestClient.close(s)
            :ok
          end
        ]
      end
      |> List.flatten()

    assert Enum.all?(run_all(healthy ++ rude), &(&1 == :ok))
    # 6 healthy sessions and 6 dropped ones.
    Stress.settle(server, ws: 2 * Stress.scale(6))
  end

  test "stopping the listener under load closes every connection and stream", %{server: server} do
    ws =
      for id <- 1..6 do
        topic = "lv:stop#{id}"
        conn = open(server)
        {_, conn} = join(conn, topic)
        conn
      end

    h2 =
      for id <- 1..6 do
        c = Stress.raw(server)

        Enum.reduce(1..3, c, fn n, c ->
          H2Raw.headers(c, 2 * n - 1, H2Raw.get_fields("/hold?#{id}"), end_stream: true)
        end)
      end

    h1 = for _ <- 1..6, do: Stress.h1(server)

    # Opening 18 sockets does not mean Thousand Island has registered
    # every connection process yet.
    handlers =
      Stress.eventually(fn ->
        case ThousandIsland.connection_pids(server.pid) do
          {:ok, pids} when length(pids) >= 18 -> pids
          _ -> false
        end
      end)

    assert length(handlers) == 18
    holds = Stress.await_reports(:hold, 18)
    ws_pids = Stress.await_reports(:ws, 6)

    :ok = ThousandIsland.stop(server.pid, 10_000)

    for conn <- ws, do: assert({1001, ""} = Stress.ws_close_frame(conn.s, conn.buf))

    for c <- h2 do
      {_, frames, _} = H2Raw.drain(c, [], 15_000)
      assert H2Raw.goaway_code(frames) == 0
    end

    for s <- h1, do: assert(TestClient.closed?(s, 15_000))

    Stress.eventually(fn ->
      Enum.all?(handlers ++ holds ++ ws_pids, &(not Process.alive?(&1)))
    end)

    assert {:error, _} = :gen_tcp.connect(~c"127.0.0.1", server.port, [], 1_000)
  end
end
