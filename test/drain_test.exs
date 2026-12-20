defmodule MuroPlug.DrainTest do
  use ExUnit.Case, async: true

  import MuroPlug.TestClient

  alias MuroPlug.{H2Raw, TestCert}

  @moduletag :capture_log

  defmodule Hold do
    import Plug.Conn

    def init(opts), do: opts

    def call(conn, opts) do
      case conn.request_path do
        "/hold" ->
          send(opts[:test], {:hold, self()})

          receive do
            :go -> send_resp(conn, 200, "finished")
          end

        "/hold/" <> tag ->
          send(opts[:test], {:hold, tag, self()})

          receive do
            :go -> send_resp(conn, 200, "finished:" <> tag)
          end

        "/echo_large" ->
          send(opts[:test], {:echo_large, self()})
          {:ok, body, conn} = read_all(conn, [])
          send_resp(conn, 200, body <> String.duplicate("x", 40_000 - byte_size(body)))

        "/linger" ->
          send(opts[:test], {:lingering, self()})

          receive do
            :send ->
              conn = send_resp(conn, 200, "lingered")

              receive do
                :go -> conn
              end
          end

        "/next" ->
          send(opts[:test], :next)
          send_resp(conn, 200, "next")

        "/race" ->
          send(opts[:test], {:hold, self()})

          receive do
            {:go, counter} ->
              # `hand` and `wrote/6` stay clear. The next check is
              # `serve/3`, which is where a shutdown that arrived
              # between those two must drop the follow-up.
              MuroPlug.Shutdown.pin(fn ->
                :counters.add(counter, 1, 1)
                :counters.get(counter, 1) >= 3
              end)

              send_resp(conn, 200, "finished")
          end

        _ ->
          send_resp(conn, 200, "ok")
      end
    end

    defp read_all(conn, acc) do
      case read_body(conn, length: 1_000_000) do
        {:ok, data, conn} -> {:ok, IO.iodata_to_binary([acc, data]), conn}
        {:more, data, conn} -> read_all(conn, [acc, data])
      end
    end
  end

  setup do
    parent = self()
    id = "muro-plug-drain-#{System.unique_integer([:positive])}"
    # This module's tests run async and share `Hold`. Match this test's
    # plug, including its pid, so another test's span is not collected
    # here. A handler for every request in the suite would also keep
    # `spans/1` from ever going quiet while the stress tests run.
    plug = {Hold, test: parent}

    :ok =
      :telemetry.attach_many(
        id,
        [
          [:muro_plug, :request, :start],
          [:muro_plug, :request, :stop],
          [:muro_plug, :request, :exception]
        ],
        fn event, meas, meta, _ ->
          if meta[:plug] == plug, do: send(parent, {:tel, event, meas, meta})
        end,
        nil
      )

    on_exit(fn -> :telemetry.detach(id) end)
    :ok
  end

  test "an in-flight request finishes with connection: close" do
    {server, port} = start_server()
    s = connect(port)
    :ok = :gen_tcp.send(s, "GET /hold HTTP/1.1\r\nHost: h\r\n\r\n")
    assert_receive {:hold, conn}, 2_000
    stopper = Task.async(fn -> Supervisor.stop(server, :normal, 5_000) end)
    assert :ok = await_shutdown(conn)
    send(conn, :go)
    assert {:ok, resp, ""} = read(s)
    assert resp.status == 200
    assert resp.body == "finished"
    assert header(resp, "connection") == "close"
    assert closed?(s)
    assert :ok = Task.await(stopper)

    %{error: error, status: status} = stop_meta(await_span())
    assert status == 200
    assert error == nil
  end

  test "an idle keep-alive connection closes without the idle timeout" do
    {server, port} = start_server(idle_timeout: 30_000)
    s = connect(port)
    :ok = :gen_tcp.send(s, "GET / HTTP/1.1\r\nHost: h\r\n\r\n")
    assert {:ok, resp, ""} = read(s)
    assert resp.body == "ok"
    refute header(resp, "connection")
    _ = await_span()

    started = System.monotonic_time(:millisecond)
    stopper = Task.async(fn -> Supervisor.stop(server, :normal, 5_000) end)
    assert closed?(s, 1_000)
    assert System.monotonic_time(:millisecond) - started < 5_000
    assert :ok = Task.await(stopper)
    refute_receive {:tel, [:muro_plug, :request, _, _], _, %{plug: {Hold, _}}}, 50
  end

  test "a pipelined follow-up is not served once shutdown has begun" do
    {server, port} = start_server()
    s = connect(port)

    :ok =
      :gen_tcp.send(
        s,
        "GET /hold HTTP/1.1\r\nHost: h\r\n\r\nGET /next HTTP/1.1\r\nHost: h\r\n\r\n"
      )

    # The default 100ms is not enough for accept and the Plug under a
    # full async suite. The follow-up is still unserved: shutdown has
    # not started, and `/next` is only the tail behind `/hold`.
    assert_receive {:hold, conn}, 2_000
    refute_receive :next, 50
    stopper = Task.async(fn -> Supervisor.stop(server, :normal, 5_000) end)
    assert :ok = await_shutdown(conn)
    send(conn, :go)
    assert {:ok, resp, rest} = read(s)
    assert resp.body == "finished"
    assert header(resp, "connection") == "close"
    assert rest == ""
    assert closed?(s)
    refute_receive :next, 50
    assert :ok = Task.await(stopper)
    # The follow-up never became a request span.
    assert [_one] = spans()
  end

  test "a complete pipelined follow-up starts no span when shutdown arrives before serve" do
    {server, port} = start_server()
    s = connect(port)

    :ok =
      :gen_tcp.send(
        s,
        "GET /race HTTP/1.1\r\nHost: h\r\n\r\nGET /next HTTP/1.1\r\nHost: h\r\n\r\n"
      )

    assert_receive {:hold, conn}, 2_000
    refute_receive :next, 50
    counter = :counters.new(1, [:atomics])
    send(conn, {:go, counter})
    assert {:ok, resp, rest} = read(s)
    assert resp.body == "finished"
    assert rest == ""
    refute_receive :next, 50
    assert closed?(s)
    if Process.alive?(server), do: Supervisor.stop(server, :normal, 1_000)

    # `serve/3` ran (the third `pending?/0`). The follow-up was complete
    # in the buffer and was dropped with no span of its own.
    assert :counters.get(counter, 1) >= 3
    assert [meta] = spans()
    assert meta.status == 200
    refute Map.has_key?(meta, :error)
  end

  test "a partial request is not answered and its span ends with :shutdown" do
    {server, port} = start_server()
    s = connect(port)
    :ok = :gen_tcp.send(s, "GET /hold HTTP/1.1\r\nHost: h\r\n")
    assert_partial(server)
    stopper = Task.async(fn -> Supervisor.stop(server, :normal, 5_000) end)
    assert {:error, :closed, buf} = read(s, <<>>, timeout: 2_000)
    refute buf =~ "HTTP/"
    refute_receive {:hold, _}
    assert :ok = Task.await(stopper)
    %{error: :shutdown} = stop_meta(await_span())
  end

  describe "HTTP/2 draining" do
    test "an in-flight HTTP/2 stream finishes cleanly on shutdown (h2c and TLS)" do
      for {server_opts, connect_opts} <- [
            {[], []},
            {TestCert.server_options(), [tls: []]}
          ] do
        {server, port} = start_server(server_opts)
        c = H2Raw.connect(port, connect_opts)
        c = H2Raw.headers(c, 1, H2Raw.get_fields("/hold"), end_stream: true)
        assert_receive {:hold, worker}, 2_000

        stopper = Task.async(fn -> Supervisor.stop(server, :normal, 5_000) end)

        # GOAWAY NO_ERROR with last_stream_id 1 arrives while stream 1 is still open.
        assert {{:goaway, 0, 0, <<1::32, 0::32>>}, c} =
                 H2Raw.await(c, &match?({:goaway, _, _, _}, &1), 2_000)

        send(worker, :go)
        assert {:ok, resp, c} = H2Raw.response(c, 1)
        assert resp.status == 200
        assert resp.body == "finished"
        assert {:closed, _, _} = H2Raw.drain(c, [], 2_000)
        assert :ok = Task.await(stopper)

        {meas, meta} = await_span()
        assert meta.http_version == :"HTTP/2"
        assert meta.status == 200
        assert Map.get(meta, :error) == nil
        assert meas.resp_body_bytes == byte_size("finished")
      end
    end

    test "multiple in-flight streams finish while new streams above last_stream_id are refused" do
      {server, port} = start_server()
      c = H2Raw.connect(port)
      c = H2Raw.headers(c, 1, H2Raw.get_fields("/hold/one"), end_stream: true)
      c = H2Raw.headers(c, 3, H2Raw.get_fields("/hold/three"), end_stream: true)
      assert_receive {:hold, "one", w1}, 2_000
      assert_receive {:hold, "three", w3}, 2_000

      stopper = Task.async(fn -> Supervisor.stop(server, :normal, 5_000) end)

      assert {{:goaway, 0, 0, <<3::32, 0::32>>}, c} =
               H2Raw.await(c, &match?({:goaway, _, _, _}, &1), 2_000)

      # Stream 5 (above last_stream_id 3) is refused with REFUSED_STREAM (7).
      c = H2Raw.headers(c, 5, H2Raw.get_fields("/next"), end_stream: true)
      assert {:rst, 7, c} = H2Raw.response(c, 5)
      refute_receive :next, 50

      # Release stream 1 first; connection stays up for stream 3.
      send(w1, :go)
      assert {:ok, %{status: 200, body: "finished:one"}, c} = H2Raw.response(c, 1)

      # Release stream 3; response arrives, then the connection closes.
      send(w3, :go)
      assert {:ok, %{status: 200, body: "finished:three"}, c} = H2Raw.response(c, 3)
      assert {:closed, _, _} = H2Raw.drain(c, [], 2_000)
      assert :ok = Task.await(stopper)

      # Exactly two completed spans, none for refused stream 5.
      collected = spans()
      assert length(collected) == 2

      for meta <- collected do
        assert meta.http_version == :"HTTP/2"
        assert meta.status == 200
        refute Map.has_key?(meta, :error)
      end
    end

    test "an in-flight streaming POST body and large flow-controlled response finish during draining" do
      {server, port} = start_server()
      c = H2Raw.connect(port)

      c =
        H2Raw.headers(c, 1, H2Raw.get_fields("/echo_large", [], method: "POST"),
          end_stream: false
        )

      assert_receive {:echo_large, _worker}, 2_000

      stopper = Task.async(fn -> Supervisor.stop(server, :normal, 5_000) end)

      assert {{:goaway, 0, 0, <<1::32, 0::32>>}, c} =
               H2Raw.await(c, &match?({:goaway, _, _, _}, &1), 2_000)

      # Finish uploading the request body after GOAWAY arrived.
      :ok = H2Raw.data(c, 1, "hello ", false)
      :ok = H2Raw.data(c, 1, "world", true)

      assert {:ok, resp, c} = H2Raw.response(c, 1)
      assert resp.status == 200
      assert byte_size(resp.body) == 40_000
      assert String.starts_with?(resp.body, "hello world")
      assert {:closed, _, _} = H2Raw.drain(c, [], 2_000)
      assert :ok = Task.await(stopper)

      {meas, meta} = await_span()
      assert meta.http_version == :"HTTP/2"
      assert meta.status == 200
      refute Map.has_key?(meta, :error)
      assert meas.req_body_bytes == 11
      assert meas.resp_body_bytes == 40_000
    end

    test "an idle HTTP/2 connection sends GOAWAY and closes without waiting out timeouts" do
      {server, port} = start_server(idle_timeout: 30_000)
      c = H2Raw.connect(port)
      c = H2Raw.headers(c, 1, H2Raw.get_fields("/"), end_stream: true)
      assert {:ok, %{status: 200, body: "ok"}, c} = H2Raw.response(c, 1)
      _ = await_span()

      started = System.monotonic_time(:millisecond)
      stopper = Task.async(fn -> Supervisor.stop(server, :normal, 5_000) end)
      assert {:closed, frames, _} = H2Raw.drain(c, [], 2_000)
      assert H2Raw.goaway_code(frames) == 0
      assert System.monotonic_time(:millisecond) - started < 500
      assert :ok = Task.await(stopper)
      refute_receive {:tel, [:muro_plug, :request, _, _], _, %{plug: {Hold, _}}}, 50
    end

    test "an in-flight HTTP/2 stream that outlives :shutdown_timeout is forcibly closed" do
      {server, port} = start_server(thousand_island_options: [shutdown_timeout: 250])
      c = H2Raw.connect(port)
      c = H2Raw.headers(c, 1, H2Raw.get_fields("/hold"), end_stream: true)
      assert_receive {:hold, worker}, 2_000

      assert_receive {:tel, [:muro_plug, :request, :start], _,
                      %{plug: {Hold, _}, http_version: :"HTTP/2"}},
                     2_000

      mon = Process.monitor(worker)

      stopper = Task.async(fn -> Supervisor.stop(server, :normal, 5_000) end)
      assert {:closed, frames, _} = H2Raw.drain(c, [], 2_000)
      assert H2Raw.goaway_code(frames) == 0
      refute Enum.any?(frames, &match?({:headers, _, 1, _}, &1))
      assert_receive {:DOWN, ^mon, :process, ^worker, _reason}, 2_000
      assert :ok = Task.await(stopper)

      # Like HTTP/1.1, a connection killed on :shutdown_timeout does not
      # emit a :stop or :exception event for streams still open.
      refute_receive {:tel, [:muro_plug, :request, :stop], _, %{plug: {Hold, _}}}, 100
      refute_receive {:tel, [:muro_plug, :request, :exception], _, %{plug: {Hold, _}}}, 0
    end

    test "a Plug lingering after send_resp does not block idle_timeout outside shutdown" do
      {server, port} = start_server(idle_timeout: 200)
      c = H2Raw.connect(port)
      c = H2Raw.headers(c, 1, H2Raw.get_fields("/linger"), end_stream: true)
      assert_receive {:lingering, worker}, 2_000
      mon = Process.monitor(worker)
      send(worker, :send)
      assert {:ok, %{status: 200, body: "lingered"}, c} = H2Raw.response(c, 1)

      assert {:closed, frames, _} = H2Raw.drain(c, [], 2_000)
      assert H2Raw.goaway_code(frames) == 0
      assert_receive {:DOWN, ^mon, :process, ^worker, {:shutdown, :closed}}, 2_000
      assert %{error: :closed} = stop_meta(await_span())
      assert :ok = Supervisor.stop(server, :normal, 5_000)
    end

    test "a Plug lingering after send_resp does not block peer GOAWAY close" do
      {server, port} = start_server(idle_timeout: 30_000)
      c = H2Raw.connect(port)
      c = H2Raw.headers(c, 1, H2Raw.get_fields("/linger"), end_stream: true)
      assert_receive {:lingering, worker}, 2_000
      mon = Process.monitor(worker)
      send(worker, :send)
      assert {:ok, %{status: 200, body: "lingered"}, c} = H2Raw.response(c, 1)

      :ok = H2Raw.goaway(c, 0, 0)
      assert {:closed, _, _} = H2Raw.drain(c, [], 2_000)
      assert_receive {:DOWN, ^mon, :process, ^worker, {:shutdown, :closed}}, 2_000
      assert %{error: :closed} = stop_meta(await_span())
      assert :ok = Supervisor.stop(server, :normal, 5_000)
    end
  end

  # Linked to this test, not to a supervisor that would restart it
  # when the test stops the listener on purpose.
  defp start_server(opts \\ []) do
    opts =
      Keyword.merge(
        [
          plug: {Hold, test: self()},
          port: 0,
          thousand_island_options: [shutdown_timeout: 4_000]
        ],
        opts
      )

    {:ok, pid} = MuroPlug.start_link(opts)
    Process.unlink(pid)

    on_exit(fn ->
      if Process.alive?(pid), do: Supervisor.stop(pid, :normal, 1_000)
    end)

    {:ok, {_addr, port}} = ThousandIsland.listener_info(pid)
    {pid, port}
  end

  defp await_shutdown(pid, timeout \\ 2_000) do
    deadline = System.monotonic_time(:millisecond) + timeout

    Stream.repeatedly(fn ->
      Process.sleep(10)
      shutdown_message?(pid)
    end)
    |> Enum.reduce_while(nil, fn
      true, _ ->
        {:halt, :ok}

      false, _ ->
        if System.monotonic_time(:millisecond) > deadline do
          {:halt, :timeout}
        else
          {:cont, nil}
        end
    end)
    |> case do
      :ok -> :ok
      :timeout -> flunk("shutdown exit was not queued")
    end
  end

  defp shutdown_message?(pid) do
    case Process.info(pid, :messages) do
      {:messages, messages} -> Enum.any?(messages, &match?({:EXIT, _, :shutdown}, &1))
      _ -> false
    end
  end

  # The partial request is in the handler state: the connection has
  # accepted the bytes and is idle in its receive, waiting for the rest.
  defp assert_partial(server) do
    deadline = System.monotonic_time(:millisecond) + 1_000

    Stream.repeatedly(fn ->
      Process.sleep(10)

      case ThousandIsland.connection_pids(server) do
        {:ok, [pid]} ->
          try do
            match?({_socket, %{req_at: at}} when is_integer(at), :sys.get_state(pid))
          catch
            _, _ -> false
          end

        _ ->
          false
      end
    end)
    |> Enum.reduce_while(nil, fn
      true, _ ->
        {:halt, :ok}

      false, _ ->
        if System.monotonic_time(:millisecond) > deadline,
          do: {:halt, :timeout},
          else: {:cont, nil}
    end)
    |> case do
      :ok -> :ok
      :timeout -> flunk("partial request was not accepted")
    end
  end

  defp await_span do
    receive do
      {:tel, [:muro_plug, :request, :stop], meas, %{plug: {Hold, _}} = meta} ->
        {meas, meta}

      {:tel, [:muro_plug, :request, :exception], _meas, %{plug: {Hold, _}}} ->
        flunk("request span ended with :exception")

      {:tel, _, _, _} ->
        await_span()
    after
      2_000 -> flunk("no request span")
    end
  end

  defp stop_meta({_meas, meta}) do
    %{error: Map.get(meta, :error), status: Map.get(meta, :status)}
  end

  # Spans already in the mailbox, plus a short wait for a late one.
  defp spans(acc \\ []) do
    receive do
      {:tel, [:muro_plug, :request, :stop], _, %{plug: {Hold, _}} = meta} ->
        spans([meta | acc])

      {:tel, _, _, _} ->
        spans(acc)
    after
      80 -> Enum.reverse(acc)
    end
  end
end
