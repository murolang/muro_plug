defmodule MuroPlug.HibernationTest do
  # Idle connection hibernation: an idle WebSocket, an idle HTTP/1.1
  # keep-alive connection, and an idle HTTP/2 connection with no open
  # stream hibernate after :hibernate_after ms, which shrinks their
  # heap, and wake on the next frame, request, or process message.
  #
  # WebSocket hibernation is GenServer `hibernate_after` on every OTP.
  # The HTTP/1.1 and HTTP/2 loops hibernate only where
  # `:erlang.hibernate/0` exists (OTP 28+), so a later close, idle
  # timeout, or WebSocket upgrade still returns to Thousand Island.
  use ExUnit.Case, async: false

  import MuroPlug.WSClient

  alias MuroPlug.{H2Raw, MintClient, TestClient}

  @big 300_000

  defmodule WS do
    @behaviour WebSock

    def init(%{test: test}) do
      send(test, {:init, self()})
      {:ok, %{test: test}}
    end

    # Allocates a multi-MB list that is dropped when the callback returns.
    def handle_in({"hold", opcode: :text}, state) do
      big = Enum.to_list(1..300_000)
      {:reply, :ok, {:text, "held #{length(big)}"}, state}
    end

    def handle_in({data, opcode: op}, state), do: {:push, {op, data}, state}

    # Allocates a multi-MB list that is dropped when the callback returns.
    def handle_info({:allocate, from}, state) do
      big = Enum.to_list(1..300_000)
      send(from, {:allocated, length(big)})
      {:ok, state}
    end

    def handle_info({:push, text}, state), do: {:push, {:text, text}, state}
  end

  defmodule WSApp do
    import Plug.Conn

    def init(opts), do: opts

    def call(conn, opts) do
      case conn.path_info do
        ["ws"] -> WebSockAdapter.upgrade(conn, WS, %{test: opts[:test]}, timeout: 60_000)
        _ -> send_resp(conn, 200, "plain")
      end
    end
  end

  defmodule App do
    import Plug.Conn

    def init(opts), do: opts

    def call(conn, opts) do
      send(opts[:test], {:plug, self()})
      big = Enum.to_list(1..300_000)
      send_resp(conn, 200, "len #{length(big)} #{get_http_protocol(conn)}")
    end
  end

  # POST blocks in `read_body/2` until the client finishes the body or
  # the connection process kills the worker. GET completes so the
  # HTTP/2 connection can go idle and hibernate first.
  defmodule Hold do
    import Plug.Conn

    def init(opts), do: opts

    def call(%Plug.Conn{method: "POST"} = conn, opts) do
      send(opts[:test], {:worker, self()})

      case read_body(conn) do
        {:ok, body, conn} ->
          send_resp(conn, 200, body)

        {:error, reason} ->
          send(opts[:test], {:body, reason})
          conn
      end
    end

    def call(conn, _opts), do: send_resp(conn, 200, "ok")
  end

  # The connection processes (Thousand Island handlers) started since
  # the snapshot "before".
  defp connections(before) do
    Enum.filter(Process.list() -- before, fn pid ->
      case :erlang.process_info(pid, :dictionary) do
        {:dictionary, dict} -> Keyword.get(dict, :"$initial_call") == {MuroPlug.Handler, :init, 1}
        _ -> false
      end
    end)
  end

  defp await_connection(before, tries \\ 300) do
    case connections(before) do
      [pid] ->
        pid

      [] when tries > 0 ->
        Process.sleep(10)
        await_connection(before, tries - 1)

      other ->
        flunk("expected one connection process, got #{inspect(other)}")
    end
  end

  defp connection(before) do
    case connections(before) do
      [pid] -> pid
      other -> flunk("expected one connection process, got #{inspect(other)}")
    end
  end

  defp memory(pid) do
    {:memory, bytes} = :erlang.process_info(pid, :memory)
    bytes
  end

  defp current_function(pid) do
    {:current_function, mfa} = :erlang.process_info(pid, :current_function)
    mfa
  end

  defp safe_function(pid) do
    case :erlang.process_info(pid, :current_function) do
      {:current_function, mfa} -> mfa
      _ -> :dead
    end
  end

  defp safe_memory(pid) do
    case :erlang.process_info(pid, :memory) do
      {:memory, bytes} -> bytes
      _ -> :dead
    end
  end

  defp hibernated?(pid, hibernated_in) do
    Process.alive?(pid) && current_function(pid) in hibernated_in
  end

  # Polls until the connection process is hibernated, up to timeout ms.
  defp await_hibernation(pid, hibernated_in, timeout \\ 3_000) do
    deadline = System.monotonic_time(:millisecond) + timeout
    wait_hibernated(pid, hibernated_in, deadline)
  end

  defp wait_hibernated(pid, hibernated_in, deadline) do
    cond do
      hibernated?(pid, hibernated_in) ->
        :ok

      System.monotonic_time(:millisecond) > deadline ->
        flunk(
          "connection #{inspect(pid)} did not hibernate: " <>
            "#{inspect(safe_function(pid))}, #{safe_memory(pid)} bytes"
        )

      true ->
        Process.sleep(10)
        wait_hibernated(pid, hibernated_in, deadline)
    end
  end

  # The largest memory the connection process has been seen with before
  # it hibernated, recorded by a sampler started before the request.
  defp start_sampler(pid) do
    parent = self()
    spawn_link(fn -> sample(pid, parent, 0) end)
  end

  defp sample(pid, parent, peak) do
    receive do
      {:peak, from} -> send(from, {:peak, peak})
    after
      1 ->
        peak =
          case :erlang.process_info(pid, :memory) do
            {:memory, bytes} -> max(peak, bytes)
            _ -> peak
          end

        sample(pid, parent, peak)
    end
  end

  defp peak(sampler) do
    send(sampler, {:peak, self()})
    assert_receive {:peak, bytes}
    bytes
  end

  # `process_info` reports a different MFA for a hibernating process
  # on OTP 27, 28, and 29. A GenServer may show `{erlang, hibernate, 0}`,
  # `{erlang, hibernate, 3}`, `{gen_server, loop_hibernate, 4}`, or
  # `{proc_lib, hibernate, 3}`. `:erlang.hibernate/0` reports the
  # function that called it, which for these loops is `hibernate_h1/8`
  # or `hibernate_h2/5`.
  @hibernated [
    {:erlang, :hibernate, 0},
    {:erlang, :hibernate, 3},
    {:gen_server, :loop_hibernate, 4},
    {:proc_lib, :hibernate, 3},
    {MuroPlug.Handler, :hibernate_h1, 8},
    {MuroPlug.H2.Session, :hibernate_h2, 5}
  ]

  @span_events [
    [:thousand_island, :connection, :start],
    [:thousand_island, :connection, :stop],
    [:thousand_island, :connection, :exception],
    [:muro_plug, :request, :start],
    [:muro_plug, :request, :stop],
    [:muro_plug, :request, :exception],
    [:muro_plug, :websocket, :start],
    [:muro_plug, :websocket, :stop],
    [:muro_plug, :websocket, :exception]
  ]

  # The HTTP loops call `:erlang.hibernate/0`. On OTP 27 they stay awake.
  defp await_loop_hibernation(pid) do
    if MuroPlug.Hibernate.enabled?() do
      await_hibernation(pid, @hibernated)
    else
      Process.sleep(80)
      refute hibernated?(pid, @hibernated)
    end
  end

  defp assert_shrunk(pid) do
    if MuroPlug.Hibernate.enabled?() do
      assert memory(pid) < 50_000
    end
  end

  defp attach_spans do
    parent = self()
    id = "muro-plug-hib-#{System.unique_integer([:positive])}"

    :ok =
      :telemetry.attach_many(
        id,
        @span_events,
        fn event, meas, meta, _ -> send(parent, {:tel, event, meas, meta}) end,
        nil
      )

    on_exit(fn -> :telemetry.detach(id) end)
    :ok
  end

  defp await_event(event, timeout \\ 2_000) do
    deadline = System.monotonic_time(:millisecond) + timeout
    do_await_event(event, deadline, [])
  end

  defp do_await_event(event, deadline, skipped) do
    receive do
      {:tel, ^event, meas, meta} ->
        for msg <- Enum.reverse(skipped), do: send(self(), msg)
        {meas, meta}

      {:tel, _other, _meas, _meta} = msg ->
        do_await_event(event, deadline, [msg | skipped])
    after
      20 ->
        if System.monotonic_time(:millisecond) > deadline do
          flunk(
            "timed out waiting for #{inspect(event)}, skipped #{inspect(Enum.reverse(skipped))}"
          )
        else
          do_await_event(event, deadline, skipped)
        end
    end
  end

  # Wakeup from hibernation lands in `h1_loop/8` while the rest of a
  # request is still missing. Poll until that is where the process sits.
  defp await_h1_loop(pid, timeout \\ 2_000) do
    deadline = System.monotonic_time(:millisecond) + timeout
    wait_h1_loop(pid, deadline)
  end

  defp wait_h1_loop(pid, deadline) do
    cond do
      Process.alive?(pid) && current_function(pid) == {MuroPlug.Handler, :h1_loop, 8} ->
        :ok

      System.monotonic_time(:millisecond) > deadline or not Process.alive?(pid) ->
        mfa = if Process.alive?(pid), do: current_function(pid), else: :dead

        flunk("connection #{inspect(pid)} did not return to h1_loop: #{inspect(mfa)}")

      true ->
        Process.sleep(10)
        wait_h1_loop(pid, deadline)
    end
  end

  describe "WebSocket" do
    test "an idle WebSocket hibernates, shrinks, wakes on frames and messages, and re-hibernates" do
      before = Process.list()
      port = TestClient.serve({WSApp, test: self()}, hibernate_after: 50)
      {s, _resp, _rest} = connect(port, :ws, "/ws")
      assert_receive {:init, pid}
      assert connection(before) == pid

      sampler = start_sampler(pid)
      :ok = send_frame(s, :text, "hold")
      assert {:text, "held 300000", <<>>} = next(s)
      Process.sleep(20)
      before_bytes = peak(sampler)
      assert before_bytes > 1_000_000

      await_hibernation(pid, @hibernated)
      after_bytes = memory(pid)
      assert after_bytes < 50_000

      IO.puts(
        "\nidle WebSocket memory: #{before_bytes} bytes before hibernation, " <>
          "#{after_bytes} bytes after"
      )

      # A WebSocket frame wakes it. The reply is the proof it ran.
      :ok = send_frame(s, :text, "awake?")
      assert {:text, "awake?", <<>>} = next(s)
      await_hibernation(pid, @hibernated)

      # A process message wakes it and its push reaches the client.
      send(pid, {:push, "from a message"})
      assert {:text, "from a message", <<>>} = next(s)
      await_hibernation(pid, @hibernated)

      # Allocating again and going idle shrinks it again.
      send(pid, {:allocate, self()})
      assert_receive {:allocated, @big}
      await_hibernation(pid, @hibernated)
      assert memory(pid) < 50_000

      :ok = send_frame(s, :text, "still here")
      assert {:text, "still here", <<>>} = next(s)
    end

    test "hibernate_after: :infinity leaves an idle WebSocket unhibernated" do
      before = Process.list()
      port = TestClient.serve({WSApp, test: self()}, hibernate_after: :infinity)
      {s, _resp, _rest} = connect(port, :ws, "/ws")
      assert_receive {:init, pid}
      assert connection(before) == pid

      :ok = send_frame(s, :text, "hold")
      assert {:text, "held 300000", <<>>} = next(s)
      Process.sleep(300)

      # OTP 28 and 29 wait in gen_server:loop/5. OTP 27 waits in loop/7.
      assert current_function(pid) in [{:gen_server, :loop, 5}, {:gen_server, :loop, 7}]
      refute hibernated?(pid, @hibernated)
      assert memory(pid) > 1_000_000
    end

    test "a genserver_options hibernate_after: :infinity wins over hibernate_after: 50" do
      before = Process.list()

      port =
        TestClient.serve({WSApp, test: self()},
          hibernate_after: 50,
          thousand_island_options: [genserver_options: [hibernate_after: :infinity]]
        )

      {s, _resp, _rest} = connect(port, :ws, "/ws")
      assert_receive {:init, pid}
      assert connection(before) == pid

      :ok = send_frame(s, :text, "hold")
      assert {:text, "held 300000", <<>>} = next(s)
      Process.sleep(300)

      # OTP 28 and 29 wait in gen_server:loop/5. OTP 27 waits in loop/7.
      assert current_function(pid) in [{:gen_server, :loop, 5}, {:gen_server, :loop, 7}]
      refute hibernated?(pid, @hibernated)
      assert memory(pid) > 1_000_000
    end
  end

  describe "HTTP/1.1" do
    test "an idle keep-alive connection hibernates, drops memory, and serves the next request" do
      before = Process.list()
      port = TestClient.serve({App, test: self()}, hibernate_after: 50)
      s = TestClient.connect(port)
      pid = await_connection(before)
      sampler = start_sampler(pid)

      :ok = TestClient.send_bytes(s, "GET / HTTP/1.1\r\nHost: localhost\r\n\r\n")
      assert_receive {:plug, plug_pid}
      {:ok, resp, _rest} = TestClient.read(s)
      assert resp.status == 200
      assert resp.body == "len #{@big} HTTP/1.1"

      assert connection(before) == pid
      assert pid == plug_pid
      before_bytes = peak(sampler)
      assert before_bytes > 1_000_000

      await_loop_hibernation(pid)
      after_bytes = memory(pid)
      assert_shrunk(pid)

      IO.puts(
        "\nidle HTTP/1.1 keep-alive memory: #{before_bytes} bytes before hibernation, " <>
          "#{after_bytes} bytes after"
      )

      # The second request on the same socket wakes it and is served.
      :ok = TestClient.send_bytes(s, "GET /again HTTP/1.1\r\nHost: localhost\r\n\r\n")
      assert_receive {:plug, ^pid}
      {:ok, resp2, _rest} = TestClient.read(s)
      assert resp2.status == 200
      assert resp2.body == "len #{@big} HTTP/1.1"

      await_loop_hibernation(pid)
      assert_shrunk(pid)

      :ok = TestClient.send_bytes(s, "GET /third HTTP/1.1\r\nHost: localhost\r\n\r\n")
      {:ok, resp3, _rest} = TestClient.read(s)
      assert resp3.status == 200
      TestClient.close(s)
    end

    test "hibernate_after: :infinity leaves an idle keep-alive connection unhibernated" do
      before = Process.list()
      port = TestClient.serve({App, test: self()}, hibernate_after: :infinity)
      s = TestClient.connect(port)

      :ok = TestClient.send_bytes(s, "GET / HTTP/1.1\r\nHost: localhost\r\n\r\n")
      {:ok, resp, _rest} = TestClient.read(s)
      assert resp.status == 200
      pid = connection(before)
      Process.sleep(300)

      assert current_function(pid) == {MuroPlug.Handler, :h1_loop, 8}
      refute hibernated?(pid, @hibernated)
      TestClient.close(s)
    end

    test "a hibernated keep-alive connection upgrades to WebSocket and answers a frame" do
      attach_spans()
      before = Process.list()
      port = TestClient.serve({WSApp, test: self()}, hibernate_after: 50)
      s = TestClient.connect(port)
      pid = await_connection(before)
      {_meas, conn_start} = await_event([:thousand_island, :connection, :start])

      :ok = TestClient.send_bytes(s, "GET / HTTP/1.1\r\nHost: localhost\r\n\r\n")
      {:ok, resp, _rest} = TestClient.read(s)
      assert resp.status == 200
      await_event([:muro_plug, :request, :start])
      {_meas, req_stop} = await_event([:muro_plug, :request, :stop])
      assert req_stop.status == 200

      await_loop_hibernation(pid)

      {key, req} = upgrade_request("/ws")
      :ok = TestClient.send_bytes(s, req)
      {:ok, upgraded, rest} = TestClient.read(s)
      assert upgraded.status == 101
      assert TestClient.header(upgraded, "sec-websocket-accept") == accept(key)
      await_event([:muro_plug, :request, :start])
      {_meas, upgrade_stop} = await_event([:muro_plug, :request, :stop])
      assert upgrade_stop.status == 101
      {_meas, ws_start} = await_event([:muro_plug, :websocket, :start])

      :ok = send_frame(s, :text, "after hibernation")
      assert {:text, "after hibernation", _rest} = next(s, rest)
      assert Process.alive?(pid)

      mon = Process.monitor(pid)
      TestClient.close(s)
      assert_receive {:DOWN, ^mon, :process, ^pid, {:shutdown, :peer_closed}}, 2_000

      {_meas, ws_stop} = await_event([:muro_plug, :websocket, :stop])
      assert ws_stop.telemetry_span_context == ws_start.telemetry_span_context
      {_meas, conn_stop} = await_event([:thousand_island, :connection, :stop])
      assert conn_stop.telemetry_span_context == conn_start.telemetry_span_context
      refute Map.has_key?(conn_stop, :error)
      refute_received {:tel, [:thousand_island, :connection, :exception], _, _}
      refute_received {:tel, [:muro_plug, :websocket, :exception], _, _}
    end

    test "a hibernated keep-alive connection stops its span when the client closes" do
      attach_spans()
      before = Process.list()
      port = TestClient.serve({App, test: self()}, hibernate_after: 50)
      s = TestClient.connect(port)
      pid = await_connection(before)
      {_meas, conn_start} = await_event([:thousand_island, :connection, :start])

      :ok = TestClient.send_bytes(s, "GET / HTTP/1.1\r\nHost: localhost\r\n\r\n")
      {:ok, resp, _rest} = TestClient.read(s)
      assert resp.status == 200
      await_event([:muro_plug, :request, :start])
      {_meas, req_stop} = await_event([:muro_plug, :request, :stop])
      assert req_stop.status == 200

      await_loop_hibernation(pid)

      mon = Process.monitor(pid)
      TestClient.close(s)
      assert_receive {:DOWN, ^mon, :process, ^pid, {:shutdown, :local_closed}}, 2_000

      {_meas, conn_stop} = await_event([:thousand_island, :connection, :stop])
      assert conn_stop.telemetry_span_context == conn_start.telemetry_span_context
      refute Map.has_key?(conn_stop, :error)
      refute_received {:tel, [:thousand_island, :connection, :exception], _, _}
      refute_received {:tel, [:muro_plug, :request, :exception], _, _}
    end

    test "a hibernated keep-alive connection stops its span on idle timeout" do
      attach_spans()
      before = Process.list()
      port = TestClient.serve({App, test: self()}, hibernate_after: 50, idle_timeout: 600)
      s = TestClient.connect(port)
      pid = await_connection(before)
      mon = Process.monitor(pid)
      {_meas, conn_start} = await_event([:thousand_island, :connection, :start])

      :ok = TestClient.send_bytes(s, "GET / HTTP/1.1\r\nHost: localhost\r\n\r\n")
      {:ok, resp, _rest} = TestClient.read(s)
      assert resp.status == 200
      await_event([:muro_plug, :request, :start])
      {_meas, req_stop} = await_event([:muro_plug, :request, :stop])
      assert req_stop.status == 200

      await_loop_hibernation(pid)

      assert_receive {:DOWN, ^mon, :process, ^pid, {:shutdown, :read_timeout}}, 3_000
      {_meas, conn_stop} = await_event([:thousand_island, :connection, :stop])
      assert conn_stop.telemetry_span_context == conn_start.telemetry_span_context
      assert conn_stop.error == :timeout
      refute_received {:tel, [:thousand_island, :connection, :exception], _, _}
    end

    test "a hibernated keep-alive connection stops both spans when a follow-up is aborted" do
      attach_spans()
      before = Process.list()
      port = TestClient.serve({App, test: self()}, hibernate_after: 50)
      s = TestClient.connect(port)
      pid = await_connection(before)
      {_meas, conn_start} = await_event([:thousand_island, :connection, :start])

      :ok = TestClient.send_bytes(s, "GET / HTTP/1.1\r\nHost: localhost\r\n\r\n")
      {:ok, resp, _rest} = TestClient.read(s)
      assert resp.status == 200
      assert_receive {:plug, ^pid}
      await_event([:muro_plug, :request, :start])
      {_meas, first_stop} = await_event([:muro_plug, :request, :stop])
      assert first_stop.status == 200

      await_loop_hibernation(pid)

      :ok =
        TestClient.send_bytes(
          s,
          "POST / HTTP/1.1\r\nHost: localhost\r\nContent-Length: 5\r\n\r\n"
        )

      await_h1_loop(pid)
      mon = Process.monitor(pid)
      TestClient.close(s)
      assert_receive {:DOWN, ^mon, :process, ^pid, {:shutdown, :local_closed}}, 2_000

      await_event([:muro_plug, :request, :start])
      {_meas, req_stop} = await_event([:muro_plug, :request, :stop])
      assert req_stop.telemetry_span_context != first_stop.telemetry_span_context
      assert req_stop.error == :closed
      {_meas, conn_stop} = await_event([:thousand_island, :connection, :stop])
      assert conn_stop.telemetry_span_context == conn_start.telemetry_span_context
      refute_received {:tel, [:thousand_island, :connection, :exception], _, _}
      refute_received {:tel, [:muro_plug, :request, :exception], _, _}
    end
  end

  describe "HTTP/2" do
    test "an idle connection with no open stream hibernates and serves the next request" do
      before = Process.list()
      port = TestClient.serve({App, test: self()}, hibernate_after: 50)
      c = MintClient.connect(port)
      assert MintClient.protocol(c) == :http2
      pid = await_connection(before)
      sampler = start_sampler(pid)

      {c, ref} = MintClient.request(c, "GET", "/")
      {c, resp} = MintClient.await(c, ref)
      assert resp.status == 200
      assert resp.body == "len #{@big} HTTP/2"
      assert_receive {:plug, _worker}

      assert connection(before) == pid
      before_bytes = peak(sampler)
      await_loop_hibernation(pid)
      after_bytes = memory(pid)
      assert_shrunk(pid)

      IO.puts(
        "\nidle HTTP/2 memory: #{before_bytes} bytes before hibernation, " <>
          "#{after_bytes} bytes after"
      )

      {c, ref} = MintClient.request(c, "GET", "/again")
      {c, resp2} = MintClient.await(c, ref)
      assert resp2.status == 200
      assert resp2.body == "len #{@big} HTTP/2"

      await_loop_hibernation(pid)
      assert_shrunk(pid)

      {c, ref} = MintClient.request(c, "GET", "/third")
      {_c, resp3} = MintClient.await(c, ref)
      assert resp3.status == 200
    end

    test "hibernate_after: :infinity leaves an idle HTTP/2 connection unhibernated" do
      before = Process.list()
      port = TestClient.serve({App, test: self()}, hibernate_after: :infinity)
      c = MintClient.connect(port)

      {c, ref} = MintClient.request(c, "GET", "/")
      {_c, resp} = MintClient.await(c, ref)
      assert resp.status == 200
      pid = connection(before)
      Process.sleep(300)

      assert current_function(pid) == {MuroPlug.H2.Session, :loop, 5}
    end

    test "a hibernated connection stops both spans when the client drops during a blocked body read" do
      attach_spans()
      before = Process.list()
      port = TestClient.serve({Hold, test: self()}, hibernate_after: 50)
      c = H2Raw.connect(port)
      pid = await_connection(before)
      {_meas, conn_start} = await_event([:thousand_island, :connection, :start])

      c = H2Raw.headers(c, 1, H2Raw.get_fields("/"), end_stream: true)
      assert {:ok, %{status: 200, body: "ok"}, c} = H2Raw.response(c, 1)
      await_event([:muro_plug, :request, :start])
      {_meas, get_stop} = await_event([:muro_plug, :request, :stop])
      assert get_stop.status == 200

      await_loop_hibernation(pid)

      _c = H2Raw.headers(c, 3, H2Raw.get_fields("/hold", [], method: "POST"), end_stream: false)
      assert_receive {:worker, worker}, 2_000
      {_meas, hold_start} = await_event([:muro_plug, :request, :start])

      wmon = Process.monitor(worker)
      cmon = Process.monitor(pid)
      H2Raw.close(c)

      assert_receive {:DOWN, ^wmon, :process, ^worker, {:shutdown, :closed}}, 2_000
      refute Process.alive?(worker)
      assert_receive {:DOWN, ^cmon, :process, ^pid, {:shutdown, :local_closed}}, 2_000

      {_meas, hold_stop} = await_event([:muro_plug, :request, :stop])
      assert hold_stop.telemetry_span_context == hold_start.telemetry_span_context
      assert hold_stop.error == :closed
      {_meas, conn_stop} = await_event([:thousand_island, :connection, :stop])
      assert conn_stop.telemetry_span_context == conn_start.telemetry_span_context
      refute_received {:tel, [:muro_plug, :request, :exception], _, _}
      refute_received {:tel, [:thousand_island, :connection, :exception], _, _}
    end
  end

  describe "options" do
    defp ti_options(opts), do: MuroPlug.thousand_island_options([plug: App] ++ opts)

    test "defaults to 15_000 ms" do
      o = ti_options([])
      assert o[:genserver_options] == [hibernate_after: 15_000]
      assert o[:handler_options].hibernate_after == 15_000
    end

    test ":infinity disables hibernation" do
      o = ti_options(hibernate_after: :infinity)
      assert o[:genserver_options] == [hibernate_after: :infinity]
      assert o[:handler_options].hibernate_after == :infinity
    end

    test "a custom delay is passed through" do
      o = ti_options(hibernate_after: 250)
      assert o[:genserver_options] == [hibernate_after: 250]
      assert o[:handler_options].hibernate_after == 250
    end

    test "invalid values raise ArgumentError" do
      for bad <- [-1, "5", 1.5, nil, :never] do
        assert_raise ArgumentError, ~r/invalid :hibernate_after/, fn ->
          ti_options(hibernate_after: bad)
        end
      end

      assert_raise ArgumentError, ~r/invalid :hibernate_after/, fn ->
        ti_options(thousand_island_options: [genserver_options: [hibernate_after: -5]])
      end

      assert_raise ArgumentError, ~r/invalid :genserver_options/, fn ->
        ti_options(thousand_island_options: [genserver_options: %{hibernate_after: 5}])
      end
    end

    test "genserver_options hibernate_after takes precedence and other genserver_options are kept" do
      o =
        ti_options(
          hibernate_after: 5,
          thousand_island_options: [
            genserver_options: [hibernate_after: :infinity, spawn_opt: [priority: :high]]
          ]
        )

      assert o[:genserver_options] == [hibernate_after: :infinity, spawn_opt: [priority: :high]]
      assert o[:handler_options].hibernate_after == :infinity

      o =
        ti_options(
          hibernate_after: :infinity,
          thousand_island_options: [genserver_options: [spawn_opt: [priority: :high]]]
        )

      assert Keyword.get(o[:genserver_options], :spawn_opt) == [priority: :high]
      assert Keyword.get(o[:genserver_options], :hibernate_after) == :infinity

      o = ti_options(thousand_island_options: [genserver_options: [hibernate_after: 7]])
      assert o[:genserver_options] == [hibernate_after: 7]
      assert o[:handler_options].hibernate_after == 7
    end
  end
end
