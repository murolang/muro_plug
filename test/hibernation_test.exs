defmodule MuroPlug.HibernationTest do
  # Idle connection hibernation: an idle WebSocket, an idle HTTP/1.1
  # keep-alive connection, and an idle HTTP/2 connection with no open
  # stream hibernate after :hibernate_after ms, which shrinks their
  # heap, and wake on the next frame, request, or process message.
  use ExUnit.Case, async: false

  import MuroPlug.WSClient

  alias MuroPlug.{MintClient, TestClient}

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

  defp hibernated?(pid, hibernated_in) do
    Process.alive?(pid) and current_function(pid) in hibernated_in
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
            "#{inspect(current_function(pid))}, #{memory(pid)} bytes"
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

  @ws_hibernated [{:gen_server, :loop_hibernate, 4}, {:proc_lib, :hibernate, 3}]
  @loop_hibernated [{:erlang, :hibernate, 3}]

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

      await_hibernation(pid, @ws_hibernated)
      after_bytes = memory(pid)
      assert after_bytes < 50_000

      IO.puts(
        "\nidle WebSocket memory: #{before_bytes} bytes before hibernation, " <>
          "#{after_bytes} bytes after"
      )

      # A WebSocket frame wakes it.
      :ok = send_frame(s, :text, "awake?")
      assert {:text, "awake?", <<>>} = next(s)
      refute current_function(pid) in @ws_hibernated
      await_hibernation(pid, @ws_hibernated)

      # A process message wakes it and its push reaches the client.
      send(pid, {:push, "from a message"})
      assert {:text, "from a message", <<>>} = next(s)
      await_hibernation(pid, @ws_hibernated)

      # Allocating again and going idle shrinks it again.
      send(pid, {:allocate, self()})
      assert_receive {:allocated, @big}
      await_hibernation(pid, @ws_hibernated)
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

      assert current_function(pid) == {:gen_server, :loop, 5}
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

      assert current_function(pid) == {:gen_server, :loop, 5}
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

      await_hibernation(pid, @loop_hibernated)
      after_bytes = memory(pid)
      assert after_bytes < 50_000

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

      await_hibernation(pid, @loop_hibernated)
      assert memory(pid) < 50_000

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
      refute hibernated?(pid, @loop_hibernated)
      TestClient.close(s)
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
      await_hibernation(pid, @loop_hibernated)
      after_bytes = memory(pid)
      assert after_bytes < 50_000

      IO.puts(
        "\nidle HTTP/2 memory: #{before_bytes} bytes before hibernation, " <>
          "#{after_bytes} bytes after"
      )

      {c, ref} = MintClient.request(c, "GET", "/again")
      {c, resp2} = MintClient.await(c, ref)
      assert resp2.status == 200
      assert resp2.body == "len #{@big} HTTP/2"

      await_hibernation(pid, @loop_hibernated)
      assert memory(pid) < 50_000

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
