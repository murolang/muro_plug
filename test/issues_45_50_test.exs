defmodule MuroPlug.Issues4550Test do
  @moduledoc """
  Regressions for issues 45 through 50. `async: false` because several
  cases capture the log.
  """
  use ExUnit.Case, async: false

  import ExUnit.CaptureLog
  import MuroPlug.TestClient

  alias MuroPlug.{H2Raw, Handler, MintClient}

  @events [
    [:muro_plug, :request, :start],
    [:muro_plug, :request, :stop],
    [:muro_plug, :request, :exception]
  ]

  @mods [
    __MODULE__.Hello,
    __MODULE__.DictPlug,
    __MODULE__.WsPlug,
    __MODULE__.Api,
    __MODULE__.SpanPlug,
    __MODULE__.Hold,
    __MODULE__.Transfer,
    __MODULE__.BodyPlug,
    __MODULE__.TrapPlug
  ]

  defmodule Hello do
    def init(opts), do: opts
    def call(conn, _opts), do: Plug.Conn.send_resp(conn, 200, "hello\n")
  end

  defmodule DictPlug do
    def init(opts), do: opts

    def call(conn, _opts) do
      for user <- Plug.Conn.get_req_header(conn, "x-user") do
        Logger.metadata(user: user)
        Process.put(:tenant, user)
      end

      body =
        "meta=#{inspect(Logger.metadata())} tenant=#{inspect(Process.get(:tenant))} " <>
          "label=#{Process.get(:"$process_label") != nil} " <>
          "ancestors=#{Process.get(:"$ancestors") != nil} " <>
          "initial=#{Process.get(:"$initial_call") != nil}"

      Plug.Conn.send_resp(conn, 200, body)
    end
  end

  defmodule EchoSock do
    @behaviour WebSock

    @impl true
    def init(state), do: {:ok, state}

    @impl true
    def handle_in({data, opcode: op}, state), do: {:push, {op, data}, state}

    @impl true
    def handle_info(_msg, state), do: {:ok, state}
  end

  defmodule WsPlug do
    def init(opts), do: opts

    def call(conn, _opts) do
      Logger.metadata(user: "ann")
      Process.put(:tenant, "ann")

      if Plug.Conn.get_req_header(conn, "upgrade") == ["websocket"] do
        WebSockAdapter.upgrade(conn, EchoSock, [], [])
      else
        Plug.Conn.send_resp(conn, 200, "ok")
      end
    end
  end

  defmodule Api do
    use Plug.Router

    defmodule Status400 do
      defexception message: "status-400-marker-9f3a", plug_status: 400
    end

    defmodule Status413 do
      defexception message: "status-413-marker-9f3a", plug_status: 413
    end

    plug(Plug.Parsers, parsers: [:json], pass: ["*/*"], json_decoder: JSON, length: 20)
    plug(:match)
    plug(:dispatch)

    post("/", do: send_resp(conn, 200, "ok"))

    get "/raise" do
      _ = conn
      raise "status-500-marker-9f3a"
    end

    get "/s400" do
      _ = conn
      raise Status400
    end

    get "/s413" do
      _ = conn
      raise Status413
    end

    get "/begun" do
      conn = send_chunked(conn, 200)
      {:ok, conn} = chunk(conn, "partial")
      _ = conn
      raise "begun-500-marker-9f3a"
    end

    get "/begun400" do
      conn = send_chunked(conn, 200)
      {:ok, conn} = chunk(conn, "partial")
      _ = conn
      raise Status400
    end
  end

  defmodule SpanPlug do
    def init(opts), do: opts

    def call(conn, _opts) do
      Plug.Conn.send_resp(conn, 200, "span: #{Process.get(:span) != nil}")
    end
  end

  defmodule Hold do
    def init(opts), do: opts

    def call(conn, test) do
      send(test, {:hold, self(), Process.get(:span) != nil})

      receive do
        :go -> Plug.Conn.send_resp(conn, 200, "done")
      after
        5_000 -> Plug.Conn.send_resp(conn, 500, "late")
      end
    end
  end

  defmodule Transfer do
    def init(opts), do: opts

    def call(conn, test) do
      send(test, {:stage, :took, self()})

      receive do
        :go -> :ok
      after
        5_000 -> :ok
      end

      send(test, {:stage, :gave, self()})
      conn = Plug.Conn.send_resp(conn, 200, "done")
      send(test, {:stage, :sent, self(), conn.state})
      conn
    end
  end

  defmodule BodyPlug do
    def init(opts), do: opts

    def call(conn, test) do
      send(test, {:stage, :reading, self()})

      case Plug.Conn.read_body(conn) do
        {:ok, body, conn} ->
          send(test, {:stage, :read, {:ok, body}})
          send(test, {:stage, :gave, self()})
          Plug.Conn.send_resp(conn, 200, "done")

        {:error, reason} ->
          send(test, {:stage, :read, {:error, reason}})
          send(test, {:stage, :gave, self()})
          Plug.Conn.send_resp(conn, 200, "done")
      end
    end
  end

  defmodule TrapPlug do
    def init(opts), do: opts

    def call(conn, test) do
      Process.flag(:trap_exit, true)
      send(test, {:stage, :took, self()})

      receive do
        :go -> :ok
      after
        5_000 -> :ok
      end

      # The reset is delivered as an exit because this process traps
      # exits. Wait for it so the write happens after `rst_sent` is set.
      receive do
        {:EXIT, _session, {:shutdown, :stream_reset}} -> :ok
      after
        2_000 -> send(test, {:stage, :no_exit, self()})
      end

      send(test, {:stage, :gave, self()})
      conn = Plug.Conn.send_resp(conn, 200, "done")
      send(test, {:stage, :sent, self(), conn.state})
      conn
    end
  end

  # A connection that crashes in `handle_continue` before its state
  # exists. `terminate/2` must report that error, not `key :span not found`.
  defmodule Early do
    use GenServer

    def start(state), do: GenServer.start(__MODULE__, state)

    @impl true
    def init(state), do: {:ok, state, {:continue, :crash}}

    @impl true
    def handle_continue(:crash, _state) do
      # Stands in for the addition the emitted step used to perform
      # (`0 + :infinity`), which fails as an ArithmeticError.
      raise ArithmeticError, message: "bad argument in arithmetic expression"
    end

    @impl true
    def terminate(reason, state), do: Handler.handle_error(reason, nil, state)
  end

  describe "idle_timeout: :infinity (#45)" do
    test "serves HTTP/1.1 and stays open" do
      port = serve(Hello, idle_timeout: :infinity, http2: false)
      s = connect(port)
      :ok = :gen_tcp.send(s, req("GET", "/"))
      assert {:ok, %{status: 200, body: "hello\n"}, _} = read(s)
      Process.sleep(200)
      :ok = :gen_tcp.send(s, req("GET", "/"))
      assert {:ok, %{status: 200, body: "hello\n"}, _} = read(s)
    end

    test "serves HTTP/2 and stays open" do
      port = serve(Hello, idle_timeout: :infinity)
      c = MintClient.connect(port)
      {c, r} = get(c, "/")
      assert {r.status, r.body} == {200, "hello\n"}
      Process.sleep(200)
      {_c, r} = get(c, "/")
      assert {r.status, r.body} == {200, "hello\n"}
    end

    test "hibernates an idle HTTP/1.1 connection and still serves the next request" do
      port = serve(Hello, idle_timeout: :infinity, hibernate_after: 50, http2: false)
      s = connect(port)
      :ok = :gen_tcp.send(s, req("GET", "/"))
      assert {:ok, %{status: 200, body: "hello\n"}, _} = read(s)
      Process.sleep(200)
      :ok = :gen_tcp.send(s, req("GET", "/"))
      assert {:ok, %{status: 200, body: "hello\n"}, _} = read(s)
    end

    test "hibernates an idle HTTP/2 connection and still serves the next stream" do
      port = serve(Hello, idle_timeout: :infinity, hibernate_after: 50)
      c = MintClient.connect(port)
      {c, r} = get(c, "/")
      assert r.body == "hello\n"
      Process.sleep(200)
      {_c, r} = get(c, "/")
      assert r.body == "hello\n"
    end

    test "terminate/2 on a connection that never built state keeps the original error" do
      state =
        MuroPlug.thousand_island_options(plug: Hello, port: 0, idle_timeout: :infinity)[
          :handler_options
        ]

      refute Map.has_key?(state, :span)
      assert Handler.handle_error({:badmatch, nil}, nil, state) == :ok
      assert Handler.handle_timeout(nil, state) == :ok
      assert Handler.handle_close(nil, state) == :ok
      assert Handler.handle_shutdown(nil, state) == :ok

      log =
        capture_log(fn ->
          {:ok, pid} = Early.start(state)
          ref = Process.monitor(pid)
          assert_receive {:DOWN, ^ref, :process, ^pid, {%ArithmeticError{}, _}}, 2_000
        end)

      assert log =~ "ArithmeticError"
      refute log =~ "key :span not found"
    end
  end

  describe "exception status on HTTP/1.1 (#49) and HTTP/2 logs (#46)" do
    test "malformed JSON is 400 and an oversized body is 413 on both protocols" do
      port = serve(Api, http2: false)
      h2 = serve(Api)

      for {name, body, status} <- [
            {"malformed", "{", 400},
            {"oversized", ~s({"a":"#{String.duplicate("b", 20)}"}), 413}
          ] do
        {resp, log} = with_log(fn -> post_h1(port, body) end)
        assert {name, resp.status, resp.body} == {name, status, ""}
        assert header(resp, "content-length") == "0"
        assert header(resp, "connection") == "close"
        refute log =~ "ParseError"
        refute log =~ "RequestTooLargeError"

        c = MintClient.connect(h2)
        {c_resp, log} = with_log(fn -> post_h2(c, body) end)
        assert {name, c_resp.status, c_resp.body} == {name, status, ""}
        refute log =~ "ParseError"
        refute log =~ "RequestTooLargeError"
      end
    end

    test "a plain RuntimeError is 500 and is logged on both protocols" do
      port = serve(Api, http2: false)
      {resp, log} = with_log(fn -> get_h1(port, "/raise") end)
      assert resp.status == 500
      assert resp.body == ""
      assert header(resp, "connection") == "close"
      assert log =~ "[error]"
      assert log =~ "** (RuntimeError) status-500-marker-9f3a"

      {resp, log} = with_log(fn -> get_h2(serve(Api), "/raise") end)
      assert {resp.status, resp.body} == {500, ""}
      assert log =~ "[error]"
      assert log =~ "** (RuntimeError) status-500-marker-9f3a"
    end

    test "a route exception keeps its own status and a 4xx is not logged" do
      port = serve(Api, http2: false)
      h2 = serve(Api)

      for path <- ["/s400", "/s413"] do
        status = if path == "/s400", do: 400, else: 413
        marker = if status == 400, do: "status-400-marker-9f3a", else: "status-413-marker-9f3a"
        {resp, log} = with_log(fn -> get_h1(port, path) end)
        assert {resp.status, resp.body} == {status, ""}
        assert header(resp, "connection") == "close"
        refute log =~ marker

        {resp, log} = with_log(fn -> get_h2(h2, path) end)
        assert {resp.status, resp.body} == {status, ""}
        refute log =~ marker
      end
    end

    test "a response that already began is not given a second status line" do
      port = serve(Api, http2: false)

      {raw, log} =
        with_log(fn ->
          s = connect(port)
          :ok = :gen_tcp.send(s, req("GET", "/begun"))
          recv_all(s)
        end)

      assert raw =~ "HTTP/1.1 200"
      assert raw =~ "partial"
      refute raw =~ "HTTP/1.1 500"
      assert log =~ "[error]"
      assert log =~ "** (RuntimeError) begun-500-marker-9f3a"
    end

    test "an HTTP/2 exception after the response began is logged at :error when status is 500+" do
      port = serve(Api)

      {resp, log} =
        with_log(fn ->
          c = MintClient.connect(port)
          {c, ref} = MintClient.request(c, "GET", "/begun")
          {_c, r} = MintClient.await(c, ref)
          r
        end)

      assert resp.error != nil
      assert log =~ "[error]"
      assert log =~ "** (RuntimeError) begun-500-marker-9f3a"
    end

    test "an HTTP/2 4xx raised after the response began stays out of the error log" do
      port = serve(Api)

      {_resp, log} =
        with_log(fn ->
          c = MintClient.connect(port)
          {c, ref} = MintClient.request(c, "GET", "/begun400")
          {_c, r} = MintClient.await(c, ref)
          r
        end)

      refute log =~ "status-400-marker-9f3a"
    end
  end

  describe "HTTP/2 request span process (#47)" do
    test "a :start handler's process value is visible to the Plug on both protocols" do
      with_telemetry(fn ->
        port = serve(SpanPlug, http2: false)
        assert get_h1(port, "/").body == "span: true"
        assert get_h2(serve(SpanPlug), "/").body == "span: true"

        assert [
                 {[:muro_plug, :request, :start], start_meas, start_meta},
                 {[:muro_plug, :request, :stop], stop_meas, stop_meta},
                 {[:muro_plug, :request, :start], h2_start_meas, h2_start},
                 {[:muro_plug, :request, :stop], h2_stop_meas, h2_stop}
               ] = take_events(4)

        assert start_meta.http_version == :"HTTP/1.1"
        assert start_meta.telemetry_span_context == stop_meta.telemetry_span_context
        assert stop_meas.duration == stop_meas.monotonic_time - start_meas.monotonic_time
        assert h2_start.http_version == :"HTTP/2"
        assert h2_start.telemetry_span_context == h2_stop.telemetry_span_context
        assert h2_stop_meas.duration == h2_stop_meas.monotonic_time - h2_start_meas.monotonic_time
        quiet_tel()
      end)
    end

    test "a worker stopped by RST_STREAM ends the span exactly once" do
      with_telemetry(fn ->
        port = serve({Hold, self()})
        c = H2Raw.connect(port)
        _c = H2Raw.headers(c, 1, H2Raw.get_fields("/hold"), end_stream: true)
        assert_receive {:hold, pid, true}, 2_000
        mon = Process.monitor(pid)
        :ok = H2Raw.rst_stream(c, 1, 8)
        assert_receive {:DOWN, ^mon, :process, ^pid, _}, 2_000

        assert [
                 {[:muro_plug, :request, :start], _, start_meta},
                 {[:muro_plug, :request, :stop], _, stop_meta}
               ] = take_events(2)

        assert start_meta.http_version == :"HTTP/2"
        assert start_meta.telemetry_span_context == stop_meta.telemetry_span_context
        assert stop_meta.error == :closed
        quiet_tel()
      end)
    end

    test "a worker stopped by a connection close ends the span exactly once" do
      with_telemetry(fn ->
        port = serve({Hold, self()})
        c = MintClient.connect(port)
        _ = MintClient.request(c, "GET", "/hold")
        assert_receive {:hold, _pid, true}, 2_000
        MintClient.close(c)

        assert [
                 {[:muro_plug, :request, :start], _, start_meta},
                 {[:muro_plug, :request, :stop], _, stop_meta}
               ] = take_events(2)

        assert start_meta.telemetry_span_context == stop_meta.telemetry_span_context
        assert stop_meta.error == :closed
        quiet_tel()
      end)
    end
  end

  describe "finish_on_rst (#48)" do
    test "the default stops the Plug where the reset finds it" do
      port = serve({Transfer, self()})
      c = H2Raw.connect(port)
      _c = H2Raw.headers(c, 1, H2Raw.get_fields("/move"), end_stream: true)
      assert_receive {:stage, :took, pid}, 2_000
      mon = Process.monitor(pid)
      :ok = H2Raw.rst_stream(c, 1, 8)
      assert_receive {:DOWN, ^mon, :process, ^pid, _}, 2_000
      refute_receive {:stage, :gave, _, _}, 200
    end

    test "finish_on_rst lets both side effects happen and discards the write" do
      with_telemetry(fn ->
        port = serve({Transfer, self()}, http2_options: [finish_on_rst: true])
        c = H2Raw.connect(port)
        c = H2Raw.headers(c, 1, H2Raw.get_fields("/move"), end_stream: true)
        assert_receive {:stage, :took, pid}, 2_000
        mon = Process.monitor(pid)
        :ok = H2Raw.rst_stream(c, 1, 8)
        refute_receive {:DOWN, ^mon, :process, ^pid, _}, 100
        send(pid, :go)
        assert_receive {:stage, :gave, ^pid}, 2_000
        assert_receive {:stage, :sent, ^pid, :sent}, 2_000
        assert_receive {:DOWN, ^mon, :process, ^pid, _}, 2_000

        {frames, c} = drain_frames(c)
        refute Enum.any?(frames, &response_frame?(&1, "done"))
        :ok = H2Raw.ping(c, "pingping")
        assert {{:ping, 1, 0, "pingping"}, _c} = H2Raw.next(c, 1_000)

        assert [
                 {[:muro_plug, :request, :start], _, start_meta},
                 {[:muro_plug, :request, :stop], meas, stop_meta}
               ] = take_events(2)

        assert start_meta.telemetry_span_context == stop_meta.telemetry_span_context
        assert stop_meta.status == 200
        assert meas.resp_body_bytes == 0
        refute Map.has_key?(stop_meta, :error)
        quiet_tel()
      end)
    end

    test "finish_on_rst wakes a blocked body read with :closed and the Plug still finishes" do
      port = serve({BodyPlug, self()}, http2_options: [finish_on_rst: true])
      c = H2Raw.connect(port)

      c =
        H2Raw.headers(c, 1, H2Raw.get_fields("/body", [], method: "POST"), end_stream: false)

      assert_receive {:stage, :reading, pid}, 2_000
      :ok = H2Raw.rst_stream(c, 1, 8)
      assert_receive {:stage, :read, {:error, :closed}}, 2_000
      assert_receive {:stage, :gave, ^pid}, 2_000
      {frames, c} = drain_frames(c)
      refute Enum.any?(frames, &response_frame?(&1, "done"))
      :ok = H2Raw.ping(c, "pingping")
      assert {{:ping, 1, 0, "pingping"}, _} = H2Raw.next(c, 1_000)
    end

    test "trap_exit lets the Plug finish under the default, and the write is still discarded" do
      port = serve({TrapPlug, self()})
      c = H2Raw.connect(port)
      c = H2Raw.headers(c, 1, H2Raw.get_fields("/move"), end_stream: true)
      assert_receive {:stage, :took, pid}, 2_000
      :ok = H2Raw.rst_stream(c, 1, 8)
      send(pid, :go)
      assert_receive {:stage, :gave, ^pid}, 2_000
      assert_receive {:stage, :sent, ^pid, :sent}, 2_000
      {frames, c} = drain_frames(c)
      refute Enum.any?(frames, &response_frame?(&1, "done"))
      :ok = H2Raw.ping(c, "pingping")
      assert {{:ping, 1, 0, "pingping"}, _} = H2Raw.next(c, 1_000)
    end
  end

  describe "process dictionary between keep-alive requests (#50)" do
    test "the second request does not see Logger metadata or another key" do
      port = serve(DictPlug, http2: false)
      s = connect(port)
      :ok = :gen_tcp.send(s, req("GET", "/", [{"x-user", "ann"}]))
      {:ok, first, rest} = read(s)
      :ok = :gen_tcp.send(s, req("GET", "/"))
      {:ok, second, _} = read(s, rest)

      assert first.body =~ ~s(meta=[user: "ann"])
      assert first.body =~ ~s(tenant="ann")
      assert first.body =~ "label=true"
      assert first.body =~ "ancestors=true"
      assert first.body =~ "initial=true"
      assert header(first, "date")

      assert second.body =~ "meta=[]"
      assert second.body =~ "tenant=nil"
      assert second.body =~ "label=true"
      assert second.body =~ "ancestors=true"
      assert second.body =~ "initial=true"
      assert header(second, "date")
    end

    test "clear_process_dict: false keeps the keys" do
      port = serve(DictPlug, http2: false, http_1_options: [clear_process_dict: false])
      s = connect(port)
      :ok = :gen_tcp.send(s, req("GET", "/", [{"x-user", "ann"}]))
      {:ok, _first, rest} = read(s)
      :ok = :gen_tcp.send(s, req("GET", "/"))
      {:ok, second, _} = read(s, rest)
      assert second.body =~ ~s(meta=[user: "ann"])
      assert second.body =~ ~s(tenant="ann")
    end

    test "clearing still happens after the connection hibernates" do
      port =
        serve(DictPlug,
          http2: false,
          idle_timeout: :infinity,
          hibernate_after: 50
        )

      s = connect(port)
      :ok = :gen_tcp.send(s, req("GET", "/", [{"x-user", "ann"}]))
      {:ok, _first, _} = read(s)
      Process.sleep(200)
      :ok = :gen_tcp.send(s, req("GET", "/"))
      {:ok, second, _} = read(s)
      assert second.body =~ "meta=[]"
      assert second.body =~ "tenant=nil"
      assert second.body =~ "label=true"
    end

    test "a WebSocket upgrade still completes after a request filled the dictionary" do
      port = serve(WsPlug, http2: false)
      s = connect(port)
      :ok = :gen_tcp.send(s, req("GET", "/"))
      {:ok, %{status: 200, body: "ok"}, rest} = read(s)
      {key, upgrade} = MuroPlug.WSClient.upgrade_request("/ws")
      :ok = :gen_tcp.send(s, upgrade)
      {:ok, up, _} = read(s, rest)
      assert up.status == 101
      assert header(up, "sec-websocket-accept") == MuroPlug.WSClient.accept(key)
    end
  end

  defp req(method, path, headers \\ []) do
    extra = Enum.map(headers, fn {k, v} -> [k, ": ", v, "\r\n"] end)
    IO.iodata_to_binary([method, " ", path, " HTTP/1.1\r\nHost: h\r\n", extra, "\r\n"])
  end

  defp get_h1(port, path) do
    {:ok, resp, _} =
      connect(port)
      |> then(fn s ->
        :ok = :gen_tcp.send(s, req("GET", path))
        read(s)
      end)

    resp
  end

  defp post_h1(port, body) do
    s = connect(port)

    :ok =
      :gen_tcp.send(
        s,
        "POST / HTTP/1.1\r\nHost: h\r\nContent-Type: application/json\r\nContent-Length: #{byte_size(body)}\r\n\r\n#{body}"
      )

    {:ok, resp, ""} = read(s)
    resp
  end

  defp get_h2(port, path) do
    c = if is_integer(port), do: MintClient.connect(port), else: port
    {_c, r} = get(c, path)
    r
  end

  defp post_h2(c, body) do
    {c, ref} =
      MintClient.request(c, "POST", "/", [{"content-type", "application/json"}], body)

    {_c, r} = MintClient.await(c, ref)
    r
  end

  defp get(c, path) do
    {c, ref} = MintClient.request(c, "GET", path)
    MintClient.await(c, ref)
  end

  defp recv_all(s, acc \\ <<>>) do
    case :gen_tcp.recv(s, 0, 500) do
      {:ok, more} -> recv_all(s, acc <> more)
      _ -> acc
    end
  end

  defp with_telemetry(fun) do
    parent = self()
    id = "issues-45-50-#{System.unique_integer([:positive])}"

    :ok =
      :telemetry.attach_many(
        id,
        @events,
        fn event, meas, meta, _ ->
          if our_plug?(meta) do
            if event == [:muro_plug, :request, :start], do: Process.put(:span, make_ref())
            send(parent, {:tel, event, meas, meta})
          end
        end,
        nil
      )

    try do
      fun.()
    after
      :telemetry.detach(id)
    end
  end

  defp our_plug?(meta) do
    case meta[:plug] do
      {mod, _} -> mod in @mods
      _ -> false
    end
  end

  defp take_events(n, timeout \\ 2_000) do
    deadline = System.monotonic_time(:millisecond) + timeout
    collect(n, deadline, [])
  end

  defp collect(0, _deadline, acc), do: Enum.reverse(acc)

  defp collect(n, deadline, acc) do
    wait = max(deadline - System.monotonic_time(:millisecond), 0)

    receive do
      {:tel, event, meas, meta} ->
        collect(n - 1, deadline, [{event, meas, meta} | acc])
    after
      wait ->
        flunk("timed out waiting for #{n} more events, have #{inspect(Enum.reverse(acc))}")
    end
  end

  defp quiet_tel do
    receive do
      {:tel, event, _, _} -> flunk("unexpected #{inspect(event)}")
    after
      80 -> :ok
    end
  end

  defp drain_frames(c, acc \\ []) do
    case H2Raw.next(c, 100) do
      {:timeout, c} -> {Enum.reverse(acc), c}
      {frame, c} -> drain_frames(c, [frame | acc])
    end
  end

  defp response_frame?({:data, _, _, payload}, body), do: payload =~ body

  defp response_frame?({:headers, _, _, fields}, _body) do
    Enum.any?(fields, fn
      {":status", _} -> true
      _ -> false
    end)
  end

  defp response_frame?(_, _), do: false
end
