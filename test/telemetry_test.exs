defmodule MuroPlug.TelemetryTest do
  use ExUnit.Case, async: true

  import MuroPlug.TestClient

  alias MuroPlug.{H2Raw, MintClient, Shutdown, Telemetry}

  @moduletag :capture_log

  @events [
    [:muro_plug, :request, :start],
    [:muro_plug, :request, :stop],
    [:muro_plug, :request, :exception],
    [:muro_plug, :websocket, :start],
    [:muro_plug, :websocket, :stop],
    [:muro_plug, :websocket, :exception]
  ]

  defmodule App do
    import Plug.Conn

    def init(opts), do: opts

    def call(conn, opts) do
      if pid = opts[:test], do: send(pid, {:called, conn.request_path})
      route(conn, opts)
    end

    defp route(%{method: "POST", request_path: "/echo"} = conn, _opts) do
      {:ok, body, conn} = read_body(conn)
      send_resp(conn, 200, body)
    end

    defp route(%{request_path: "/stream"} = conn, _opts) do
      conn = send_chunked(conn, 200)
      {:ok, conn} = chunk(conn, "ab")
      {:ok, conn} = chunk(conn, "")
      {:ok, conn} = chunk(conn, "cd")
      conn
    end

    defp route(%{request_path: "/file"} = conn, opts) do
      send_file(conn, 200, opts[:file], 0, 20)
    end

    defp route(%{request_path: "/pull"} = conn, opts) do
      send(opts[:test], :pulling)

      case read_body(conn, read_timeout: 1_000) do
        {:ok, body, conn} ->
          send_resp(conn, 200, body)

        {:error, reason} ->
          send(opts[:test], {:pull_error, reason})
          conn
      end
    end

    defp route(%{request_path: "/raise"} = conn, _opts) do
      _ = conn
      raise "boom"
    end

    defp route(%{request_path: "/exit"} = conn, _opts) do
      _ = conn
      exit(:bye)
    end

    defp route(%{request_path: "/throw"} = conn, _opts) do
      _ = conn
      throw(:nope)
    end

    defp route(conn, _opts), do: send_resp(conn, 200, "ok")
  end

  defmodule FailSock do
    @behaviour WebSock

    @impl true
    def init(state), do: {:ok, state}

    @impl true
    def handle_in(_frame, state), do: {:ok, state}

    @impl true
    def handle_info(:push, state), do: {:push, {:text, "unsent"}, state}
    def handle_info(:stop, state), do: {:stop, :normal, 1000, [{:text, "unsent"}], state}
  end

  defmodule DeadSend do
    def send(_socket, _data), do: {:error, :closed}
  end

  defmodule Sock do
    @behaviour WebSock

    @impl true
    def init(state), do: {:ok, state}

    @impl true
    def handle_in({"crash", _meta}, _state), do: raise("ws boom")
    def handle_in({data, opcode: op}, state), do: {:push, {op, data}, state}

    @impl true
    def handle_info(_msg, state), do: {:ok, state}
  end

  defmodule WsApp do
    def init(opts), do: opts
    def call(conn, _opts), do: WebSockAdapter.upgrade(conn, Sock, [], [])
  end

  defmodule H2App do
    import Plug.Conn

    def init(opts), do: opts

    def call(conn, opts) do
      if pid = opts[:test], do: send(pid, {:h2, self()})
      route(conn, opts)
    end

    defp route(%{request_path: "/echo"} = conn, _opts) do
      {:ok, body, conn} = read_body(conn)
      send_resp(conn, 200, body)
    end

    # Answers with a small async `send_resp/4` without reading the request body.
    defp route(%{method: "POST", request_path: "/early"} = conn, _opts) do
      send_resp(conn, 201, "early")
    end

    defp route(%{request_path: "/chunks"} = conn, _opts) do
      conn = send_chunked(conn, 200)
      {:ok, conn} = chunk(conn, "aa")
      {:ok, conn} = chunk(conn, "bbb")
      conn
    end

    defp route(%{request_path: "/file"} = conn, opts) do
      send_file(conn, 200, opts[:file], 0, 16)
    end

    defp route(%{request_path: "/raise"} = conn, _opts) do
      _ = conn
      raise "boom"
    end

    defp route(%{request_path: "/bad"} = conn, _opts) do
      _ = conn
      raise Plug.BadRequestError
    end

    defp route(%{request_path: "/hold"} = conn, opts) do
      send(opts[:test], {:hold, self()})

      receive do
        :go -> send_resp(conn, 200, "x")
      after
        2_000 -> send_resp(conn, 500, "late")
      end
    end

    # Headers and a chunk, then a raise. The response has started, so
    # the stream is reset; the span must still be `:exception`.
    defp route(%{request_path: "/chunk_raise"} = conn, _opts) do
      conn = send_chunked(conn, 200)
      {:ok, conn} = chunk(conn, "hi")
      _ = conn
      raise "after chunk"
    end

    # One DATA frame fits in a tiny stream window. The test then makes
    # the rest of that same job fail with `{:error, :closed}`.
    defp route(%{request_path: "/partial_closed"} = conn, opts) do
      {MuroPlug.H2.Adapter, payload} = conn.adapter
      send(opts[:test], {:partial, payload.session})
      send_resp(conn, 200, String.duplicate("z", 64))
    end

    # A prefix of the body, then wait. The caller kills or closes the
    # stream and the span must report those written octets.
    defp route(%{request_path: "/drip"} = conn, opts) do
      conn = send_chunked(conn, 200)
      {:ok, conn} = chunk(conn, "partial")
      send(opts[:test], {:drip, self()})

      receive do
        :go ->
          {:ok, conn} = chunk(conn, "done")
          conn
      after
        2_000 -> conn
      end
    end

    defp route(conn, _opts), do: send_resp(conn, 200, "ok")
  end

  setup do
    parent = self()
    id = "muro-plug-tel-#{System.unique_integer([:positive])}"

    :ok =
      :telemetry.attach_many(
        id,
        @events,
        fn event, meas, meta, _ -> send(parent, {:tel, event, meas, meta}) end,
        nil
      )

    on_exit(fn -> :telemetry.detach(id) end)
    :ok
  end

  test "a second end for the same span is ignored" do
    parent = self()
    id = "muro-plug-once-#{System.unique_integer([:positive])}"

    :ok =
      :telemetry.attach(
        id,
        [:muro_plug, :request, :stop],
        fn _event, meas, meta, _ ->
          if meta[:plug] == {__MODULE__, []}, do: send(parent, {:once, meas, meta})
        end,
        nil
      )

    on_exit(fn -> :telemetry.detach(id) end)

    span =
      Telemetry.start_span(:request, %{monotonic_time: 10}, %{
        plug: {__MODULE__, []},
        http_version: :"HTTP/1.1"
      })

    :ok = Telemetry.stop_span(span, %{req_body_bytes: 1, resp_body_bytes: 2}, %{status: 200})
    :ok = Telemetry.stop_span(span, %{req_body_bytes: 9, resp_body_bytes: 9}, %{status: 500})

    assert_receive {:once, meas, meta}
    assert meas.req_body_bytes == 1
    assert meas.resp_body_bytes == 2
    assert meas.duration == meas.monotonic_time - 10
    assert meta.status == 200
    refute_receive {:once, _, _}, 50
  end

  test "ending many spans on one process does not grow the process dictionary" do
    before = Enum.sort(Process.get())

    for _ <- 1..200 do
      span = Telemetry.start_span(:request, %{monotonic_time: 1}, %{})
      assert Process.get({Telemetry, :open, span.context}) == true
      :ok = Telemetry.stop_span(span, %{}, %{status: 204})
      assert Process.get({Telemetry, :open, span.context}) == nil
    end

    assert Enum.sort(Process.get()) == before

    # An HTTP/2 session has one open entry per stream, not one for
    # the connection.
    first = Telemetry.start_span(:request, %{}, %{})
    second = Telemetry.start_span(:websocket, %{}, %{})
    assert Process.get({Telemetry, :open, first.context}) == true
    assert Process.get({Telemetry, :open, second.context}) == true

    :ok = Telemetry.span_exception(second, :error, :boom, [])
    assert Process.get({Telemetry, :open, second.context}) == nil
    assert Process.get({Telemetry, :open, first.context}) == true

    :ok = Telemetry.stop_span(first, %{}, %{status: 200})
    :ok = Telemetry.stop_span(first, %{}, %{status: 500})
    assert Process.get({Telemetry, :open, first.context}) == nil
    assert Enum.sort(Process.get()) == before
  end

  test "Shutdown.pending? sees an ancestor :shutdown exit and ignores others" do
    parent = self()
    other = spawn(fn -> :ok end)

    # Stay up for both checks. One receive would exit before the second.
    pid =
      spawn(fn ->
        Process.put(:"$ancestors", [parent])
        send(parent, :ready)

        loop = fn loop ->
          receive do
            :check ->
              send(parent, {:pending, Shutdown.pending?()})
              loop.(loop)

            :stop ->
              :ok
          end
        end

        loop.(loop)
      end)

    assert_receive :ready
    refute Shutdown.pending?()

    send(pid, {:EXIT, other, :shutdown})
    send(pid, :check)
    assert_receive {:pending, false}

    send(pid, {:EXIT, parent, :shutdown})
    send(pid, :check)
    assert_receive {:pending, true}
    send(pid, :stop)
  end

  describe "HTTP/1.1" do
    test "keep-alive emits one span per request" do
      port = serve(App)
      filter = plug_filter(App)
      s = connect(port)
      :ok = :gen_tcp.send(s, "GET / HTTP/1.1\r\nHost: h\r\n\r\n")
      assert {:ok, first, ""} = read(s)
      assert first.body == "ok"
      :ok = :gen_tcp.send(s, "GET /again HTTP/1.1\r\nHost: h\r\n\r\n")
      assert {:ok, second, ""} = read(s)
      assert second.body == "ok"

      [a, b] = [pair!(await_events(filter, 2)), pair!(await_events(filter, 2))]
      assert a.stop.status == 200
      assert a.stop.conn.status == 200
      assert a.stop.http_version == :"HTTP/1.1"
      assert a.stop_meas.req_body_bytes == 0
      assert a.stop_meas.resp_body_bytes == 2
      refute Map.has_key?(a.stop, :error)
      assert b.stop.conn.request_path == "/again"
      assert a.start.telemetry_span_context != b.start.telemetry_span_context
      quiet(filter)
    end

    test "HTTP/1.0 is tagged on the span" do
      port = serve(App)
      s = connect(port)
      :ok = :gen_tcp.send(s, "GET /old HTTP/1.0\r\n\r\n")
      assert {:ok, %{version: "HTTP/1.0", body: "ok"}, _} = read(s)
      %{stop: stop} = pair!(await_events(plug_filter(App), 2))
      assert stop.http_version == :"HTTP/1.0"
      assert stop.status == 200
    end

    test "a chunked response counts payload octets, not chunk framing" do
      port = serve(App)
      r = request(port, "GET /stream HTTP/1.1\r\nHost: h\r\n\r\n")
      assert r.body == "abcd"
      %{stop_meas: meas} = pair!(await_events(plug_filter(App), 2))
      assert meas.resp_body_bytes == 4
      assert meas.req_body_bytes == 0
    end

    test "send_file counts the bytes sent" do
      path = briefly("muro-plug-file", String.duplicate("z", 20))
      port = serve({App, file: path})
      r = request(port, "GET /file HTTP/1.1\r\nHost: h\r\n\r\n")
      assert r.body == String.duplicate("z", 20)
      %{stop_meas: meas, stop: stop} = pair!(await_events(plug_filter(App), 2))
      assert meas.resp_body_bytes == 20
      assert stop.status == 200
    end

    test "a streamed request body counts the octets read" do
      body = String.duplicate("q", 100)
      port = serve(App, body_limit: 8)
      s = connect(port)

      :ok =
        :gen_tcp.send(
          s,
          "POST /echo HTTP/1.1\r\nHost: h\r\nContent-Length: 100\r\n\r\n" <> body
        )

      assert {:ok, %{status: 200, body: ^body}, ""} = read(s)
      %{stop_meas: meas} = pair!(await_events(plug_filter(App), 2))
      assert meas.req_body_bytes == 100
      assert meas.resp_body_bytes == 100
    end

    test "a Plug that raises, exits, or throws ends the span with :exception" do
      port = serve(App)
      filter = plug_filter(App)

      for {path, kind, reason} <- [
            {"/raise", :error, %RuntimeError{message: "boom"}},
            {"/exit", :exit, :bye},
            {"/throw", :throw, :nope}
          ] do
        r = request(port, "GET #{path} HTTP/1.1\r\nHost: h\r\nConnection: close\r\n\r\n")
        assert r.status == 500
        events = await_events(filter, 2)
        assert [{[:muro_plug, :request, :start], start_meas, start_meta}, exception] = events
        assert {[:muro_plug, :request, :exception], meas, meta} = exception
        assert meta.telemetry_span_context == start_meta.telemetry_span_context
        assert meta.kind == kind
        assert meta.exception == reason
        assert is_list(meta.stacktrace)
        assert meas.duration == meas.monotonic_time - start_meas.monotonic_time
        refute Map.has_key?(meas, :req_body_bytes)
      end

      quiet(filter)
    end

    test "a client that disconnects mid-request ends the span with :closed" do
      port = serve({App, test: self()}, body_limit: 8)
      s = connect(port)
      :ok = :gen_tcp.send(s, "POST /pull HTTP/1.1\r\nHost: h\r\nContent-Length: 100\r\n\r\n")
      assert_receive :pulling
      :gen_tcp.close(s)
      assert_receive {:pull_error, :closed}
      %{stop: stop} = pair!(await_events(plug_filter(App), 2))
      assert stop.error == :closed
      quiet(plug_filter(App))
    end

    test "protocol rejections end the span with {:protocol, status}" do
      port = serve({App, test: self()}, max_body: 100)
      filter = plug_filter(App)

      samples = [
        {"GET/HTTP/1.1\r\nHost: h\r\n\r\n", 400},
        {"POST / HTTP/1.1\r\nHost: h\r\nContent-Length: 101\r\n\r\n", 413},
        {"GET /" <> String.duplicate("a", 17_000), 414},
        {"GET / HTTP/1.1\r\nHost: h\r\nX-Big: " <> String.duplicate("b", 17_000) <> "\r\n\r\n",
         431}
      ]

      for {req, status} <- samples do
        r = request(port, req)
        assert r.status == status
        refute_receive {:called, _}, 20
        %{stop: stop, stop_meas: meas} = pair!(await_events(filter, 2))
        assert stop.status == status
        assert stop.error == {:protocol, status}
        assert meas.req_body_bytes == 0
        assert meas.resp_body_bytes == 0
        assert stop.http_version == :"HTTP/1.1"
      end

      quiet(filter)
    end

    test "a read timeout ends the open request span with :timeout" do
      port = serve(App, idle_timeout: 200)
      s = connect(port)
      :ok = :gen_tcp.send(s, "GET /partial HTTP/1.1\r\nHost: h\r\n")
      %{stop: stop, stop_meas: meas} = pair!(await_events(plug_filter(App), 2, 2_000))
      assert stop.error == :timeout
      assert meas.duration > 0
      assert closed?(s, 1_000)
    end
  end

  describe "HTTP/2" do
    test "a request span carries the version, the conn, and body sizes" do
      path = briefly("muro-plug-h2", String.duplicate("f", 16))
      port = serve({H2App, file: path})
      filter = plug_filter(H2App)
      c = MintClient.connect(port)

      {c, ref} = MintClient.request(c, "POST", "/echo", [], "xyz")
      {_c, r} = MintClient.await(c, ref)
      assert r.body == "xyz"
      %{stop: stop, stop_meas: meas} = pair!(await_events(filter, 2))
      assert stop.http_version == :"HTTP/2"
      assert stop.status == 200
      assert stop.conn.status == 200
      assert meas.req_body_bytes == 3
      assert meas.resp_body_bytes == 3

      c = MintClient.connect(port)
      {c, ref} = MintClient.request(c, "GET", "/chunks", [], nil)
      {_c, r} = MintClient.await(c, ref)
      assert r.body == "aabbb"
      %{stop_meas: meas} = pair!(await_events(filter, 2))
      assert meas.resp_body_bytes == 5
      assert meas.req_body_bytes == 0

      c = MintClient.connect(port)
      {c, ref} = MintClient.request(c, "GET", "/file", [], nil)
      {_c, r} = MintClient.await(c, ref)
      assert r.body == String.duplicate("f", 16)
      %{stop_meas: meas} = pair!(await_events(filter, 2))
      assert meas.resp_body_bytes == 16
      quiet(filter)
    end

    test "CONNECT is a protocol span and does not call the Plug" do
      port = serve({H2App, test: self()})
      c = H2Raw.connect(port)
      fields = [{":method", "CONNECT"}, {":authority", "example.test:443"}]
      c = H2Raw.headers(c, 1, fields, end_stream: true)
      assert {:ok, %{status: 501}, _} = H2Raw.response(c, 1)
      refute_receive {:h2, _}, 50
      %{stop: stop, stop_meas: meas} = pair!(await_events(plug_filter(H2App), 2))
      assert stop.http_version == :"HTTP/2"
      assert stop.status == 501
      assert stop.error == {:protocol, 501}
      refute Map.has_key?(stop, :conn)
      assert meas.req_body_bytes == 0
      assert meas.resp_body_bytes == 0
    end

    test "a raising Plug and Plug.BadRequestError are :exception only" do
      port = serve(H2App)
      filter = plug_filter(H2App)

      c = MintClient.connect(port)
      {c, ref} = MintClient.request(c, "GET", "/raise", [], nil)
      {_c, r} = MintClient.await(c, ref)
      assert r.status == 500

      assert [
               {[:muro_plug, :request, :start], _start_meas, start_meta},
               {[:muro_plug, :request, :exception], _meas, meta}
             ] = await_events(filter, 2)

      assert meta.kind == :error
      assert %RuntimeError{message: "boom"} = meta.exception
      assert meta.telemetry_span_context == start_meta.telemetry_span_context
      assert meta.http_version == :"HTTP/2"

      c = MintClient.connect(port)
      {c, ref} = MintClient.request(c, "GET", "/bad", [], nil)
      {_c, r} = MintClient.await(c, ref)
      assert r.status == 400

      assert [
               {[:muro_plug, :request, :start], _, _},
               {[:muro_plug, :request, :exception], _, bad}
             ] = await_events(filter, 2)

      assert bad.kind == :error
      assert %Plug.BadRequestError{} = bad.exception
      quiet(filter)
    end

    test "closing the connection ends an in-flight stream with :closed" do
      port = serve({H2App, test: self()})
      c = MintClient.connect(port)
      {c, _ref} = MintClient.request(c, "GET", "/hold", [], nil)
      assert_receive {:hold, _worker}
      MintClient.close(c)
      %{stop: stop} = pair!(await_events(plug_filter(H2App), 2))
      assert stop.http_version == :"HTTP/2"
      assert stop.error == :closed
      quiet(plug_filter(H2App))
    end

    test "a Plug that raises after headers and a chunk ends with :exception" do
      port = serve(H2App)
      filter = plug_filter(H2App)
      c = MintClient.connect(port)
      {_c, _ref} = MintClient.request(c, "GET", "/chunk_raise", [], nil)

      assert [
               {[:muro_plug, :request, :start], _start_meas, start_meta},
               {[:muro_plug, :request, :exception], meas, meta}
             ] = await_events(filter, 2)

      assert meta.kind == :error
      assert %RuntimeError{message: "after chunk"} = meta.exception
      assert meta.telemetry_span_context == start_meta.telemetry_span_context
      assert meta.http_version == :"HTTP/2"
      assert meas.req_body_bytes == 0
      assert meas.resp_body_bytes == 2
      quiet(filter)
    end

    test "a small async send_resp on a POST with an open request body reports status and bytes" do
      port = serve({H2App, test: self()})
      filter = plug_filter(H2App)

      # Fast path: default window, HEADERS+DATA and worker_done's RST_STREAM
      # flush together when drain_batch picks up :span_stop.
      c = H2Raw.connect(port)
      c = H2Raw.headers(c, 1, H2Raw.get_fields("/early", [], method: "POST"), end_stream: false)
      assert_receive {:h2, _worker}, 2_000
      assert {:ok, %{status: 201, body: "early"}, c} = H2Raw.response(c, 1)

      assert {{:rst_stream, 0, 1, <<0::32>>}, _c} =
               H2Raw.await(c, &match?({:rst_stream, _, 1, _}, &1))

      %{stop: stop, stop_meas: meas} = pair!(await_events(filter, 2))
      assert stop.http_version == :"HTTP/2"
      assert stop.status == 201
      assert stop.conn.status == 201
      refute Map.has_key?(stop, :error)
      assert meas.req_body_bytes == 0
      assert meas.resp_body_bytes == 5

      # Deferred path: small stream window parks the async body so worker_done
      # runs first, then WINDOW_UPDATE finishes the DATA and queues RST_STREAM
      # NO_ERROR in the same flush as the async reply.
      c = H2Raw.connect(port, settings: [{4, 2}])
      c = %{c | auto_window: false}
      c = H2Raw.headers(c, 1, H2Raw.get_fields("/early", [], method: "POST"), end_stream: false)
      assert_receive {:h2, worker}, 2_000
      mon = Process.monitor(worker)
      assert_receive {:DOWN, ^mon, :process, ^worker, reason}, 2_000
      assert reason in [:normal, :noproc]
      {part, c} = await_h2_data(c)
      assert part == "ea"
      # Round-trip a PING so :span_stop (queued before :DOWN) has been applied.
      :ok = H2Raw.ping(c, "12345678")
      assert {{:ping, 1, 0, "12345678"}, c} = H2Raw.await(c, &match?({:ping, 1, 0, _}, &1))

      :ok = H2Raw.window_update(c, 1, 100)
      {rest, c} = await_h2_data(c)
      assert rest == "rly"

      assert {{:rst_stream, 0, 1, <<0::32>>}, _c} =
               H2Raw.await(c, &match?({:rst_stream, _, 1, _}, &1))

      %{stop: stop2, stop_meas: meas2} = pair!(await_events(filter, 2))
      assert stop2.http_version == :"HTTP/2"
      assert stop2.status == 201
      assert stop2.conn.status == 201
      refute Map.has_key?(stop2, :error)
      assert meas2.req_body_bytes == 0
      assert meas2.resp_body_bytes == 5
      quiet(filter)
    end

    test "a failed deferred async send resets the stream so idle timeout closes the connection" do
      port = serve({H2App, test: self()}, idle_timeout: 120)
      filter = plug_filter(H2App)
      c = H2Raw.connect(port, settings: [{4, 8}])
      c = %{c | auto_window: false}
      c = H2Raw.headers(c, 1, H2Raw.get_fields("/partial_closed"), end_stream: true)
      assert_receive {:h2, worker}, 2_000
      mon = Process.monitor(worker)
      assert_receive {:partial, session}, 2_000
      assert_receive {:DOWN, ^mon, :process, ^worker, reason}, 2_000
      assert reason in [:normal, :noproc]
      {payload, c} = await_h2_data(c)
      written = byte_size(payload)
      assert written == 8
      # Round-trip a PING so the session has applied the worker's exit
      # before the state is rewritten.
      :ok = H2Raw.ping(c, "12345678")
      assert {{:ping, 1, 0, "12345678"}, c} = H2Raw.await(c, &match?({:ping, 1, 0, _}, &1))

      :sys.replace_state(session, fn {socket, %{conn: conn} = s} ->
        stream = Map.fetch!(conn.streams, 1)
        true = stream.worker_done
        streams = Map.put(conn.streams, 1, %{stream | st: :ssHalfClosedLocal})
        {socket, %{s | conn: %{conn | streams: streams}}}
      end)

      :ok = H2Raw.window_update(c, 1, 1_000)

      assert {{:rst_stream, 0, 1, <<2::32>>}, c} =
               H2Raw.await(c, &match?({:rst_stream, _, 1, _}, &1))

      %{stop: stop, stop_meas: meas} = pair!(await_events(filter, 2))
      assert stop.status == 200
      refute Map.has_key?(stop, :error)
      assert meas.resp_body_bytes == written

      assert {:closed, frames, _c} = H2Raw.drain(c, [], 2_000)
      assert H2Raw.goaway_code(frames) == 0
      quiet(filter)
    end

    test "a partial DATA write followed by {:error, :closed} reports the octets written" do
      port = serve({H2App, test: self()})
      filter = plug_filter(H2App)
      # Stream window smaller than the body, so the first flush writes
      # one DATA frame and leaves the rest of that job queued.
      c = H2Raw.connect(port, settings: [{4, 8}])
      c = %{c | auto_window: false}
      c = H2Raw.headers(c, 1, H2Raw.get_fields("/partial_closed"), end_stream: true)
      assert_receive {:partial, session}, 2_000
      {payload, c} = await_h2_data(c)
      written = byte_size(payload)
      assert written < 64
      assert written > 0

      # The session is idle in its loop: the worker is blocked on the
      # rest of the job. Half-closed local still accepts WINDOW_UPDATE
      # and rejects another DATA send, so `fail_job/3` answers
      # `{:error, :closed}` without cancelling the worker.
      :sys.replace_state(session, fn {socket, %{conn: conn} = s} ->
        streams = Map.update!(conn.streams, 1, &%{&1 | st: :ssHalfClosedLocal})
        {socket, %{s | conn: %{conn | streams: streams}}}
      end)

      :ok = H2Raw.window_update(c, 1, 1_000)
      %{stop: stop, stop_meas: meas} = pair!(await_events(filter, 2))
      assert stop.status == 200
      refute Map.has_key?(stop, :error)
      assert meas.resp_body_bytes == written
      quiet(filter)
    end

    test "a stream closed after a partial body reports the bytes written" do
      port = serve({H2App, test: self()})
      filter = plug_filter(H2App)
      written = byte_size("partial")

      # The worker is killed while the span is still open: `exit_ending`.
      c = MintClient.connect(port)
      {_c, _ref} = MintClient.request(c, "GET", "/drip", [], nil)
      assert_receive {:drip, worker}, 2_000
      Process.exit(worker, {:shutdown, :closed})
      %{stop: killed, stop_meas: killed_meas} = pair!(await_events(filter, 2))
      assert killed.error == :closed
      assert killed_meas.resp_body_bytes == written

      # The connection drops with the stream still open: `close_open_spans`.
      c = MintClient.connect(port)
      {c, _ref} = MintClient.request(c, "GET", "/drip", [], nil)
      assert_receive {:drip, _worker}, 2_000
      MintClient.close(c)
      %{stop: closed, stop_meas: closed_meas} = pair!(await_events(filter, 2))
      assert closed.http_version == :"HTTP/2"
      assert closed.error == :closed
      assert closed_meas.resp_body_bytes == written
      quiet(filter)
    end
  end

  describe "WebSocket" do
    test "the upgrade stops the request span and counts frames on the socket span" do
      port = serve(WsApp)
      filter = fn meta -> match?({WsApp, _}, meta[:plug]) or meta[:websock] == Sock end
      {s, resp, _} = MuroPlug.WSClient.connect(port, :ws)
      assert resp.status == 101
      :ok = MuroPlug.WSClient.send_frame(s, :text, "hi")
      assert {:text, "hi", _} = MuroPlug.WSClient.next(s)
      :ok = MuroPlug.WSClient.send_frame(s, :close, <<1000::16>>)
      assert {1000, ""} = MuroPlug.WSClient.close_frame(s)

      assert [
               {[:muro_plug, :request, :start], req_start, req_meta},
               {[:muro_plug, :request, :stop], req_stop, stop_meta},
               {[:muro_plug, :websocket, :start], ws_start, ws_meta},
               {[:muro_plug, :websocket, :stop], ws_stop, ws_stop_meta}
             ] = await_events(filter, 4)

      assert stop_meta.status == 101
      assert req_stop.resp_body_bytes == 0
      assert req_stop.duration == req_stop.monotonic_time - req_start.monotonic_time
      assert ws_start.compress == false
      assert ws_meta.websock == Sock
      assert ws_meta.origin_telemetry_span_context == req_meta.telemetry_span_context
      assert is_reference(ws_meta.connection_telemetry_span_context)
      assert ws_stop.recv_text_frame_count == 1
      assert ws_stop.recv_text_frame_bytes == 2
      assert ws_stop.send_text_frame_count == 1
      assert ws_stop.send_text_frame_bytes == 2
      assert ws_stop.recv_connection_close_frame_count == 1
      assert ws_stop.recv_connection_close_frame_bytes == 2
      assert ws_stop.send_connection_close_frame_count == 1
      assert ws_stop.send_connection_close_frame_bytes == 2
      assert ws_stop.recv_binary_frame_count == 0
      assert ws_stop.send_ping_frame_count == 0
      refute Map.has_key?(ws_stop_meta, :error)
      assert ws_stop.duration == ws_stop.monotonic_time - ws_start.monotonic_time
      quiet(filter)
    end

    test "a failed data-frame write is absent from the socket span" do
      filter = fn meta -> meta[:websock] == FailSock end
      socket = dead_socket()

      for msg <- [:push, :stop] do
        conn =
          FailSock
          |> MuroPlug.WebSocket.Connection.new([])
          |> Map.put(
            :span,
            Telemetry.start_span(:websocket, %{compress: false}, %{websock: FailSock})
          )

        assert {:close, _conn} = MuroPlug.WebSocket.Connection.handle_info(msg, socket, conn)

        assert [
                 {[:muro_plug, :websocket, :start], _, _},
                 {[:muro_plug, :websocket, :stop], meas, meta}
               ] = await_events(filter, 2)

        assert meta.error == {:error, :closed}
        assert meas.send_text_frame_count == 0
        assert meas.send_text_frame_bytes == 0
        assert meas.send_connection_close_frame_count == 0
        assert meas.send_connection_close_frame_bytes == 0
      end

      quiet(filter)
    end

    test "a raising WebSock callback ends the socket span with :exception" do
      port = serve(WsApp)
      filter = fn meta -> match?({WsApp, _}, meta[:plug]) or meta[:websock] == Sock end
      {s, _resp, _} = MuroPlug.WSClient.connect(port, :ws)
      :ok = MuroPlug.WSClient.send_frame(s, :text, "crash")
      assert {1011, ""} = MuroPlug.WSClient.close_frame(s)

      assert [
               {[:muro_plug, :request, :start], _, _},
               {[:muro_plug, :request, :stop], _, stop_meta},
               {[:muro_plug, :websocket, :start], start_meas, start_meta},
               {[:muro_plug, :websocket, :exception], meas, meta}
             ] = await_events(filter, 4)

      assert stop_meta.status == 101
      assert meta.kind == :error
      assert meta.websock == Sock
      assert %RuntimeError{message: "ws boom"} = meta.exception
      assert meta.telemetry_span_context == start_meta.telemetry_span_context
      assert meas.duration == meas.monotonic_time - start_meas.monotonic_time
      refute Map.has_key?(meas, :recv_text_frame_count)
      quiet(filter)
    end
  end

  defp plug_filter(mod) do
    fn meta -> match?({^mod, _}, meta[:plug]) end
  end

  defp await_events(filter, n, timeout \\ 2_000) do
    deadline = System.monotonic_time(:millisecond) + timeout
    collect(filter, n, deadline, [])
  end

  defp collect(_filter, 0, _deadline, acc), do: Enum.reverse(acc)

  defp collect(filter, n, deadline, acc) do
    wait = max(deadline - System.monotonic_time(:millisecond), 0)

    receive do
      {:tel, event, meas, meta} ->
        if filter.(meta) do
          collect(filter, n - 1, deadline, [{event, meas, meta} | acc])
        else
          collect(filter, n, deadline, acc)
        end
    after
      wait ->
        flunk("timed out waiting for #{n} more events, have #{inspect(Enum.reverse(acc))}")
    end
  end

  defp quiet(filter, wait \\ 80) do
    receive do
      {:tel, event, _meas, meta} ->
        if filter.(meta), do: flunk("unexpected #{inspect(event)}"), else: quiet(filter, wait)
    after
      wait -> :ok
    end
  end

  defp pair!(events) do
    assert [
             {[:muro_plug, :request, :start], start_meas, start_meta},
             {[:muro_plug, :request, :stop], stop_meas, stop_meta}
           ] = events

    assert start_meta.telemetry_span_context == stop_meta.telemetry_span_context
    assert is_reference(start_meta.connection_telemetry_span_context)
    assert start_meta.plug == stop_meta.plug
    assert start_meta.http_version == stop_meta.http_version
    assert is_integer(start_meas.monotonic_time)
    assert stop_meas.duration == stop_meas.monotonic_time - start_meas.monotonic_time
    assert stop_meas.duration >= 0

    %{
      start: start_meta,
      start_meas: start_meas,
      stop: stop_meta,
      stop_meas: stop_meas
    }
  end

  defp await_h2_data(c) do
    case H2Raw.next(c, 2_000) do
      {{:data, _flags, 1, payload}, c} ->
        {payload, c}

      {{_type, _flags, _sid, _payload}, c} ->
        await_h2_data(c)

      {other, _c} ->
        flunk("expected a DATA frame, got #{inspect(other)}")
    end
  end

  defp dead_socket do
    %ThousandIsland.Socket{
      socket: :closed,
      transport_module: DeadSend,
      read_timeout: 0,
      handshake_timeout: 0,
      silent_terminate_on_error: true,
      peername: {{127, 0, 0, 1}, 1},
      span: %ThousandIsland.Telemetry{
        span_name: :connection,
        telemetry_span_context: make_ref(),
        start_time: System.monotonic_time(),
        start_metadata: %{},
        handler: MuroPlug.Handler,
        span_metadata: %{}
      }
    }
  end

  defp briefly(prefix, contents) do
    path =
      Path.join(
        System.tmp_dir!(),
        prefix <> "-" <> Integer.to_string(System.unique_integer([:positive]))
      )

    File.write!(path, contents)
    on_exit(fn -> File.rm(path) end)
    path
  end
end
