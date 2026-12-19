defmodule MuroPlug.H2ConformanceTest do
  @moduledoc """
  Regressions for what h2spec 2.6.0 found (`scripts/h2spec.sh`): each test
  is one of its cases, run as a repeatable ExUnit test. The linger before
  a close (h2spec 3.8.1 and 7.1) is covered by `scripts/h2spec.sh` only: a
  TCP reset cannot be provoked reliably from an Erlang client.
  """
  use ExUnit.Case, async: true

  import MuroPlug.TestClient, only: [serve: 2, connect: 1, read: 1]

  alias MuroPlug.{H2App, TestCert}
  alias MuroPlug.H2Raw, as: R

  @moduletag :capture_log

  @stream_closed 5
  @protocol_error 1

  setup do
    {:ok,
     port: serve({H2App, test: self()}, []),
     tls: serve({H2App, test: self()}, TestCert.server_options())}
  end

  # HEADERS (no END_STREAM, so the Plug waits for a body), RST_STREAM and
  # then `frame`, in one write: the connection handles all three before
  # its stream table is cleaned up.
  defp batch(c, frame) do
    {block, enc} =
      HPAX.encode(Enum.map(R.get_fields("/echo"), fn {n, v} -> {:store, n, v} end), c.enc)

    :ok =
      R.tx(c, [
        R.frame(:headers, 4, 1, block),
        R.frame(:rst_stream, 0, 1, <<8::32>>),
        frame.(enc)
      ])

    %{c | enc: enc}
  end

  defp data_frame(_enc), do: R.frame(:data, 1, 1, "test")

  defp headers_frame(enc) do
    {block, _} =
      HPAX.encode(Enum.map(R.get_fields("/echo"), fn {n, v} -> {:store, n, v} end), enc)

    R.frame(:headers, 5, 1, block)
  end

  describe "a frame on a stream the peer reset (RFC 9113 5.1, closed)" do
    test "DATA in the same write as the RST_STREAM is a STREAM_CLOSED stream error", %{port: port} do
      c = port |> R.connect() |> batch(&data_frame/1)
      assert {:rst, @stream_closed, _} = R.response(c, 1)
    end

    test "HEADERS in the same write as the RST_STREAM is a STREAM_CLOSED error", %{port: port} do
      c = port |> R.connect() |> batch(&headers_frame/1)
      # A stream error or a connection error: RFC 9113 5.1 allows both.
      assert {kind, @stream_closed, _} = R.response(c, 1)
      assert kind in [:rst, :goaway]
    end

    test "DATA after the stream left the table is a STREAM_CLOSED stream error", %{port: port} do
      c = R.connect(port)
      c = R.headers(c, 1, R.get_fields("/echo"))
      :ok = R.rst_stream(c, 1, 8)
      Process.sleep(50)
      :ok = R.data(c, 1, "test", true)
      assert {:rst, @stream_closed, _} = R.response(c, 1)
    end

    test "the same over TLS", %{tls: port} do
      c = port |> R.connect(tls: []) |> batch(&data_frame/1)
      assert {:rst, @stream_closed, _} = R.response(c, 1)
    end

    test "the connection is still usable afterwards", %{port: port} do
      c = port |> R.connect() |> batch(&data_frame/1)
      assert {:rst, @stream_closed, c} = R.response(c, 1)
      c = R.headers(c, 3, R.get_fields("/hello"), end_stream: true)
      assert {:ok, %{body: "hello"}, _} = R.response(c, 3)
    end

    test "a stream the server reset itself stays quiet on late frames", %{port: port} do
      # A bad field makes the server reset stream 1; the DATA the client
      # had already sent behind it is dropped without a second RST_STREAM.
      c = R.connect(port)
      c = R.headers(c, 1, R.get_fields("/echo", [{"X-Up", "1"}]))
      assert {:rst, @protocol_error, c} = R.response(c, 1)
      :ok = R.data(c, 1, "late", true)
      :ok = R.ping(c, "12345678")
      assert {{:ping, 1, 0, "12345678"}, _} = R.await(c, &match?({:ping, _, _, _}, &1))
    end
  end

  describe "an invalid connection preface on a plain port (RFC 9113 3.4)" do
    test "a first line that is not an HTTP/1 request line is a PROTOCOL_ERROR GOAWAY", %{
      port: port
    } do
      s = connect(port)
      :ok = :gen_tcp.send(s, "INVALID CONNECTION PREFACE\r\n\r\n")
      c = %R{sock: {:tcp, s}, enc: HPAX.new(4096), dec: HPAX.new(4096)}
      {_, frames, _} = R.drain(c)
      assert R.goaway_code(frames) == @protocol_error
    end

    test "a preface that goes wrong after PRI is a PROTOCOL_ERROR GOAWAY", %{port: port} do
      s = connect(port)
      :ok = :gen_tcp.send(s, "PRI * HTTP/2.0\r\n\r\nXX\r\n\r\n")
      c = %R{sock: {:tcp, s}, enc: HPAX.new(4096), dec: HPAX.new(4096)}
      {_, frames, _} = R.drain(c)
      assert R.goaway_code(frames) == @protocol_error
    end

    test "the first read decides: a line split before its end is HTTP/1.1", %{port: port} do
      s = connect(port)
      :ok = :gen_tcp.send(s, "INVALID CONNECTION")
      Process.sleep(30)
      :ok = :gen_tcp.send(s, " PREFACE\r\n\r\n")
      assert {:ok, %{status: 400}, _} = read(s)
    end

    test "a malformed HTTP/1.x request line is still the book's 400", %{port: port} do
      s = connect(port)
      :ok = :gen_tcp.send(s, "GET/HTTP/1.1\r\nHost: h\r\n\r\n")
      assert {:ok, %{status: 400}, _} = read(s)
    end

    test "an HTTP/1.0 request is still served", %{port: port} do
      s = connect(port)
      :ok = :gen_tcp.send(s, "GET /hello HTTP/1.0\r\n\r\n")
      assert {:ok, %{status: 200, body: "hello"}, _} = read(s)
    end

    test "with http2: false the same bytes are the book's 400" do
      port = serve({H2App, test: self()}, http2: false)
      s = connect(port)
      :ok = :gen_tcp.send(s, "INVALID CONNECTION PREFACE\r\n\r\n")
      assert {:ok, %{status: 400}, _} = read(s)
    end
  end

  describe "cleartext h2c opening timeout and peer close (clearOpen)" do
    defp attach_request_telemetry(plug) do
      parent = self()
      id = "muro-plug-h2c-open-#{System.unique_integer([:positive])}"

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

    test "stalled PRI * HTTP/2.0\\r\\n (idle on :polH2Only) answers SETTINGS + GOAWAY PROTOCOL_ERROR" do
      plug = {H2App, test: self(), tag: make_ref()}
      attach_request_telemetry(plug)
      port = serve(plug, idle_timeout: 150)

      for prefix <- [
            "PRI * HTTP/2.0\r\n",
            "PRI * HTTP/2.0\r\n\r\n",
            "PRI * HTTP/2.0\r\n\r\nSM"
          ] do
        s = connect(port)
        :ok = :gen_tcp.send(s, prefix)
        c = %R{sock: {:tcp, s}, enc: HPAX.new(4096), dec: HPAX.new(4096)}
        assert {:closed, frames, _} = R.drain(c, [], 2_000)
        :gen_tcp.close(s)
        assert [{:settings, 0, 0, _} | _] = frames
        assert R.goaway_code(frames) == @protocol_error
      end

      refute_receive {:tel, _, _, _}, 50
    end

    test "stalled prefix split across writes transitions to :polH2Only and answers GOAWAY PROTOCOL_ERROR" do
      plug = {H2App, test: self(), tag: make_ref()}
      attach_request_telemetry(plug)
      port = serve(plug, idle_timeout: 150)

      s = connect(port)
      :ok = :gen_tcp.send(s, "PRI * ")
      Process.sleep(20)
      :ok = :gen_tcp.send(s, "HTTP/2.0\r\n")
      c = %R{sock: {:tcp, s}, enc: HPAX.new(4096), dec: HPAX.new(4096)}
      assert {:closed, frames, _} = R.drain(c, [], 2_000)
      :gen_tcp.close(s)
      assert [{:settings, 0, 0, _} | _] = frames
      assert R.goaway_code(frames) == @protocol_error
      refute_receive {:tel, _, _, _}, 50
    end

    test "stalled HTTP/1-compatible prefix (idle on :polShared) closes quietly as HTTP/1.1" do
      plug = {H2App, test: self(), tag: make_ref()}
      attach_request_telemetry(plug)
      port = serve(plug, idle_timeout: 150)

      s = connect(port)
      :ok = :gen_tcp.send(s, "PR")
      assert {:error, :closed} = :gen_tcp.recv(s, 0, 2_000)
      :gen_tcp.close(s)

      assert_receive {:tel, [:muro_plug, :request, :start], _, start_meta}, 2_000
      assert_receive {:tel, [:muro_plug, :request, :stop], stop_meas, stop_meta}, 2_000
      assert stop_meta.telemetry_span_context == start_meta.telemetry_span_context
      assert stop_meta.http_version == :"HTTP/1.1"
      assert stop_meta.error == :timeout
      assert stop_meas.duration > 0
      refute_receive {:tel, _, _, _}, 50
    end

    test "idle empty cleartext connection closes quietly with no request span" do
      plug = {H2App, test: self(), tag: make_ref()}
      attach_request_telemetry(plug)
      port = serve(plug, idle_timeout: 150)

      s = connect(port)
      assert {:error, :closed} = :gen_tcp.recv(s, 0, 2_000)
      :gen_tcp.close(s)
      refute_receive {:tel, _, _, _}, 50
    end

    test "peer half-close on PRI * HTTP/2.0\\r\\n (:polH2Only) answers SETTINGS + GOAWAY PROTOCOL_ERROR" do
      plug = {H2App, test: self(), tag: make_ref()}
      attach_request_telemetry(plug)

      port =
        serve(plug,
          thousand_island_options: [transport_options: [exit_on_close: false]]
        )

      s = connect(port)
      :ok = :gen_tcp.send(s, "PRI * HTTP/2.0\r\n")
      :ok = :gen_tcp.shutdown(s, :write)
      c = %R{sock: {:tcp, s}, enc: HPAX.new(4096), dec: HPAX.new(4096)}
      assert {:closed, frames, _} = R.drain(c, [], 2_000)
      :gen_tcp.close(s)
      assert [{:settings, 0, 0, _} | _] = frames
      assert R.goaway_code(frames) == @protocol_error
      refute_receive {:tel, _, _, _}, 50
    end

    test "peer half-close on HTTP/1-compatible prefix (:polShared) closes quietly as HTTP/1.1" do
      plug = {H2App, test: self(), tag: make_ref()}
      attach_request_telemetry(plug)

      port =
        serve(plug,
          thousand_island_options: [transport_options: [exit_on_close: false]]
        )

      s = connect(port)
      :ok = :gen_tcp.send(s, "PR")
      :ok = :gen_tcp.shutdown(s, :write)
      assert {:error, :closed} = :gen_tcp.recv(s, 0, 2_000)
      :gen_tcp.close(s)

      assert_receive {:tel, [:muro_plug, :request, :start], _, start_meta}, 2_000
      assert_receive {:tel, [:muro_plug, :request, :stop], _, stop_meta}, 2_000
      assert stop_meta.telemetry_span_context == start_meta.telemetry_span_context
      assert stop_meta.http_version == :"HTTP/1.1"
      assert stop_meta.error == :closed
      refute_receive {:tel, _, _, _}, 50
    end

    test "peer close on default TCP transport distinguishes :polH2Only, :polShared, and empty" do
      plug = {H2App, test: self(), tag: make_ref()}
      attach_request_telemetry(plug)
      port = serve(plug, [])

      # Empty connection: no request span.
      s0 = connect(port)
      :ok = :gen_tcp.close(s0)
      refute_receive {:tel, _, _, _}, 50

      # :polH2Only prefix: closed as :openH2Err, no HTTP/1.1 request span.
      s1 = connect(port)
      :ok = :gen_tcp.send(s1, "PRI * HTTP/2.0\r\n")
      Process.sleep(20)
      :ok = :gen_tcp.close(s1)
      refute_receive {:tel, _, _, _}, 50

      # :polShared prefix: closed as :openHttp1 with :closed request span.
      s2 = connect(port)
      :ok = :gen_tcp.send(s2, "PR")
      Process.sleep(20)
      :ok = :gen_tcp.close(s2)

      assert_receive {:tel, [:muro_plug, :request, :start], _, start_meta}, 2_000
      assert_receive {:tel, [:muro_plug, :request, :stop], _, stop_meta}, 2_000
      assert stop_meta.telemetry_span_context == start_meta.telemetry_span_context
      assert stop_meta.http_version == :"HTTP/1.1"
      assert stop_meta.error == :closed
      refute_receive {:tel, _, _, _}, 50
    end
  end
end
