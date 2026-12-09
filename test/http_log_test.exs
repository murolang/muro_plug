defmodule MuroPlug.HTTPLogTest do
  @moduledoc """
  HTTP/1.1 cases that refute an `[error]` log line. `CaptureLog` sees the
  logs of every test running at the same time, and the async HTTP/2 tests
  raise on purpose, so these run in their own `async: false` module.
  """
  use ExUnit.Case, async: false

  import MuroPlug.TestClient

  alias MuroPlug.HTTPTest.App

  # A chunk of 20000 bytes puts the chunk tail past 16384, so the book
  # hands the body to the host to stream (status ok, reply span).
  @big 20_000
  @big_hex Integer.to_string(@big, 16)

  defp streamed_chunked(port, after_first) do
    s = connect(port)

    :ok =
      :gen_tcp.send(
        s,
        "POST /size HTTP/1.1\r\nHost: h\r\nTransfer-Encoding: chunked\r\n\r\n" <>
          @big_hex <> "\r\n" <> String.duplicate("a", @big)
      )

    Process.sleep(50)
    :ok = :gen_tcp.send(s, after_first)
    s
  end

  setup do
    {:ok, port: serve(App, max_body: 1_000_000)}
  end

  test "a streamed chunked body with bad framing is the book's 400, then close", %{port: port} do
    s = streamed_chunked(port, "\r\nzz\r\nxx\r\n0\r\n\r\n")
    {r, log} = ExUnit.CaptureLog.with_log(fn -> read(s) end)
    assert {:ok, %{status: 400} = r, ""} = r
    assert header(r, "connection") == "close"
    assert closed?(s)
    refute log =~ "[error]"
  end

  test "a streamed chunked total past max_body is the book's 413, then close" do
    port = serve(App, max_body: 30_000)
    s = streamed_chunked(port, "\r\n" <> @big_hex <> "\r\n" <> String.duplicate("b", @big))
    {{:ok, r, ""}, log} = ExUnit.CaptureLog.with_log(fn -> read(s) end)
    assert r.status == 413
    assert header(r, "connection") == "close"
    assert closed?(s)
    refute log =~ "[error]"
  end

  test "send_file on a broken socket does not crash and the handler closes" do
    test = self()
    s = connect(serve({MuroPlug.HTTPTest.Tagged, {App, test}}))

    {_, log} =
      ExUnit.CaptureLog.with_log(fn ->
        :ok = :gen_tcp.send(s, "GET /file_broken HTTP/1.1\r\nHost: h\r\n\r\n")
        assert_receive {:file_broken, {:failed, _out}}, 2_000
        assert closed?(s)
      end)

    refute log =~ "MatchError"
    refute log =~ "[error]"
  end
end
