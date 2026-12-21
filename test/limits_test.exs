defmodule MuroPlug.LimitsTest do
  @moduledoc """
  HTTP/1.1 `headerLimit` and `bodyLimit`.

  0.2.3 baked both thresholds at 16384. `http/limits.muro` in
  `muro_http` still defaults both to 16384. `:header_limit` is passed
  to `stepFactHl`, so the book applies that cap above and below
  16384. A `:body_limit` other than 16384 is applied by the host
  around that step. `:max_body` stays the 413 cap.
  """
  use ExUnit.Case, async: true

  import MuroPlug.TestClient

  @book 16_384

  defmodule Probe do
    def init(test), do: test

    def call(conn, test) do
      send(test, :entered)
      {:ok, body, conn} = read_all(conn, [])
      Plug.Conn.send_resp(conn, 200, Integer.to_string(byte_size(body)))
    end

    defp read_all(conn, acc) do
      case Plug.Conn.read_body(conn, length: 1_000_000) do
        {:ok, data, conn} -> {:ok, IO.iodata_to_binary([acc | data]), conn}
        {:more, data, conn} -> read_all(conn, [acc | data])
      end
    end
  end

  test "defaults are the 0.2.3 thresholds, distinct from :max_body and HTTP/2" do
    on = MuroPlug.thousand_island_options(plug: Probe)

    assert on[:handler_options].header_limit == @book
    assert on[:handler_options].body_limit == @book
    assert on[:handler_options].max_body == 8_000_000
    assert on[:handler_options].http2 == %{max_body: 8_000_000}

    tuned =
      MuroPlug.thousand_island_options(
        plug: Probe,
        header_limit: 128,
        body_limit: 64,
        max_body: 1_000,
        http2_options: [max_header_block: 4_096]
      )

    assert tuned[:handler_options].header_limit == 128
    assert tuned[:handler_options].body_limit == 64
    assert tuned[:handler_options].max_body == 1_000

    assert tuned[:handler_options].http2 == %{
             max_header_block: 4_096,
             max_body: 1_000
           }
  end

  test "bad header and body limits raise at startup" do
    assert_raise ArgumentError,
                 ~r/:header_limit must be in 1\.\.18446744073709551615, got 0/,
                 fn ->
                   opts!(header_limit: 0)
                 end

    assert_raise ArgumentError,
                 ~r/:header_limit must be in 1\.\.18446744073709551615, got -1/,
                 fn ->
                   opts!(header_limit: -1)
                 end

    assert_raise ArgumentError,
                 ~r/:header_limit must be in 1\.\.18446744073709551615, got :big/,
                 fn ->
                   opts!(header_limit: :big)
                 end

    assert_raise ArgumentError,
                 ~r/:header_limit must be in 1\.\.18446744073709551615, got 18446744073709551616/,
                 fn ->
                   opts!(header_limit: 0xFFFFFFFFFFFFFFFF + 1)
                 end

    assert_raise ArgumentError, ~r/:body_limit must be in 0\.\.4294967295, got -1/, fn ->
      opts!(body_limit: -1)
    end

    assert_raise ArgumentError, ~r/:body_limit must be in 0\.\.4294967295, got 1\.5/, fn ->
      opts!(body_limit: 1.5)
    end

    assert opts!(header_limit: 1)[:handler_options].header_limit == 1
    assert opts!(header_limit: @book)[:handler_options].header_limit == @book
    assert opts!(header_limit: @book + 1)[:handler_options].header_limit == @book + 1
    assert opts!(header_limit: 32_768)[:handler_options].header_limit == 32_768

    assert opts!(header_limit: 0xFFFFFFFFFFFFFFFF)[:handler_options].header_limit ==
             0xFFFFFFFFFFFFFFFF

    assert opts!(body_limit: 0)[:handler_options].body_limit == 0
    assert opts!(body_limit: 0xFFFFFFFF)[:handler_options].body_limit == 0xFFFFFFFF
  end

  test "the default header block matches 0.2.3: 16384 is legal, one byte past is not" do
    port = serve({Probe, self()})
    assert request(port, finished_header(@book)).status == 200

    assert request(port, finished_header(@book + 1)).status == 431
    assert request(port, request_line_over(@book)).status == 414
  end

  test "the default body matches 0.2.3: 16384 stays buffered, 16385 streams" do
    port = serve({Probe, self()})
    assert buffered(port, @book) == Integer.to_string(@book)
    assert streamed(port, @book + 1) == Integer.to_string(@book + 1)
  end

  test "a configured header limit keeps its own exact and over edges" do
    limit = 96
    port = serve({Probe, self()}, header_limit: limit, http2: false)

    assert request(port, finished_header(limit)).status == 200
    assert request(port, finished_header(limit + 1)).status == 431
    assert request(port, request_line_over(limit)).status == 414

    # Still under the book's 16384, so only the listener's limit refuses it.
    assert request(port, finished_header(limit + 50)).status == 431
  end

  test "a header limit above 16384 accepts the exact block and refuses one byte past" do
    limit = 32_768
    port = serve({Probe, self()}, header_limit: limit, http2: false)

    assert request(port, finished_header(limit)).status == 200
    assert request(port, finished_header(limit + 1)).status == 431
    assert request(port, request_line_over(limit)).status == 414
  end

  test "a header limit above 16384 scans a SP past the old 16384 window" do
    limit = 32_768
    port = serve({Probe, self()}, header_limit: limit, http2: false)
    s = connect(port)
    # No LF. The SP sits past 16384 and inside the configured window,
    # so the book's cap is 414. A scan of only the first 16384 bytes
    # would see tchars and answer 501.
    body =
      String.duplicate("a", 20_000) <> " " <> String.duplicate("a", limit - 20_000)

    assert byte_size(body) == limit + 1
    :ok = :gen_tcp.send(s, body)
    assert {:ok, %{status: 414}, ""} = read(s)
    assert closed?(s)
  end

  test "a configured body limit below 16384 buffers the exact length and streams one byte past" do
    limit = 64
    port = serve({Probe, self()}, body_limit: limit, http2: false)

    assert buffered(port, limit) == Integer.to_string(limit)
    assert streamed(port, limit + 1) == Integer.to_string(limit + 1)
  end

  test "a configured body limit above 16384 buffers past the book's stream threshold" do
    limit = 20_000
    port = serve({Probe, self()}, body_limit: limit, max_body: 1_000_000, http2: false)

    # 16385 would stream at the default. The higher limit waits for it.
    assert buffered(port, @book + 1) == Integer.to_string(@book + 1)
    assert buffered(port, limit) == Integer.to_string(limit)
    assert streamed(port, limit + 1) == Integer.to_string(limit + 1)
  end

  test "a chunk tail uses the same body limit" do
    limit = 48
    port = serve({Probe, self()}, body_limit: limit, http2: false)

    # The limit is the raw tail, including the size line. The decoded
    # body is the 255-byte chunk. Exact waits; one byte past streams
    # before the rest of that chunk arrives.
    assert chunk_buffered(port, limit) == "255"
    assert chunk_streamed(port, limit + 1) == "255"
  end

  test ":max_body is still the 413 cap when the body limit is lower" do
    port = serve({Probe, self()}, body_limit: 32, max_body: 100, http2: false)

    s = connect(port)
    :ok = :gen_tcp.send(s, cl_headers(500))
    assert {:ok, %{status: 413}, ""} = read(s)
    refute_received :entered
    assert closed?(s)

    assert streamed(port, 40) == "40"
  end

  test "Expect: 100-continue with a raised body limit: one 100, body held, keep-alive next" do
    limit = 20_000
    port = serve({Probe, self()}, body_limit: limit, max_body: 1_000_000, http2: false)
    s = connect(port)

    # 16385 is past the book's 16384, so the book alone would stream.
    :ok = :gen_tcp.send(s, continue_headers(@book + 1))
    assert {:ok, "HTTP/1.1 100 Continue\r\n\r\n"} = :gen_tcp.recv(s, 0, 1_000)
    refute_receive :entered, 400

    :ok = :gen_tcp.send(s, String.duplicate("a", @book + 1))
    assert_receive :entered, 2_000
    assert {:ok, %{status: 200, body: body}, rest} = read(s)
    assert body == Integer.to_string(@book + 1)
    refute rest =~ "100 Continue"
    assert {:error, :timeout} = :gen_tcp.recv(s, 0, 200)

    next_on(s)
  end

  test "Expect: 100-continue with a lowered body limit: streams early, one 100" do
    limit = 64
    port = serve({Probe, self()}, body_limit: limit, http2: false)
    s = connect(port)

    # 100 is under the book's 16384, so the book alone would wait.
    :ok = :gen_tcp.send(s, continue_headers(100))
    assert {:ok, "HTTP/1.1 100 Continue\r\n\r\n"} = :gen_tcp.recv(s, 0, 1_000)
    assert_receive :entered, 2_000

    :ok = :gen_tcp.send(s, String.duplicate("b", 100))
    assert {:ok, %{status: 200, body: "100"}, rest} = read(s)
    refute rest =~ "100 Continue"
    assert {:error, :timeout} = :gen_tcp.recv(s, 0, 200)

    next_on(s)
  end

  test "a custom header limit answers 501 when the window is all tchar" do
    limit = 96
    port = serve({Probe, self()}, header_limit: limit, http2: false)
    s = connect(port)
    :ok = :gen_tcp.send(s, String.duplicate("a", limit + 1))
    assert {:ok, %{status: 501}, ""} = read(s)
    assert closed?(s)
  end

  test "a custom header limit answers 400 when the window has a non-tchar byte" do
    limit = 96
    port = serve({Probe, self()}, header_limit: limit, http2: false)
    s = connect(port)
    # A comma is not SP, not LF, and not tchar.
    :ok = :gen_tcp.send(s, String.duplicate("a", 40) <> "," <> String.duplicate("a", limit - 40))
    assert {:ok, %{status: 400}, ""} = read(s)
    assert closed?(s)
  end

  defp opts!(opts), do: MuroPlug.thousand_island_options([plug: Probe] ++ opts)

  defp finished_header(n) do
    prefix = "GET / HTTP/1.1\r\nHost: t\r\nX-Pad: "
    suffix = "\r\n\r\n"
    pad = n - byte_size(prefix) - byte_size(suffix)

    if pad < 1 do
      raise ArgumentError, "header of #{n} bytes is shorter than the fixed fields"
    end

    block = prefix <> String.duplicate("d", pad) <> suffix

    if byte_size(block) != n do
      raise ArgumentError, "header is #{byte_size(block)} bytes, wanted #{n}"
    end

    block
  end

  defp request_line_over(limit) do
    line = "GET /" <> String.duplicate("a", limit + 1 - 5)
    if byte_size(line) != limit + 1, do: raise(ArgumentError, "request line length")
    line
  end

  defp continue_headers(n),
    do: "POST / HTTP/1.1\r\nHost: t\r\nContent-Length: #{n}\r\nExpect: 100-continue\r\n\r\n"

  defp cl_headers(n),
    do: "POST / HTTP/1.1\r\nHost: t\r\nContent-Length: #{n}\r\n\r\n"

  # Headers only. The plug must not run until the body arrives.
  defp buffered(port, n) do
    s = connect(port)
    :ok = :gen_tcp.send(s, cl_headers(n))
    refute_receive :entered, 400
    :ok = :gen_tcp.send(s, String.duplicate("a", n))
    assert_receive :entered, 2_000
    assert {:ok, %{status: 200, body: body}, ""} = read(s)
    next_on(s)
    :gen_tcp.close(s)
    body
  end

  # The plug runs on the headers, before any body byte is sent.
  defp streamed(port, n) do
    s = connect(port)
    :ok = :gen_tcp.send(s, cl_headers(n))
    assert_receive :entered, 2_000
    :ok = :gen_tcp.send(s, String.duplicate("b", n))
    assert {:ok, %{status: 200, body: body}, ""} = read(s)
    next_on(s)
    :gen_tcp.close(s)
    body
  end

  # The same connection serves the next request, so a host adjustment
  # of the book's stream decision still leaves the step able to idle.
  defp next_on(s) do
    :ok = :gen_tcp.send(s, "GET /next HTTP/1.1\r\nHost: t\r\n\r\n")
    assert {:ok, %{status: 200, body: "0"}, ""} = read(s)
    assert_receive :entered, 2_000
  end

  # An unfinished chunk whose tail is exactly n bytes, then the rest of
  # a 255-byte chunk and the last chunk. `ff\\r\\n` is 4 bytes, so the
  # first write's data is n - 4 bytes and the chunk is still open.
  defp chunk_headers do
    "POST / HTTP/1.1\r\nHost: t\r\nTransfer-Encoding: chunked\r\n\r\n"
  end

  defp chunk_open(n) do
    size = "ff\r\n"
    if n <= byte_size(size), do: raise(ArgumentError, "chunk tail #{n} is too small")
    size <> String.duplicate("c", n - byte_size(size))
  end

  defp chunk_rest(n) do
    sent = n - byte_size("ff\r\n")
    String.duplicate("c", 255 - sent) <> "\r\n0\r\n\r\n"
  end

  defp chunk_buffered(port, n) do
    s = connect(port)
    :ok = :gen_tcp.send(s, chunk_headers() <> chunk_open(n))
    refute_receive :entered, 400
    :ok = :gen_tcp.send(s, chunk_rest(n))
    assert_receive :entered, 2_000
    assert {:ok, %{status: 200, body: body}, ""} = read(s)
    :gen_tcp.close(s)
    body
  end

  defp chunk_streamed(port, n) do
    s = connect(port)
    :ok = :gen_tcp.send(s, chunk_headers() <> chunk_open(n))
    assert_receive :entered, 2_000
    :ok = :gen_tcp.send(s, chunk_rest(n))
    assert {:ok, %{status: 200, body: body}, ""} = read(s)
    :gen_tcp.close(s)
    body
  end
end
