defmodule MuroPlug.HeadersTest do
  use ExUnit.Case, async: true

  alias MuroPlug.{Book, HTTP, Step}

  @corpus [
    "GET / HTTP/1.1\r\nHost: h\r\n\r\n",
    "GET /a?b HTTP/1.1\r\nHost: example.com\r\nUser-Agent: curl/8.0\r\nAccept: */*\r\n\r\n",
    "POST /p HTTP/1.1\r\nHost: h\r\nContent-Length: 4\r\nX-Pad:   spaced value \t\r\n\r\nabcd",
    "GET / HTTP/1.1\r\nHOST: h\r\nX-Empty:\r\nX-Colon: a:b:c\r\n\r\n",
    "GET / HTTP/1.0\r\nCookie: a=1; b=2\r\nCookie: c=3\r\n\r\n",
    "GET http://example.com:8080/a?q=1 HTTP/1.1\r\nHost: other.test\r\nX-A: 1\r\n\r\n",
    "GET https://[::1]:/a HTTP/1.1\r\nHost:\r\n\r\n",
    "GET http://h/a HTTP/1.0\r\n\r\n",
    "HEAD / HTTP/1.1\r\nhost: lower.test\r\naccept-encoding: gzip\r\nconnection: keep-alive\r\n\r\n",
    "PUT /items/1? HTTP/1.1\r\nHost: api.test\r\nContent-Type: application/json\r\nAuthorization: Bearer tok\r\n\r\n",
    "DELETE /x/y?a=1&b=2 HTTP/1.1\r\nHost: api.test\r\nUser-Agent: test\r\n\r\n",
    "PATCH /p HTTP/1.1\r\nHost: api.test\r\nAccept: text/plain\r\n\r\n",
    "OPTIONS * HTTP/1.1\r\nHost: api.test\r\n\r\n",
    "MKCOL /dir HTTP/1.1\r\nHost: dav.test\r\nX-Custom-Hdr: val\r\n\r\n",
    "GET HTTP://UPPER.TEST/u?k=v HTTP/1.1\r\nHost: ignored.test\r\n\r\n"
  ]

  test "the host's header split matches the book's headerName / headerValue" do
    for buf <- @corpus do
      hend = Step.headerEnd(buf)
      ours = HTTP.headers(binary_part(buf, 0, hend))
      n = Step.headerCount(buf)

      book =
        for i <- 0..(n - 1)//1,
            do: {String.downcase(Step.headerName(buf, i)), Step.headerValue(buf, i)}

      assert ours == book, "differs on #{inspect(buf)}"
    end
  end

  test "parse_head/1 matches Book.views/1 and HTTP.headers/2" do
    for buf <- @corpus do
      hend = Step.headerEnd(buf)
      views = Book.views(buf)
      expected_headers = HTTP.headers(binary_part(buf, 0, hend), views.abs_host)
      expected_host = List.keyfind(expected_headers, "host", 0) |> then(&(&1 && elem(&1, 1)))

      {method, path, query, http11, abs_host, headers, host_val} = HTTP.parse_head(buf)

      assert method == views.method, "method differs on #{inspect(buf)}"
      assert path == views.path, "path differs on #{inspect(buf)}"
      assert query == (views.query || ""), "query differs on #{inspect(buf)}"
      assert http11 == (views.version == "HTTP/1.1"), "version differs on #{inspect(buf)}"
      assert abs_host == views.abs_host, "abs_host differs on #{inspect(buf)}"
      assert headers == expected_headers, "headers differ on #{inspect(buf)}"
      assert host_val == expected_host, "host_val differs on #{inspect(buf)}"
    end
  end

  test "names are lowercased and values trimmed" do
    assert HTTP.headers("GET / HTTP/1.1\r\nX-A:  1 \r\nx-b:2\r\n\r\n") ==
             [{"x-a", "1"}, {"x-b", "2"}]
  end

  test "parse_head/1 handles bare LF line endings" do
    assert HTTP.parse_head("GET /bare HTTP/1.1\nHost: bare.test\nUser-Agent: bare\n\n") ==
             {"GET", "/bare", "", true, nil, [{"host", "bare.test"}, {"user-agent", "bare"}],
              "bare.test"}
  end
end
