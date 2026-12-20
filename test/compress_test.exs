defmodule MuroPlug.CompressTest do
  use ExUnit.Case, async: true

  import MuroPlug.TestClient

  alias MuroPlug.{Compress, H2Raw, TestCert}

  @moduletag :capture_log

  @payload String.duplicate("the quick brown fox jumps over the lazy dog. ", 20)
  @large_payload String.duplicate("0123456789abcdef-compressible-line\n", 10_000)

  defmodule App do
    import Plug.Conn

    def init(opts), do: opts

    def call(conn, opts) do
      payload = Keyword.get(opts, :payload, String.duplicate("hello world! ", 40))

      case conn.request_path do
        "/text" ->
          conn
          |> put_resp_content_type("text/plain")
          |> send_resp(200, payload)

        "/large" ->
          conn
          |> put_resp_content_type("text/plain")
          |> send_resp(200, Keyword.fetch!(opts, :large_payload))

        "/small" ->
          conn
          |> put_resp_content_type("text/plain")
          |> send_resp(200, "tiny")

        "/empty" ->
          conn
          |> put_resp_content_type("text/plain")
          |> send_resp(200, "")

        "/encoded" ->
          conn
          |> put_resp_content_type("text/plain")
          |> put_resp_header("content-encoding", "br")
          |> send_resp(200, payload)

        "/encoded-identity" ->
          conn
          |> put_resp_content_type("text/plain")
          |> put_resp_header("content-encoding", "identity")
          |> send_resp(200, payload)

        "/vary-origin" ->
          conn
          |> put_resp_content_type("text/plain")
          |> put_resp_header("vary", "Origin")
          |> send_resp(200, payload)

        "/vary-ae" ->
          conn
          |> put_resp_content_type("text/plain")
          |> put_resp_header("vary", "Origin, Accept-Encoding")
          |> send_resp(200, payload)

        "/vary-star" ->
          conn
          |> put_resp_content_type("text/plain")
          |> put_resp_header("vary", "*")
          |> send_resp(200, payload)

        "/no-transform" ->
          conn
          |> put_resp_content_type("text/plain")
          |> put_resp_header("cache-control", "public, no-transform, max-age=60")
          |> send_resp(200, payload)

        "/strong-etag" ->
          conn
          |> put_resp_content_type("text/plain")
          |> put_resp_header("etag", ~s("abc123"))
          |> send_resp(200, payload)

        "/weak-etag" ->
          conn
          |> put_resp_content_type("text/plain")
          |> put_resp_header("etag", ~s(W/"abc123"))
          |> send_resp(200, payload)

        "/lowercase-w-etag" ->
          conn
          |> put_resp_content_type("text/plain")
          |> put_resp_header("etag", ~s(w/"abc123"))
          |> send_resp(200, payload)

        "/no-content" ->
          send_resp(conn, 204, "")

        "/not-modified" ->
          send_resp(conn, 304, "")

        "/partial" ->
          conn
          |> put_resp_content_type("text/plain")
          |> put_resp_header("content-range", "bytes 0-99/1000")
          |> send_resp(206, payload)

        "/png" ->
          conn
          |> put_resp_content_type("image/png")
          |> send_resp(200, payload)

        "/svg" ->
          conn
          |> put_resp_content_type("image/svg+xml")
          |> send_resp(200, payload)

        "/video" ->
          conn
          |> put_resp_content_type("video/mp4")
          |> send_resp(200, payload)

        "/sse" ->
          conn =
            conn
            |> put_resp_content_type("text/event-stream")
            |> send_chunked(200)

          {:ok, conn} = chunk(conn, "data: hello\n\n")
          conn

        "/file" ->
          conn
          |> put_resp_content_type("text/plain")
          |> send_file(200, Keyword.fetch!(opts, :file))

        "/chunked" ->
          conn =
            conn
            |> put_resp_content_type("text/plain")
            |> send_chunked(200)

          {:ok, conn} = chunk(conn, String.duplicate("chunk-one ", 20))
          {:ok, conn} = chunk(conn, "")
          {:ok, conn} = chunk(conn, String.duplicate("chunk-two ", 20))
          conn

        "/chunked-empty" ->
          conn
          |> put_resp_content_type("text/plain")
          |> send_chunked(200)

        "/chunked-flush" ->
          conn =
            conn
            |> put_resp_content_type("text/plain")
            |> send_chunked(200)

          {:ok, conn} = chunk(conn, "first-live-chunk")
          send(Keyword.fetch!(opts, :test), {:flushed, self()})

          receive do
            :more ->
              {:ok, conn} = chunk(conn, ":second-live-chunk")
              conn
          end

        _ ->
          send_resp(conn, 404, "not found")
      end
    end
  end

  describe "Compress.validate!/1" do
    test "accepts false, true, and valid keyword options" do
      assert Compress.validate!(false) == nil

      defaults = Compress.validate!(true)
      assert %Compress{} = defaults
      assert defaults.encodings == ["zstd", "gzip", "x-gzip", "deflate"]
      assert defaults.threshold == 300
      assert defaults.chunked == true
      assert defaults.default_deflate? == true
      assert defaults.default_zstd? == true

      custom =
        Compress.validate!(
          encodings: ["GZIP", "deflate", "gzip"],
          threshold: 0,
          chunked: false,
          incompressible_content_types: ["image/png", "video/*", "Application/PDF"],
          deflate_options: [level: 1, mem_level: 4, strategy: :filtered, window_bits: 9],
          zstd_options: [level: 1]
        )

      assert custom.encodings == ["gzip", "deflate"]
      assert custom.threshold == 0
      assert custom.chunked == false
      assert MapSet.member?(custom.incompressible_exact, "image/png")
      assert MapSet.member?(custom.incompressible_exact, "application/pdf")
      assert custom.incompressible_prefixes == ["video/"]
      assert custom.deflate == %{level: 1, mem_level: 4, strategy: :filtered, window_bits: 9}
      assert custom.default_deflate? == false
      assert custom.zstd == %{level: 1}
      assert custom.default_zstd? == false
    end

    test "rejects invalid :compress options with ArgumentError" do
      cases = [
        {:gzip, ~r/invalid :compress/},
        {123, ~r/invalid :compress/},
        {[1, 2], ~r/invalid :compress/},
        {[bogus: true], ~r/unknown :compress options \[:bogus\]/},
        {[encodings: :gzip], ~r/:encodings must be a list/},
        {[encodings: [:gzip]], ~r/:encodings entries must be strings/},
        {[encodings: ["br"]], ~r/unsupported :compress encoding "br"/},
        {[threshold: -1], ~r/:threshold must be a non-negative integer/},
        {[threshold: "300"], ~r/:threshold must be a non-negative integer/},
        {[chunked: :yes], ~r/:chunked must be a boolean/},
        {[incompressible_content_types: "image/png"],
         ~r/:incompressible_content_types must be a list/},
        {[incompressible_content_types: [:png]],
         ~r/:incompressible_content_types entries must be strings/},
        {[incompressible_content_types: ["image"]],
         ~r/invalid :compress :incompressible_content_types entry/},
        {[incompressible_content_types: ["*/*"]],
         ~r/invalid :compress :incompressible_content_types entry/},
        {[incompressible_content_types: ["image/png; charset=utf-8"]],
         ~r/invalid :compress :incompressible_content_types entry/},
        {[incompressible_content_types: ["/png"]],
         ~r/invalid :compress :incompressible_content_types entry/},
        {[deflate_options: :fast], ~r/:deflate_options must be a keyword list/},
        {[deflate_options: [bogus: 1]], ~r/unknown :compress :deflate_options \[:bogus\]/},
        {[deflate_options: [level: 10]], ~r/:deflate_options :level/},
        {[deflate_options: [mem_level: 0]], ~r/:deflate_options :mem_level/},
        {[deflate_options: [strategy: :bogus]], ~r/:deflate_options :strategy/},
        {[deflate_options: [window_bits: 8]], ~r/:deflate_options :window_bits/},
        {[zstd_options: :fast], ~r/:zstd_options must be a keyword list/},
        {[zstd_options: [bogus: 1]], ~r/unknown :compress :zstd_options \[:bogus\]/},
        {[zstd_options: [level: 23]], ~r/:zstd_options :level/},
        {[zstd_options: [level: -8]], ~r/:zstd_options :level/}
      ]

      for {value, pattern} <- cases do
        assert_raise ArgumentError, pattern, fn ->
          MuroPlug.child_spec(plug: App, port: 0, compress: value)
        end
      end
    end
  end

  describe "Compress.negotiate/3 (RFC 9110 §12.5.3)" do
    test "handles preferences, q-values, wildcards, identity, and malformed entries" do
      cfg = Compress.validate!(true)
      gzip_first = Compress.validate!(encodings: ["gzip", "deflate"])

      assert Compress.negotiate([], cfg) == nil
      assert Compress.negotiate([{"accept-encoding", ""}], cfg) == nil
      assert Compress.negotiate([{"accept-encoding", "br"}], cfg) == nil
      assert Compress.negotiate([{"accept-encoding", "gzip"}], cfg) == "gzip"
      assert Compress.negotiate([{"accept-encoding", "GZIP"}], cfg) == "gzip"
      assert Compress.negotiate([{"accept-encoding", "x-gzip"}], cfg) == "x-gzip"
      assert Compress.negotiate([{"accept-encoding", "deflate"}], cfg) == "deflate"
      assert Compress.negotiate([{"accept-encoding", "zstd"}], cfg) == "zstd"

      # Tie broken by server preference order
      assert Compress.negotiate([{"accept-encoding", "deflate, gzip"}], cfg) == "gzip"
      assert Compress.negotiate([{"accept-encoding", "gzip, deflate, zstd"}], cfg) == "zstd"

      assert Compress.negotiate([{"accept-encoding", "deflate, gzip, zstd"}], gzip_first) ==
               "gzip"

      # Higher client q-value wins over server preference
      assert Compress.negotiate(
               [{"accept-encoding", "zstd;q=0.2, gzip;q=0.5, deflate;q=0.9"}],
               cfg
             ) ==
               "deflate"

      # Explicit q=0 excludes coding
      assert Compress.negotiate([{"accept-encoding", "gzip;q=0"}], cfg) == nil
      assert Compress.negotiate([{"accept-encoding", "gzip;q=0.000"}], cfg) == nil
      assert Compress.negotiate([{"accept-encoding", "*;q=0"}], cfg) == nil

      # Wildcard picks first server encoding and honors explicit exclusions
      assert Compress.negotiate([{"accept-encoding", "*"}], cfg) == "zstd"
      assert Compress.negotiate([{"accept-encoding", "*, zstd;q=0"}], cfg) == "gzip"
      # Explicit gzip;q=0 also blocks x-gzip from matching via *
      assert Compress.negotiate([{"accept-encoding", "*, zstd;q=0, gzip;q=0"}], cfg) == "deflate"

      # Explicit identity with higher q skips compression; equal or omitted still compresses
      assert Compress.negotiate([{"accept-encoding", "identity;q=1, gzip;q=0.5"}], cfg) == nil

      assert Compress.negotiate([{"accept-encoding", "identity;q=0.5, gzip;q=0.5"}], cfg) ==
               "gzip"

      assert Compress.negotiate([{"accept-encoding", "gzip;q=0.5"}], cfg) == "gzip"

      # Multiple accept-encoding headers combine
      assert Compress.negotiate(
               [{"accept-encoding", "deflate"}, {"accept-encoding", "gzip"}],
               cfg
             ) == "gzip"

      # Malformed q-values are ignored without crashing
      assert Compress.negotiate(
               [{"accept-encoding", "zstd;q=1.5, gzip;q=0.1234, deflate;q=abc, x-gzip;q=0.5"}],
               cfg
             ) == "x-gzip"
    end
  end

  describe "Compress.put_headers/2" do
    test "merges Vary without duplicating accept-encoding or overriding *" do
      assert Compress.put_headers([], "gzip") == [
               {"content-encoding", "gzip"},
               {"vary", "accept-encoding"}
             ]

      assert Compress.put_headers([{"vary", "Origin"}], "gzip") == [
               {"content-encoding", "gzip"},
               {"vary", "Origin, accept-encoding"}
             ]

      assert Compress.put_headers([{"vary", ""}], "gzip") == [
               {"content-encoding", "gzip"},
               {"vary", "accept-encoding"}
             ]

      assert Compress.put_headers([{"vary", "Origin, Accept-Encoding"}], "gzip") == [
               {"content-encoding", "gzip"},
               {"vary", "Origin, Accept-Encoding"}
             ]

      assert Compress.put_headers([{"vary", "*"}], "gzip") == [
               {"content-encoding", "gzip"},
               {"vary", "*"}
             ]
    end
  end

  describe "HTTP/1.1 response compression" do
    test "compression is off by default" do
      port = start_server(compress: false)
      s = connect(port)

      :ok =
        :gen_tcp.send(
          s,
          "GET /text HTTP/1.1\r\nHost: localhost\r\nAccept-Encoding: zstd, gzip, deflate\r\n\r\n"
        )

      {:ok, resp, ""} = read(s)
      assert resp.status == 200
      assert resp.body == @payload
      refute header(resp, "content-encoding")
      refute header(resp, "vary")
      :gen_tcp.close(s)
    end

    test "compresses send_resp with zstd, gzip, x-gzip, and deflate and reports wire bytes in telemetry" do
      {port, plug} = start_server_with_telemetry(compress: true)

      for {ae, expected_enc, decode} <- [
            {"zstd", "zstd", &decompress_zstd/1},
            {"gzip", "gzip", &:zlib.gunzip/1},
            {"x-gzip", "x-gzip", &:zlib.gunzip/1},
            {"deflate", "deflate", &:zlib.uncompress/1},
            {"gzip, deflate, zstd", "zstd", &decompress_zstd/1}
          ] do
        s = connect(port)

        :ok =
          :gen_tcp.send(
            s,
            "GET /text HTTP/1.1\r\nHost: localhost\r\nAccept-Encoding: #{ae}\r\n\r\n"
          )

        {:ok, resp, ""} = read(s)
        assert resp.status == 200
        assert header(resp, "content-encoding") == expected_enc
        assert header(resp, "vary") == "accept-encoding"
        assert header(resp, "content-length") == Integer.to_string(byte_size(resp.body))
        assert byte_size(resp.body) < byte_size(@payload)
        assert decode.(resp.body) == @payload

        {meas, meta} = await_span(plug)
        assert meta.http_version == :"HTTP/1.1"
        assert meta.status == 200
        assert meas.resp_body_bytes == byte_size(resp.body)

        :gen_tcp.close(s)
      end
    end

    test "respects encodings preference, threshold, and custom deflate/zstd options" do
      port =
        start_server(
          compress: [
            encodings: ["gzip", "deflate", "zstd"],
            threshold: 0,
            deflate_options: [level: 1, window_bits: 9, mem_level: 4],
            zstd_options: [level: 1]
          ]
        )

      s = connect(port)

      # Server prefers gzip over zstd; threshold: 0 compresses small non-empty body
      :ok =
        :gen_tcp.send(
          s,
          "GET /small HTTP/1.1\r\nHost: localhost\r\nAccept-Encoding: zstd, gzip\r\n\r\n"
        )

      {:ok, r1, ""} = read(s)
      assert header(r1, "content-encoding") == "gzip"
      assert :zlib.gunzip(r1.body) == "tiny"

      # Empty body is never compressed even when threshold: 0
      :ok =
        :gen_tcp.send(
          s,
          "GET /empty HTTP/1.1\r\nHost: localhost\r\nAccept-Encoding: gzip\r\n\r\n"
        )

      {:ok, r2, ""} = read(s)
      assert r2.body == ""
      refute header(r2, "content-encoding")

      # zstd with custom level works on same keep-alive connection
      :ok =
        :gen_tcp.send(
          s,
          "GET /text HTTP/1.1\r\nHost: localhost\r\nAccept-Encoding: zstd\r\n\r\n"
        )

      {:ok, r3, ""} = read(s)
      assert header(r3, "content-encoding") == "zstd"
      assert decompress_zstd(r3.body) == @payload

      # deflate with window_bits: 9 works
      :ok =
        :gen_tcp.send(
          s,
          "GET /text HTTP/1.1\r\nHost: localhost\r\nAccept-Encoding: deflate\r\n\r\n"
        )

      {:ok, r4, ""} = read(s)
      assert header(r4, "content-encoding") == "deflate"
      assert :zlib.uncompress(r4.body) == @payload

      :gen_tcp.close(s)
    end

    test "skips ineligible responses and preserves Vary / ETag / Content-Encoding rules" do
      file = tmp_file(@payload)
      port = start_server(compress: true, file: file)
      s = connect(port)

      # No accept-encoding -> uncompressed, no vary
      :ok = :gen_tcp.send(s, "GET /text HTTP/1.1\r\nHost: localhost\r\n\r\n")
      {:ok, r, ""} = read(s)
      assert r.body == @payload
      refute header(r, "content-encoding")
      refute header(r, "vary")

      # Below default 300-byte threshold -> uncompressed
      :ok =
        :gen_tcp.send(
          s,
          "GET /small HTTP/1.1\r\nHost: localhost\r\nAccept-Encoding: gzip\r\n\r\n"
        )

      {:ok, r, ""} = read(s)
      assert r.body == "tiny"
      refute header(r, "content-encoding")

      # Existing content-encoding -> untouched
      for {path, ce} <- [{"/encoded", "br"}, {"/encoded-identity", "identity"}] do
        :ok =
          :gen_tcp.send(
            s,
            "GET #{path} HTTP/1.1\r\nHost: localhost\r\nAccept-Encoding: gzip\r\n\r\n"
          )

        {:ok, r, ""} = read(s)
        assert header(r, "content-encoding") == ce
        assert r.body == @payload
      end

      # Vary merging without duplication
      :ok =
        :gen_tcp.send(
          s,
          "GET /vary-origin HTTP/1.1\r\nHost: localhost\r\nAccept-Encoding: gzip\r\n\r\n"
        )

      {:ok, r, ""} = read(s)
      assert header(r, "content-encoding") == "gzip"
      assert header(r, "vary") == "Origin, accept-encoding"
      assert :zlib.gunzip(r.body) == @payload

      :ok =
        :gen_tcp.send(
          s,
          "GET /vary-ae HTTP/1.1\r\nHost: localhost\r\nAccept-Encoding: gzip\r\n\r\n"
        )

      {:ok, r, ""} = read(s)
      assert header(r, "content-encoding") == "gzip"
      assert header(r, "vary") == "Origin, Accept-Encoding"

      :ok =
        :gen_tcp.send(
          s,
          "GET /vary-star HTTP/1.1\r\nHost: localhost\r\nAccept-Encoding: gzip\r\n\r\n"
        )

      {:ok, r, ""} = read(s)
      assert header(r, "content-encoding") == "gzip"
      assert header(r, "vary") == "*"

      # cache-control: no-transform -> skipped
      :ok =
        :gen_tcp.send(
          s,
          "GET /no-transform HTTP/1.1\r\nHost: localhost\r\nAccept-Encoding: gzip\r\n\r\n"
        )

      {:ok, r, ""} = read(s)
      refute header(r, "content-encoding")
      assert r.body == @payload

      # Strong ETag and lowercase w/ ETag -> skipped; weak W/ ETag -> compressed
      for path <- ["/strong-etag", "/lowercase-w-etag"] do
        :ok =
          :gen_tcp.send(
            s,
            "GET #{path} HTTP/1.1\r\nHost: localhost\r\nAccept-Encoding: gzip\r\n\r\n"
          )

        {:ok, r, ""} = read(s)
        refute header(r, "content-encoding")
        assert r.body == @payload
      end

      :ok =
        :gen_tcp.send(
          s,
          "GET /weak-etag HTTP/1.1\r\nHost: localhost\r\nAccept-Encoding: gzip\r\n\r\n"
        )

      {:ok, r, ""} = read(s)
      assert header(r, "content-encoding") == "gzip"
      assert :zlib.gunzip(r.body) == @payload

      # 204, 304, 206 -> skipped
      for path <- ["/no-content", "/not-modified"] do
        :ok =
          :gen_tcp.send(
            s,
            "GET #{path} HTTP/1.1\r\nHost: localhost\r\nAccept-Encoding: gzip\r\n\r\n"
          )

        {:ok, r, ""} = read(s)
        refute header(r, "content-encoding")
      end

      :ok =
        :gen_tcp.send(
          s,
          "GET /partial HTTP/1.1\r\nHost: localhost\r\nAccept-Encoding: gzip\r\n\r\n"
        )

      {:ok, r, ""} = read(s)
      assert r.status == 206
      refute header(r, "content-encoding")
      assert r.body == @payload

      # Incompressible content types (png, video, SSE) -> skipped; SVG -> compressed
      for path <- ["/png", "/video", "/sse"] do
        :ok =
          :gen_tcp.send(
            s,
            "GET #{path} HTTP/1.1\r\nHost: localhost\r\nAccept-Encoding: gzip\r\n\r\n"
          )

        {:ok, r, ""} = read(s)
        refute header(r, "content-encoding")
      end

      :ok =
        :gen_tcp.send(s, "GET /svg HTTP/1.1\r\nHost: localhost\r\nAccept-Encoding: gzip\r\n\r\n")

      {:ok, r, ""} = read(s)
      assert header(r, "content-encoding") == "gzip"
      assert :zlib.gunzip(r.body) == @payload

      # send_file -> not compressed (preserves zero-copy sendfile and content-length)
      :ok =
        :gen_tcp.send(s, "GET /file HTTP/1.1\r\nHost: localhost\r\nAccept-Encoding: gzip\r\n\r\n")

      {:ok, r, ""} = read(s)
      refute header(r, "content-encoding")
      assert r.body == @payload

      :gen_tcp.close(s)
    end

    test "incompressible_content_types: [] allows compressing every content type" do
      port = start_server(compress: [incompressible_content_types: []])
      s = connect(port)

      :ok =
        :gen_tcp.send(s, "GET /png HTTP/1.1\r\nHost: localhost\r\nAccept-Encoding: gzip\r\n\r\n")

      {:ok, r, ""} = read(s)
      assert header(r, "content-encoding") == "gzip"
      assert :zlib.gunzip(r.body) == @payload
      :gen_tcp.close(s)
    end

    test "HEAD sends compressed headers and content-length with no body" do
      {port, plug} = start_server_with_telemetry(compress: true)
      s = connect(port)

      :ok =
        :gen_tcp.send(
          s,
          "HEAD /text HTTP/1.1\r\nHost: localhost\r\nAccept-Encoding: gzip\r\n\r\n"
        )

      {:ok, r, ""} = read(s, <<>>, head: true)
      assert r.status == 200
      assert header(r, "content-encoding") == "gzip"
      assert header(r, "vary") == "accept-encoding"
      assert header(r, "content-length") == Integer.to_string(byte_size(:zlib.gzip(@payload)))
      assert r.body == ""

      {meas, meta} = await_span(plug)
      assert meta.status == 200
      assert meas.resp_body_bytes == 0

      # HEAD on send_chunked also emits compressed headers without writing a body
      :ok =
        :gen_tcp.send(
          s,
          "HEAD /chunked HTTP/1.1\r\nHost: localhost\r\nAccept-Encoding: gzip\r\n\r\n"
        )

      {:ok, r2, ""} = read(s, <<>>, head: true)
      assert r2.status == 200
      assert header(r2, "content-encoding") == "gzip"
      assert header(r2, "vary") == "accept-encoding"
      assert r2.body == ""

      {meas2, meta2} = await_span(plug)
      assert meta2.status == 200
      assert meas2.resp_body_bytes == 0
      :gen_tcp.close(s)
    end

    test "compresses send_chunked responses over HTTP/1.1 (gzip, deflate, zstd) and HTTP/1.0" do
      expected = String.duplicate("chunk-one ", 20) <> String.duplicate("chunk-two ", 20)
      {port, plug} = start_server_with_telemetry(compress: true)

      for {ae, enc, decode} <- [
            {"gzip", "gzip", &:zlib.gunzip/1},
            {"deflate", "deflate", &:zlib.uncompress/1},
            {"zstd", "zstd", &decompress_zstd/1}
          ] do
        s = connect(port)

        :ok =
          :gen_tcp.send(
            s,
            "GET /chunked HTTP/1.1\r\nHost: localhost\r\nAccept-Encoding: #{ae}\r\n\r\n"
          )

        {:ok, r, ""} = read(s)
        assert r.status == 200
        assert header(r, "transfer-encoding") == "chunked"
        assert header(r, "content-encoding") == enc
        assert header(r, "vary") == "accept-encoding"
        assert decode.(r.body) == expected

        {meas, _meta} = await_span(plug)
        assert meas.resp_body_bytes == byte_size(r.body)

        # Empty chunked response still produces a valid empty compressed stream on keep-alive
        :ok =
          :gen_tcp.send(
            s,
            "GET /chunked-empty HTTP/1.1\r\nHost: localhost\r\nAccept-Encoding: #{ae}\r\n\r\n"
          )

        {:ok, r2, ""} = read(s)
        assert r2.status == 200
        assert header(r2, "content-encoding") == enc
        assert decode.(r2.body) == ""

        {meas2, _meta2} = await_span(plug)
        assert meas2.resp_body_bytes == byte_size(r2.body)

        :gen_tcp.close(s)
      end

      # HTTP/1.0 close-delimited chunked response compresses cleanly to EOF
      s = connect(port)

      :ok =
        :gen_tcp.send(
          s,
          "GET /chunked HTTP/1.0\r\nHost: localhost\r\nAccept-Encoding: gzip\r\n\r\n"
        )

      {:ok, r, ""} = read(s)
      assert r.status == 200
      assert header(r, "content-encoding") == "gzip"
      assert header(r, "vary") == "accept-encoding"
      assert :zlib.gunzip(r.body) == expected
      :gen_tcp.close(s)
    end

    test "send_chunked flushes each compressed chunk immediately over HTTP/1.1 (gzip and zstd)" do
      port = start_server(compress: true)

      for {ae, decode} <- [
            {"gzip", &:zlib.gunzip/1},
            {"zstd", &decompress_zstd/1}
          ] do
        s = connect(port)

        :ok =
          :gen_tcp.send(
            s,
            "GET /chunked-flush HTTP/1.1\r\nHost: localhost\r\nAccept-Encoding: #{ae}\r\n\r\n"
          )

        assert_receive {:flushed, worker}, 2_000

        # Headers AND the first compressed HTTP/1.1 chunk arrive BEFORE chunk 2 is sent.
        first_wire = recv_head_and_first_chunk(s, <<>>)
        assert first_wire =~ "content-encoding: #{ae}\r\n"

        send(worker, :more)
        {:ok, r, ""} = read(s, first_wire)
        assert r.status == 200
        assert decode.(r.body) == "first-live-chunk:second-live-chunk"
        :gen_tcp.close(s)
      end
    end

    test "chunked: false leaves send_chunked uncompressed while still compressing send_resp" do
      port = start_server(compress: [chunked: false])
      s = connect(port)

      :ok =
        :gen_tcp.send(
          s,
          "GET /chunked HTTP/1.1\r\nHost: localhost\r\nAccept-Encoding: gzip\r\n\r\n"
        )

      {:ok, r1, ""} = read(s)
      refute header(r1, "content-encoding")
      assert r1.body == String.duplicate("chunk-one ", 20) <> String.duplicate("chunk-two ", 20)

      :ok =
        :gen_tcp.send(s, "GET /text HTTP/1.1\r\nHost: localhost\r\nAccept-Encoding: gzip\r\n\r\n")

      {:ok, r2, ""} = read(s)
      assert header(r2, "content-encoding") == "gzip"
      assert :zlib.gunzip(r2.body) == @payload
      :gen_tcp.close(s)
    end
  end

  describe "HTTP/2 response compression" do
    test "compresses send_resp (async small, sync large, h2c, and TLS) with zstd, gzip, x-gzip, deflate" do
      {port, plug} = start_server_with_telemetry(compress: true)
      c = H2Raw.connect(port)

      {c, sid} =
        Enum.reduce(
          [
            {"zstd", "zstd", &decompress_zstd/1},
            {"gzip", "gzip", &:zlib.gunzip/1},
            {"x-gzip", "x-gzip", &:zlib.gunzip/1},
            {"deflate", "deflate", &:zlib.uncompress/1}
          ],
          {c, 1},
          fn {ae, enc, decode}, {c, sid} ->
            c =
              H2Raw.headers(c, sid, H2Raw.get_fields("/text", [{"accept-encoding", ae}]),
                end_stream: true
              )

            assert {:ok, resp, c} = H2Raw.response(c, sid)
            assert resp.status == 200
            assert h2_header(resp, "content-encoding") == enc
            assert h2_header(resp, "vary") == "accept-encoding"
            assert h2_header(resp, "content-length") == Integer.to_string(byte_size(resp.body))
            assert decode.(resp.body) == @payload

            {meas, meta} = await_span(plug)
            assert meta.http_version == :"HTTP/2"
            assert meta.status == 200
            assert meas.resp_body_bytes == byte_size(resp.body)

            {c, sid + 2}
          end
        )

      # Large response (> 16 KiB even after compression) takes sync flow-controlled path
      c =
        H2Raw.headers(c, sid, H2Raw.get_fields("/large", [{"accept-encoding", "gzip"}]),
          end_stream: true
        )

      assert {:ok, large_resp, c} = H2Raw.response(c, sid)
      assert large_resp.status == 200
      assert h2_header(large_resp, "content-encoding") == "gzip"
      assert h2_header(large_resp, "vary") == "accept-encoding"
      assert :zlib.gunzip(large_resp.body) == @large_payload
      {meas, _meta} = await_span(plug)
      assert meas.resp_body_bytes == byte_size(large_resp.body)

      H2Raw.close(c)

      # TLS ALPN "h2"
      tls_port = start_server(TestCert.server_options() ++ [compress: true])
      tc = H2Raw.connect(tls_port, tls: [])

      tc =
        H2Raw.headers(tc, 1, H2Raw.get_fields("/text", [{"accept-encoding", "zstd"}]),
          end_stream: true
        )

      assert {:ok, tls_resp, tc} = H2Raw.response(tc, 1)
      assert tls_resp.status == 200
      assert h2_header(tls_resp, "content-encoding") == "zstd"
      assert h2_header(tls_resp, "vary") == "accept-encoding"
      assert decompress_zstd(tls_resp.body) == @payload
      H2Raw.close(tc)
    end

    test "HTTP/2 skips ineligible responses and handles HEAD cleanly" do
      file = tmp_file(@payload)
      {port, plug} = start_server_with_telemetry(compress: true, file: file)
      c = H2Raw.connect(port)

      # Already encoded
      c =
        H2Raw.headers(c, 1, H2Raw.get_fields("/encoded", [{"accept-encoding", "gzip"}]),
          end_stream: true
        )

      assert {:ok, r1, c} = H2Raw.response(c, 1)
      assert h2_header(r1, "content-encoding") == "br"
      assert r1.body == @payload
      _ = await_span(plug)

      # Strong ETag skipped
      c =
        H2Raw.headers(c, 3, H2Raw.get_fields("/strong-etag", [{"accept-encoding", "gzip"}]),
          end_stream: true
        )

      assert {:ok, r3, c} = H2Raw.response(c, 3)
      refute h2_header(r3, "content-encoding")
      assert r3.body == @payload
      _ = await_span(plug)

      # send_file skipped
      c =
        H2Raw.headers(c, 5, H2Raw.get_fields("/file", [{"accept-encoding", "gzip"}]),
          end_stream: true
        )

      assert {:ok, r5, c} = H2Raw.response(c, 5)
      refute h2_header(r5, "content-encoding")
      assert r5.body == @payload
      _ = await_span(plug)

      # HEAD sends compressed headers and content-length with no DATA body
      c =
        H2Raw.headers(
          c,
          7,
          H2Raw.get_fields("/text", [{"accept-encoding", "gzip"}], method: "HEAD"),
          end_stream: true
        )

      assert {:ok, r7, c} = H2Raw.response(c, 7)
      assert r7.status == 200
      assert h2_header(r7, "content-encoding") == "gzip"
      assert h2_header(r7, "vary") == "accept-encoding"
      assert h2_header(r7, "content-length") == Integer.to_string(byte_size(:zlib.gzip(@payload)))
      assert r7.body == ""
      {meas, _meta} = await_span(plug)
      assert meas.resp_body_bytes == 0

      # HEAD on send_chunked also emits compressed headers with no DATA body
      c =
        H2Raw.headers(
          c,
          9,
          H2Raw.get_fields("/chunked", [{"accept-encoding", "gzip"}], method: "HEAD"),
          end_stream: true
        )

      assert {:ok, r9, c} = H2Raw.response(c, 9)
      assert r9.status == 200
      assert h2_header(r9, "content-encoding") == "gzip"
      assert h2_header(r9, "vary") == "accept-encoding"
      assert r9.body == ""
      {meas9, _meta9} = await_span(plug)
      assert meas9.resp_body_bytes == 0

      H2Raw.close(c)
    end

    test "HTTP/2 compresses send_chunked responses (gzip, deflate, zstd, empty) and respects chunked: false" do
      expected = String.duplicate("chunk-one ", 20) <> String.duplicate("chunk-two ", 20)
      {port, plug} = start_server_with_telemetry(compress: true)
      c = H2Raw.connect(port)

      {c, _sid} =
        Enum.reduce(
          [
            {"gzip", "gzip", &:zlib.gunzip/1},
            {"deflate", "deflate", &:zlib.uncompress/1},
            {"zstd", "zstd", &decompress_zstd/1}
          ],
          {c, 1},
          fn {ae, enc, decode}, {c, sid} ->
            c =
              H2Raw.headers(c, sid, H2Raw.get_fields("/chunked", [{"accept-encoding", ae}]),
                end_stream: true
              )

            assert {:ok, resp, c} = H2Raw.response(c, sid)
            assert resp.status == 200
            assert h2_header(resp, "content-encoding") == enc
            assert h2_header(resp, "vary") == "accept-encoding"
            assert decode.(resp.body) == expected
            {meas, _meta} = await_span(plug)
            assert meas.resp_body_bytes == byte_size(resp.body)

            sid2 = sid + 2

            c =
              H2Raw.headers(
                c,
                sid2,
                H2Raw.get_fields("/chunked-empty", [{"accept-encoding", ae}]),
                end_stream: true
              )

            assert {:ok, empty_resp, c} = H2Raw.response(c, sid2)
            assert empty_resp.status == 200
            assert h2_header(empty_resp, "content-encoding") == enc
            assert decode.(empty_resp.body) == ""
            {meas2, _meta2} = await_span(plug)
            assert meas2.resp_body_bytes == byte_size(empty_resp.body)

            {c, sid2 + 2}
          end
        )

      H2Raw.close(c)

      # chunked: false leaves HTTP/2 send_chunked uncompressed
      port2 = start_server(compress: [chunked: false])
      c2 = H2Raw.connect(port2)

      c2 =
        H2Raw.headers(c2, 1, H2Raw.get_fields("/chunked", [{"accept-encoding", "gzip"}]),
          end_stream: true
        )

      assert {:ok, r, c2} = H2Raw.response(c2, 1)
      refute h2_header(r, "content-encoding")
      assert r.body == expected
      H2Raw.close(c2)
    end

    test "HTTP/2 send_chunked flushes each compressed chunk immediately (gzip and zstd)" do
      port = start_server(compress: true)

      for {ae, enc, decode} <- [
            {"gzip", "gzip", &:zlib.gunzip/1},
            {"zstd", "zstd", &decompress_zstd/1}
          ] do
        c = H2Raw.connect(port)

        c =
          H2Raw.headers(c, 1, H2Raw.get_fields("/chunked-flush", [{"accept-encoding", ae}]),
            end_stream: true
          )

        assert_receive {:flushed, worker}, 2_000

        # Response headers and the first compressed DATA frame arrive BEFORE chunk 2 is sent.
        assert {{:headers, flags, 1, fields}, c} =
                 H2Raw.await(c, &match?({:headers, _, 1, _}, &1), 2_000)

        assert Bitwise.band(flags, 1) == 0
        assert List.keyfind(fields, "content-encoding", 0) == {"content-encoding", enc}

        assert {{:data, dflags, 1, chunk1}, c} =
                 H2Raw.await(c, &match?({:data, _, 1, _}, &1), 2_000)

        assert Bitwise.band(dflags, 1) == 0
        assert byte_size(chunk1) > 0

        send(worker, :more)
        assert {:ok, rest, c} = read_remaining_data(c, 1, [chunk1])
        assert decode.(rest) == "first-live-chunk:second-live-chunk"
        H2Raw.close(c)
      end
    end
  end

  ## Helpers

  defp start_server(opts) do
    {file, opts} = Keyword.pop(opts, :file)

    plug_opts =
      [payload: @payload, large_payload: @large_payload, test: self()] ++
        if(file, do: [file: file], else: [])

    serve({App, plug_opts}, opts)
  end

  defp recv_head_and_first_chunk(s, buf) do
    case :binary.split(buf, "\r\n\r\n") do
      [_head, rest] ->
        case :binary.split(rest, "\r\n") do
          [hex, tail] when hex != "" ->
            n = String.to_integer(hex, 16)

            if n > 0 and byte_size(tail) >= n + 2 do
              buf
            else
              {:ok, more} = :gen_tcp.recv(s, 0, 2_000)
              recv_head_and_first_chunk(s, buf <> more)
            end

          _ ->
            {:ok, more} = :gen_tcp.recv(s, 0, 2_000)
            recv_head_and_first_chunk(s, buf <> more)
        end

      _ ->
        {:ok, more} = :gen_tcp.recv(s, 0, 2_000)
        recv_head_and_first_chunk(s, buf <> more)
    end
  end

  defp read_remaining_data(c, sid, acc) do
    case H2Raw.next(c, 2_000) do
      {{:data, flags, ^sid, payload}, c} ->
        acc = [acc, payload]

        if Bitwise.band(flags, 1) != 0,
          do: {:ok, IO.iodata_to_binary(acc), c},
          else: read_remaining_data(c, sid, acc)

      {{_other, _, _, _}, c} ->
        read_remaining_data(c, sid, acc)
    end
  end

  defp start_server_with_telemetry(opts) do
    parent = self()
    tag = make_ref()
    {file, opts} = Keyword.pop(opts, :file)

    plug_opts =
      [payload: @payload, large_payload: @large_payload, tag: tag] ++
        if(file, do: [file: file], else: [])

    plug = {App, plug_opts}
    id = "muro-plug-compress-#{System.unique_integer([:positive])}"

    :ok =
      :telemetry.attach(
        id,
        [:muro_plug, :request, :stop],
        fn _event, meas, meta, _ ->
          if meta[:plug] == plug, do: send(parent, {:tel_stop, plug, meas, meta})
        end,
        nil
      )

    on_exit(fn -> :telemetry.detach(id) end)
    {serve(plug, opts), plug}
  end

  defp await_span(plug) do
    receive do
      {:tel_stop, ^plug, meas, meta} -> {meas, meta}
    after
      2_000 -> flunk("no request :stop telemetry span")
    end
  end

  defp decompress_zstd(bin), do: bin |> :zstd.decompress() |> IO.iodata_to_binary()

  defp h2_header(resp, name) do
    Enum.find_value(resp.headers, fn
      {^name, v} -> v
      _ -> nil
    end)
  end

  defp tmp_file(contents) do
    path =
      Path.join(System.tmp_dir!(), "muro_plug_compress_#{System.unique_integer([:positive])}.txt")

    File.write!(path, contents)
    on_exit(fn -> File.rm(path) end)
    path
  end
end
