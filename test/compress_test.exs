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

        "/with-cl" ->
          conn
          |> put_resp_content_type("text/plain")
          |> put_resp_header("content-length", Integer.to_string(byte_size(payload)))
          |> send_resp(200, payload)

        "/content-digest" ->
          conn
          |> put_resp_content_type("text/plain")
          |> put_resp_header("content-digest", "sha-256=:deadbeef:")
          |> send_resp(200, payload)

        "/repr-digest" ->
          conn
          |> put_resp_content_type("text/plain")
          |> put_resp_header("repr-digest", "sha-256=:deadbeef:")
          |> send_resp(200, payload)

        "/content-md5" ->
          conn
          |> put_resp_content_type("text/plain")
          |> put_resp_header("content-md5", "Q2hlY2sgSW50ZWdyaXR5IQ==")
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

        "/chunked-big" ->
          conn =
            conn
            |> put_resp_content_type("text/plain")
            |> send_chunked(200)

          {:ok, conn} = chunk(conn, Keyword.fetch!(opts, :big_chunk))
          {:ok, conn} = chunk(conn, "trailing-chunk")
          conn

        "/chunked-raise" ->
          conn =
            conn
            |> put_resp_content_type("text/plain")
            |> send_chunked(200)

          {:ok, _conn} = chunk(conn, "before-raise")
          raise "chunk boom"

        "/chunked-catch-error" ->
          conn =
            conn
            |> put_resp_content_type("text/plain")
            |> send_chunked(200)

          {:ok, conn} = chunk(conn, "first")
          test_pid = Keyword.fetch!(opts, :test)
          send(test_pid, {:chunk_started, self()})

          receive do
            :continue ->
              incompressible = Keyword.fetch!(opts, :incompressible_chunk)

              case write_until_error(conn, incompressible, 256) do
                {:ok, conn} ->
                  send(test_pid, :no_chunk_error)
                  conn

                {:error, reason, conn} ->
                  second = chunk(conn, "after-error")
                  send(test_pid, {:chunk_errors, reason, second})
                  conn
              end
          end

        _ ->
          send_resp(conn, 404, "not found")
      end
    end

    defp write_until_error(conn, _data, 0), do: {:ok, conn}

    defp write_until_error(conn, data, n) do
      case chunk(conn, data) do
        {:ok, conn} -> write_until_error(conn, data, n - 1)
        {:error, reason} -> {:error, reason, conn}
      end
    end
  end

  defmodule H2ChunkErrorPlug do
    import Plug.Conn

    def init(opts), do: opts

    def call(conn, opts) do
      test_pid = Keyword.fetch!(opts, :test)

      conn =
        conn
        |> put_resp_content_type("text/plain")
        |> send_chunked(200)

      {:ok, conn} = chunk(conn, "chunk-one")
      first_err = chunk(conn, "chunk-two-fails")
      second_err = chunk(conn, "chunk-three-after-close")
      send(test_pid, {:h2_chunk_errors, first_err, second_err})
      conn
    end
  end

  describe "Compress.validate!/1" do
    test "accepts false, true, and valid keyword options" do
      assert Compress.validate!(false) == nil

      defaults = Compress.validate!(true)
      assert %Compress{} = defaults
      assert defaults.encodings == ["zstd", "gzip", "x-gzip", "deflate"]
      assert defaults.chunked_encodings == ["zstd", "gzip", "x-gzip", "deflate"]
      assert defaults.threshold == 300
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
      assert custom.chunked_encodings == []
      assert custom.threshold == 0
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
        {[encodings: []], ~r/:encodings must be a non-empty list/},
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

  describe "Compress streaming encoders" do
    test "zstd stream_chunk loops on multi-buffer (> 512 KB) mixed random and text input" do
      cfg = Compress.validate!(true)
      big = mixed_large_chunk()

      stream = Compress.open_stream("zstd", cfg)
      {chunk1, stream} = Compress.stream_chunk(stream, big)
      {chunk2, stream} = Compress.stream_chunk(stream, "tail-text")
      tail = Compress.finish_stream(stream)

      assert decompress_zstd(IO.iodata_to_binary([chunk1, chunk2, tail])) == big <> "tail-text"
    end

    test "finish_stream is safe if called on an already-closed zlib or zstd stream" do
      cfg = Compress.validate!(true)

      for enc <- ["gzip", "deflate", "zstd"] do
        stream = Compress.open_stream(enc, cfg)
        assert :ok = Compress.close_stream(stream)
        assert Compress.finish_stream(stream) == <<>>
      end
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

      # No accept-encoding on eligible response -> uncompressed, but Vary: accept-encoding is set (RFC 9110 §12.5.5)
      :ok = :gen_tcp.send(s, "GET /text HTTP/1.1\r\nHost: localhost\r\n\r\n")
      {:ok, r, ""} = read(s)
      assert r.body == @payload
      refute header(r, "content-encoding")
      assert header(r, "vary") == "accept-encoding"

      # accept-encoding: identity on eligible response -> uncompressed with Vary: accept-encoding
      :ok =
        :gen_tcp.send(
          s,
          "GET /text HTTP/1.1\r\nHost: localhost\r\nAccept-Encoding: identity\r\n\r\n"
        )

      {:ok, r, ""} = read(s)
      assert r.body == @payload
      refute header(r, "content-encoding")
      assert header(r, "vary") == "accept-encoding"

      # Existing Vary merged even when uncompressed on eligible response
      :ok = :gen_tcp.send(s, "GET /vary-origin HTTP/1.1\r\nHost: localhost\r\n\r\n")
      {:ok, r, ""} = read(s)
      assert r.body == @payload
      refute header(r, "content-encoding")
      assert header(r, "vary") == "Origin, accept-encoding"

      # Below default 300-byte threshold -> uncompressed and no Vary
      :ok =
        :gen_tcp.send(
          s,
          "GET /small HTTP/1.1\r\nHost: localhost\r\nAccept-Encoding: gzip\r\n\r\n"
        )

      {:ok, r, ""} = read(s)
      assert r.body == "tiny"
      refute header(r, "content-encoding")
      refute header(r, "vary")

      # Plug-set content-length is dropped and recomputed to the compressed byte length
      :ok =
        :gen_tcp.send(
          s,
          "GET /with-cl HTTP/1.1\r\nHost: localhost\r\nAccept-Encoding: gzip\r\n\r\n"
        )

      {:ok, r, ""} = read(s)
      assert header(r, "content-encoding") == "gzip"
      assert header(r, "vary") == "accept-encoding"
      assert header(r, "content-length") == Integer.to_string(byte_size(r.body))
      assert byte_size(r.body) < byte_size(@payload)
      assert :zlib.gunzip(r.body) == @payload

      # Checksum/digest headers skip compression and leave Vary untouched
      for path <- ["/content-digest", "/repr-digest", "/content-md5"] do
        :ok =
          :gen_tcp.send(
            s,
            "GET #{path} HTTP/1.1\r\nHost: localhost\r\nAccept-Encoding: gzip\r\n\r\n"
          )

        {:ok, r, ""} = read(s)
        refute header(r, "content-encoding")
        refute header(r, "vary")
        assert r.body == @payload
      end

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

    test "HEAD negotiates content-encoding without compressing and omits content-length" do
      {port, plug} = start_server_with_telemetry(compress: true)
      s = connect(port)

      # HEAD with matching accept-encoding: sends content-encoding + vary, omits content-length
      :ok =
        :gen_tcp.send(
          s,
          "HEAD /text HTTP/1.1\r\nHost: localhost\r\nAccept-Encoding: gzip\r\n\r\n"
        )

      {:ok, r, ""} = read(s, <<>>, head: true)
      assert r.status == 200
      assert header(r, "content-encoding") == "gzip"
      assert header(r, "vary") == "accept-encoding"
      refute header(r, "content-length")
      assert r.body == ""

      {meas, meta} = await_span(plug)
      assert meta.status == 200
      assert meas.resp_body_bytes == 0

      # Keep-alive stays aligned after HEAD with omitted content-length; HEAD without
      # accept-encoding keeps uncompressed content-length + vary.
      :ok = :gen_tcp.send(s, "HEAD /text HTTP/1.1\r\nHost: localhost\r\n\r\n")
      {:ok, r_plain, ""} = read(s, <<>>, head: true)
      assert r_plain.status == 200
      refute header(r_plain, "content-encoding")
      assert header(r_plain, "vary") == "accept-encoding"
      assert header(r_plain, "content-length") == Integer.to_string(byte_size(@payload))
      assert r_plain.body == ""
      _ = await_span(plug)

      # HEAD on send_chunked sets content-encoding + vary without opening a compressor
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

      # Uncompressed eligible chunked response (no accept-encoding) still sets Vary
      s = connect(port)
      :ok = :gen_tcp.send(s, "GET /chunked HTTP/1.1\r\nHost: localhost\r\n\r\n")
      {:ok, r_uncomp, ""} = read(s)
      assert r_uncomp.status == 200
      refute header(r_uncomp, "content-encoding")
      assert header(r_uncomp, "vary") == "accept-encoding"
      assert r_uncomp.body == expected
      _ = await_span(plug)
      :gen_tcp.close(s)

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

    test "compresses large (> 512 KB) mixed random and text chunk over HTTP/1.1 with zstd and gzip" do
      big = mixed_large_chunk()
      port = start_server(compress: true, big_chunk: big)

      for {ae, decode} <- [{"zstd", &decompress_zstd/1}, {"gzip", &:zlib.gunzip/1}] do
        s = connect(port)

        :ok =
          :gen_tcp.send(
            s,
            "GET /chunked-big HTTP/1.1\r\nHost: localhost\r\nAccept-Encoding: #{ae}\r\n\r\n"
          )

        {:ok, r, ""} = read(s)
        assert r.status == 200
        assert header(r, "content-encoding") == ae
        assert header(r, "vary") == "accept-encoding"
        assert decode.(r.body) == big <> "trailing-chunk"
        :gen_tcp.close(s)
      end
    end

    test "HTTP/1.1 closes chunked compressor cleanly on Plug raise and mid-stream disconnect" do
      incompressible = :crypto.strong_rand_bytes(65_536)
      port = start_server(compress: true, incompressible_chunk: incompressible)

      # Plug raises mid-chunked stream
      s1 = connect(port)

      :ok =
        :gen_tcp.send(
          s1,
          "GET /chunked-raise HTTP/1.1\r\nHost: localhost\r\nAccept-Encoding: zstd\r\n\r\n"
        )

      # Server closes connection after raising mid-stream
      assert drain_closed?(s1, 2_000)
      :gen_tcp.close(s1)

      # Client disconnects mid-chunked stream; incompressible writes trigger `{:error, _}`,
      # a second `chunk/2` returns `{:error, :closed}` without raising, and returning `conn`
      # finishes cleanly.
      for ae <- ["gzip", "zstd"] do
        s2 = connect(port)

        :ok =
          :gen_tcp.send(
            s2,
            "GET /chunked-catch-error HTTP/1.1\r\nHost: localhost\r\nAccept-Encoding: #{ae}\r\n\r\n"
          )

        assert_receive {:chunk_started, handler_pid}, 2_000
        mon = Process.monitor(handler_pid)
        :gen_tcp.close(s2)
        send(handler_pid, :continue)
        assert_receive {:chunk_errors, _reason, {:error, :closed}}, 5_000
        assert_receive {:DOWN, ^mon, :process, ^handler_pid, {:shutdown, :local_closed}}, 2_000
      end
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
      refute header(r1, "vary")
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

      # HEAD negotiates content-encoding without compressing and omits content-length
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
      refute h2_header(r7, "content-length")
      assert r7.body == ""
      {meas, _meta} = await_span(plug)
      assert meas.resp_body_bytes == 0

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

      # Eligible uncompressed HTTP/2 response (no accept-encoding) sets Vary: accept-encoding
      c = H2Raw.headers(c, 11, H2Raw.get_fields("/text"), end_stream: true)
      assert {:ok, r11, c} = H2Raw.response(c, 11)
      refute h2_header(r11, "content-encoding")
      assert h2_header(r11, "vary") == "accept-encoding"
      assert r11.body == @payload
      _ = await_span(plug)

      # Plug-set content-length is recomputed to compressed length on HTTP/2
      c =
        H2Raw.headers(c, 13, H2Raw.get_fields("/with-cl", [{"accept-encoding", "gzip"}]),
          end_stream: true
        )

      assert {:ok, r13, c} = H2Raw.response(c, 13)
      assert h2_header(r13, "content-encoding") == "gzip"
      assert h2_header(r13, "content-length") == Integer.to_string(byte_size(r13.body))
      assert :zlib.gunzip(r13.body) == @payload
      _ = await_span(plug)

      # Digest header skips compression and leaves Vary absent on HTTP/2
      c =
        H2Raw.headers(c, 15, H2Raw.get_fields("/content-digest", [{"accept-encoding", "gzip"}]),
          end_stream: true
        )

      assert {:ok, r15, c} = H2Raw.response(c, 15)
      refute h2_header(r15, "content-encoding")
      refute h2_header(r15, "vary")
      assert r15.body == @payload
      _ = await_span(plug)

      # HEAD without accept-encoding keeps uncompressed content-length + vary
      c =
        H2Raw.headers(
          c,
          17,
          H2Raw.get_fields("/text", [], method: "HEAD"),
          end_stream: true
        )

      assert {:ok, r17, c} = H2Raw.response(c, 17)
      assert r17.status == 200
      refute h2_header(r17, "content-encoding")
      assert h2_header(r17, "vary") == "accept-encoding"
      assert h2_header(r17, "content-length") == Integer.to_string(byte_size(@payload))
      assert r17.body == ""
      _ = await_span(plug)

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
      refute h2_header(r, "vary")
      assert r.body == expected
      H2Raw.close(c2)
    end

    test "HTTP/2 compresses large (> 512 KB) mixed random and text chunk with zstd and gzip" do
      big = mixed_large_chunk()
      port = start_server(compress: true, big_chunk: big)
      c = H2Raw.connect(port)

      {c, _} =
        Enum.reduce(
          [{"zstd", &decompress_zstd/1}, {"gzip", &:zlib.gunzip/1}],
          {c, 1},
          fn {ae, decode}, {c, sid} ->
            c =
              H2Raw.headers(c, sid, H2Raw.get_fields("/chunked-big", [{"accept-encoding", ae}]),
                end_stream: true
              )

            assert {:ok, r, c} = H2Raw.response(c, sid, 5_000)
            assert r.status == 200
            assert h2_header(r, "content-encoding") == ae
            assert h2_header(r, "vary") == "accept-encoding"
            assert decode.(r.body) == big <> "trailing-chunk"
            {c, sid + 2}
          end
        )

      H2Raw.close(c)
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

    test "HTTP/2 worker finishes cleanly after failed compressed chunk/2 (gzip, deflate, zstd)" do
      cfg = Compress.validate!(true)
      peer = %{address: {127, 0, 0, 1}, port: 50_000}
      sock = %{address: {127, 0, 0, 1}, port: 4000}

      for enc <- ["gzip", "deflate", "zstd"] do
        req = %{
          sid: 1,
          method: "GET",
          path: "/chunked-err",
          headers: [{"accept-encoding", enc}],
          end_stream: true
        }

        conn0 =
          MuroPlug.H2.Worker.open(
            req,
            self(),
            nil,
            peer,
            sock,
            :http,
            "localhost",
            4000,
            0,
            "Thu, 01 Jan 1970 00:00:00 GMT",
            cfg
          )

        span =
          MuroPlug.Telemetry.prepare_request_span(%{
            plug: {H2ChunkErrorPlug, []},
            http_version: :"HTTP/2"
          })

        {worker, mon} =
          spawn_monitor(MuroPlug.H2.Worker, :run, [
            conn0,
            H2ChunkErrorPlug,
            [test: self()],
            self(),
            1,
            span
          ])

        # 1. send_chunked headers succeed
        assert_receive {:muro_h2, :send, {^worker, ref1}, 1, {:headers_fields, fields, false},
                        nil},
                       2_000

        assert List.keyfind(fields, "content-encoding", 0) == {"content-encoding", enc}
        send(worker, {ref1, :ok})

        # 2. chunk 1 succeeds
        assert_receive {:muro_h2, :send, {^worker, ref2}, 1, nil, {wire1, false}}, 2_000
        assert IO.iodata_length(wire1) > 0
        send(worker, {ref2, :ok})

        # 3. chunk 2 fails with {:error, :closed}; compressor is closed immediately
        assert_receive {:muro_h2, :send, {^worker, ref3}, 1, nil, {_wire2, false}}, 2_000
        send(worker, {ref3, {:error, :closed}})

        # 4. chunk 3 returns {:error, :closed} without messaging the session or raising
        assert_receive {:h2_chunk_errors, {:error, :closed}, {:error, :closed}}, 2_000

        # 5. finish_chunked sends empty END_STREAM (not touching the closed compressor)
        assert_receive {:muro_h2, :send, {^worker, ref4}, 1, nil, {<<>>, true}}, 2_000
        send(worker, {ref4, {:error, :closed}})

        # 6. Worker reports clean :span_stop (no :span_exception). The
        # session (this test) tells it the span was deferred, and it exits.
        assert_receive {:muro_h2, :span_stop, ^worker, 1, %Plug.Conn{status: 200}, _bytes, nil,
                        ref},
                       2_000

        send(worker, {:muro_h2_span, ref, :defer})
        refute_receive {:muro_h2, :span_exception, _, _, _, _, _, _, _}, 50
        assert_receive {:DOWN, ^mon, :process, ^worker, :normal}, 2_000
      end
    end
  end

  ## Helpers

  defp start_server(opts) do
    {file, opts} = Keyword.pop(opts, :file)
    {big_chunk, opts} = Keyword.pop(opts, :big_chunk)
    {incompressible_chunk, opts} = Keyword.pop(opts, :incompressible_chunk)

    plug_opts =
      [payload: @payload, large_payload: @large_payload, test: self()] ++
        if(file, do: [file: file], else: []) ++
        if(big_chunk, do: [big_chunk: big_chunk], else: []) ++
        if(incompressible_chunk, do: [incompressible_chunk: incompressible_chunk], else: [])

    serve({App, plug_opts}, opts)
  end

  # ~520 KB combining incompressible random bytes with compressible text so
  # `:zstd.stream/2` must return `{:continue, remainder, output}` multiple times.
  defp mixed_large_chunk do
    :crypto.strong_rand_bytes(400_000) <> String.duplicate("csv,row,payload,value\n", 6_000)
  end

  defp drain_closed?(s, timeout) do
    case :gen_tcp.recv(s, 0, timeout) do
      {:ok, _} -> drain_closed?(s, timeout)
      {:error, :closed} -> true
      _ -> false
    end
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
