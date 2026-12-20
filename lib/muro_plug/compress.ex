defmodule MuroPlug.Compress do
  @moduledoc false
  # HTTP response compression (RFC 9110 §8.4, §12.5.3, §12.5.5) shared
  # by the HTTP/1.1 (`MuroPlug.Adapter`) and HTTP/2 (`MuroPlug.H2.Adapter`)
  # adapters.
  #
  # Disabled by default (`compress: false` -> `nil` config, zero hot-path
  # work). When enabled, negotiates an encoding from the request's
  # `accept-encoding` header(s) against the configured server preference
  # order, checks response eligibility, compresses buffered (`send_resp/4`)
  # and chunked (`send_chunked/3` + `chunk/2`) bodies, and adds
  # `content-encoding` and `vary: accept-encoding`.
  #
  # `send_file/6` is intentionally left uncompressed (matching Bandit and
  # Plug.Cowboy) so kernel zero-copy `sendfile` and `content-length` stay
  # intact; pre-compressed static assets are served by `Plug.Static` with
  # `content-encoding` already set.

  @valid_keys [
    :encodings,
    :threshold,
    :chunked,
    :incompressible_content_types,
    :deflate_options,
    :zstd_options
  ]

  @valid_deflate_keys [:level, :mem_level, :strategy, :window_bits]
  @valid_deflate_levels [:none, :default, :best_speed, :best_compression] ++ Enum.to_list(0..9)
  @valid_deflate_strategies [:default, :filtered, :huffman_only, :rle, :fixed]
  @valid_zstd_keys [:level]
  @zstd_level_range -7..22

  @default_threshold 300
  @default_deflate %{level: :default, mem_level: 8, strategy: :default, window_bits: 15}
  @default_zstd %{level: 3}

  @default_incompressible_content_types [
    "audio/*",
    "video/*",
    "image/apng",
    "image/avif",
    "image/gif",
    "image/heic",
    "image/heif",
    "image/jpeg",
    "image/jxl",
    "image/png",
    "image/webp",
    "font/woff",
    "font/woff2",
    "application/gzip",
    "application/x-gzip",
    "application/octet-stream",
    "application/pdf",
    "application/x-7z-compressed",
    "application/x-bzip2",
    "application/x-rar-compressed",
    "application/x-xz",
    "application/zip",
    "application/zstd",
    "text/event-stream"
  ]

  defstruct encodings: [],
            chunked_encodings: [],
            threshold: @default_threshold,
            incompressible_exact: MapSet.new(),
            incompressible_prefixes: [],
            deflate: @default_deflate,
            default_deflate?: true,
            zstd: @default_zstd,
            default_zstd?: true

  @type t :: %__MODULE__{
          encodings: [String.t()],
          chunked_encodings: [String.t()],
          threshold: non_neg_integer(),
          incompressible_exact: MapSet.t(String.t()),
          incompressible_prefixes: [String.t()],
          deflate: %{
            level: :zlib.zlevel(),
            mem_level: 1..9,
            strategy: :zlib.zstrategy(),
            window_bits: 9..15
          },
          default_deflate?: boolean(),
          zstd: %{level: -7..22},
          default_zstd?: boolean()
        }

  @type stream :: {:zlib, :zlib.zstream()} | {:zstd, reference()}

  ## Option validation

  @doc "Validate `:compress` option value and build a runtime config (or `nil` when off)."
  @spec validate!(term()) :: t() | nil
  def validate!(false), do: nil
  def validate!(true), do: validate!([])

  def validate!(opts) when is_list(opts) do
    unless Keyword.keyword?(opts) do
      raise ArgumentError,
            "MuroPlug: invalid :compress #{inspect(opts)}, expected a boolean or keyword list"
    end

    case Enum.uniq(Keyword.keys(opts)) -- @valid_keys do
      [] ->
        :ok

      bad ->
        raise ArgumentError,
              "MuroPlug: unknown :compress options #{inspect(bad)}, " <>
                "expected #{inspect(@valid_keys)}"
    end

    encodings = validate_encodings!(Keyword.get(opts, :encodings, default_encodings()))
    threshold = validate_threshold!(Keyword.get(opts, :threshold, @default_threshold))
    chunked = validate_chunked!(Keyword.get(opts, :chunked, true))

    {exact, prefixes} =
      validate_incompressible!(
        Keyword.get(opts, :incompressible_content_types, @default_incompressible_content_types)
      )

    deflate = validate_deflate!(Keyword.get(opts, :deflate_options, []))
    zstd = validate_zstd!(Keyword.get(opts, :zstd_options, []))

    chunked_encodings =
      if chunked do
        if zstd_flush_available?(),
          do: encodings,
          else: Enum.reject(encodings, &(&1 == "zstd"))
      else
        []
      end

    %__MODULE__{
      encodings: encodings,
      chunked_encodings: chunked_encodings,
      threshold: threshold,
      incompressible_exact: exact,
      incompressible_prefixes: prefixes,
      deflate: deflate,
      default_deflate?: deflate == @default_deflate,
      zstd: zstd,
      default_zstd?: zstd == @default_zstd
    }
  end

  def validate!(other) do
    raise ArgumentError,
          "MuroPlug: invalid :compress #{inspect(other)}, expected a boolean or keyword list"
  end

  @doc false
  def default_encodings do
    if zstd_available?(),
      do: ["zstd", "gzip", "x-gzip", "deflate"],
      else: ["gzip", "x-gzip", "deflate"]
  end

  @doc false
  def default_incompressible_content_types, do: @default_incompressible_content_types

  defp zstd_available?, do: Code.ensure_loaded?(:zstd)

  defp zstd_flush_available?,
    do: zstd_available?() and function_exported?(:zstd, :flush, 1)

  defp validate_encodings!([]) do
    raise ArgumentError,
          "MuroPlug: :compress :encodings must be a non-empty list of strings in #{inspect(default_encodings())}, " <>
            "got []"
  end

  defp validate_encodings!(list) when is_list(list) do
    supported = default_encodings()

    normalized =
      Enum.map(list, fn enc ->
        unless is_binary(enc) do
          raise ArgumentError,
                "MuroPlug: :compress :encodings entries must be strings in #{inspect(supported)}, " <>
                  "got #{inspect(enc)}"
        end

        low = ascii_downcase(enc)

        unless low in supported do
          raise ArgumentError,
                "MuroPlug: unsupported :compress encoding #{inspect(enc)}, " <>
                  "expected one of #{inspect(supported)}"
        end

        low
      end)

    Enum.uniq(normalized)
  end

  defp validate_encodings!(other) do
    raise ArgumentError,
          "MuroPlug: :compress :encodings must be a list of strings in #{inspect(default_encodings())}, " <>
            "got #{inspect(other)}"
  end

  defp validate_threshold!(n) when is_integer(n) and n >= 0, do: n

  defp validate_threshold!(other) do
    raise ArgumentError,
          "MuroPlug: :compress :threshold must be a non-negative integer, got #{inspect(other)}"
  end

  defp validate_chunked!(b) when is_boolean(b), do: b

  defp validate_chunked!(other) do
    raise ArgumentError,
          "MuroPlug: :compress :chunked must be a boolean, got #{inspect(other)}"
  end

  defp validate_incompressible!(list) when is_list(list) do
    Enum.reduce(list, {MapSet.new(), []}, fn entry, {exact, prefixes} ->
      unless is_binary(entry) do
        raise ArgumentError,
              "MuroPlug: :compress :incompressible_content_types entries must be strings, " <>
                "got #{inspect(entry)}"
      end

      norm = entry |> String.trim() |> ascii_downcase()

      case String.split(norm, "/") do
        [type, "*"] when type != "" ->
          if media_token?(type) do
            prefix = type <> "/"
            {exact, if(prefix in prefixes, do: prefixes, else: [prefix | prefixes])}
          else
            invalid_incompressible!(entry)
          end

        [type, subtype] when type != "" and subtype != "" ->
          if media_token?(type) and media_token?(subtype) do
            {MapSet.put(exact, norm), prefixes}
          else
            invalid_incompressible!(entry)
          end

        _ ->
          invalid_incompressible!(entry)
      end
    end)
    |> then(fn {exact, prefixes} -> {exact, Enum.reverse(prefixes)} end)
  end

  defp validate_incompressible!(other) do
    raise ArgumentError,
          "MuroPlug: :compress :incompressible_content_types must be a list of media type strings, " <>
            "got #{inspect(other)}"
  end

  defp invalid_incompressible!(entry) do
    raise ArgumentError,
          "MuroPlug: invalid :compress :incompressible_content_types entry #{inspect(entry)}, " <>
            "expected \"type/subtype\" or \"type/*\""
  end

  defp media_token?(bin), do: token?(bin) and :binary.match(bin, "*") == :nomatch

  defp validate_deflate!(opts) when is_list(opts) do
    unless Keyword.keyword?(opts) do
      raise ArgumentError,
            "MuroPlug: :compress :deflate_options must be a keyword list, got #{inspect(opts)}"
    end

    case Enum.uniq(Keyword.keys(opts)) -- @valid_deflate_keys do
      [] ->
        :ok

      bad ->
        raise ArgumentError,
              "MuroPlug: unknown :compress :deflate_options #{inspect(bad)}, " <>
                "expected #{inspect(@valid_deflate_keys)}"
    end

    Enum.reduce(opts, @default_deflate, fn
      {:level, v}, acc when v in @valid_deflate_levels ->
        %{acc | level: v}

      {:level, v}, _acc ->
        raise ArgumentError,
              "MuroPlug: :compress :deflate_options :level must be in #{inspect(@valid_deflate_levels)}, " <>
                "got #{inspect(v)}"

      {:mem_level, v}, acc when is_integer(v) and v in 1..9 ->
        %{acc | mem_level: v}

      {:mem_level, v}, _acc ->
        raise ArgumentError,
              "MuroPlug: :compress :deflate_options :mem_level must be in 1..9, got #{inspect(v)}"

      {:strategy, v}, acc when v in @valid_deflate_strategies ->
        %{acc | strategy: v}

      {:strategy, v}, _acc ->
        raise ArgumentError,
              "MuroPlug: :compress :deflate_options :strategy must be in #{inspect(@valid_deflate_strategies)}, " <>
                "got #{inspect(v)}"

      {:window_bits, v}, acc when is_integer(v) and v in 9..15 ->
        %{acc | window_bits: v}

      {:window_bits, v}, _acc ->
        raise ArgumentError,
              "MuroPlug: :compress :deflate_options :window_bits must be in 9..15, got #{inspect(v)}"
    end)
  end

  defp validate_deflate!(other) do
    raise ArgumentError,
          "MuroPlug: :compress :deflate_options must be a keyword list, got #{inspect(other)}"
  end

  defp validate_zstd!(opts) when is_list(opts) do
    unless Keyword.keyword?(opts) do
      raise ArgumentError,
            "MuroPlug: :compress :zstd_options must be a keyword list, got #{inspect(opts)}"
    end

    case Enum.uniq(Keyword.keys(opts)) -- @valid_zstd_keys do
      [] ->
        :ok

      bad ->
        raise ArgumentError,
              "MuroPlug: unknown :compress :zstd_options #{inspect(bad)}, " <>
                "expected #{inspect(@valid_zstd_keys)}"
    end

    Enum.reduce(opts, @default_zstd, fn
      {:level, v}, acc when is_integer(v) and v in @zstd_level_range ->
        %{acc | level: v}

      {:level, v}, _acc ->
        raise ArgumentError,
              "MuroPlug: :compress :zstd_options :level must be in #{inspect(@zstd_level_range)}, " <>
                "got #{inspect(v)}"
    end)
  end

  defp validate_zstd!(other) do
    raise ArgumentError,
          "MuroPlug: :compress :zstd_options must be a keyword list, got #{inspect(other)}"
  end

  ## Buffered responses (`send_resp/4`)

  @doc """
  Compress a buffered response when eligible. Returns `{headers, body, size}`
  where `size` is `nil` when `content-length` must be omitted:

    * when eligible and a client encoding matches on a non-`HEAD` request,
      compresses `body` and adds `content-encoding` and `vary: accept-encoding`;
    * when eligible and a client encoding matches on `HEAD`, adds
      `content-encoding` and `vary: accept-encoding` without compressing the
      body and returns `size = nil` so `content-length` is omitted (RFC 9110
      §9.3.2 / §8.6);
    * when eligible for compression but no client encoding matches, ensures
      `vary: accept-encoding` per RFC 9110 §12.5.5 and leaves `body` and
      `size` unchanged;
    * when ineligible (or compression is off), returns `{headers, body, size}`
      unchanged.
  """
  @spec compress_resp(
          t() | nil,
          [{binary(), binary()}],
          pos_integer(),
          [{binary(), binary()}],
          iodata(),
          non_neg_integer(),
          boolean()
        ) :: {[{binary(), binary()}], iodata(), non_neg_integer() | nil}
  def compress_resp(nil, _req_headers, _status, headers, body, size, _head?),
    do: {headers, body, size}

  def compress_resp(
        %__MODULE__{threshold: threshold} = cfg,
        req_headers,
        status,
        headers,
        body,
        size,
        head?
      ) do
    if size > 0 and size >= threshold and eligible_status?(status) and
         eligible_headers?(headers, cfg) do
      case negotiate(req_headers, cfg, false) do
        nil ->
          {ensure_vary_accept_encoding(headers), body, size}

        encoding when head? ->
          {put_headers(headers, encoding), <<>>, nil}

        encoding ->
          compressed = encode(body, encoding, cfg)
          {put_headers(headers, encoding), compressed, byte_size(compressed)}
      end
    else
      {headers, body, size}
    end
  end

  ## Chunked / streaming responses (`send_chunked/3` + `chunk/2`)

  @doc """
  Decide whether a chunked response should be compressed:

    * `{:compress, encoding, headers}` — compress chunks with `encoding`
      (`content-encoding` and `vary: accept-encoding` added);
    * `{:headers, headers}` — update response headers without opening a
      compressor (`vary: accept-encoding` when uncompressed, or both
      `content-encoding` and `vary: accept-encoding` on `HEAD`);
    * `:none` — ineligible or chunked compression disabled.
  """
  @spec prepare_chunked(
          t() | nil,
          [{binary(), binary()}],
          pos_integer(),
          [{binary(), binary()}],
          boolean()
        ) ::
          {:compress, String.t(), [{binary(), binary()}]}
          | {:headers, [{binary(), binary()}]}
          | :none
  def prepare_chunked(nil, _req_headers, _status, _headers, _head?), do: :none

  def prepare_chunked(
        %__MODULE__{chunked_encodings: []},
        _req_headers,
        _status,
        _headers,
        _head?
      ),
      do: :none

  def prepare_chunked(%__MODULE__{} = cfg, req_headers, status, headers, head?) do
    if eligible_status?(status) and eligible_headers?(headers, cfg) do
      case negotiate(req_headers, cfg, true) do
        nil -> {:headers, ensure_vary_accept_encoding(headers)}
        encoding when head? -> {:headers, put_headers(headers, encoding)}
        encoding -> {:compress, encoding, put_headers(headers, encoding)}
      end
    else
      :none
    end
  end

  @doc "Open a streaming compressor for `encoding`."
  @spec open_stream(String.t(), t()) :: stream()
  def open_stream("zstd", %__MODULE__{zstd: %{level: level}}) do
    {:ok, ctx} = :zstd.context(:compress, %{compressionLevel: level})
    {:zstd, ctx}
  end

  def open_stream(enc, %__MODULE__{deflate: d}) when enc in ["gzip", "x-gzip"] do
    z = :zlib.open()
    :ok = :zlib.deflateInit(z, d.level, :deflated, d.window_bits + 16, d.mem_level, d.strategy)
    {:zlib, z}
  end

  def open_stream("deflate", %__MODULE__{deflate: d}) do
    z = :zlib.open()
    :ok = :zlib.deflateInit(z, d.level, :deflated, d.window_bits, d.mem_level, d.strategy)
    {:zlib, z}
  end

  @doc "Compress and immediately flush one streaming chunk."
  @spec stream_chunk(stream(), iodata()) :: {iodata(), stream()}
  def stream_chunk({:zlib, z} = s, data), do: {:zlib.deflate(z, data, :sync), s}

  def stream_chunk({:zstd, ctx} = s, data) do
    chunks = zstd_stream(ctx, data, [])
    {:continue, flushed} = :zstd.flush(ctx)
    {:lists.reverse([flushed | chunks]), s}
  end

  # `:zstd.stream/2` returns `{:continue, remainder, output}` whenever `data`
  # exceeds one internal output buffer; loop until the entire chunk is consumed.
  defp zstd_stream(ctx, data, acc) do
    case :zstd.stream(ctx, data) do
      {:continue, out} -> [out | acc]
      {:continue, rest, out} -> zstd_stream(ctx, rest, [out | acc])
    end
  end

  @doc "Finish a streaming compressor, returning final trailer bytes and closing the handle."
  @spec finish_stream(stream() | nil) :: iodata()
  def finish_stream(nil), do: <<>>

  def finish_stream({:zlib, z} = s) do
    try do
      :zlib.deflate(z, <<>>, :finish)
    rescue
      ArgumentError -> <<>>
      ErlangError -> <<>>
    after
      close_stream(s)
    end
  end

  def finish_stream({:zstd, ctx} = s) do
    try do
      {:done, tail} = :zstd.finish(ctx, <<>>)
      tail
    rescue
      ArgumentError -> <<>>
    after
      close_stream(s)
    end
  end

  @doc "Close a streaming compressor handle without raising."
  @spec close_stream(stream() | nil) :: :ok
  def close_stream(nil), do: :ok

  def close_stream({:zlib, z}) do
    :zlib.close(z)
    :ok
  rescue
    _ -> :ok
  end

  def close_stream({:zstd, ctx}) do
    :zstd.close(ctx)
    :ok
  rescue
    _ -> :ok
  end

  ## Content-Encoding negotiation (RFC 9110 §12.5.3)

  @doc """
  Pick the best response encoding from request `accept-encoding` header(s)
  according to RFC 9110 §12.5.3, or `nil` when no compression encoding matches.
  """
  @spec negotiate([{binary(), binary()}], t(), boolean()) :: String.t() | nil
  def negotiate(req_headers, %__MODULE__{} = cfg, chunked? \\ false) do
    candidates = if chunked?, do: cfg.chunked_encodings, else: cfg.encodings

    if candidates == [] do
      nil
    else
      case parse_accept_encoding(req_headers) do
        nil -> nil
        weights -> pick_encoding(candidates, weights)
      end
    end
  end

  defp parse_accept_encoding(headers) do
    {saw?, weights} =
      Enum.reduce(headers, {false, %{}}, fn {name, value}, {saw?, acc} ->
        if accept_encoding_name?(name) do
          {true, parse_ae_value(value, acc)}
        else
          {saw?, acc}
        end
      end)

    if saw? and map_size(weights) > 0, do: weights, else: nil
  end

  defp accept_encoding_name?("accept-encoding"), do: true

  defp accept_encoding_name?(name) when byte_size(name) == 15,
    do: ascii_downcase(name) == "accept-encoding"

  defp accept_encoding_name?(_), do: false

  defp parse_ae_value(value, acc) when is_binary(value) do
    value
    |> :binary.split(",", [:global])
    |> Enum.reduce(acc, fn part, map ->
      case parse_ae_item(part) do
        {coding, q} -> Map.update(map, coding, q, &max(&1, q))
        :invalid -> map
      end
    end)
  end

  defp parse_ae_item(part) do
    case :binary.split(part, ";", [:global]) do
      [raw_coding] ->
        coding = raw_coding |> trim_ows() |> ascii_downcase()
        if valid_coding?(coding), do: {coding, 1000}, else: :invalid

      [raw_coding | params] ->
        coding = raw_coding |> trim_ows() |> ascii_downcase()

        if valid_coding?(coding) do
          case parse_q_params(params, nil) do
            {:ok, q} -> {coding, q}
            :invalid -> :invalid
          end
        else
          :invalid
        end
    end
  end

  defp parse_q_params([], nil), do: {:ok, 1000}
  defp parse_q_params([], q), do: {:ok, q}

  defp parse_q_params([param | rest], seen) do
    trimmed = trim_ows(param)

    cond do
      trimmed == "" ->
        :invalid

      seen != nil ->
        :invalid

      true ->
        case :binary.split(trimmed, "=") do
          [k, v] ->
            if ascii_downcase(trim_ows(k)) == "q" do
              case parse_qvalue(trim_ows(v)) do
                {:ok, q} -> parse_q_params(rest, q)
                :invalid -> :invalid
              end
            else
              :invalid
            end

          _ ->
            :invalid
        end
    end
  end

  # RFC 9110 §12.4.2: qvalue = ( "0" [ "." 0*3DIGIT ] ) / ( "1" [ "." 0*3("0") ] )
  defp parse_qvalue("1"), do: {:ok, 1000}
  defp parse_qvalue("1."), do: {:ok, 1000}
  defp parse_qvalue("1.0"), do: {:ok, 1000}
  defp parse_qvalue("1.00"), do: {:ok, 1000}
  defp parse_qvalue("1.000"), do: {:ok, 1000}
  defp parse_qvalue("0"), do: {:ok, 0}
  defp parse_qvalue("0."), do: {:ok, 0}

  defp parse_qvalue(<<"0.", a>>) when a in ?0..?9,
    do: {:ok, (a - ?0) * 100}

  defp parse_qvalue(<<"0.", a, b>>) when a in ?0..?9 and b in ?0..?9,
    do: {:ok, (a - ?0) * 100 + (b - ?0) * 10}

  defp parse_qvalue(<<"0.", a, b, c>>) when a in ?0..?9 and b in ?0..?9 and c in ?0..?9,
    do: {:ok, (a - ?0) * 100 + (b - ?0) * 10 + (c - ?0)}

  defp parse_qvalue(_), do: :invalid

  defp valid_coding?(""), do: false
  defp valid_coding?("*"), do: true
  defp valid_coding?(bin), do: token?(bin)

  defp token?(<<>>), do: true

  defp token?(<<c, rest::binary>>)
       when c in ?a..?z or c in ?0..?9 or c in ~c"!#$%&'*+-.^_`|~",
       do: token?(rest)

  defp token?(_), do: false

  defp pick_encoding(candidates, weights) do
    wildcard = Map.get(weights, "*", 0)

    {best_enc, best_q} =
      Enum.reduce(candidates, {nil, 0}, fn enc, {best_enc, best_q} ->
        q = effective_q(enc, weights, wildcard)
        if q > best_q, do: {enc, q}, else: {best_enc, best_q}
      end)

    cond do
      best_enc == nil ->
        nil

      Map.get(weights, "identity", -1) > best_q ->
        nil

      true ->
        best_enc
    end
  end

  defp effective_q(enc, weights, wildcard) do
    case Map.fetch(weights, enc) do
      {:ok, q} ->
        q

      :error ->
        # Do not let legacy alias `x-gzip` bypass an explicit `gzip;q=0` via `*`.
        if enc == "x-gzip" and Map.get(weights, "gzip") == 0 do
          0
        else
          wildcard
        end
    end
  end

  ## Eligibility and response headers

  defp eligible_status?(status) when status in 100..199, do: false
  defp eligible_status?(204), do: false
  defp eligible_status?(206), do: false
  defp eligible_status?(304), do: false
  defp eligible_status?(_), do: true

  defp eligible_headers?([], _cfg), do: true

  defp eligible_headers?([{name, value} | rest], cfg) do
    case ascii_downcase(to_string(name)) do
      "content-encoding" ->
        false

      "content-range" ->
        false

      "content-digest" ->
        false

      "repr-digest" ->
        false

      "content-md5" ->
        false

      "cache-control" ->
        if no_transform?(value), do: false, else: eligible_headers?(rest, cfg)

      "etag" ->
        if strong_etag?(value), do: false, else: eligible_headers?(rest, cfg)

      "content-type" ->
        if incompressible_type?(value, cfg), do: false, else: eligible_headers?(rest, cfg)

      _ ->
        eligible_headers?(rest, cfg)
    end
  end

  defp no_transform?(value) do
    value
    |> to_string()
    |> :binary.split(",", [:global])
    |> Enum.any?(fn directive ->
      directive |> trim_ows() |> ascii_downcase() == "no-transform"
    end)
  end

  # RFC 9110 §8.8.3: weak ETag prefix `W/` is case-sensitive.
  defp strong_etag?(value) do
    case value |> to_string() |> trim_ows() do
      <<"W/", _::binary>> -> false
      _ -> true
    end
  end

  defp incompressible_type?(value, %__MODULE__{
         incompressible_exact: exact,
         incompressible_prefixes: prefixes
       }) do
    if MapSet.size(exact) == 0 and prefixes == [] do
      false
    else
      media_type =
        value
        |> to_string()
        |> :binary.split(";")
        |> hd()
        |> trim_ows()
        |> ascii_downcase()

      MapSet.member?(exact, media_type) or
        Enum.any?(prefixes, &String.starts_with?(media_type, &1))
    end
  end

  @doc false
  @spec put_headers([{binary(), binary()}], String.t()) :: [{binary(), binary()}]
  def put_headers(headers, encoding) do
    headers = ensure_vary_accept_encoding(headers)
    [{"content-encoding", encoding} | headers]
  end

  defp ensure_vary_accept_encoding(headers) do
    if vary_covered?(headers) do
      headers
    else
      case append_vary(headers, []) do
        {:updated, updated} -> updated
        :not_found -> [{"vary", "accept-encoding"} | headers]
      end
    end
  end

  defp vary_covered?(headers) do
    Enum.any?(headers, fn {name, value} ->
      if vary_name?(name) do
        value
        |> to_string()
        |> :binary.split(",", [:global])
        |> Enum.any?(fn field ->
          token = field |> trim_ows() |> ascii_downcase()
          token == "*" or token == "accept-encoding"
        end)
      else
        false
      end
    end)
  end

  defp append_vary([], _acc), do: :not_found

  defp append_vary([{name, value} | rest], acc) do
    if vary_name?(name) do
      trimmed = value |> to_string() |> trim_ows()
      merged = if trimmed == "", do: "accept-encoding", else: trimmed <> ", accept-encoding"
      {:updated, Enum.reverse(acc, [{"vary", merged} | rest])}
    else
      append_vary(rest, [{name, value} | acc])
    end
  end

  defp vary_name?("vary"), do: true

  defp vary_name?(name) when is_binary(name) and byte_size(name) == 4,
    do: ascii_downcase(name) == "vary"

  defp vary_name?(_), do: false

  ## One-shot encoding (`send_resp/4`)

  defp encode(body, "zstd", %__MODULE__{default_zstd?: true}) do
    body |> :zstd.compress() |> unwrap_binary()
  end

  defp encode(body, "zstd", %__MODULE__{zstd: %{level: level}}) do
    body |> :zstd.compress(%{compressionLevel: level}) |> unwrap_binary()
  end

  defp encode(body, enc, %__MODULE__{default_deflate?: true}) when enc in ["gzip", "x-gzip"] do
    :zlib.gzip(body)
  end

  defp encode(body, "deflate", %__MODULE__{default_deflate?: true}) do
    :zlib.compress(body)
  end

  defp encode(body, enc, %__MODULE__{deflate: d}) when enc in ["gzip", "x-gzip"] do
    zlib_one_shot(body, d.level, d.window_bits + 16, d.mem_level, d.strategy)
  end

  defp encode(body, "deflate", %__MODULE__{deflate: d}) do
    zlib_one_shot(body, d.level, d.window_bits, d.mem_level, d.strategy)
  end

  defp zlib_one_shot(body, level, window_bits, mem_level, strategy) do
    z = :zlib.open()

    try do
      :ok = :zlib.deflateInit(z, level, :deflated, window_bits, mem_level, strategy)
      z |> :zlib.deflate(body, :finish) |> unwrap_binary()
    after
      :zlib.close(z)
    end
  end

  defp unwrap_binary(bin) when is_binary(bin), do: bin
  defp unwrap_binary([bin]) when is_binary(bin), do: bin
  defp unwrap_binary(iodata), do: IO.iodata_to_binary(iodata)

  ## ASCII helpers

  defp trim_ows(bin), do: bin |> trim_leading_ows() |> trim_trailing_ows()

  defp trim_leading_ows(<<c, rest::binary>>) when c in [?\s, ?\t], do: trim_leading_ows(rest)
  defp trim_leading_ows(bin), do: bin

  defp trim_trailing_ows(<<>>), do: <<>>

  defp trim_trailing_ows(bin) do
    last = byte_size(bin) - 1

    if :binary.at(bin, last) in [?\s, ?\t] do
      trim_trailing_ows(binary_part(bin, 0, last))
    else
      bin
    end
  end

  defp ascii_downcase(bin) when is_binary(bin) do
    if has_upper?(bin), do: String.downcase(bin, :ascii), else: bin
  end

  defp has_upper?(<<>>), do: false
  defp has_upper?(<<c, _::binary>>) when c in ?A..?Z, do: true
  defp has_upper?(<<_, rest::binary>>), do: has_upper?(rest)
end
