defmodule MuroPlug.HTTP do
  @moduledoc false
  # Wire rendering and header splitting for the host. The book has
  # already validated the request head before any of this runs.

  @doc """
  Parse a book-validated HTTP/1.x request head (request line and header
  lines up to the blank line) in a single pass.

  Returns `{method, path, query, http11?, abs_host, headers, host_header}`.
  Absolute-form targets (`http://` / `https://`) still delegate their
  normalization and authority extraction to `MuroPlug.Step`.
  """
  @spec parse_head(binary()) ::
          {binary(), binary(), binary(), boolean(), binary() | nil, [{binary(), binary()}],
           binary() | nil}
  def parse_head(buf) when is_binary(buf) do
    {method, rest} = parse_method(buf)
    {path, query, http11, abs_host, rest} = parse_target_version(rest)
    {headers, host_val} = parse_header_lines(rest, abs_host, nil, [])
    {method, path, query, http11, abs_host, headers, host_val}
  end

  @doc """
  Split a header block the book has validated into Plug's
  `[{lowercase_name, value}]`. `head` is the request line, the header
  lines, and the blank line (`hend` bytes). Values are trimmed of
  optional whitespace, and on an http(s) absolute-form request any
  `Host` field's value is the URI authority — the same views as the
  book's `headerName` / `headerValue` (test/headers_test.exs compares
  them).
  """
  @spec headers(binary(), binary() | nil | :auto) :: [{binary(), binary()}]
  def headers(head, abs_host \\ :auto) when is_binary(head) do
    case :binary.match(head, "\n") do
      {pos, 1} ->
        host =
          if abs_host == :auto,
            do: abs_host_of(binary_part(head, 0, pos)),
            else: abs_host

        rest = binary_part(head, pos + 1, byte_size(head) - pos - 1)
        {list, _host_val} = parse_header_lines(rest, host, nil, [])
        list

      :nomatch ->
        []
    end
  end

  defp parse_method(<<"GET ", rest::binary>>), do: {"GET", rest}
  defp parse_method(<<"POST ", rest::binary>>), do: {"POST", rest}
  defp parse_method(<<"HEAD ", rest::binary>>), do: {"HEAD", rest}
  defp parse_method(<<"PUT ", rest::binary>>), do: {"PUT", rest}
  defp parse_method(<<"DELETE ", rest::binary>>), do: {"DELETE", rest}
  defp parse_method(<<"OPTIONS ", rest::binary>>), do: {"OPTIONS", rest}
  defp parse_method(<<"PATCH ", rest::binary>>), do: {"PATCH", rest}
  defp parse_method(bin), do: split_sp(bin, 0)

  defp parse_target_version(<<"/ HTTP/1.1\r\n", rest::binary>>), do: {"/", "", true, nil, rest}
  defp parse_target_version(<<"/ HTTP/1.0\r\n", rest::binary>>), do: {"/", "", false, nil, rest}

  defp parse_target_version(rest) do
    {raw_target, rest} = split_sp(rest, 0)
    {http11, rest} = parse_version_line(rest)
    {path, query, abs_host} = parse_target(raw_target)
    {path, query, http11, abs_host, rest}
  end

  defp split_sp(bin, pos) do
    case bin do
      <<_::binary-size(^pos), ?\s, rest::binary>> ->
        {binary_part(bin, 0, pos), rest}

      <<_::binary-size(^pos), _, _::binary>> ->
        split_sp(bin, pos + 1)

      _ ->
        {bin, <<>>}
    end
  end

  defp parse_version_line(<<"HTTP/1.1\r\n", rest::binary>>), do: {true, rest}
  defp parse_version_line(<<"HTTP/1.0\r\n", rest::binary>>), do: {false, rest}
  defp parse_version_line(<<"HTTP/1.1\n", rest::binary>>), do: {true, rest}
  defp parse_version_line(<<"HTTP/1.0\n", rest::binary>>), do: {false, rest}

  defp parse_version_line(rest) do
    case :binary.match(rest, "\n") do
      {pos, 1} ->
        http11 = pos >= 8 and binary_part(rest, 0, 8) == "HTTP/1.1"
        {http11, binary_part(rest, pos + 1, byte_size(rest) - pos - 1)}

      :nomatch ->
        {byte_size(rest) >= 8 and binary_part(rest, 0, 8) == "HTTP/1.1", <<>>}
    end
  end

  defp parse_target("/"), do: {"/", "", nil}

  defp parse_target(<<c, _::binary>> = raw) when c in [?h, ?H] do
    if MuroPlug.Step.absGood(raw) do
      {MuroPlug.Step.absPath(raw), MuroPlug.Step.absQuery(raw), MuroPlug.Step.absAuth(raw)}
    else
      split_query(raw)
    end
  end

  defp parse_target(raw), do: split_query(raw)

  defp split_query(raw) do
    case :binary.match(raw, "?") do
      :nomatch ->
        {raw, "", nil}

      {pos, 1} ->
        {binary_part(raw, 0, pos), binary_part(raw, pos + 1, byte_size(raw) - pos - 1), nil}
    end
  end

  defp abs_host_of(line) do
    case :binary.split(line, " ") do
      [_method, <<c, _::binary>> = rest] when c in [?h, ?H] ->
        [raw | _] = :binary.split(rest, " ")
        if MuroPlug.Step.absGood(raw), do: MuroPlug.Step.absAuth(raw), else: nil

      _ ->
        nil
    end
  end

  defp parse_header_lines(<<"\r\n", _::binary>>, _abs_host, host_val, acc),
    do: {:lists.reverse(acc), host_val}

  defp parse_header_lines(<<"\n", _::binary>>, _abs_host, host_val, acc),
    do: {:lists.reverse(acc), host_val}

  defp parse_header_lines(<<>>, _abs_host, host_val, acc),
    do: {:lists.reverse(acc), host_val}

  defp parse_header_lines(<<"host:", rest::binary>>, abs_host, host_val, acc),
    do: parse_header_value("host", rest, abs_host, host_val, acc)

  defp parse_header_lines(<<"Host:", rest::binary>>, abs_host, host_val, acc),
    do: parse_header_value("host", rest, abs_host, host_val, acc)

  defp parse_header_lines(<<"user-agent:", rest::binary>>, abs_host, host_val, acc),
    do: parse_header_value("user-agent", rest, abs_host, host_val, acc)

  defp parse_header_lines(<<"User-Agent:", rest::binary>>, abs_host, host_val, acc),
    do: parse_header_value("user-agent", rest, abs_host, host_val, acc)

  defp parse_header_lines(<<"accept:", rest::binary>>, abs_host, host_val, acc),
    do: parse_header_value("accept", rest, abs_host, host_val, acc)

  defp parse_header_lines(<<"Accept:", rest::binary>>, abs_host, host_val, acc),
    do: parse_header_value("accept", rest, abs_host, host_val, acc)

  defp parse_header_lines(<<"accept-encoding:", rest::binary>>, abs_host, host_val, acc),
    do: parse_header_value("accept-encoding", rest, abs_host, host_val, acc)

  defp parse_header_lines(<<"Accept-Encoding:", rest::binary>>, abs_host, host_val, acc),
    do: parse_header_value("accept-encoding", rest, abs_host, host_val, acc)

  defp parse_header_lines(<<"connection:", rest::binary>>, abs_host, host_val, acc),
    do: parse_header_value("connection", rest, abs_host, host_val, acc)

  defp parse_header_lines(<<"Connection:", rest::binary>>, abs_host, host_val, acc),
    do: parse_header_value("connection", rest, abs_host, host_val, acc)

  defp parse_header_lines(<<"content-length:", rest::binary>>, abs_host, host_val, acc),
    do: parse_header_value("content-length", rest, abs_host, host_val, acc)

  defp parse_header_lines(<<"Content-Length:", rest::binary>>, abs_host, host_val, acc),
    do: parse_header_value("content-length", rest, abs_host, host_val, acc)

  defp parse_header_lines(<<"content-type:", rest::binary>>, abs_host, host_val, acc),
    do: parse_header_value("content-type", rest, abs_host, host_val, acc)

  defp parse_header_lines(<<"Content-Type:", rest::binary>>, abs_host, host_val, acc),
    do: parse_header_value("content-type", rest, abs_host, host_val, acc)

  defp parse_header_lines(<<"cookie:", rest::binary>>, abs_host, host_val, acc),
    do: parse_header_value("cookie", rest, abs_host, host_val, acc)

  defp parse_header_lines(<<"Cookie:", rest::binary>>, abs_host, host_val, acc),
    do: parse_header_value("cookie", rest, abs_host, host_val, acc)

  defp parse_header_lines(<<"authorization:", rest::binary>>, abs_host, host_val, acc),
    do: parse_header_value("authorization", rest, abs_host, host_val, acc)

  defp parse_header_lines(<<"Authorization:", rest::binary>>, abs_host, host_val, acc),
    do: parse_header_value("authorization", rest, abs_host, host_val, acc)

  defp parse_header_lines(bin, abs_host, host_val, acc) do
    case scan_header_name(bin, bin, 0, false) do
      {:ok, name, after_colon} ->
        parse_header_value(name, after_colon, abs_host, host_val, acc)

      {:skip, next} ->
        parse_header_lines(next, abs_host, host_val, acc)

      :done ->
        {:lists.reverse(acc), host_val}
    end
  end

  defp parse_header_value(name, after_colon, abs_host, host_val, acc) do
    rest = trim_lead(after_colon)

    case :binary.match(rest, "\n") do
      {lf, 1} ->
        val_end = if lf > 0 and :binary.at(rest, lf - 1) == ?\r, do: lf - 1, else: lf

        value =
          if abs_host != nil and name == "host" do
            abs_host
          else
            trimmed_end = trim_trail_end(rest, val_end)
            binary_part(rest, 0, trimmed_end)
          end

        host_val = if host_val == nil and name == "host", do: value, else: host_val
        next = binary_part(rest, lf + 1, byte_size(rest) - lf - 1)
        parse_header_lines(next, abs_host, host_val, [{name, value} | acc])

      :nomatch ->
        len = byte_size(rest)
        val_end = if len > 0 and :binary.at(rest, len - 1) == ?\r, do: len - 1, else: len

        value =
          if abs_host != nil and name == "host" do
            abs_host
          else
            trimmed_end = trim_trail_end(rest, val_end)
            binary_part(rest, 0, trimmed_end)
          end

        host_val = if host_val == nil and name == "host", do: value, else: host_val
        {:lists.reverse([{name, value} | acc]), host_val}
    end
  end

  defp scan_header_name(<<?:, rest::binary>>, orig, len, upper?) do
    raw = binary_part(orig, 0, len)
    name = if upper?, do: String.downcase(raw, :ascii), else: raw
    {:ok, name, rest}
  end

  defp scan_header_name(<<?\n, rest::binary>>, _orig, _len, _upper?), do: {:skip, rest}

  defp scan_header_name(<<c, rest::binary>>, orig, len, _upper?) when c in ?A..?Z,
    do: scan_header_name(rest, orig, len + 1, true)

  defp scan_header_name(<<_, rest::binary>>, orig, len, upper?),
    do: scan_header_name(rest, orig, len + 1, upper?)

  defp scan_header_name(<<>>, _orig, _len, _upper?), do: :done

  @doc false
  def trim(v) do
    v = trim_lead(v)
    trimmed_end = trim_trail_end(v, byte_size(v))
    if trimmed_end == byte_size(v), do: v, else: binary_part(v, 0, trimmed_end)
  end

  defp trim_lead(<<?\s, rest::binary>>), do: trim_lead_more(rest)
  defp trim_lead(<<?\t, rest::binary>>), do: trim_lead_more(rest)
  defp trim_lead(v), do: v

  defp trim_lead_more(<<c, rest::binary>>) when c in [?\s, ?\t], do: trim_lead_more(rest)
  defp trim_lead_more(v), do: v

  defp trim_trail_end(_bin, 0), do: 0

  defp trim_trail_end(bin, len) do
    if :binary.at(bin, len - 1) in [?\s, ?\t],
      do: trim_trail_end(bin, len - 1),
      else: len
  end

  @doc """
  Status line and headers. `extra` are host headers added before Plug's.
  An HTTP/1.0 request gets an `HTTP/1.0` status line.
  """
  @spec head(:"HTTP/1.1" | :"HTTP/1.0", Plug.Conn.status(), Plug.Conn.headers(), [
          {binary(), binary()}
        ]) :: iodata()
  def head(version, status, headers, extra) do
    [
      status_line(version != :"HTTP/1.0", status),
      encode_headers(extra, encode_headers(headers, "\r\n"))
    ]
  end

  defp encode_headers([{k, v} | rest], tail),
    do: [k, ": ", v, "\r\n" | encode_headers(rest, tail)]

  defp encode_headers([], tail), do: tail

  @doc false
  # Pre-baked status lines for all standard HTTP status codes.
  @spec status_line(boolean(), Plug.Conn.status()) :: iodata()
  for code <- 100..599 do
    try do
      phrase = Plug.Conn.Status.reason_phrase(code)
      line11 = "HTTP/1.1 #{code} #{phrase}\r\n"
      line10 = "HTTP/1.0 #{code} #{phrase}\r\n"
      def status_line(true, unquote(code)), do: unquote(line11)
      def status_line(false, unquote(code)), do: unquote(line10)
    rescue
      ArgumentError -> :ok
    end
  end

  def status_line(true, status), do: ["HTTP/1.1 ", Integer.to_string(status), " Unknown\r\n"]
  def status_line(false, status), do: ["HTTP/1.0 ", Integer.to_string(status), " Unknown\r\n"]

  @doc "A protocol status the book owes: no body, and the connection closes."
  @spec status_close(non_neg_integer()) :: iodata()
  def status_close(code) do
    [
      status_line(true, code),
      "content-length: 0\r\nconnection: close\r\n",
      date_line(),
      "\r\n"
    ]
  end

  @doc "The `100 Continue` interim (span 6)."
  def continue, do: "HTTP/1.1 100 Continue\r\n\r\n"

  @doc "RFC 9110 IMF-fixdate, cached per second in the calling process."
  @spec date() :: binary()
  def date do
    now = :os.system_time(:second)

    case :erlang.get(:muro_plug_date) do
      {^now, d, _line} ->
        d

      _ ->
        d = imf(:calendar.system_time_to_universal_time(now, :second))
        :erlang.put(:muro_plug_date, {now, d, <<"date: ", d::binary, "\r\n">>})
        d
    end
  end

  @doc false
  @spec date_line() :: binary()
  def date_line do
    now = :os.system_time(:second)

    case :erlang.get(:muro_plug_date) do
      {^now, _d, line} ->
        line

      _ ->
        d = imf(:calendar.system_time_to_universal_time(now, :second))
        line = <<"date: ", d::binary, "\r\n">>
        :erlang.put(:muro_plug_date, {now, d, line})
        line
    end
  end

  @doc false
  @spec date_with_second() :: {integer(), binary()}
  def date_with_second do
    now = :os.system_time(:second)

    case :erlang.get(:muro_plug_date) do
      {^now, d, _line} ->
        {now, d}

      _ ->
        d = imf(:calendar.system_time_to_universal_time(now, :second))
        :erlang.put(:muro_plug_date, {now, d, <<"date: ", d::binary, "\r\n">>})
        {now, d}
    end
  end

  @days {"Mon", "Tue", "Wed", "Thu", "Fri", "Sat", "Sun"}
  @months {"Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"}

  defp imf({{y, mo, d} = date, {h, mi, s}}) do
    dow = elem(@days, :calendar.day_of_the_week(date) - 1)

    IO.iodata_to_binary([
      dow,
      ", ",
      pad(d),
      ?\s,
      elem(@months, mo - 1),
      ?\s,
      Integer.to_string(y),
      ?\s,
      pad(h),
      ?:,
      pad(mi),
      ?:,
      pad(s),
      " GMT"
    ])
  end

  defp pad(n) when n < 10, do: [?0, Integer.to_string(n)]
  defp pad(n), do: Integer.to_string(n)
end
