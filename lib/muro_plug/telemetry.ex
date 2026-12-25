defmodule MuroPlug.Telemetry do
  @moduledoc """
  Telemetry spans for HTTP requests and WebSocket connections.

  Events use the same shape as Bandit's, with the prefix `[:muro_plug, ...]`
  in place of `[:bandit, ...]`. A handler written for Bandit follows them
  by renaming that prefix. `:telemetry.execute/3` is the only call on the
  hot path. With no handler attached it returns `:ok` after the handler
  table lookup and does not run user code. Metadata is the conn and a
  handful of small terms that already exist. Nothing is logged or
  formatted in order to emit.

  A span that has emitted `:start` ends with exactly one of `:stop` or
  `:exception`. A second end is ignored. On HTTP/1 and on a WebSocket
  that guard is the process that opened the span. On HTTP/2 the worker
  and the connection share one claim, so exactly one of them emits
  the ending.

  Over HTTP/1.1, `:start` and the ending run in the connection
  process, which is also the Plug's process. Over HTTP/2, the stream's
  worker emits `:start` before it calls the Plug, and emits `:stop` or
  `:exception` after the Plug returns, in that same process. A handler
  can store a value in the process on `:start` and the Plug will see
  it. The connection emits the ending only when the worker does not:
  the worker was stopped halfway (a client `RST_STREAM`, a connection
  close, or a timeout), or an async response write outlived the worker
  (the `:stop` waits for the bytes actually written). If the worker
  never ran, the connection emits `:start` and then the ending, so the
  span stays paired. A request the connection rejects itself (for
  example `CONNECT`) is started and ended in the connection process,
  because there is no worker.

  ## `[:muro_plug, :request, *]`

  One HTTP request on HTTP/1.0, HTTP/1.1, or HTTP/2.

  * `[:muro_plug, :request, :start]`

    Measurements:

    * `:monotonic_time` - `System.monotonic_time/0` at the start of the
      span, which is not the same instant on HTTP/1 and HTTP/2.

      On HTTP/1.0 and HTTP/1.1 it is when the request's first byte was
      accepted. The `:start` event is emitted when the request is
      runnable (the Plug is entered) or, when the request ends without
      the Plug (a protocol rejection, a timeout, or a shutdown of a
      partial request whose `req_at` is set), at that ending. The
      measurement is still that earlier first-byte time.

      On HTTP/2 it is when the span opens: the request's HEADERS block
      is complete and the stream's Plug is about to run, or the
      connection rejects the request itself (for example `CONNECT`).
      It is not backdated to an earlier frame or to the connection's
      first byte.

    Metadata:

    * `:telemetry_span_context` - a unique reference
    * `:connection_telemetry_span_context` - the Thousand Island
      connection span's context, when the socket has one
    * `:conn` - the `Plug.Conn`. Absent when the request was rejected
      before a conn could be built
    * `:plug` - `{module, opts}`
    * `:http_version` - `:"HTTP/1.0"`, `:"HTTP/1.1"`, or `:"HTTP/2"`

  * `[:muro_plug, :request, :stop]`

    The request finished. This includes a response the Plug sent, a
    protocol rejection (`400`, `413`, `414`, `417`, `431`, `501`, and
    the other statuses the book or the HTTP/2 connection writes without
    a Plug), a client disconnect, a read timeout, and a shutdown that
    closes a request the Plug was not called for.

    Measurements:

    * `:monotonic_time` - when the span ended
    * `:duration` - native time since `:monotonic_time` of `:start`
    * `:req_body_bytes` - request body octets accepted for this request.
      A buffered body counts in full. A streamed body counts the prefix
      already buffered plus the octets `read_req_body/2` pulled. On
      HTTP/2 it counts DATA payload octets delivered to the stream,
      whether or not the Plug read them
    * `:resp_body_bytes` - response body octets written, not including
      the status line, headers, or chunk framing. `HEAD` and a bodyless
      status count `0`

    Metadata: the `:start` keys, plus:

    * `:conn` - the conn after the Plug returns, when there is one.
      `conn.status` is the response status
    * `:status` - the response status, including when no conn was built
    * `:error` - set when the span did not finish with a normal
      response: `{:protocol, status}` for a rejection the book or the
      connection answered, `:closed` for a peer disconnect or a failed
      write, `:timeout` for a read timeout, `:shutdown` for a request
      abandoned because the server is shutting down, `:unsent` when the
      Plug returned without a response (the connection then writes
      500), `:closed` when an HTTP/2 worker is killed because the
      connection or stream ended.

      `MuroPlug.WebSocket.UpgradeError` and
      `WebSockAdapter.UpgradeError` end this span with `:stop` and
      `error: {:protocol, status}` (`400`, or `426` when the version
      is not 13). They are not `:exception`: the handshake was refused
      before a WebSocket span exists.

  * `[:muro_plug, :request, :exception]`

    The Plug (or the HTTP/2 worker running it) raised, threw, or exited.
    The connection still writes its error response where it can. There
    is no `:stop` for this span. `MuroPlug.WebSocket.UpgradeError` and
    `WebSockAdapter.UpgradeError` do not take this path; they end the
    request span with `:stop` and `error: {:protocol, status}`.

    Measurements: `:monotonic_time` and `:duration`. On HTTP/2, also
    `:req_body_bytes` and `:resp_body_bytes`: DATA octets the session
    had delivered and written when the worker failed. When that session
    has written any response DATA, `:resp_body_bytes` is that total
    rather than a smaller tally from before the failure.

    Metadata: the `:start` keys, plus `:kind` (`:error`, `:exit`, or
    `:throw`), `:exception` (the raised value), and `:stacktrace`.

  ## `[:muro_plug, :websocket, *]`

  One upgraded WebSocket connection, after the opening HTTP request's
  span has stopped.

  * `[:muro_plug, :websocket, :start]`

    Measurements:

    * `:monotonic_time`
    * `:compress` - `true` when `permessage-deflate` was negotiated,
      otherwise `false`

    Metadata:

    * `:telemetry_span_context`
    * `:connection_telemetry_span_context` - when the socket has one
    * `:origin_telemetry_span_context` - the request span this upgrade
      came from
    * `:websock` - the WebSock module

  * `[:muro_plug, :websocket, :stop]`

    The connection finished (`:normal`, `:remote`, `:shutdown`,
    `:timeout`, or a socket error). A callback that raises uses
    `:exception` instead of `:stop`, and the connection still closes
    with 1011.

    Measurements:

    * `:monotonic_time`
    * `:duration`
    * `:recv_text_frame_count`, `:recv_text_frame_bytes`
    * `:recv_binary_frame_count`, `:recv_binary_frame_bytes`
    * `:recv_ping_frame_count`, `:recv_ping_frame_bytes`
    * `:recv_pong_frame_count`, `:recv_pong_frame_bytes`
    * `:recv_connection_close_frame_count`,
      `:recv_connection_close_frame_bytes`
    * `:recv_continuation_frame_count`, `:recv_continuation_frame_bytes`
    * `:send_text_frame_count`, `:send_text_frame_bytes`
    * `:send_binary_frame_count`, `:send_binary_frame_bytes`
    * `:send_ping_frame_count`, `:send_ping_frame_bytes`
    * `:send_pong_frame_count`, `:send_pong_frame_bytes`
    * `:send_connection_close_frame_count`,
      `:send_connection_close_frame_bytes`
    * `:send_continuation_frame_count`, `:send_continuation_frame_bytes`

    Counts are frames. Byte measurements are the frame payload, the
    compressed payload when `permessage-deflate` is in use. A close
    payload of a status code is 2 octets.

    Metadata: the `:start` keys, plus `:error` when the connection
    ended from a socket or protocol error (`{:error, reason}` from
    `WebSock.terminate/2`). A clean close, a client close, a shutdown
    1001, and an idle timeout do not set `:error`.

  * `[:muro_plug, :websocket, :exception]`

    A WebSock callback raised, threw, or exited. Measurements are
    `:monotonic_time` and `:duration` (frame counters are not included;
    the connection closes with 1011). Metadata adds `:kind`,
    `:exception`, and `:stacktrace`.
  """

  defstruct [:name, :context, :start_time, :metadata, claim: nil, start_claim: nil]

  @type t :: %__MODULE__{
          name: :request | :websocket,
          context: reference(),
          start_time: integer(),
          metadata: :telemetry.event_metadata(),
          claim: reference() | nil,
          start_claim: reference() | nil
        }

  @doc false
  @spec start_span(atom(), :telemetry.event_measurements(), :telemetry.event_metadata()) :: t()
  def start_span(name, measurements \\ %{}, metadata \\ %{}) when is_atom(name) do
    {start_time, measurements} =
      case measurements do
        %{monotonic_time: t} ->
          {t, measurements}

        _ ->
          t = :erlang.monotonic_time()
          {t, Map.put(measurements, :monotonic_time, t)}
      end

    context = make_ref()
    metadata = Map.put(metadata, :telemetry_span_context, context)

    # Open only until emit_end. Recording ended spans would leave one
    # entry per request in a keep-alive connection or an HTTP/2 session.
    # This path emits `:start` in the calling process. HTTP/1.1 and
    # WebSocket end the span here too. An HTTP/2 request uses
    # `prepare_request_span/1` instead, so the worker can emit `:start`.
    :erlang.put({__MODULE__, :open, context}, true)
    :telemetry.execute([:muro_plug, name, :start], measurements, metadata)

    %__MODULE__{
      name: name,
      context: context,
      start_time: start_time,
      metadata: metadata
    }
  end

  @doc false
  # An HTTP/2 request span that has not emitted `:start`. The worker
  # claims the start before it calls the Plug. The connection claims
  # the ending if the worker does not. `start_time` is this moment:
  # HEADERS are complete and the Plug is about to run.
  @spec prepare_request_span(:telemetry.event_metadata()) :: t()
  def prepare_request_span(metadata) when is_map(metadata) do
    start_time = :erlang.monotonic_time()
    context = make_ref()

    %__MODULE__{
      name: :request,
      context: context,
      start_time: start_time,
      metadata: Map.put(metadata, :telemetry_span_context, context),
      claim: :atomics.new(1, []),
      start_claim: :atomics.new(1, [])
    }
  end

  @doc false
  # Point the span's conn at the worker. The session and the worker
  # each hold a copy of the span, so both set this before anyone emits.
  @spec put_conn_owner(t(), pid()) :: t()
  def put_conn_owner(%__MODULE__{metadata: %{conn: %Plug.Conn{} = conn} = meta} = span, pid)
      when is_pid(pid) do
    %{span | metadata: %{meta | conn: %{conn | owner: pid}}}
  end

  def put_conn_owner(%__MODULE__{} = span, _pid), do: span

  @doc false
  # Emit `:start` if no one else has. `:ok` either way.
  @spec claim_start(t()) :: :ok
  def claim_start(%__MODULE__{start_claim: ref} = span) when is_reference(ref) do
    if :atomics.compare_exchange(ref, 1, 0, 1) == :ok do
      :erlang.put({__MODULE__, :open, span.context}, true)

      :telemetry.execute(
        [:muro_plug, span.name, :start],
        %{monotonic_time: span.start_time},
        span.metadata
      )
    end

    :ok
  end

  def claim_start(%__MODULE__{}), do: :ok

  @doc false
  # Emit `:stop` or `:exception` if no one else has. Measurements gain
  # `:monotonic_time` and `:duration` here, at the moment of the emit.
  # `metadata` is already the full event metadata.
  @spec claim_end(t(), :stop | :exception, map(), map()) :: :ok
  def claim_end(%__MODULE__{} = span, event, measurements, metadata)
      when event in [:stop, :exception] do
    if claim_end?(span) do
      now = :erlang.monotonic_time()
      :erlang.erase({__MODULE__, :open, span.context})

      measurements =
        measurements
        |> Map.put(:monotonic_time, now)
        |> Map.put(:duration, now - span.start_time)

      :telemetry.execute([:muro_plug, span.name, event], measurements, metadata)
    end

    :ok
  end

  defp claim_end?(%__MODULE__{claim: ref}) when is_reference(ref) do
    :atomics.compare_exchange(ref, 1, 0, 1) == :ok
  end

  defp claim_end?(%__MODULE__{context: context}) do
    :erlang.erase({__MODULE__, :open, context}) != :undefined
  end

  @doc false
  @spec start_request_span(integer(), :telemetry.event_metadata(), Plug.Conn.t()) :: t()
  def start_request_span(start_time, base_meta, conn) do
    context = make_ref()
    metadata = %{base_meta | conn: conn, telemetry_span_context: context}
    :erlang.put({__MODULE__, :open, context}, true)
    :telemetry.execute([:muro_plug, :request, :start], %{monotonic_time: start_time}, metadata)

    %__MODULE__{
      name: :request,
      context: context,
      start_time: start_time,
      metadata: metadata
    }
  end

  @doc false
  @spec stop_request_span(t(), Plug.Conn.t(), non_neg_integer(), non_neg_integer()) :: integer()
  def stop_request_span(%__MODULE__{} = span, resp_conn, req_bytes, resp_bytes) do
    now = :erlang.monotonic_time()

    if :erlang.erase({__MODULE__, :open, span.context}) != :undefined do
      measurements = %{
        monotonic_time: now,
        duration: now - span.start_time,
        req_body_bytes: req_bytes,
        resp_body_bytes: resp_bytes
      }

      metadata =
        case resp_conn.status do
          nil -> %{span.metadata | conn: resp_conn}
          status -> span.metadata |> Map.put(:conn, resp_conn) |> Map.put(:status, status)
        end

      :telemetry.execute([:muro_plug, :request, :stop], measurements, metadata)
    end

    now
  end

  @doc false
  @spec stop_span(t(), :telemetry.event_measurements(), :telemetry.event_metadata()) :: :ok
  def stop_span(%__MODULE__{} = span, measurements \\ %{}, metadata \\ %{}) do
    now = :erlang.monotonic_time()

    measurements =
      measurements
      |> Map.put(:monotonic_time, now)
      |> Map.put(:duration, now - span.start_time)

    emit_end(span, :stop, measurements, Map.merge(span.metadata, metadata))
  end

  @doc false
  @spec span_exception(
          t(),
          Exception.kind(),
          term(),
          Exception.stacktrace(),
          :telemetry.event_metadata(),
          :telemetry.event_measurements()
        ) :: :ok
  def span_exception(
        %__MODULE__{} = span,
        kind,
        reason,
        stacktrace,
        metadata \\ %{},
        measurements \\ %{}
      ) do
    now = :erlang.monotonic_time()

    metadata =
      span.metadata
      |> Map.merge(metadata)
      |> Map.merge(%{kind: kind, exception: reason, stacktrace: stacktrace})

    measurements =
      measurements
      |> Map.put(:monotonic_time, now)
      |> Map.put(:duration, now - span.start_time)

    emit_end(span, :exception, measurements, metadata)
  end

  @doc false
  # Thousand Island's connection span context, or nil when the socket
  # has none (a test double, a socket already cleared).
  @spec connection_context(term()) :: reference() | nil
  def connection_context(%{span: %{telemetry_span_context: context}}) when is_reference(context),
    do: context

  def connection_context(_), do: nil

  @doc false
  @spec reset_bytes() :: :ok
  def reset_bytes do
    :erlang.put({__MODULE__, :req}, 0)
    :erlang.put({__MODULE__, :resp}, 0)
    :ok
  end

  @doc false
  @spec add_req(non_neg_integer()) :: :ok
  def add_req(n) when is_integer(n) and n > 0 do
    :erlang.put({__MODULE__, :req}, req_bytes() + n)
    :ok
  end

  def add_req(_n), do: :ok

  @doc false
  @spec add_resp(non_neg_integer()) :: :ok
  def add_resp(n) when is_integer(n) and n > 0 do
    :erlang.put({__MODULE__, :resp}, resp_bytes() + n)
    :ok
  end

  def add_resp(_n), do: :ok

  @doc false
  @spec req_bytes() :: non_neg_integer()
  def req_bytes do
    case :erlang.get({__MODULE__, :req}) do
      :undefined -> 0
      n -> n
    end
  end

  @doc false
  @spec resp_bytes() :: non_neg_integer()
  def resp_bytes do
    case :erlang.get({__MODULE__, :resp}) do
      :undefined -> 0
      n -> n
    end
  end

  @doc false
  # Frame counters for a WebSocket `:stop`. Every key is present.
  @spec websocket_measurements(map()) :: :telemetry.event_measurements()
  def websocket_measurements(counts) when is_map(counts) do
    Enum.reduce(websocket_ops(), %{}, fn {op, name}, acc ->
      {recv_n, recv_b} = Map.get(counts, {:recv, op}, {0, 0})
      {send_n, send_b} = Map.get(counts, {:send, op}, {0, 0})

      acc
      |> Map.put(:"recv_#{name}_frame_count", recv_n)
      |> Map.put(:"recv_#{name}_frame_bytes", recv_b)
      |> Map.put(:"send_#{name}_frame_count", send_n)
      |> Map.put(:"send_#{name}_frame_bytes", send_b)
    end)
  end

  defp websocket_ops do
    [
      text: "text",
      binary: "binary",
      ping: "ping",
      pong: "pong",
      close: "connection_close",
      continuation: "continuation"
    ]
  end

  # `true` when this process still had the span open. A second end, or an
  # end for a span this process did not open, finds nothing and is ignored.
  defp emit_end(%__MODULE__{} = span, event, measurements, metadata) do
    if :erlang.erase({__MODULE__, :open, span.context}) != :undefined do
      :telemetry.execute([:muro_plug, span.name, event], measurements, metadata)
    end

    :ok
  end
end
