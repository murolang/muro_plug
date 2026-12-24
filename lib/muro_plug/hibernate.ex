defmodule MuroPlug.Hibernate do
  @moduledoc false

  # Idle HTTP/1.1 and HTTP/2 connections hibernate inside their own
  # receive loop. That loop runs under Thousand Island's
  # `handle_connection/2` or `handle_data/3`. The tuple it returns
  # (`{:close, ...}`, `{:error, ...}`, or a WebSocket
  # `{:continue, ws, {:persistent, timeout}}`) has to get back to
  # `ThousandIsland.Handler`, which runs `terminate/2` and stops the
  # connection telemetry span.
  #
  # `:erlang.hibernate/3` discards the call stack. The tuple would then
  # be the return value of a fresh top-level call, the process would
  # exit `normal`, and `terminate/2` would not run. `:erlang.hibernate/0`
  # (OTP 28 and newer) compacts the heap the same way and returns to
  # the caller once the next message arrives, so the stack stays.
  #
  # OTP 27 has no `:erlang.hibernate/0`. The two loops skip hibernation
  # there. WebSocket connections hibernate through GenServer
  # `hibernate_after`, which is safe on every OTP this library supports.

  @doc false
  # True when the running OTP has `:erlang.hibernate/0` (OTP 28+).
  @spec enabled?() :: boolean()
  def enabled?, do: function_exported?(:erlang, :hibernate, 0)
end
