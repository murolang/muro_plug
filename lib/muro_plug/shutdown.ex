defmodule MuroPlug.Shutdown do
  @moduledoc false
  # Whether this connection process has been asked to shut down and has
  # not yet left its current callback.
  #
  # Thousand Island traps exits. On an orderly server shutdown the
  # supervisor's `exit(pid, :shutdown)` becomes `{:EXIT, parent, :shutdown}`
  # in the mailbox. The gen_server loop turns that message into
  # `terminate(:shutdown, _)` (and then `handle_shutdown/2`) only once the
  # current callback returns. While a Plug is running, the message sits
  # unread. `pending?/0` looks for it without consuming it, so the loop
  # still shuts the process down afterwards.

  @pin {__MODULE__, :pin}

  @doc false
  # A test pins `pending?/0` for this process so the check in `serve/3`
  # can be the one that first sees shutdown. Production leaves it unset.
  def pin(fun) when is_function(fun, 0) do
    Process.put(@pin, fun)
    :ok
  end

  @doc """
  True when this process's supervisor has delivered `{:EXIT, _, :shutdown}`
  and the gen_server loop has not handled it yet.
  """
  @spec pending?() :: boolean()
  def pending? do
    case :erlang.get(@pin) do
      :undefined -> mailbox_pending?()
      fun when is_function(fun, 0) -> fun.()
      _ -> mailbox_pending?()
    end
  end

  defp mailbox_pending? do
    case :erlang.process_info(self(), :message_queue_len) do
      {:message_queue_len, 0} -> false
      {:message_queue_len, _} -> parent_shutdown?()
      _ -> false
    end
  end

  defp parent_shutdown? do
    case :erlang.get(:"$ancestors") do
      [parent | _] = ancestors ->
        case :erlang.process_info(self(), :messages) do
          {:messages, messages} -> has_shutdown?(messages, parent, ancestors)
          _ -> false
        end

      ancestor when is_pid(ancestor) ->
        case :erlang.process_info(self(), :messages) do
          {:messages, messages} -> has_shutdown?(messages, ancestor, [ancestor])
          _ -> false
        end

      _ ->
        false
    end
  end

  defp has_shutdown?([{:EXIT, parent, :shutdown} | _], parent, _ancestors), do: true

  defp has_shutdown?([{:EXIT, from, :shutdown} | rest], parent, ancestors) do
    if :lists.member(from, ancestors), do: true, else: has_shutdown?(rest, parent, ancestors)
  end

  defp has_shutdown?([_ | rest], parent, ancestors),
    do: has_shutdown?(rest, parent, ancestors)

  defp has_shutdown?([], _parent, _ancestors), do: false
end
