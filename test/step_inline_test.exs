defmodule MuroPlug.StepInlineTest do
  # muro 0.27.8 writes `@compile {:inline, ...}` on helpers, and the
  # mix compiler still injects the step's word-predicate list plus the
  # module-wide inliner. This checks the beam that mix loaded.
  use ExUnit.Case, async: true

  test "the compiled step beam has no local calls to the inlined helpers" do
    # `:code.which/1` is an empty path in the VM that just ran
    # `Code.compile_string/2` (a fresh `mix test`). The beam on disk is
    # the one the compiler wrote and the one a new VM loads.
    path =
      Mix.Project.compile_path()
      |> Path.join("Elixir.MuroPlug.Step.beam")
      |> String.to_charlist()

    assert File.regular?(List.to_string(path))

    {:beam_file, MuroPlug.Step, _exports, _attrs, _compile, code} = :beam_disasm.file(path)

    entries =
      Map.new(code, fn {:function, name, arity, entry, _instrs} ->
        {{name, arity}, entry}
      end)

    targets = Mix.Tasks.Compile.MuroInline.inline()
    missing = Enum.reject(targets, &Map.has_key?(entries, &1))
    assert missing == []

    labels =
      targets
      |> Enum.map(&Map.fetch!(entries, &1))
      |> MapSet.new()

    calls =
      Enum.reduce(code, 0, fn {:function, _name, _arity, _entry, instrs}, count ->
        Enum.reduce(instrs, count, fn
          {:call, _, {:f, label}}, n ->
            if MapSet.member?(labels, label), do: n + 1, else: n

          {:call_only, _, {:f, label}}, n ->
            if MapSet.member?(labels, label), do: n + 1, else: n

          {:call_last, _, {:f, label}, _}, n ->
            if MapSet.member?(labels, label), do: n + 1, else: n

          _, n ->
            n
        end)
      end)

    assert calls == 0
  end
end
