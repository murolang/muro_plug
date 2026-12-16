defmodule MuroPlug.H2InlineTest do
  # muro 0.28.7 writes `@compile {:inline, ...}` on the word helpers,
  # and `Mix.Tasks.Compile.MuroInline` still recompiles each book with
  # the module-wide Erlang inliner (`:inline`, `{:inline_size, 100}`).
  # This checks the beams that mix wrote.
  use ExUnit.Case, async: true

  @helpers [
    isNil: 1,
    same: 2,
    wnot: 1,
    wor: 2,
    wand: 2,
    has: 2,
    inRange: 3,
    upNot: 1,
    upOr: 2,
    upAnd: 2,
    upSame: 2,
    u8not: 1,
    u8or: 2,
    u8same: 2
  ]

  for {mod, _src, opts} <- Mix.Tasks.Compile.MuroInline.books(), mod != MuroPlug.Step do
    @mod mod
    @opts opts

    test "#{inspect(mod)} is compiled with #{inspect(opts)}" do
      {:ok, {@mod, [compile_info: info]}} = :beam_lib.chunks(beam(@mod), [:compile_info])
      options = Keyword.fetch!(info, :options)
      assert Enum.all?(List.wrap(@opts), &(&1 in options))
    end

    test "#{inspect(mod)} has no local calls to its word helpers" do
      {:beam_file, @mod, _exports, _attrs, _compile, code} = :beam_disasm.file(beam(@mod))

      entries =
        Map.new(code, fn {:function, name, arity, entry, _instrs} -> {{name, arity}, entry} end)

      present = Enum.filter(@helpers, &Map.has_key?(entries, &1))
      assert present != []
      labels = present |> Enum.map(&Map.fetch!(entries, &1)) |> MapSet.new()

      calls =
        for {:function, _name, _arity, _entry, instrs} <- code,
            instr <- instrs,
            label = called(instr),
            MapSet.member?(labels, label),
            reduce: 0,
            do: (n -> n + 1)

      assert calls == 0
    end
  end

  defp called({:call, _, {:f, label}}), do: label
  defp called({:call_only, _, {:f, label}}), do: label
  defp called({:call_last, _, {:f, label}, _}), do: label
  defp called(_), do: nil

  # `:code.which/1` is an empty path in the VM that just ran
  # `Code.compile_string/2`; the beam on disk is the one a new VM loads.
  defp beam(mod) do
    path = Path.join(Mix.Project.compile_path(), Atom.to_string(mod) <> ".beam")
    assert File.regular?(path)
    String.to_charlist(path)
  end
end
