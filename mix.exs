defmodule MuroPlug.MixProject do
  use Mix.Project

  def project do
    [
      app: :muro_plug,
      version: "0.3.0",
      elixir: "~> 1.20",
      compilers: Mix.compilers() ++ [:muro_inline],
      start_permanent: Mix.env() == :prod,
      deps: deps(),
      # test_helper.exs loads the HTTP/2 test clients and app, and the
      # stress suite's support module.
      test_ignore_filters: [
        &String.ends_with?(&1, "test_helper.exs"),
        &String.ends_with?(&1, "h2_clients.exs"),
        &String.ends_with?(&1, "h2_app.exs"),
        &String.ends_with?(&1, "stress_support.exs")
      ],
      description:
        "A Plug and Phoenix adapter for an Elixir-emitted muro-http server on Thousand Island.",
      source_url: "https://github.com/murolang/muro_plug",
      homepage_url: "https://github.com/murolang/muro_plug",
      docs: docs(),
      package: package()
    ]
  end

  def application do
    [
      extra_applications: [:logger] ++ test_apps(Mix.env())
    ]
  end

  # The Plug and Phoenix tests drive the server with :httpc too.
  defp test_apps(:test), do: [:inets]
  defp test_apps(_), do: []

  defp deps do
    [
      {:muro, "~> 0.28.7"},
      # Temporary until muro_http 0.3.5 is on Hex, then {:muro_http, "~> 0.3.5", runtime: false}.
      {:muro_http,
       git: "https://github.com/murolang/muro-http.git", branch: "muro-028", runtime: false},
      {:thousand_island, "~> 1.0"},
      {:plug, "~> 1.16"},
      {:telemetry, "~> 1.0"},
      {:websock, "~> 0.5"},
      {:phoenix, "~> 1.8", only: :test},
      {:websock_adapter, "~> 0.5", only: :test},
      {:mint, "~> 1.6", only: :test},
      {:ex_doc, "~> 0.38", only: :dev, runtime: false}
    ]
  end

  defp docs do
    [
      main: "readme",
      extras: ["README.md", "CHANGELOG.md", "BENCH.md"],
      source_url: "https://github.com/murolang/muro_plug"
    ]
  end

  defp package do
    [
      licenses: ["MIT"],
      links: %{
        "GitHub" => "https://github.com/murolang/muro_plug",
        "muro-http" => "https://github.com/murolang/muro-http"
      },
      files: ~w(lib mix.exs muro.exs README.md CHANGELOG.md BENCH.md LICENSE .formatter.exs)
    ]
  end
end

# OTP inlines a local call only when the module asks for it with
# `@compile`. muro 0.28.7 already writes `@compile {:inline, ...}`
# for the book's helpers and `muro_u64/1`. It does not write a
# module-wide `:inline`, nor `inline_size`, `inline_effort`, or
# `inline_unroll`. Without those, helpers can still miss inlining
# across larger callers. The emitted files must stay the bytes
# `mix muro.gen` writes. This compiler loads each one, adds one
# `@compile` line after `defmodule` (the step's word-predicate list
# plus the module-wide inliner), and replaces the beam. Inlining
# keeps every export and every clause; the books still make every
# protocol decision.
defmodule Mix.Tasks.Compile.MuroInline do
  use Mix.Task.Compiler

  # MuroPlug.Step: the word-sized predicates are always inlined, and
  # the rest of the module goes through the same inliner as the HTTP/2
  # books.
  @step_inline [
    u8eq: 2,
    u8lt: 2,
    u64eq: 2,
    u64lt: 2,
    u64le: 2,
    u64nil: 1,
    gt16384: 1,
    muro__not: 1,
    muro__and: 2,
    muro__or: 2,
    has: 2,
    byteIndex: 2,
    scanPh: 1,
    scanFl: 1,
    scanCL: 1,
    scanAS: 1,
    scanAL: 1,
    scanI: 1,
    scanLS: 1,
    scanMark: 1,
    scanWh: 1,
    endKnown: 2,
    dropCR: 1,
    isMark: 1,
    hoByte: 2,
    hoRegByte: 2,
    hoSubNc: 1,
    hoSub: 1,
    hoRegC: 1,
    hoUnres: 1
  ]

  @step_private_inline [
    muro_btil: 2,
    muro_baft: 2
  ]

  # The compiler's inliner on the whole module. Raising `inline_size`
  # and `inline_effort` (and listing `octetWord/5` and `prefixMax/1`
  # explicitly) lets the inliner finish folding hot word/range/prefix
  # helpers (`inRange/3`, `octetWord/5`, `prefixMax/1`, `has/2`,
  # `muro_u64/1`) into their callers so they no longer appear as local
  # calls per request.
  @h2_inline [:inline, {:inline_size, 250}, {:inline_effort, 4000}, {:inline_unroll, 3}]

  @step_opts [
    {:inline, @step_inline ++ @step_private_inline},
    :inline,
    {:inline_size, 400},
    {:inline_effort, 8000},
    {:inline_unroll, 4}
  ]

  @books [
    {MuroPlug.Step, "lib/muro_plug/step.ex", @step_opts},
    {MuroPlug.H2.Frame, "lib/muro_plug/h2/frame.ex", [{:inline, [octetWord: 5]} | @h2_inline]},
    {MuroPlug.H2.Hpack, "lib/muro_plug/h2/hpack.ex", [{:inline, [prefixMax: 1]} | @h2_inline]},
    {MuroPlug.H2.Sem, "lib/muro_plug/h2/sem.ex", @h2_inline},
    {MuroPlug.Ws.Frame, "lib/muro_plug/ws/frame.ex", @h2_inline},
    {MuroPlug.Ws.Upgrade, "lib/muro_plug/ws/upgrade.ex", @h2_inline},
    {MuroPlug.Ws.Utf8, "lib/muro_plug/ws/utf8.ex", @h2_inline}
  ]

  @impl true
  def run(args) do
    force = "--force" in args

    for {mod, src, opts} <- @books do
      src = Path.join(__DIR__, src)
      beam = beam_path(mod)
      if force or not fresh?(mod, src, beam, opts), do: compile(mod, src, beam, opts)
    end

    :ok
  end

  @doc false
  # The step's inline list (test/step_inline_test.exs reads it).
  def inline, do: @step_inline

  @doc false
  # `{module, source, @compile value}` for every emitted module.
  def books, do: @books

  @impl true
  def manifests, do: Enum.map(@books, fn {mod, _, _} -> manifest(mod) end)

  @impl true
  def clean, do: Enum.each(manifests(), &File.rm/1)

  defp compile(mod, src, beam, opts) do
    # compile_string reloads the beam the Elixir compiler just wrote.
    # Ignore that conflict for this call only; the book source is unchanged.
    previous = Code.get_compiler_option(:ignore_module_conflict)
    Code.put_compiler_option(:ignore_module_conflict, true)

    try do
      :code.delete(mod)
      :code.purge(mod)

      [{^mod, bin}] = Code.compile_string(patched(mod, File.read!(src), opts), src)

      File.write!(beam, bin)
      File.write!(manifest(mod), stamp(File.read!(src), opts, bin))
    after
      Code.put_compiler_option(:ignore_module_conflict, previous)
    end
  end

  defp fresh?(mod, src, beam, opts) do
    File.regular?(beam) and File.regular?(manifest(mod)) and
      File.read!(manifest(mod)) == stamp(File.read!(src), opts, File.read!(beam))
  end

  defp stamp(src, opts, beam_bin) do
    :crypto.hash(:sha256, [src, :erlang.term_to_binary(opts), beam_bin])
    |> Base.encode16(case: :lower)
  end

  defp patched(mod, src, opts) do
    needle = "defmodule #{inspect(mod)} do\n"

    case length(:binary.matches(src, needle)) do
      1 ->
        String.replace(src, needle, needle <> "@compile " <> inspect(opts) <> "\n")

      count ->
        Mix.raise("""
        muro_inline expected exactly one `defmodule #{inspect(mod)} do` line,
        found #{count}. Refusing to compile without the inline attribute.
        """)
    end
  end

  defp beam_path(mod),
    do: Path.join(Mix.Project.compile_path(), Atom.to_string(mod) <> ".beam")

  defp manifest(mod),
    do: Path.join(Mix.Project.app_path(), ".muro_inline_" <> Atom.to_string(mod))
end
