muro_http =
  if Code.ensure_loaded?(Mix.Project) and Mix.Project.get() do
    case Mix.Project.deps_paths() do
      %{muro_http: path} ->
        root = Mix.Project.project_file() |> Path.dirname() |> Path.expand()
        rel = Path.relative_to(Path.expand(path), root)

        if Path.type(rel) == :relative,
          do: rel,
          else: Path.relative_to(Path.expand(path), __DIR__)

      _ ->
        "deps/muro_http"
    end
  else
    "deps/muro_http"
  end

book = fn rel -> Path.join([muro_http, "priv/muro", rel]) end

[
  muro: "0.28.40",
  fuel: 5_000_000,
  modules: [
    {book.("http/step.muro"), MuroPlug.Step, "lib/muro_plug/step.ex"},
    {book.("http/step.muro"), MuroPlug.StepBookTest, "test/step_book_test.exs",
     [kind: :exunit, impl: MuroPlug.Step, imports: true]},
    {book.("http2/h2.muro"), MuroPlug.H2.Frame, "lib/muro_plug/h2/frame.ex"},
    {book.("http2/h2.muro"), MuroPlug.H2.FrameBookTest, "test/h2_frame_book_test.exs",
     [kind: :exunit, impl: MuroPlug.H2.Frame, imports: false]},
    {book.("http2/hpack.muro"), MuroPlug.H2.Hpack, "lib/muro_plug/h2/hpack.ex"},
    {book.("http2/hpack.muro"), MuroPlug.H2.HpackBookTest, "test/h2_hpack_book_test.exs",
     [kind: :exunit, impl: MuroPlug.H2.Hpack, imports: false]},
    {book.("http2/h2sem.muro"), MuroPlug.H2.Sem, "lib/muro_plug/h2/sem.ex"},
    {book.("http2/h2sem.muro"), MuroPlug.H2.SemBookTest, "test/h2_sem_book_test.exs",
     [kind: :exunit, impl: MuroPlug.H2.Sem, imports: false]},
    {book.("ws/frame.muro"), MuroPlug.Ws.Frame, "lib/muro_plug/ws/frame.ex"},
    {book.("ws/frame.muro"), MuroPlug.Ws.FrameBookTest, "test/ws_frame_book_test.exs",
     [kind: :exunit, impl: MuroPlug.Ws.Frame, imports: false]},
    {book.("ws/upgrade.muro"), MuroPlug.Ws.Upgrade, "lib/muro_plug/ws/upgrade.ex"},
    {book.("ws/upgrade.muro"), MuroPlug.Ws.UpgradeBookTest, "test/ws_upgrade_book_test.exs",
     [kind: :exunit, impl: MuroPlug.Ws.Upgrade, imports: false]},
    {book.("ws/utf8.muro"), MuroPlug.Ws.Utf8, "lib/muro_plug/ws/utf8.ex"},
    {book.("ws/utf8.muro"), MuroPlug.Ws.Utf8BookTest, "test/ws_utf8_book_test.exs",
     [kind: :exunit, impl: MuroPlug.Ws.Utf8, imports: false]}
  ]
]
