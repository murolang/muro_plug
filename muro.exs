[
  muro: "0.27.8",
  fuel: 5_000_000,
  modules: [
    {"priv/muro/http/step.muro", MuroPlug.Step, "lib/muro_plug/step.ex"},
    {"priv/muro/http/step.muro", MuroPlug.StepBookTest, "test/step_book_test.exs",
     [kind: :exunit, impl: MuroPlug.Step, imports: true]},
    {"priv/muro/http2/h2.muro", MuroPlug.H2.Frame, "lib/muro_plug/h2/frame.ex"},
    {"priv/muro/http2/h2.muro", MuroPlug.H2.FrameBookTest, "test/h2_frame_book_test.exs",
     [kind: :exunit, impl: MuroPlug.H2.Frame, imports: false]},
    {"priv/muro/http2/hpack.muro", MuroPlug.H2.Hpack, "lib/muro_plug/h2/hpack.ex"},
    {"priv/muro/http2/hpack.muro", MuroPlug.H2.HpackBookTest, "test/h2_hpack_book_test.exs",
     [kind: :exunit, impl: MuroPlug.H2.Hpack, imports: false]},
    {"priv/muro/http2/h2sem.muro", MuroPlug.H2.Sem, "lib/muro_plug/h2/sem.ex"},
    {"priv/muro/http2/h2sem.muro", MuroPlug.H2.SemBookTest, "test/h2_sem_book_test.exs",
     [kind: :exunit, impl: MuroPlug.H2.Sem, imports: false]}
  ]
]
