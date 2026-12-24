defmodule BenchHello.MixProject do
  use Mix.Project

  def project do
    [
      app: :bench_hello,
      version: "0.0.0",
      elixir: "~> 1.20",
      start_permanent: Mix.env() == :prod,
      deps: deps()
    ]
  end

  def application do
    [
      extra_applications: [:logger],
      mod: {BenchHello.Application, []}
    ]
  end

  defp deps do
    [
      {:muro_plug, path: ".."},
      {:bandit, "~> 1.16"},
      {:plug_cowboy, "~> 2.9"},
      {:phoenix, "~> 1.8"}
    ]
  end
end
