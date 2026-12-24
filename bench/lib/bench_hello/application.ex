defmodule BenchHello.Application do
  @moduledoc false

  use Application

  @impl true
  def start(_type, _args) do
    children =
      case System.get_env("BENCH_MODE", "plug") do
        "plug" -> [plug_child()]
        "phoenix" -> [BenchHello.Endpoint]
        other -> raise "BENCH_MODE must be plug or phoenix, got #{other}"
      end

    Supervisor.start_link(children, strategy: :one_for_one, name: __MODULE__)
  end

  defp plug_child do
    port = String.to_integer(System.get_env("BENCH_PORT", "4017"))
    ip = {127, 0, 0, 1}

    # BENCH_SCHEME=https serves TLS from BENCH_CERT and BENCH_KEY (HTTP/2
    # and HTTP/1.1 by ALPN). The default plaintext listener answers
    # HTTP/1.1 and HTTP/2 with prior knowledge (h2c).
    scheme_opts =
      case System.get_env("BENCH_SCHEME", "http") do
        "http" ->
          [scheme: :http]

        "https" ->
          [
            scheme: :https,
            certfile: System.fetch_env!("BENCH_CERT"),
            keyfile: System.fetch_env!("BENCH_KEY")
          ]

        other ->
          raise "BENCH_SCHEME must be http or https, got #{other}"
      end

    case System.get_env("BENCH_SERVER", "muro") do
      "muro" ->
        {MuroPlug, [plug: BenchHello.Plug, ip: ip, port: port] ++ scheme_opts}

      "bandit" ->
        {Bandit, [plug: BenchHello.Plug, ip: ip, port: port] ++ scheme_opts}

      "cowboy" ->
        cowboy_child(ip, port, scheme_opts)

      other ->
        raise "BENCH_SERVER must be muro, bandit, or cowboy, got #{other}"
    end
  end

  # Cowboy 2 serves HTTP/1.1 and HTTP/2 on one listener. Cleartext uses
  # cowboy_http, which accepts h2c prior knowledge and HTTP/1.1. TLS uses
  # cowboy_tls; Plug.Cowboy advertises ALPN "h2" and "http/1.1". Plug.SSL
  # configures the certificate the same way MuroPlug does.
  defp cowboy_child(ip, port, scheme_opts) do
    scheme = Keyword.fetch!(scheme_opts, :scheme)

    tls =
      case scheme do
        :http ->
          []

        :https ->
          [
            certfile: Keyword.fetch!(scheme_opts, :certfile),
            keyfile: Keyword.fetch!(scheme_opts, :keyfile)
          ]
      end

    {Plug.Cowboy, scheme: scheme, plug: BenchHello.Plug, options: [ip: ip, port: port] ++ tls}
  end
end
