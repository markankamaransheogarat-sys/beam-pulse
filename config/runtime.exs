import Config

if config_env() != :test do
  port =
    case System.get_env("PORT") do
      nil -> 4040
      val -> String.to_integer(val)
    end

  rps =
    case System.get_env("TENANT_RATE_LIMIT_RPS") do
      nil -> 200
      val -> String.to_integer(val)
    end

  hibernate_ms =
    case System.get_env("TENANT_HIBERNATE_AFTER_MS") do
      nil -> 15_000
      val -> String.to_integer(val)
    end

  config :beam_pulse,
    port: port,
    tenant_rate_limit_rps: rps,
    tenant_hibernate_after_ms: hibernate_ms
end
