import Config

config :beam_pulse,
  port: 4040,
  tenant_rate_limit_rps: 200,
  tenant_hibernate_after_ms: 15_000,
  max_mailbox_backlog: 2_000,
  max_dlq_size: 100

config :logger, :default_formatter,
  format: "$time $metadata[$level] $message\n",
  metadata: [:request_id, :tenant_id]
