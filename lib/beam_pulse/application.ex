defmodule BeamPulse.Application do
  @moduledoc """
  Root OTP application supervisor for BeamPulse.

  Supervision tree (`:one_for_one` / `:rest_for_one` isolation):
  - `BeamPulse.RateLimiter` — ETS-backed lock-free rate & global metrics table owner
  - `BeamPulse.WorkerRegistry` — O(1) process registry keyed by `tenant_id`
  - `BeamPulse.TenantSupervisor` — `DynamicSupervisor` isolating per-tenant GenServers
  - `Bandit` — HTTP/1.1 & HTTP/2 server for ingest, inspection, and Prometheus `/metrics`
  """

  use Application

  @impl true
  def start(_type, _args) do
    :erlang.system_flag(:scheduler_wall_time, true)

    port = Application.get_env(:beam_pulse, :port, 4040)
    start_http? = Application.get_env(:beam_pulse, :start_http, true)

    base_children = [
      BeamPulse.RateLimiter,
      {Registry, keys: :unique, name: BeamPulse.WorkerRegistry},
      BeamPulse.TenantSupervisor
    ]

    children =
      if start_http? do
        base_children ++
          [
            {Bandit, plug: BeamPulse.Router, port: port, scheme: :http}
          ]
      else
        base_children
      end

    opts = [strategy: :rest_for_one, name: BeamPulse.Supervisor]
    Supervisor.start_link(children, opts)
  end
end
