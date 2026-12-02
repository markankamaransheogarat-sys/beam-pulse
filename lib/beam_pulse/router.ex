defmodule BeamPulse.Router do
  @moduledoc """
  HTTP API, Prometheus `/metrics`, health probes, and embedded BEAM Telemetry HUD.
  """

  use Plug.Router

  alias BeamPulse.{BeamInspector, RateLimiter, TenantSupervisor, TenantWorker, WorkerRegistry}

  plug(Plug.Parsers,
    parsers: [:json],
    pass: ["application/json"],
    json_decoder: Jason,
    length: 1_048_576
  )

  plug(:match)
  plug(:dispatch)

  get "/" do
    conn
    |> put_resp_content_type("text/html; charset=utf-8")
    |> send_resp(200, dashboard_html())
  end

  get "/healthz" do
    json_resp(conn, 200, %{
      status: "ok",
      node: Atom.to_string(node()),
      schedulers_online: :erlang.system_info(:schedulers_online)
    })
  end

  get "/readyz" do
    sup_alive? = is_pid(Process.whereis(TenantSupervisor))
    ets_alive? = :ets.whereis(:beam_pulse_rate_limits) != :undefined

    if sup_alive? and ets_alive? do
      json_resp(conn, 200, %{status: "ready", active_tenants: TenantSupervisor.active_count()})
    else
      json_resp(conn, 503, %{status: "degraded"})
    end
  end

  get "/metrics" do
    conn
    |> put_resp_content_type("text/plain; version=0.0.4; charset=utf-8")
    |> send_resp(200, BeamInspector.prometheus_metrics())
  end

  get "/v1/beam/inspect" do
    json_resp(conn, 200, BeamInspector.snapshot())
  end

  post "/v1/events" do
    with {:ok, tenant_id} <- fetch_non_empty(conn.body_params, "tenant_id"),
         {:ok, topic} <- fetch_non_empty(conn.body_params, "topic") do
      payload = Map.get(conn.body_params, "payload", %{})
      raw_payload = Jason.encode!(payload)

      case RateLimiter.check_and_increment(tenant_id) do
        {:allow, remaining} ->
          {:ok, pid} = TenantSupervisor.ensure_worker(tenant_id)

          event = %{
            topic: topic,
            raw_payload: raw_payload,
            simulate_fail: Map.get(conn.body_params, "simulate_fail", false),
            recover_on_retry: Map.get(conn.body_params, "recover_on_retry", false),
            attempt: 1
          }

          case TenantWorker.enqueue(pid, event) do
            :ok ->
              conn
              |> put_resp_header("x-ratelimit-remaining", Integer.to_string(remaining))
              |> json_resp(202, %{
                accepted: true,
                tenant_id: tenant_id,
                topic: topic,
                payload_bytes: byte_size(raw_payload),
                zero_copy_refc: byte_size(raw_payload) > 64
              })

            {:error, :mailbox_overloaded} ->
              conn
              |> put_resp_header("retry-after", "1")
              |> json_resp(503, %{error: "tenant_mailbox_overloaded", tenant_id: tenant_id})
          end

        {:deny, retry_after_ms} ->
          conn
          |> put_resp_header("retry-after", Integer.to_string(max(div(retry_after_ms, 1000), 1)))
          |> json_resp(429, %{
            error: "rate_limit_exceeded",
            tenant_id: tenant_id,
            retry_after_ms: retry_after_ms
          })
      end
    else
      {:error, field} ->
        json_resp(conn, 400, %{error: "missing_or_invalid_field", field: field})
    end
  end

  get "/v1/tenants/:tenant_id/stats" do
    case Registry.lookup(WorkerRegistry, tenant_id) do
      [{pid, _}] ->
        json_resp(conn, 200, TenantWorker.stats(pid))

      [] ->
        json_resp(conn, 404, %{error: "tenant_worker_not_found", tenant_id: tenant_id})
    end
  end

  match _ do
    json_resp(conn, 404, %{error: "not_found"})
  end

  defp fetch_non_empty(params, key) do
    case Map.get(params, key) do
      val when is_binary(val) and byte_size(val) > 0 -> {:ok, String.trim(val)}
      _ -> {:error, key}
    end
  end

  defp json_resp(conn, status, data) do
    conn
    |> put_resp_content_type("application/json; charset=utf-8")
    |> send_resp(status, Jason.encode!(data))
  end

  defp dashboard_html do
    """
    <!doctype html>
    <html lang="en">
    <head>
      <meta charset="utf-8" />
      <title>BeamPulse — Live BEAM VM Telemetry</title>
      <style>
        body { font-family: ui-monospace, SFMono-Regular, Menlo, monospace; background: #0b0f17; color: #e2e8f0; margin: 24px; }
        h1 { color: #a855f7; margin-bottom: 4px; }
        .sub { color: #94a3b8; margin-bottom: 20px; }
        .grid { display: grid; grid-template-columns: repeat(auto-fit, minmax(220px, 1fr)); gap: 12px; margin-bottom: 20px; }
        .card { background: #111827; border: 1px solid #1f2937; border-radius: 8px; padding: 14px; }
        .label { color: #94a3b8; font-size: 12px; }
        .val { font-size: 22px; font-weight: 700; color: #38bdf8; margin-top: 4px; }
        pre { background: #111827; border: 1px solid #1f2937; border-radius: 8px; padding: 14px; overflow-x: auto; font-size: 12px; }
      </style>
    </head>
    <body>
      <h1>BeamPulse // BEAM VM Telemetry</h1>
      <div class="sub">OTP Supervision · ETS Atomic Rate Limiter · Zero-Copy Refc Binaries · Scheduler Introspection</div>
      <div class="grid" id="cards"></div>
      <pre id="raw">Loading /v1/beam/inspect...</pre>
      <script>
        async function refresh() {
          const r = await fetch('/v1/beam/inspect');
          const d = await r.json();
          const mb = (n) => (n / 1048576).toFixed(2) + ' MB';
          const items = [
            ['Schedulers Online', d.schedulers.online + ' (dirty CPU: ' + d.schedulers.dirty_cpu_online + ')'],
            ['Run Queue Total', d.schedulers.run_queue_total],
            ['Live Processes', d.schedulers.process_count + ' / ' + d.schedulers.process_limit],
            ['Active Tenants', d.tenants.active_workers],
            ['BEAM Total Memory', mb(d.memory_bytes.total)],
            ['Binary Heap (Refc)', mb(d.memory_bytes.binary)],
            ['ETS Memory', mb(d.memory_bytes.ets)],
            ['Events Delivered', d.tenants.counters.events_delivered || 0]
          ];
          document.getElementById('cards').innerHTML = items.map(([k,v]) =>
            `<div class="card"><div class="label">${k}</div><div class="val">${v}</div></div>`
          ).join('');
          document.getElementById('raw').textContent = JSON.stringify(d, null, 2);
        }
        refresh();
        setInterval(refresh, 1500);
      </script>
    </body>
    </html>
    """
  end
end
