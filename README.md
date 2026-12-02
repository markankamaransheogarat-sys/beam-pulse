# BeamPulse (`beam-pulse`)

**Fault-Tolerant Distributed Webhook & Event Router, Lock-Free ETS Rate Limiter, and Live BEAM VM Telemetry Plane in Elixir/OTP.**

Built to demonstrate production **BEAM (Erlang VM)** architecture, memory & scheduler internals, and hardened **`mix release`** packaging & deployment (multi-stage Alpine Docker, systemd, Kubernetes).

---

## Why BEAM / OTP Here?

| BEAM Subsystem | How `BeamPulse` Uses & Instruments It |
|---|---|
| **Processes & Isolation** | Each `tenant_id` gets an isolated `GenServer` (`BeamPulse.TenantWorker`) under `DynamicSupervisor` + `Registry`. One tenant crashing triggers supervised restart without affecting sibling tenants or ETS state (`"let it crash"`). |
| **Preemptive Schedulers & Reductions** | Tracks `:erlang.statistics(:total_run_queue_lengths_all)`, normal vs dirty CPU/IO schedulers, and per-process **reductions** (ERTS preempts every ~4,000 reductions so heavy tenants cannot starve peers). |
| **Memory & Refc Binaries (`ProcBin`)** | `BeamPulse.PayloadVault` classifies payloads across ERTS's 64-byte `HeapBin`/`ProcBin` boundary. Payloads `> 64 B` live on the shared global binary heap (24-byte zero-copy pointer pass), while `safe_preview/2` calls `:binary.copy/1` to prevent sub-binary retention leaks. Idle workers compact heaps via `hibernate_after`. |
| **Lock-Free ETS Concurrency** | `BeamPulse.RateLimiter` uses `:ets.update_counter/4` with `read_concurrency: true, write_concurrency: true` — zero GenServer serialization on the rate-limit hot path. |
| **Observability & Probes** | Live `/v1/beam/inspect` JSON, Prometheus `/metrics`, `/healthz`, `/readyz`, and an embedded HTML Telemetry HUD at `/`. |

---

## Architecture

```mermaid
flowchart LR
    C[HTTP Clients] -->|POST /v1/events| R[Bandit + Plug.Router]
    R -->|Atomic :ets.update_counter| RL[ETS RateLimiter]
    R -->|O 1 Lookup| REG[WorkerRegistry]
    REG --> TW1[TenantWorker GenServer 1]
    REG --> TW2[TenantWorker GenServer N]
    SUP[DynamicSupervisor] -.->|one_for_one restart| TW1
    BI[BeamInspector] -->|ERTS Schedulers / Memory / Refc Audit| M[/metrics & /v1/beam/inspect]
```

---

## Verified Benchmark (Elixir 1.17 / OTP 27, 2 Online Schedulers)

Executed via `bench/beam_bench.exs` (`20,000` concurrent events, `50` isolated tenants, `1 KB` `ProcBin` refc payloads):
- **Throughput:** `89,497.5 events/s` (`223.47 ms` total)
- **BEAM Binary Heap:** `1.34 MB`
- **BEAM Total Memory:** `45.58 MB`
- **Run Queue Depth after burst:** `0`

---

## Endpoints

- `GET /` — Live BEAM VM Telemetry HUD
- `POST /v1/events` — Ingest JSON event (`{"tenant_id": "...", "topic": "...", "payload": {...}}`)
- `GET /v1/tenants/:tenant_id/stats` — Tenant delivery counters + process heap/reductions/mailbox stats
- `GET /v1/beam/inspect` — Full ERTS snapshot (schedulers, run queues, memory pools, refc binary audit)
- `GET /metrics` — Prometheus exposition metrics
- `GET /healthz` / `GET /readyz` — Liveness & readiness probes

---

## Build, Test & Deploy (`mix release` + Docker + K8s)

### Local / CI Checks
```bash
mix deps.get
mix format --check-formatted
mix compile --warnings-as-errors
mix test
MIX_ENV=prod mix release
```

### Multi-Stage Docker Build
```bash
docker build -t beam-pulse:0.1.0 .
docker run --rm -p 4040:4040 -e TENANT_RATE_LIMIT_RPS=500 beam-pulse:0.1.0
```

### Systemd & Kubernetes
- Systemd unit: [`deploy/beampulse.service`](deploy/beampulse.service)
- Kubernetes `Deployment` + `Service` + `HorizontalPodAutoscaler`: [`deploy/k8s.yaml`](deploy/k8s.yaml)
- ERTS VM flags (`+P 1048576`, `+K true`, `+sbwt short`, `+MBas aobf`): [`rel/vm.args.eex`](rel/vm.args.eex)
