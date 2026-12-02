# Run via: mix run bench/beam_bench.exs
alias BeamPulse.{BeamInspector, RateLimiter, TenantSupervisor, TenantWorker}

tenants = for i <- 1..50, do: "bench_tenant_#{i}"
# 1 KB -> ProcBin refc binary
payload = String.duplicate("X", 1024)

Enum.each(tenants, &TenantSupervisor.ensure_worker/1)

total_events = 20_000
t0 = System.monotonic_time(:microsecond)

1..total_events
|> Task.async_stream(
  fn i ->
    t = Enum.at(tenants, rem(i, 50))
    {:allow, _} = RateLimiter.check_and_increment(t, 100_000)
    {:ok, pid} = TenantSupervisor.ensure_worker(t)
    :ok = TenantWorker.enqueue(pid, %{topic: "bench", raw_payload: payload})
  end,
  max_concurrency: 16
)
|> Stream.run()

elapsed_ms = (System.monotonic_time(:microsecond) - t0) / 1_000.0
rate = Float.round(total_events / (elapsed_ms / 1_000.0), 1)
snap = BeamInspector.snapshot()

IO.puts("""
========================================
 BeamPulse BEAM Concurrency Benchmark
========================================
 Events routed     : #{total_events}
 Tenants isolated  : #{length(tenants)}
 Payload size      : #{byte_size(payload)} B (ProcBin refc)
 Elapsed           : #{Float.round(elapsed_ms, 2)} ms
 Throughput        : #{rate} events/s
 Schedulers online : #{snap.schedulers.online}
 Run queue total   : #{snap.schedulers.run_queue_total}
 BEAM binary heap  : #{Float.round(snap.memory_bytes.binary / 1_048_576, 2)} MB
 BEAM total memory : #{Float.round(snap.memory_bytes.total / 1_048_576, 2)} MB
========================================
""")
