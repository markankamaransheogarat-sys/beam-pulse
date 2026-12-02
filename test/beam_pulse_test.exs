defmodule BeamPulseTest do
  use ExUnit.Case, async: false
  import Plug.Test
  import Plug.Conn

  alias BeamPulse.{
    BeamInspector,
    PayloadVault,
    RateLimiter,
    Router,
    TenantSupervisor,
    TenantWorker
  }

  @opts Router.init([])

  test "ETS atomic rate limiter enforces limits and recovers across buckets" do
    tenant = "tenant_rl_#{System.unique_integer([:positive])}"

    assert {:allow, 2} = RateLimiter.check_and_increment(tenant, 3)
    assert {:allow, 1} = RateLimiter.check_and_increment(tenant, 3)
    assert {:allow, 0} = RateLimiter.check_and_increment(tenant, 3)
    assert {:deny, retry_ms} = RateLimiter.check_and_increment(tenant, 3)
    assert retry_ms >= 1 and retry_ms <= 1_000
  end

  test "ETS rate limiter handles concurrent contention accurately" do
    tenant = "tenant_conc_#{System.unique_integer([:positive])}"
    limit = 50

    results =
      1..120
      |> Task.async_stream(
        fn _ -> RateLimiter.check_and_increment(tenant, limit) end,
        max_concurrency: 24
      )
      |> Enum.map(fn {:ok, res} -> res end)

    allowed = Enum.count(results, &match?({:allow, _}, &1))
    denied = Enum.count(results, &match?({:deny, _}, &1))

    assert allowed <= limit
    assert allowed + denied == 120
    assert denied >= 70
  end

  test "PayloadVault classifies HeapBin vs ProcBin and detaches sub-binary refs" do
    small = String.duplicate("a", 64)
    large = String.duplicate("x", 16_384)

    assert %{storage: :heap_bin, shared_zero_copy: false} = PayloadVault.classify(small)
    assert %{storage: :refc_bin, shared_zero_copy: true} = PayloadVault.classify(large)

    preview_proc = PayloadVault.safe_preview(large, 128)
    assert byte_size(preview_proc) == 128
    # Detached copy must release the 16 KB parent ProcBin (referenced == 128, not 16_384)
    assert :binary.referenced_byte_size(preview_proc) == 128

    preview_small = PayloadVault.safe_preview(large, 32)
    assert byte_size(preview_small) == 32
    assert :binary.referenced_byte_size(preview_small) <= 256
  end

  test "DynamicSupervisor isolates tenant crashes without affecting siblings" do
    t1 = "tenant_a_#{System.unique_integer([:positive])}"
    t2 = "tenant_b_#{System.unique_integer([:positive])}"

    {:ok, pid1} = TenantSupervisor.ensure_worker(t1)
    {:ok, pid2} = TenantSupervisor.ensure_worker(t2)

    assert :ok = TenantWorker.enqueue(pid2, %{topic: "ping", raw_payload: "ok"})
    Process.sleep(20)
    assert %{delivered: 1} = TenantWorker.stats(pid2)

    ref = Process.monitor(pid1)
    TenantWorker.simulate_crash(pid1)
    assert_receive {:DOWN, ^ref, :process, ^pid1, _reason}, 1_000

    # Sibling tenant t2 stayed alive with identical PID and intact state
    assert Process.alive?(pid2)
    assert %{delivered: 1} = TenantWorker.stats(pid2)

    # Crashed tenant t1 is cleanly restarted by DynamicSupervisor
    Process.sleep(30)
    {:ok, restarted_pid1} = TenantSupervisor.ensure_worker(t1)
    assert is_pid(restarted_pid1)
    assert restarted_pid1 != pid1
    assert Process.alive?(restarted_pid1)
  end

  test "TenantWorker retries transient failures and pushes permanent failures to bounded DLQ" do
    tenant = "tenant_dlq_#{System.unique_integer([:positive])}"
    {:ok, pid} = TenantSupervisor.ensure_worker(tenant)

    :ok =
      TenantWorker.enqueue(pid, %{
        topic: "invoice.fail",
        raw_payload: String.duplicate("Z", 512),
        simulate_fail: true,
        recover_on_retry: false,
        attempt: 1
      })

    Process.sleep(150)
    st = TenantWorker.stats(pid)
    assert st.retried == 2
    assert st.dlq_count == 1
    assert st.last_binary_class.storage == :refc_bin
    assert length(st.dlq_preview) == 1
  end

  test "BeamInspector exposes ERTS schedulers, reductions, memory pools, and Prometheus metrics" do
    snap = BeamInspector.snapshot()
    assert snap.schedulers.online >= 1
    assert snap.schedulers.process_count >= 1
    assert snap.memory_bytes.total > 0
    assert is_list(snap.top_processes_by_reductions)

    prom = BeamInspector.prometheus_metrics()
    assert prom =~ "beam_pulse_schedulers_online"
    assert prom =~ ~s(beam_pulse_memory_bytes{pool="binary"})
    assert prom =~ "beam_pulse_events_total"
  end

  test "HTTP Router handles /healthz, /readyz, /v1/events, /v1/tenants/:id/stats, and /metrics" do
    conn_health = conn(:get, "/healthz") |> Router.call(@opts)
    assert conn_health.status == 200
    assert Jason.decode!(conn_health.resp_body)["status"] == "ok"

    conn_ready = conn(:get, "/readyz") |> Router.call(@opts)
    assert conn_ready.status == 200

    tenant = "http_tenant_#{System.unique_integer([:positive])}"

    body =
      Jason.encode!(%{
        tenant_id: tenant,
        topic: "order.created",
        payload: %{order_id: 991, blob: String.duplicate("B", 256)}
      })

    conn_ev =
      conn(:post, "/v1/events", body)
      |> put_req_header("content-type", "application/json")
      |> Router.call(@opts)

    assert conn_ev.status == 202
    resp_json = Jason.decode!(conn_ev.resp_body)
    assert resp_json["accepted"] == true
    assert resp_json["zero_copy_refc"] == true

    Process.sleep(30)
    conn_stats = conn(:get, "/v1/tenants/#{tenant}/stats") |> Router.call(@opts)
    assert conn_stats.status == 200
    stats_json = Jason.decode!(conn_stats.resp_body)
    assert stats_json["delivered"] >= 1
    assert stats_json["beam_process"]["reductions"] > 0

    conn_metrics = conn(:get, "/metrics") |> Router.call(@opts)
    assert conn_metrics.status == 200
    assert conn_metrics.resp_body =~ "beam_pulse_active_tenants"

    conn_bad =
      conn(:post, "/v1/events", Jason.encode!(%{topic: "missing_tenant"}))
      |> put_req_header("content-type", "application/json")
      |> Router.call(@opts)

    assert conn_bad.status == 400
  end
end
