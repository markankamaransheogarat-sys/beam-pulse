defmodule BeamPulse.BeamInspector do
  @moduledoc """
  Real-time ERTS / BEAM VM introspection and Prometheus exposition engine.

  Exposes internal VM health signals critical for capacity planning:
  - Schedulers online, dirty CPU/IO schedulers, total run-queue depth
  - Preemptive scheduling reductions & per-process mailbox saturation
  - Memory pool allocation (`processes`, `ets`, `binary`, `code`, `atom`)
  - Refc binary retention audit (`BeamPulse.PayloadVault`)
  """

  alias BeamPulse.{PayloadVault, RateLimiter, TenantSupervisor}

  @doc "Returns a structured map with live BEAM scheduler, memory, and worker metrics."
  @spec snapshot() :: map()
  def snapshot do
    mem = :erlang.memory()
    run_queues = :erlang.statistics(:total_run_queue_lengths_all)
    normal_rq = :erlang.statistics(:total_run_queue_lengths)
    {input_io, output_io} = :erlang.statistics(:io) |> extract_io()
    {gcs, words_reclaimed, _} = :erlang.statistics(:garbage_collection)
    {uptime_ms, _} = :erlang.statistics(:wall_clock)

    %{
      node: Atom.to_string(node()),
      otp_release: List.to_string(:erlang.system_info(:otp_release)),
      erts_version: List.to_string(:erlang.system_info(:version)),
      uptime_ms: uptime_ms,
      schedulers: %{
        online: :erlang.system_info(:schedulers_online),
        total: :erlang.system_info(:schedulers),
        dirty_cpu_online: :erlang.system_info(:dirty_cpu_schedulers_online),
        dirty_io: :erlang.system_info(:dirty_io_schedulers),
        run_queue_total: run_queues,
        run_queue_normal: normal_rq,
        process_count: :erlang.system_info(:process_count),
        process_limit: :erlang.system_info(:process_limit),
        port_count: :erlang.system_info(:port_count)
      },
      memory_bytes: %{
        total: mem[:total],
        processes: mem[:processes],
        processes_used: mem[:processes_used],
        ets: mem[:ets],
        binary: mem[:binary],
        code: mem[:code],
        atom: mem[:atom],
        system: mem[:system]
      },
      gc_and_io: %{
        gc_runs: gcs,
        words_reclaimed: words_reclaimed,
        io_input_bytes: input_io,
        io_output_bytes: output_io
      },
      tenants: %{
        active_workers: TenantSupervisor.active_count(),
        counters: RateLimiter.get_counters()
      },
      top_processes_by_reductions: top_processes(:reductions, 5),
      top_processes_by_mailbox: top_processes(:message_queue_len, 5),
      refc_binary_holders: PayloadVault.audit_refc_holders(1_024, 5)
    }
  end

  @doc "Renders Prometheus text exposition format (`0.0.4`)."
  @spec prometheus_metrics() :: String.t()
  def prometheus_metrics do
    snap = snapshot()
    mem = snap.memory_bytes
    sched = snap.schedulers
    counters = snap.tenants.counters

    lines = [
      "# HELP beam_pulse_schedulers_online Number of online BEAM normal schedulers",
      "# TYPE beam_pulse_schedulers_online gauge",
      "beam_pulse_schedulers_online #{sched.online}",
      "# HELP beam_pulse_run_queue_total Total tasks queued across normal and dirty schedulers",
      "# TYPE beam_pulse_run_queue_total gauge",
      "beam_pulse_run_queue_total #{sched.run_queue_total}",
      "# HELP beam_pulse_process_count Current live Erlang processes",
      "# TYPE beam_pulse_process_count gauge",
      "beam_pulse_process_count #{sched.process_count}",
      "# HELP beam_pulse_active_tenants Active per-tenant GenServer workers under DynamicSupervisor",
      "# TYPE beam_pulse_active_tenants gauge",
      "beam_pulse_active_tenants #{snap.tenants.active_workers}",
      "# HELP beam_pulse_memory_bytes BEAM VM memory breakdown by ERTS pool",
      "# TYPE beam_pulse_memory_bytes gauge",
      ~s(beam_pulse_memory_bytes{pool="total"} #{mem.total}),
      ~s(beam_pulse_memory_bytes{pool="processes"} #{mem.processes}),
      ~s(beam_pulse_memory_bytes{pool="ets"} #{mem.ets}),
      ~s(beam_pulse_memory_bytes{pool="binary"} #{mem.binary}),
      ~s(beam_pulse_memory_bytes{pool="code"} #{mem.code}),
      ~s(beam_pulse_memory_bytes{pool="atom"} #{mem.atom}),
      "# HELP beam_pulse_events_total Total events processed by status",
      "# TYPE beam_pulse_events_total counter",
      ~s(beam_pulse_events_total{status="ingested"} #{Map.get(counters, :events_ingested, 0)}),
      ~s(beam_pulse_events_total{status="delivered"} #{Map.get(counters, :events_delivered, 0)}),
      ~s(beam_pulse_events_total{status="dropped_backpressure"} #{Map.get(counters, :events_dropped_backpressure, 0)}),
      ~s(beam_pulse_events_total{status="dlq"} #{Map.get(counters, :events_dlq, 0)}),
      "# HELP beam_pulse_rate_limit_total Atomic ETS rate limiter decisions",
      "# TYPE beam_pulse_rate_limit_total counter",
      ~s(beam_pulse_rate_limit_total{decision="allow"} #{Map.get(counters, :rate_allowed, 0)}),
      ~s(beam_pulse_rate_limit_total{decision="deny"} #{Map.get(counters, :rate_denied, 0)})
    ]

    Enum.join(lines, "\n") <> "\n"
  end

  @doc "Returns top N live processes sorted by `:reductions` or `:message_queue_len`."
  @spec top_processes(atom(), pos_integer()) :: [map()]
  def top_processes(metric, limit \\ 5) when metric in [:reductions, :message_queue_len] do
    Process.list()
    |> Enum.reduce([], fn pid, acc ->
      case Process.info(pid, [
             :registered_name,
             :reductions,
             :message_queue_len,
             :memory,
             :status
           ]) do
        [
          {:registered_name, name},
          {:reductions, reds},
          {:message_queue_len, qlen},
          {:memory, mem},
          {:status, status}
        ] ->
          [
            %{
              pid: inspect(pid),
              name: format_name(name),
              reductions: reds,
              message_queue_len: qlen,
              memory_bytes: mem,
              status: Atom.to_string(status)
            }
            | acc
          ]

        _ ->
          acc
      end
    end)
    |> Enum.sort_by(&Map.fetch!(&1, metric), :desc)
    |> Enum.take(limit)
  end

  defp extract_io({{:input, inp}, {:output, out}}), do: {inp, out}
  defp format_name([]), do: nil
  defp format_name(atom) when is_atom(atom), do: Atom.to_string(atom)
end
