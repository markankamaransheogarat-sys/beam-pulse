defmodule BeamPulse.TenantWorker do
  @moduledoc """
  Per-tenant isolated GenServer handling ordered event delivery, backpressure,
  exponential retry scheduling, and bounded dead-letter ring storage.

  Demonstrates BEAM memory discipline:
  - Uses `hibernate_after` to compact idle process heaps automatically
  - Checks `:message_queue_len` before accepting bursts to shed load early
  - Routes large binary payloads (`> 64B`) as zero-copy `ProcBin` references
    while storing only small detached previews in the DLQ
  """

  use GenServer, restart: :transient

  alias BeamPulse.{PayloadVault, RateLimiter, WorkerRegistry}

  defstruct [
    :tenant_id,
    delivered: 0,
    retried: 0,
    dlq_count: 0,
    dlq: [],
    last_binary_class: nil
  ]

  @spec start_link(keyword()) :: GenServer.on_start()
  def start_link(opts) do
    tenant_id = Keyword.fetch!(opts, :tenant_id)
    hibernate_ms = Application.get_env(:beam_pulse, :tenant_hibernate_after_ms, 15_000)

    GenServer.start_link(__MODULE__, tenant_id,
      name: via_tuple(tenant_id),
      hibernate_after: hibernate_ms
    )
  end

  @spec via_tuple(String.t()) :: {:via, Registry, {module(), String.t()}}
  def via_tuple(tenant_id), do: {:via, Registry, {WorkerRegistry, tenant_id}}

  @doc """
  Enqueues an event to the tenant worker with mailbox backpressure protection.
  Returns `:ok` or `{:error, :mailbox_overloaded}`.
  """
  @spec enqueue(pid(), map()) :: :ok | {:error, :mailbox_overloaded}
  def enqueue(pid, event) when is_pid(pid) and is_map(event) do
    max_backlog = Application.get_env(:beam_pulse, :max_mailbox_backlog, 2_000)

    case Process.info(pid, :message_queue_len) do
      {:message_queue_len, qlen} when qlen >= max_backlog ->
        RateLimiter.incr_counter(:events_dropped_backpressure)
        {:error, :mailbox_overloaded}

      _ ->
        RateLimiter.incr_counter(:events_ingested)
        GenServer.cast(pid, {:deliver, event})
        :ok
    end
  end

  @doc "Returns live process-level BEAM internals and delivery stats for a tenant."
  @spec stats(pid()) :: map()
  def stats(pid) when is_pid(pid) do
    GenServer.call(pid, :stats)
  end

  @doc "Triggers a controlled worker crash (for OTP supervision resilience tests)."
  @spec simulate_crash(pid()) :: :ok
  def simulate_crash(pid) when is_pid(pid) do
    GenServer.cast(pid, :simulate_crash)
  end

  @impl true
  def init(tenant_id) do
    {:ok, %__MODULE__{tenant_id: tenant_id}}
  end

  @impl true
  def handle_cast({:deliver, event}, state) do
    raw_payload = Map.get(event, :raw_payload, "")
    bin_class = PayloadVault.classify(raw_payload)
    simulate_fail? = Map.get(event, :simulate_fail, false)
    attempt = Map.get(event, :attempt, 1)

    state = %{state | last_binary_class: bin_class}

    cond do
      not simulate_fail? ->
        RateLimiter.incr_counter(:events_delivered)
        {:noreply, %{state | delivered: state.delivered + 1}}

      attempt < 3 ->
        backoff_ms = trunc(:math.pow(2, attempt) * 10)
        Process.send_after(self(), {:retry, %{event | attempt: attempt + 1}}, backoff_ms)
        {:noreply, %{state | retried: state.retried + 1}}

      true ->
        RateLimiter.incr_counter(:events_dlq)
        max_dlq = Application.get_env(:beam_pulse, :max_dlq_size, 100)

        entry = %{
          topic: Map.get(event, :topic, "unknown"),
          preview: PayloadVault.safe_preview(raw_payload, 96),
          failed_at_ms: System.system_time(:millisecond)
        }

        dlq = Enum.take([entry | state.dlq], max_dlq)
        {:noreply, %{state | dlq_count: state.dlq_count + 1, dlq: dlq}}
    end
  end

  @impl true
  def handle_cast(:simulate_crash, _state) do
    raise "simulated tenant worker fault for OTP supervision recovery"
  end

  @impl true
  def handle_info({:retry, event}, state) do
    # Re-enter delivery pipeline deterministically; on final attempt allow or DLQ
    final_event =
      if Map.get(event, :recover_on_retry, false) do
        Map.put(event, :simulate_fail, false)
      else
        event
      end

    handle_cast({:deliver, final_event}, state)
  end

  @impl true
  def handle_call(:stats, _from, state) do
    proc_info =
      Process.info(self(), [
        :memory,
        :heap_size,
        :total_heap_size,
        :reductions,
        :message_queue_len,
        :garbage_collection,
        :binary
      ])

    info_map = Map.new(proc_info || [])

    reply = %{
      tenant_id: state.tenant_id,
      pid: inspect(self()),
      delivered: state.delivered,
      retried: state.retried,
      dlq_count: state.dlq_count,
      dlq_preview: Enum.take(state.dlq, 5),
      last_binary_class: state.last_binary_class,
      beam_process: %{
        memory_bytes: info_map[:memory],
        heap_size_words: info_map[:heap_size],
        total_heap_size_words: info_map[:total_heap_size],
        reductions: info_map[:reductions],
        mailbox_len: info_map[:message_queue_len],
        active_refc_binaries: length(info_map[:binary] || [])
      }
    }

    {:reply, reply, state}
  end
end
