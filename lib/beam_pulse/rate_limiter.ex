defmodule BeamPulse.RateLimiter do
  @moduledoc """
  Lock-free ETS atomic rate limiter and global throughput counter.

  Uses `:ets.update_counter/4` with `{:write_concurrency, true}` and
  `{:read_concurrency, true}` so request admission never serializes through a
  single GenServer bottleneck on the hot path.
  """

  use GenServer

  @table :beam_pulse_rate_limits
  @counters_table :beam_pulse_global_counters
  @cleanup_interval_ms 30_000

  @spec start_link(keyword()) :: GenServer.on_start()
  def start_link(opts \\ []) do
    GenServer.start_link(__MODULE__, opts, name: __MODULE__)
  end

  @doc """
  Checks and increments the per-tenant 1-second fixed-window counter atomically.

  Returns `{:allow, remaining}` or `{:deny, retry_after_ms}`.
  """
  @spec check_and_increment(String.t(), pos_integer()) ::
          {:allow, non_neg_integer()} | {:deny, pos_integer()}
  def check_and_increment(tenant_id, limit_rps \\ default_limit_rps())
      when is_binary(tenant_id) and is_integer(limit_rps) and limit_rps > 0 do
    now_ms = System.system_time(:millisecond)
    bucket_sec = div(now_ms, 1_000)
    key = {tenant_id, bucket_sec}

    count = :ets.update_counter(@table, key, {2, 1}, {key, 0})

    if count <= limit_rps do
      incr_counter(:rate_allowed)
      {:allow, limit_rps - count}
    else
      incr_counter(:rate_denied)
      retry_after_ms = 1_000 - rem(now_ms, 1_000)
      {:deny, max(retry_after_ms, 1)}
    end
  end

  @doc "Atomically increments a global named counter in ETS."
  @spec incr_counter(atom(), integer()) :: integer()
  def incr_counter(name, delta \\ 1) when is_atom(name) and is_integer(delta) do
    :ets.update_counter(@counters_table, name, {2, delta}, {name, 0})
  end

  @doc "Returns a map of all global ETS counters."
  @spec get_counters() :: %{atom() => integer()}
  def get_counters do
    @counters_table
    |> :ets.tab2list()
    |> Map.new()
  end

  @doc "Purges expired 1-second rate-limit buckets older than 5 seconds."
  @spec sweep_expired() :: non_neg_integer()
  def sweep_expired do
    cutoff = div(System.system_time(:millisecond), 1_000) - 5
    match_spec = [{{{:"$1", :"$2"}, :_}, [{:<, :"$2", cutoff}], [true]}]
    :ets.select_delete(@table, match_spec)
  end

  @impl true
  def init(_opts) do
    :ets.new(@table, [
      :named_table,
      :public,
      :set,
      read_concurrency: true,
      write_concurrency: true
    ])

    :ets.new(@counters_table, [
      :named_table,
      :public,
      :set,
      read_concurrency: true,
      write_concurrency: true
    ])

    schedule_sweep()
    {:ok, %{}}
  end

  @impl true
  def handle_info(:sweep, state) do
    sweep_expired()
    schedule_sweep()
    {:noreply, state}
  end

  defp schedule_sweep do
    Process.send_after(self(), :sweep, @cleanup_interval_ms)
  end

  defp default_limit_rps do
    Application.get_env(:beam_pulse, :tenant_rate_limit_rps, 200)
  end
end
