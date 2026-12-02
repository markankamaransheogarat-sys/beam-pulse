defmodule BeamPulse.TenantSupervisor do
  @moduledoc """
  DynamicSupervisor managing isolated per-tenant `BeamPulse.TenantWorker` processes.

  Guarantees O(1) process lookup via `BeamPulse.WorkerRegistry` and fault
  isolation: a crash in one tenant worker triggers a supervised restart without
  impacting sibling tenants or the ETS rate limiter.
  """

  use DynamicSupervisor

  alias BeamPulse.{TenantWorker, WorkerRegistry}

  @spec start_link(keyword()) :: Supervisor.on_start()
  def start_link(opts \\ []) do
    DynamicSupervisor.start_link(__MODULE__, opts, name: __MODULE__)
  end

  @doc "Finds an existing `TenantWorker` or starts one atomically via Registry."
  @spec ensure_worker(String.t()) :: {:ok, pid()} | {:error, term()}
  def ensure_worker(tenant_id) when is_binary(tenant_id) do
    case Registry.lookup(WorkerRegistry, tenant_id) do
      [{pid, _}] when is_pid(pid) ->
        if Process.alive?(pid) do
          {:ok, pid}
        else
          start_worker(tenant_id)
        end

      [] ->
        start_worker(tenant_id)
    end
  end

  @doc "Returns the count of currently supervised tenant worker processes."
  @spec active_count() :: non_neg_integer()
  def active_count do
    %{active: active} = DynamicSupervisor.count_children(__MODULE__)
    active
  end

  @impl true
  def init(_opts) do
    DynamicSupervisor.init(strategy: :one_for_one)
  end

  defp start_worker(tenant_id) do
    spec = {TenantWorker, tenant_id: tenant_id}

    case DynamicSupervisor.start_child(__MODULE__, spec) do
      {:ok, pid} -> {:ok, pid}
      {:error, {:already_started, pid}} -> {:ok, pid}
      other -> other
    end
  end
end
