defmodule BeamPulse.PayloadVault do
  @moduledoc """
  BEAM binary memory classification and refc-binary bloat diagnostics.

  In Erlang/OTP (ERTS), binaries `<= 64` bytes are allocated directly on the
  process heap (`HeapBin`) and copied on message send. Binaries `> 64` bytes are
  allocated on the shared global binary heap (`ProcBin` / refc binary), so
  message passing between processes transfers only a 24-byte pointer.

  This module classifies payloads, detaches sub-binary references via
  `:binary.copy/1` when extracting small slices (preventing sub-binary memory
  retention), and detects refc-binary accumulation across processes.
  """

  @heap_bin_threshold 64

  @type classification :: :heap_bin | :refc_bin

  @doc "Classifies a binary according to ERTS 64-byte HeapBin/ProcBin boundary."
  @spec classify(binary()) :: %{
          storage: classification(),
          byte_size: non_neg_integer(),
          referenced_bytes: non_neg_integer(),
          shared_zero_copy: boolean()
        }
  def classify(bin) when is_binary(bin) do
    size = byte_size(bin)
    ref_size = :binary.referenced_byte_size(bin)
    storage = if size > @heap_bin_threshold, do: :refc_bin, else: :heap_bin

    %{
      storage: storage,
      byte_size: size,
      referenced_bytes: ref_size,
      shared_zero_copy: storage == :refc_bin
    }
  end

  @doc """
  Extracts a bounded preview slice without pinning a large underlying refc binary.

  If a small slice points into a much larger `ProcBin` (`referenced > size * 4`),
  calling `:binary.copy/1` detaches the slice so the parent buffer can be GC'd.
  """
  @spec safe_preview(binary(), pos_integer()) :: binary()
  def safe_preview(bin, max_bytes \\ 128) when is_binary(bin) and max_bytes > 0 do
    slice =
      if byte_size(bin) > max_bytes do
        binary_part(bin, 0, max_bytes)
      else
        bin
      end

    if :binary.referenced_byte_size(slice) > byte_size(slice) * 4 do
      :binary.copy(slice)
    else
      slice
    end
  end

  @doc """
  Audits live BEAM processes holding refc binaries above `min_bytes`.
  Useful for catching long-lived GenServers pinned to stale `ProcBin` handles.
  """
  @spec audit_refc_holders(non_neg_integer(), pos_integer()) :: [map()]
  def audit_refc_holders(min_bytes \\ 65_536, limit \\ 10) do
    Process.list()
    |> Enum.reduce([], fn pid, acc ->
      case Process.info(pid, [:registered_name, :binary, :memory]) do
        [{:registered_name, name}, {:binary, bins}, {:memory, mem}] ->
          total_refc = Enum.reduce(bins, 0, fn {_id, sz, _refc}, s -> s + sz end)

          if total_refc >= min_bytes do
            [
              %{
                pid: inspect(pid),
                name: format_name(name),
                refc_bytes: total_refc,
                refc_count: length(bins),
                process_memory_bytes: mem
              }
              | acc
            ]
          else
            acc
          end

        _ ->
          acc
      end
    end)
    |> Enum.sort_by(& &1.refc_bytes, :desc)
    |> Enum.take(limit)
  end

  defp format_name([]), do: nil
  defp format_name(atom) when is_atom(atom), do: Atom.to_string(atom)
end
