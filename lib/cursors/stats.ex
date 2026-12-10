defmodule Cursors.Stats do
  @moduledoc """
  Counters about the broadcast loop, served as JSON at `/stats`.

    * `ticks` - broadcasts sent since the last reset
    * `max_fanout_us`, `sum_fanout_us`, `shard_runs` - time one fan-out shard
      took to hand a frame to all of its clients (mean = sum / shard_runs)
    * `max_batch`, `last_batch` - cursors in one broadcast
    * `moves_in` - moves received from browsers
    * `late_ticks` - ticks that had to wait for the previous fan-out to finish
  """

  @table :cursors_stats
  @keys [
    :ticks,
    :shard_runs,
    :max_fanout_us,
    :sum_fanout_us,
    :max_batch,
    :last_batch,
    :last_frame_bytes,
    :last_recipients,
    :moves_in,
    :late_ticks
  ]

  def init do
    if :ets.whereis(@table) == :undefined do
      :ets.new(@table, [:named_table, :public, :set, write_concurrency: true])
    end

    reset()
  end

  def reset, do: :ets.insert(@table, Enum.map(@keys, &{&1, 0}))

  def record_tick(batch, frame_bytes) do
    :ets.update_counter(@table, :ticks, 1)
    [{_, max_batch}] = :ets.lookup(@table, :max_batch)

    :ets.insert(@table, [
      {:max_batch, max(max_batch, batch)},
      {:last_batch, batch},
      {:last_frame_bytes, frame_bytes}
    ])
  end

  def record_shard(fanout_us, recipients) do
    :ets.update_counter(@table, :shard_runs, 1)
    :ets.update_counter(@table, :sum_fanout_us, fanout_us)
    [{_, max_us}] = :ets.lookup(@table, :max_fanout_us)
    if fanout_us > max_us, do: :ets.insert(@table, {:max_fanout_us, fanout_us})
    :ets.insert(@table, {:last_recipients, recipients})
  end

  def count_late_tick, do: :ets.update_counter(@table, :late_ticks, 1)

  def count_move, do: :ets.update_counter(@table, :moves_in, 1)

  def snapshot do
    base = Map.new(:ets.tab2list(@table))

    Map.merge(base, %{
      online: Cursors.Board.online(),
      shards: Cursors.Board.shards(),
      memory_bytes: :erlang.memory(:total),
      processes: :erlang.system_info(:process_count)
    })
  end

  @doc "Encodes the snapshot as JSON (flat map of atoms to integers only)."
  def to_json(map) do
    body =
      map
      |> Enum.sort()
      |> Enum.map_join(",", fn {k, v} when is_integer(v) -> ~s("#{k}":#{v}) end)

    "{" <> body <> "}"
  end
end
