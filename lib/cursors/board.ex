defmodule Cursors.Board do
  @moduledoc """
  Shared state of the canvas, kept in ETS so every connection process can
  write its own cursor without going through a single process.

    * `:cursors_pos`     - `{id, x, y}` last known position of every cursor
    * `:cursors_dirty`   - `{id, x, y}` positions changed since the last tick
    * `:cursors_clients` - `{pid, id}` every connected WebSocket process
    * `:cursors_shard_N` - `{pid, socket}` the same clients split into one
      table per fan-out shard (see `Cursors.Fanout`), so shards send in parallel

  The Board process owns the tables and monitors every client, so a cursor
  is removed even when its connection process crashes.
  """
  use GenServer

  @pos :cursors_pos
  @dirty :cursors_dirty
  @clients :cursors_clients
  @meta :cursors_meta

  @doc "Coordinate value that marks a cursor as gone."
  def gone, do: 65_535

  def start_link(_opts), do: GenServer.start_link(__MODULE__, nil, name: __MODULE__)

  @doc "Registers the calling process as a cursor and returns its id."
  def join do
    pid = self()
    id = :ets.update_counter(@meta, :next_id, 1)
    :ets.insert(@clients, {pid, id})
    GenServer.cast(__MODULE__, {:monitor, pid, id})
    id
  end

  @doc "Stores a new position for cursor `id`."
  def move(id, x, y) when x in 0..65_534 and y in 0..65_534 do
    :ets.insert(@pos, {id, x, y})
    :ets.insert(@dirty, {id, x, y})
    :ok
  end

  def move(_id, _x, _y), do: {:error, :out_of_range}

  @doc "All cursors that have a position."
  def snapshot, do: :ets.tab2list(@pos)

  @doc "Number of connected WebSocket clients."
  def online, do: :ets.info(@clients, :size)

  @doc """
  Returns and clears the changes since the last call. A change written
  while this runs is kept for the next call, because `delete_object/2`
  only removes the exact entry that was read.
  """
  def take_dirty do
    entries = :ets.tab2list(@dirty)
    Enum.each(entries, &:ets.delete_object(@dirty, &1))
    entries
  end

  @doc "Number of fan-out shards: one per scheduler (CPU core)."
  def shards, do: :persistent_term.get({__MODULE__, :shards})

  def shard_of(pid), do: :erlang.phash2(pid, shards())

  def shard_table(n), do: :persistent_term.get({__MODULE__, :shard_table, n})

  @doc "Adds a client to shard `n`. Called only by that shard's fan-out process."
  def add_to_shard(n, pid, socket), do: :ets.insert(shard_table(n), {pid, socket})

  @doc "Folds over the `{pid, socket}` clients in shard `n`."
  def reduce_shard(n, acc, fun) do
    :ets.foldl(fn {pid, socket}, acc -> fun.(pid, socket, acc) end, acc, shard_table(n))
  end

  @impl true
  def init(nil) do
    opts = [:named_table, :public, :set, read_concurrency: true, write_concurrency: true]
    :ets.new(@pos, opts)
    :ets.new(@dirty, opts)
    :ets.new(@clients, opts)
    :ets.new(@meta, [:named_table, :public, :set])
    :ets.insert(@meta, {:next_id, 0})
    Cursors.Stats.init()

    shards = System.schedulers_online()
    :persistent_term.put({__MODULE__, :shards}, shards)

    for n <- 0..(shards - 1) do
      name = :"cursors_shard_#{n}"
      :ets.new(name, opts)
      :persistent_term.put({__MODULE__, :shard_table, n}, name)
    end

    {:ok, nil}
  end

  @impl true
  def handle_cast({:monitor, pid, id}, state) do
    Process.monitor(pid)
    :ets.insert(@clients, {pid, id})
    {:noreply, state}
  end

  @impl true
  def handle_info({:DOWN, _ref, :process, pid, _reason}, state) do
    case :ets.lookup(@clients, pid) do
      [{^pid, id}] ->
        :ets.delete(@clients, pid)
        :ets.delete(shard_table(shard_of(pid)), pid)

        if :ets.member(@pos, id) do
          :ets.delete(@pos, id)
          :ets.insert(@dirty, {id, gone(), gone()})
        end

      [] ->
        :ok
    end

    {:noreply, state}
  end
end
