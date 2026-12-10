defmodule Cursors.Ticker do
  @moduledoc """
  Every `tick_ms` milliseconds, collects the cursors that changed and encodes
  them once as a single WebSocket frame. `Cursors.Fanout` shards then write
  that same binary to every client socket. The binary is reference-counted,
  so it is not copied once per client.

  Backpressure: a new tick starts only after every shard has finished the
  previous one. When fan-out takes longer than `tick_ms`, ticks simply come
  less often, and moves made in between are merged (only the newest position
  of each cursor is sent), so delay cannot pile up in the shards' queues.
  """
  use GenServer

  alias Cursors.{Board, Fanout, Protocol, Stats, WS}

  def start_link(opts), do: GenServer.start_link(__MODULE__, opts, name: __MODULE__)

  @doc "Called by a fan-out shard when it has written a broadcast to all its clients."
  def shard_done, do: send(__MODULE__, :shard_done)

  @impl true
  def init(opts) do
    Process.flag(:priority, :high)
    tick_ms = Keyword.fetch!(opts, :tick_ms)
    next = System.monotonic_time(:millisecond) + tick_ms
    :erlang.send_after(next, self(), :tick, abs: true)
    {:ok, %{tick_ms: tick_ms, next: next, last_online: -1, busy: 0, due: false}}
  end

  @impl true
  def handle_info(:tick, state) do
    next = state.next + state.tick_ms
    :erlang.send_after(next, self(), :tick, abs: true)
    state = %{state | next: next}

    if state.busy > 0 do
      {:noreply, %{state | due: true}}
    else
      {:noreply, broadcast(state)}
    end
  end

  def handle_info(:shard_done, state) do
    state = %{state | busy: state.busy - 1}

    if state.busy == 0 and state.due do
      Stats.count_late_tick()
      {:noreply, broadcast(%{state | due: false})}
    else
      {:noreply, state}
    end
  end

  defp broadcast(state) do
    dirty = Board.take_dirty()
    online = Board.online()

    if dirty != [] or online != state.last_online do
      frame = WS.frame(WS.op(:binary), Protocol.batch(online, dirty))
      shards = Fanout.broadcast(frame)
      Stats.record_tick(length(dirty), byte_size(frame))
      %{state | last_online: online, busy: shards}
    else
      state
    end
  end
end
