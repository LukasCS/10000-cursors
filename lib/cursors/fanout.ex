defmodule Cursors.Fanout do
  @moduledoc """
  One fan-out process per shard of clients (one shard per CPU core).

  The ticker hands every shard the same encoded frame. A shard writes it
  straight into each client's socket with `:erlang.port_command/3`, instead of
  sending a message to each connection process, which would then have to be
  woken up to write it. With 10,000 clients and 20 broadcasts a second that is
  200,000 fewer process wake-ups per second.

  A shard also registers new clients. Because joins and broadcasts go through
  the same process in order, a new client gets its welcome and the snapshot of
  all cursors before any broadcast, and never misses one.

  A client whose socket send queue is over its high watermark (it is not
  reading fast enough) is told to close; its browser reconnects and gets a
  fresh snapshot.
  """
  use GenServer

  alias Cursors.{Board, Protocol, Stats, WS}

  def child_spec(n), do: %{id: {__MODULE__, n}, start: {__MODULE__, :start_link, [n]}}

  def start_link(n), do: GenServer.start_link(__MODULE__, n, name: name(n))

  def name(n), do: :"cursors_fanout_#{n}"

  @doc "Asks every shard to send `frame` to its clients. Returns the number of shards."
  def broadcast(frame) do
    shards = Board.shards()
    for n <- 0..(shards - 1), do: send(name(n), {:broadcast, frame})
    shards
  end

  @doc """
  Registers the calling connection process and its socket. The shard sends
  the welcome message and the snapshot, then includes the socket in every
  broadcast after that.
  """
  def join(id, socket) do
    pid = self()
    send(name(Board.shard_of(pid)), {:join, pid, id, socket})
    :ok
  end

  @impl true
  def init(n) do
    # High priority, so a shard is not queued behind thousands of busy
    # connection processes while it hands out a frame.
    Process.flag(:priority, :high)
    {:ok, n}
  end

  @impl true
  def handle_info({:broadcast, frame}, n) do
    t0 = System.monotonic_time(:microsecond)

    sent =
      Board.reduce_shard(n, 0, fn pid, socket, count ->
        if write(socket, frame, [:nosuspend]) do
          count + 1
        else
          send(pid, :too_slow)
          count
        end
      end)

    flush_replies()
    Stats.record_shard(System.monotonic_time(:microsecond) - t0, sent)
    Cursors.Ticker.shard_done()
    {:noreply, n}
  end

  def handle_info({:join, pid, id, socket}, n) do
    if Process.alive?(pid) do
      welcome = WS.frame(WS.op(:binary), Protocol.welcome(id))
      snapshot = WS.frame(WS.op(:binary), Protocol.batch(Board.online(), Board.snapshot()))
      write(socket, [welcome, snapshot], [])
      Board.add_to_shard(n, pid, socket)
    end

    {:noreply, n}
  end

  # The socket driver answers every write with an {:inet_reply, ...} message.
  def handle_info({:inet_reply, _socket, _status}, n), do: {:noreply, n}

  # Returns false when the socket is busy (send queue over its high watermark)
  # or already closed.
  defp write(socket, data, opts) do
    :erlang.port_command(socket, data, opts)
  rescue
    ArgumentError -> false
  end

  defp flush_replies do
    receive do
      {:inet_reply, _, _} -> flush_replies()
    after
      0 -> :ok
    end
  end
end
