defmodule Mix.Tasks.Cursors.Loadtest do
  @shortdoc "Opens many WebSocket cursors against a running server and measures latency"

  @moduledoc """
  Load test for a running 10,000 Cursors server.

      mix cursors.loadtest --clients 10000 --movers 500 --move-hz 10 --seconds 30

  What it does:

    1. Opens `--clients` WebSocket connections (in batches), each a simulated
       cursor. Every connection keeps reading what the server broadcasts.
    2. Makes `--movers` of them move with a random walk at `--move-hz`.
    3. Adds two probe connections. Probe A moves `--probe-hz` times per second
       with a unique x value each time; probe B reads the broadcast and, when it
       sees A's x value, records the time since A sent it. Both probes run in
       this VM, so they share one clock. This is the end-to-end update latency
       one visitor sees for another visitor's cursor, including the wait for
       the server's next broadcast tick.
    4. Reads `/stats` from the server for fan-out time and memory.

  Options:

    * `--host` (default `127.0.0.1`), `--port` (default `4000`)
    * `--clients` (default 1000), `--movers` (default 0), `--move-hz` (default 10)
    * `--probe-hz` (default 10; keep it below the server tick rate, because
      the server sends only the newest position of a cursor per tick), `--seconds` measurement window (default 20)
    * `--batch` connections opened at once (default 500)
    * `--source-ips` number of loopback source addresses to spread connections
      over, 127.0.0.1 .. 127.0.0.N (default 1); one address allows about
      28,000 connections to one server port on Linux
    * `--json` path to also write the result as JSON
  """
  use Mix.Task

  alias Cursors.Client

  @switches [
    host: :string,
    port: :integer,
    clients: :integer,
    movers: :integer,
    move_hz: :integer,
    probe_hz: :integer,
    seconds: :integer,
    batch: :integer,
    source_ips: :integer,
    json: :string
  ]

  @impl true
  def run(argv) do
    {opts, _, _} = OptionParser.parse(argv, strict: @switches)
    Mix.Task.run("compile")
    Application.ensure_all_started(:crypto)

    cfg = %{
      host: opts[:host] || "127.0.0.1",
      port: opts[:port] || 4000,
      clients: opts[:clients] || 1000,
      movers: opts[:movers] || 0,
      move_hz: opts[:move_hz] || 10,
      probe_hz: opts[:probe_hz] || 10,
      seconds: opts[:seconds] || 20,
      batch: opts[:batch] || 500,
      source_ips: opts[:source_ips] || 1
    }

    result = measure(cfg)
    print(cfg, result)

    if path = opts[:json] do
      File.mkdir_p!(Path.dirname(path))
      File.write!(path, to_json(Map.merge(cfg, result)))
    end
  end

  defp measure(cfg) do
    bytes = :counters.new(1, [:write_concurrency])
    parent = self()

    # 1. Connect the simulated cursors in batches.
    t0 = System.monotonic_time(:millisecond)

    {pids, failures} =
      1..cfg.clients
      |> Enum.chunk_every(cfg.batch)
      |> Enum.reduce({[], 0}, fn chunk, {pids, fails} ->
        chunk
        |> Enum.map(fn i ->
          Task.async(fn -> start_sim(cfg, i, i <= cfg.movers, bytes, parent) end)
        end)
        |> Task.await_many(60_000)
        |> Enum.reduce({pids, fails}, fn
          {:ok, pid}, {p, f} -> {[pid | p], f}
          {:error, _}, {p, f} -> {p, f + 1}
        end)
      end)

    connect_ms = System.monotonic_time(:millisecond) - t0
    IO.puts("connected #{length(pids)} cursors in #{connect_ms} ms (#{failures} failed)")

    # Let the server settle, then start the measurement window.
    Process.sleep(2_000)
    http(cfg, "POST", "/stats/reset")
    :counters.put(bytes, 1, 0)
    Enum.each(pids, &send(&1, :start_moving))

    # 2. Probes.
    {latencies, coalesced, probe_sent} = run_probes(cfg)
    bytes_in_window = :counters.get(bytes, 1)
    stats = parse_stats(http(cfg, "GET", "/stats"))

    # 3. Count how many simulated cursors are still connected.
    alive = Enum.count(pids, &Process.alive?/1)
    Enum.each(pids, &send(&1, :stop))

    %{
      connected: length(pids),
      connect_failures: failures,
      connect_ms: connect_ms,
      still_connected: alive,
      probe_sent: probe_sent,
      probe_received: length(latencies),
      probe_merged: coalesced,
      latency_ms: percentiles(latencies),
      server: stats,
      received_mb_per_s: Float.round(bytes_in_window / cfg.seconds / 1_000_000, 1)
    }
  end

  # A simulated cursor: connects, then reads everything the server sends and,
  # if it is a mover, sends a random-walk move move_hz times per second.
  defp start_sim(cfg, i, mover?, bytes, _parent) do
    ip = {127, 0, 0, rem(i, cfg.source_ips) + 1}
    caller = self()

    pid =
      spawn(fn ->
        case Client.connect(cfg.host, cfg.port, ip: ip, timeout: 30_000) do
          {:ok, socket, _rest} ->
            :inet.setopts(socket, active: true)
            send(caller, {:connected, self()})
            sim_loop(socket, mover?, cfg, bytes, {:rand.uniform(65_000), :rand.uniform(65_000)})

          error ->
            send(caller, {:failed, self(), error})
        end
      end)

    receive do
      {:connected, ^pid} -> {:ok, pid}
      {:failed, ^pid, error} -> {:error, error}
    after
      40_000 -> {:error, :timeout}
    end
  end

  defp sim_loop(socket, mover?, cfg, bytes, pos) do
    receive do
      {:tcp, ^socket, data} ->
        :counters.add(bytes, 1, byte_size(data))
        sim_loop(socket, mover?, cfg, bytes, pos)

      :start_moving when mover? ->
        # Random first delay, so movers are spread over the whole interval.
        Process.send_after(self(), :move, :rand.uniform(div(1000, cfg.move_hz)))
        sim_loop(socket, mover?, cfg, bytes, pos)

      :start_moving ->
        sim_loop(socket, mover?, cfg, bytes, pos)

      :move ->
        {x, y} = step(pos)
        Client.move(socket, x, y)
        Process.send_after(self(), :move, div(1000, cfg.move_hz))
        sim_loop(socket, mover?, cfg, bytes, {x, y})

      :stop ->
        :gen_tcp.close(socket)

      {:tcp_closed, ^socket} ->
        :ok
    end
  end

  defp step({x, y}) do
    {clamp(x + :rand.uniform(801) - 401), clamp(y + :rand.uniform(801) - 401)}
  end

  defp clamp(v), do: v |> max(0) |> min(65_534)

  defp run_probes(cfg) do
    {:ok, a, a_buf} = Client.connect(cfg.host, cfg.port)
    {:ok, {:welcome, a_id}, _} = Client.next_message(a, a_buf)
    # Probe A must keep reading the broadcast too. A client that stops reading
    # is closed by the server once 1 MB is queued for it.
    drainer = spawn_link(fn -> drain() end)
    :ok = :gen_tcp.controlling_process(a, drainer)
    :ok = :inet.setopts(a, active: true)
    {:ok, b, b_buf} = Client.connect(cfg.host, cfg.port)

    sent = :ets.new(:probe_sent, [:public, :set])
    parent = self()
    deadline = System.monotonic_time(:millisecond) + cfg.seconds * 1_000

    reader =
      spawn_link(fn ->
        # High priority so the probe measures the server, not this VM's own
        # queue of thousands of simulated cursors.
        Process.flag(:priority, :high)
        {latencies, coalesced} = read_probe(b, b_buf, a_id, sent, deadline + 1_000, {[], 0})
        send(parent, {:latencies, latencies, coalesced})
      end)

    interval = div(1000, cfg.probe_hz)
    Process.flag(:priority, :high)
    count = send_probe(a, sent, deadline, interval, 1)

    receive do
      {:latencies, latencies, coalesced} ->
        Client.close(a)
        Client.close(b)
        _ = reader
        {latencies, coalesced, count}
    after
      cfg.seconds * 1_000 + 30_000 -> raise "probe reader timed out"
    end
  end

  defp drain do
    receive do
      {:tcp_closed, _} -> :ok
      _ -> drain()
    end
  end

  defp send_probe(socket, sent, deadline, interval, seq) do
    if System.monotonic_time(:millisecond) >= deadline do
      seq - 1
    else
      x = rem(seq, 65_000) + 1
      :ets.insert(sent, {x, seq, System.monotonic_time(:microsecond)})
      Client.move(socket, x, 30_000)
      Process.sleep(interval)
      send_probe(socket, sent, deadline, interval, seq + 1)
    end
  end

  defp read_probe(socket, buffer, a_id, sent, deadline, acc) do
    left = deadline - System.monotonic_time(:millisecond)

    if left <= 0 do
      acc
    else
      case Client.next_message(socket, buffer, left) do
        {:ok, {:batch, _online, entries}, rest} ->
          now = System.monotonic_time(:microsecond)

          acc =
            Enum.reduce(entries, acc, fn
              {^a_id, x, 30_000}, {lat, coalesced} ->
                case :ets.take(sent, x) do
                  [{^x, seq, t}] ->
                    # Older probe moves that were never shown were merged into
                    # this newer one by the server (it sends only the newest
                    # position of a cursor per tick).
                    older = :ets.select(sent, [{{:"$1", :"$2", :_}, [{:<, :"$2", seq}], [:"$1"]}])
                    Enum.each(older, &:ets.delete(sent, &1))
                    {[(now - t) / 1000 | lat], coalesced + length(older)}

                  [] ->
                    {lat, coalesced}
                end

              _, acc ->
                acc
            end)

          read_probe(socket, rest, a_id, sent, deadline, acc)

        {:ok, _other, rest} ->
          read_probe(socket, rest, a_id, sent, deadline, acc)

        other ->
          if other != {:error, :timeout},
            do: IO.puts("probe reader stopped early: #{inspect(other)}")

          acc
      end
    end
  end

  defp percentiles([]), do: %{}

  defp percentiles(values) do
    sorted = Enum.sort(values)
    n = length(sorted)
    at = fn p -> Enum.at(sorted, min(n - 1, floor(p * n))) |> Float.round(1) end
    %{p50: at.(0.50), p95: at.(0.95), p99: at.(0.99), max: List.last(sorted) |> Float.round(1)}
  end

  defp http(cfg, method, path) do
    {:ok, s} = :gen_tcp.connect(to_charlist(cfg.host), cfg.port, [:binary, active: false])
    :ok = :gen_tcp.send(s, "#{method} #{path} HTTP/1.1\r\nhost: #{cfg.host}\r\n\r\n")
    body = recv_all(s, <<>>) |> :binary.split("\r\n\r\n") |> List.last()
    :gen_tcp.close(s)
    body
  end

  defp recv_all(s, acc) do
    case :gen_tcp.recv(s, 0, 10_000) do
      {:ok, data} -> recv_all(s, acc <> data)
      {:error, _} -> acc
    end
  end

  defp parse_stats(json) do
    Regex.scan(~r/"(\w+)":(\d+)/, json)
    |> Map.new(fn [_, k, v] -> {String.to_atom(k), String.to_integer(v)} end)
  end

  defp print(cfg, r) do
    s = r.server
    mean_fanout = if s[:shard_runs] in [nil, 0], do: 0, else: div(s.sum_fanout_us, s.shard_runs)

    IO.puts("""

    clients connected     #{r.connected} (#{r.connect_failures} failed, #{r.still_connected} still connected at end)
    server says online    #{s[:online]}
    movers                #{cfg.movers} at #{cfg.move_hz} Hz
    probe updates         #{r.probe_sent} sent, #{r.probe_received} shown, #{r.probe_merged} merged into a newer one by the server
    latency ms            #{inspect(r.latency_ms)}
    server fan-out        mean #{mean_fanout} us, max #{s[:max_fanout_us]} us per shard per tick (#{s[:shards]} shards)
    server ticks          #{s[:ticks]} in #{cfg.seconds} s (#{s[:late_ticks]} waited for the previous fan-out)
    server memory         #{Float.round((s[:memory_bytes] || 0) / 1_048_576, 1)} MiB, #{s[:processes]} processes
    bytes to sim clients  #{r.received_mb_per_s} MB/s
    """)
  end

  defp to_json(map) when is_map(map) do
    "{" <>
      Enum.map_join(Enum.sort(map), ",", fn {k, v} -> ~s("#{k}":) <> to_json(v) end) <> "}"
  end

  defp to_json(v) when is_binary(v), do: ~s("#{v}")
  defp to_json(v) when is_number(v), do: to_string(v)
  defp to_json(v) when is_atom(v), do: ~s("#{v}")
end
