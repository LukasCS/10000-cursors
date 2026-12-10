defmodule Cursors.Listener do
  @moduledoc """
  Opens the TCP listening socket and runs a pool of acceptor processes.
  Each accepted socket is handed to its own `Cursors.Conn` process.
  """
  use GenServer
  require Logger

  @acceptors 16

  def start_link(opts), do: GenServer.start_link(__MODULE__, opts, name: __MODULE__)

  @doc "The TCP port the server listens on (useful when started with port 0)."
  def port, do: GenServer.call(__MODULE__, :port)

  @impl true
  def init(opts) do
    port = Keyword.fetch!(opts, :port)

    {:ok, listen} =
      :gen_tcp.listen(port, [
        :binary,
        packet: :http_bin,
        active: false,
        reuseaddr: true,
        backlog: 4096,
        nodelay: true,
        send_timeout: 5_000,
        # Bytes queued for one client before it counts as too slow.
        high_watermark: 1_048_576,
        low_watermark: 524_288,
        send_timeout_close: true
      ])

    for _ <- 1..@acceptors, do: spawn_link(fn -> accept_loop(listen) end)
    {:ok, actual} = :inet.port(listen)
    Logger.info("10,000 Cursors listening on http://localhost:#{actual}")
    {:ok, %{listen: listen, port: actual}}
  end

  @impl true
  def handle_call(:port, _from, state), do: {:reply, state.port, state}

  defp accept_loop(listen) do
    case :gen_tcp.accept(listen) do
      {:ok, socket} ->
        pid = spawn(fn -> Cursors.Conn.start(socket) end)

        case :gen_tcp.controlling_process(socket, pid) do
          :ok -> send(pid, :socket_ready)
          {:error, _} -> :gen_tcp.close(socket)
        end

        accept_loop(listen)

      {:error, :closed} ->
        :ok

      {:error, reason} ->
        # Running out of file descriptors (emfile) must not stop the acceptor.
        Logger.warning("accept failed: #{inspect(reason)}")
        Process.sleep(100)
        accept_loop(listen)
    end
  end
end
