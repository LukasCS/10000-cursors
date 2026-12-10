defmodule Cursors.Conn do
  @moduledoc """
  One process per TCP connection. Reads one HTTP request with the VM's
  built-in HTTP packet parser, then either:

    * serves the page (`GET /`) or the stats (`GET /stats`) and closes, or
    * upgrades to a WebSocket (`GET /ws`) and stays as that cursor's process.
  """
  require Logger

  alias Cursors.{Board, Fanout, Protocol, Stats, WS}

  @external_resource Path.join(__DIR__, "../../priv/static/index.html")
  @index File.read!(Path.join(__DIR__, "../../priv/static/index.html"))

  @request_timeout 10_000
  # A move is 4 bytes; anything larger than this from a browser is refused.
  @max_frame 1_024

  def start(socket) do
    receive do
      :socket_ready -> read_request(socket)
    after
      5_000 -> :gen_tcp.close(socket)
    end
  end

  defp read_request(socket) do
    with {:ok, {:http_request, method, {:abs_path, path}, _version}} <-
           :gen_tcp.recv(socket, 0, @request_timeout),
         {:ok, headers} <- read_headers(socket, %{}) do
      route(socket, method, path, headers)
    else
      _ -> :gen_tcp.close(socket)
    end
  end

  defp read_headers(socket, acc) do
    case :gen_tcp.recv(socket, 0, @request_timeout) do
      {:ok, {:http_header, _, name, _, value}} ->
        key = name |> to_string() |> String.downcase()
        read_headers(socket, Map.put(acc, key, value))

      {:ok, :http_eoh} ->
        {:ok, acc}

      _ ->
        :error
    end
  end

  defp route(socket, :GET, path, headers) do
    case {strip_query(path), websocket_request?(headers)} do
      {"/ws", true} -> upgrade(socket, headers)
      {"/", _} -> respond(socket, 200, "text/html; charset=utf-8", @index)
      {"/index.html", _} -> respond(socket, 200, "text/html; charset=utf-8", @index)
      {"/stats", _} -> respond(socket, 200, "application/json", Stats.to_json(Stats.snapshot()))
      {"/healthz", _} -> respond(socket, 200, "text/plain", "ok")
      _ -> respond(socket, 404, "text/plain", "not found")
    end
  end

  defp route(socket, :POST, "/stats/reset", _headers) do
    Stats.reset()
    respond(socket, 200, "text/plain", "reset")
  end

  defp route(socket, _method, _path, _headers),
    do: respond(socket, 405, "text/plain", "method not allowed")

  defp strip_query(path), do: path |> String.split("?", parts: 2) |> hd()

  defp websocket_request?(headers) do
    String.downcase(Map.get(headers, "upgrade", "")) == "websocket" and
      Map.has_key?(headers, "sec-websocket-key")
  end

  defp respond(socket, status, type, body) do
    reason = %{200 => "OK", 404 => "Not Found", 405 => "Method Not Allowed"}[status]

    :gen_tcp.send(socket, [
      "HTTP/1.1 #{status} #{reason}\r\n",
      "content-type: #{type}\r\n",
      "content-length: #{byte_size(body)}\r\n",
      "cache-control: no-store\r\n",
      "connection: close\r\n\r\n",
      body
    ])

    :gen_tcp.close(socket)
  end

  defp upgrade(socket, headers) do
    accept = WS.accept_key(headers["sec-websocket-key"])

    :ok =
      :gen_tcp.send(socket, [
        "HTTP/1.1 101 Switching Protocols\r\n",
        "upgrade: websocket\r\n",
        "connection: Upgrade\r\n",
        "sec-websocket-accept: #{accept}\r\n\r\n"
      ])

    :ok = :inet.setopts(socket, packet: :raw, active: :once)
    id = Board.join()
    # The fan-out shard sends the welcome and snapshot, then every broadcast.
    Fanout.join(id, socket)
    loop(%{socket: socket, id: id, buffer: <<>>})
  end

  defp loop(%{socket: socket} = state) do
    receive do
      :too_slow ->
        # The browser is not reading broadcasts fast enough. Closing makes it
        # reconnect and start again from a fresh snapshot.
        close(socket)

      {:tcp, ^socket, data} ->
        case handle_data(%{state | buffer: state.buffer <> data}) do
          {:ok, state} ->
            :inet.setopts(socket, active: :once)
            loop(state)

          :stop ->
            close(socket)
        end

      {:tcp_closed, ^socket} ->
        :ok

      {:tcp_error, ^socket, _} ->
        close(socket)
    end
  end

  defp handle_data(state) do
    case WS.parse(state.buffer, @max_frame) do
      :more ->
        {:ok, state}

      {:error, _} ->
        send_frame(state.socket, <<1009::16>>, :close)
        :stop

      {:ok, frame, rest} ->
        case handle_frame(frame, state) do
          :ok -> handle_data(%{state | buffer: rest})
          :stop -> :stop
        end
    end
  end

  # Fragmented messages are not needed for 4-byte moves, so they are refused.
  defp handle_frame(%{fin: false}, state) do
    send_frame(state.socket, <<1003::16>>, :close)
    :stop
  end

  defp handle_frame(%{opcode: 2, payload: payload}, state) do
    with {:ok, x, y} <- Protocol.decode_move(payload),
         :ok <- Board.move(state.id, x, y) do
      Stats.count_move()
    end

    :ok
  end

  defp handle_frame(%{opcode: 1}, _state), do: :ok

  defp handle_frame(%{opcode: 9, payload: payload}, state) do
    send_frame(state.socket, payload, :pong)
    :ok
  end

  defp handle_frame(%{opcode: 10}, _state), do: :ok

  defp handle_frame(%{opcode: 8}, state) do
    send_frame(state.socket, <<1000::16>>, :close)
    :stop
  end

  defp handle_frame(_other, state) do
    send_frame(state.socket, <<1002::16>>, :close)
    :stop
  end

  defp send_frame(socket, payload, type) do
    :gen_tcp.send(socket, WS.frame(WS.op(type), payload))
  end

  defp close(socket) do
    :gen_tcp.close(socket)
  end
end
