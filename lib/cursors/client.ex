defmodule Cursors.Client do
  @moduledoc """
  Minimal WebSocket client over `:gen_tcp`, used by the tests and the load
  test. It speaks the same protocol as the browser page.
  """

  alias Cursors.{Protocol, WS}

  @doc """
  Connects and completes the WebSocket handshake. Returns `{:ok, socket, rest}`
  where `rest` holds any bytes that arrived after the handshake. The socket is
  left in passive mode.

  Options: `:ip` source address to bind (lets one machine open more than the
  ephemeral-port limit of connections to one server), `:timeout`.
  """
  def connect(host, port, opts \\ []) do
    timeout = Keyword.get(opts, :timeout, 10_000)
    bind = if ip = opts[:ip], do: [ip: ip], else: []
    tcp_opts = [:binary, packet: :raw, active: false, nodelay: true] ++ bind

    with {:ok, socket} <- :gen_tcp.connect(to_charlist(host), port, tcp_opts, timeout) do
      key = Base.encode64(:crypto.strong_rand_bytes(16))

      request = [
        "GET /ws HTTP/1.1\r\n",
        "host: #{host}:#{port}\r\n",
        "upgrade: websocket\r\n",
        "connection: Upgrade\r\n",
        "sec-websocket-key: #{key}\r\n",
        "sec-websocket-version: 13\r\n\r\n"
      ]

      with :ok <- :gen_tcp.send(socket, request),
           {:ok, head, rest} <- read_head(socket, <<>>, timeout),
           :ok <- check_head(head, WS.accept_key(key)) do
        {:ok, socket, rest}
      else
        error ->
          :gen_tcp.close(socket)
          error
      end
    end
  end

  defp read_head(socket, acc, timeout) do
    case :binary.split(acc, "\r\n\r\n") do
      [head, rest] ->
        {:ok, head, rest}

      [_] ->
        case :gen_tcp.recv(socket, 0, timeout) do
          {:ok, data} -> read_head(socket, acc <> data, timeout)
          error -> error
        end
    end
  end

  defp check_head(head, expected_accept) do
    lower = String.downcase(head)

    cond do
      not String.starts_with?(head, "HTTP/1.1 101") ->
        {:error, {:bad_status, head}}

      not String.contains?(lower, "sec-websocket-accept: " <> String.downcase(expected_accept)) ->
        {:error, :bad_accept}

      true ->
        :ok
    end
  end

  @doc "Sends a cursor move (coordinates in 0..65534)."
  def move(socket, x, y) do
    :gen_tcp.send(socket, WS.masked_frame(WS.op(:binary), <<x::16, y::16>>))
  end

  @doc "Sends a close frame and closes the socket."
  def close(socket) do
    :gen_tcp.send(socket, WS.masked_frame(WS.op(:close), <<1000::16>>))
    :gen_tcp.close(socket)
  end

  @doc """
  Reads the next complete server message from a passive socket.
  Returns `{:ok, decoded, buffer}` (see `Cursors.Protocol.decode/1`) or
  `{:closed, code}` or `{:error, reason}`.
  """
  def next_message(socket, buffer, timeout \\ 5_000) do
    case WS.parse(buffer, 64 * 1024 * 1024) do
      {:ok, %{opcode: 2, payload: payload}, rest} ->
        {:ok, Protocol.decode(payload), rest}

      {:ok, %{opcode: 8, payload: payload}, _rest} ->
        code =
          case payload do
            <<code::16, _::binary>> -> code
            _ -> nil
          end

        {:closed, code}

      {:ok, _other, rest} ->
        next_message(socket, rest, timeout)

      :more ->
        case :gen_tcp.recv(socket, 0, timeout) do
          {:ok, data} -> next_message(socket, buffer <> data, timeout)
          {:error, :closed} -> {:closed, nil}
          error -> error
        end

      error ->
        error
    end
  end
end
