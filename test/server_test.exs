defmodule Cursors.ServerTest do
  # Not async: all tests share the one running server.
  use ExUnit.Case, async: false

  alias Cursors.{Board, Client, Listener}

  setup do
    {:ok, port: Listener.port()}
  end

  defp http_get(port, path) do
    {:ok, s} = :gen_tcp.connect(~c"127.0.0.1", port, [:binary, active: false])
    :ok = :gen_tcp.send(s, "GET #{path} HTTP/1.1\r\nhost: localhost\r\n\r\n")
    data = recv_all(s, <<>>)
    [head, body] = :binary.split(data, "\r\n\r\n")
    {head, body}
  end

  defp recv_all(s, acc) do
    case :gen_tcp.recv(s, 0, 5_000) do
      {:ok, data} -> recv_all(s, acc <> data)
      {:error, :closed} -> acc
    end
  end

  # Reads messages until one batch contains an entry matching `fun`.
  defp await_entry(socket, buffer, fun, deadline \\ 2_000) do
    started = System.monotonic_time(:millisecond)
    do_await(socket, buffer, fun, started + deadline)
  end

  defp do_await(socket, buffer, fun, deadline) do
    left = max(deadline - System.monotonic_time(:millisecond), 1)

    case Client.next_message(socket, buffer, left) do
      {:ok, {:batch, online, entries}, rest} ->
        case Enum.find(entries, fun) do
          nil -> do_await(socket, rest, fun, deadline)
          entry -> {entry, online, rest}
        end

      {:ok, _other, rest} ->
        do_await(socket, rest, fun, deadline)

      other ->
        flunk("no matching entry: #{inspect(other)}")
    end
  end

  defp join(port) do
    {:ok, s, buf} = Client.connect("127.0.0.1", port)
    {:ok, {:welcome, id}, buf} = Client.next_message(s, buf)
    {:ok, {:batch, _online, snapshot}, buf} = Client.next_message(s, buf)
    {s, id, buf, snapshot}
  end

  test "GET / serves the canvas page", %{port: port} do
    {head, body} = http_get(port, "/")
    assert head =~ "200 OK"
    assert head =~ "text/html"
    assert body =~ "<canvas"
    assert body =~ "/ws"
  end

  test "GET /stats serves JSON counters", %{port: port} do
    {head, body} = http_get(port, "/stats")
    assert head =~ "application/json"
    assert body =~ ~s("online":)
    assert body =~ ~s("max_fanout_us":)
  end

  test "unknown paths return 404", %{port: port} do
    {head, _} = http_get(port, "/nope")
    assert head =~ "404"
  end

  test "a move from one client reaches another client", %{port: port} do
    {a, a_id, _a_buf, _} = join(port)
    {b, _b_id, b_buf, _} = join(port)

    :ok = Client.move(a, 1234, 4321)
    {entry, online, _} = await_entry(b, b_buf, fn {id, _, _} -> id == a_id end)
    assert entry == {a_id, 1234, 4321}
    assert online >= 2

    Client.close(a)
    Client.close(b)
  end

  test "a new client receives existing cursors in its first batch", %{port: port} do
    {a, a_id, a_buf, _} = join(port)
    :ok = Client.move(a, 100, 200)
    # Wait until the move went through a tick, so it is stored.
    {_, _, _} = await_entry(a, a_buf, fn {id, _, _} -> id == a_id end)

    {b, _b_id, _b_buf, snapshot} = join(port)
    assert {a_id, 100, 200} in snapshot

    Client.close(a)
    Client.close(b)
  end

  test "a cursor that disconnects is removed for everyone", %{port: port} do
    {a, a_id, _a_buf, _} = join(port)
    {b, _b_id, b_buf, _} = join(port)
    :ok = Client.move(a, 5, 5)
    {_, _, b_buf} = await_entry(b, b_buf, fn {id, x, _} -> id == a_id and x == 5 end)

    :gen_tcp.close(a)
    {entry, _, _} = await_entry(b, b_buf, fn {id, x, _} -> id == a_id and x == Board.gone() end)
    assert entry == {a_id, 65_535, 65_535}
    refute Enum.any?(Board.snapshot(), fn {id, _, _} -> id == a_id end)

    Client.close(b)
  end

  test "out-of-range and malformed moves are ignored", %{port: port} do
    {a, a_id, _, _} = join(port)
    :ok = Client.move(a, 65_535, 10)
    :ok = :gen_tcp.send(a, Cursors.WS.masked_frame(2, <<1, 2, 3>>))
    Process.sleep(100)
    refute Enum.any?(Board.snapshot(), fn {id, _, _} -> id == a_id end)
    Client.close(a)
  end

  test "a frame over the size limit closes the connection with code 1009", %{port: port} do
    {a, _, buf, _} = join(port)
    :ok = :gen_tcp.send(a, Cursors.WS.masked_frame(2, :binary.copy("x", 5_000)))
    assert {:closed, 1009} = drain_until_close(a, buf)
  end

  test "ping is answered with pong", %{port: port} do
    {a, _, buf, _} = join(port)
    :ok = :gen_tcp.send(a, Cursors.WS.masked_frame(9, "hi"))
    assert {:pong, "hi"} = find_pong(a, buf)
    Client.close(a)
  end

  defp drain_until_close(s, buf) do
    case Client.next_message(s, buf, 2_000) do
      {:ok, _, rest} -> drain_until_close(s, rest)
      other -> other
    end
  end

  defp find_pong(s, buf) do
    case Cursors.WS.parse(buf, 1_000_000) do
      {:ok, %{opcode: 10, payload: p}, _} ->
        {:pong, p}

      {:ok, _, rest} ->
        find_pong(s, rest)

      :more ->
        {:ok, data} = :gen_tcp.recv(s, 0, 2_000)
        find_pong(s, buf <> data)
    end
  end
end
