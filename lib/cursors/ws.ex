defmodule Cursors.WS do
  @moduledoc """
  The parts of RFC 6455 (WebSocket) this server needs: the handshake key,
  frame encoding, and frame parsing with unmasking.
  """

  @guid "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"

  @op_text 1
  @op_binary 2
  @op_close 8
  @op_ping 9
  @op_pong 10

  def op(:text), do: @op_text
  def op(:binary), do: @op_binary
  def op(:close), do: @op_close
  def op(:ping), do: @op_ping
  def op(:pong), do: @op_pong

  @doc "Value of the Sec-WebSocket-Accept header for a client key."
  def accept_key(client_key) do
    :crypto.hash(:sha, client_key <> @guid) |> Base.encode64()
  end

  @doc "An unmasked frame, as a server sends it."
  def frame(opcode, payload) do
    IO.iodata_to_binary([header(opcode, 0, byte_size(payload)), payload])
  end

  @doc "A masked frame, as a client must send it."
  def masked_frame(opcode, payload, mask \\ :crypto.strong_rand_bytes(4)) do
    IO.iodata_to_binary([header(opcode, 1, byte_size(payload)), mask, apply_mask(payload, mask)])
  end

  defp header(opcode, masked, len) when len < 126,
    do: <<1::1, 0::3, opcode::4, masked::1, len::7>>

  defp header(opcode, masked, len) when len < 65_536,
    do: <<1::1, 0::3, opcode::4, masked::1, 126::7, len::16>>

  defp header(opcode, masked, len), do: <<1::1, 0::3, opcode::4, masked::1, 127::7, len::64>>

  @doc """
  Parses one frame from the start of `buffer`.

  Returns `{:ok, %{fin: boolean, opcode: integer, payload: binary}, rest}`,
  `:more` when the buffer holds less than one frame, or `{:error, reason}`.
  Frames longer than `max_len` bytes are refused.
  """
  def parse(buffer, max_len \\ 65_536)

  def parse(<<fin::1, _rsv::3, opcode::4, masked::1, len7::7, rest::binary>>, max_len) do
    with {:ok, len, rest} <- payload_len(len7, rest),
         :ok <- check_len(len, max_len),
         {:ok, mask, rest} <- mask_key(masked, rest) do
      case rest do
        <<payload::binary-size(len), rest::binary>> ->
          payload = if mask, do: apply_mask(payload, mask), else: payload
          {:ok, %{fin: fin == 1, opcode: opcode, payload: payload}, rest}

        _ ->
          :more
      end
    end
  end

  def parse(_buffer, _max_len), do: :more

  defp payload_len(126, <<len::16, rest::binary>>), do: {:ok, len, rest}
  defp payload_len(127, <<len::64, rest::binary>>), do: {:ok, len, rest}
  defp payload_len(n, rest) when n < 126, do: {:ok, n, rest}
  defp payload_len(_, _), do: :more

  defp check_len(len, max) when len > max, do: {:error, :too_large}
  defp check_len(_, _), do: :ok

  defp mask_key(0, rest), do: {:ok, nil, rest}
  defp mask_key(1, <<mask::binary-size(4), rest::binary>>), do: {:ok, mask, rest}
  defp mask_key(1, _), do: :more

  @doc "XORs `payload` with the repeated 4-byte `mask` (masking and unmasking are the same)."
  def apply_mask(<<>>, _mask), do: <<>>

  def apply_mask(payload, mask) do
    size = byte_size(payload)
    key = :binary.part(:binary.copy(mask, div(size, 4) + 1), 0, size)
    :crypto.exor(payload, key)
  end
end
