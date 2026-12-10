defmodule Cursors.Protocol do
  @moduledoc """
  Binary messages carried inside WebSocket binary frames. All integers are
  big-endian.

  Server to browser:

    * welcome: `<<1, id::32>>`
    * batch:   `<<2, online::32, count::32, entries::binary>>`, where each
      entry is `<<id::32, x::16, y::16>>`. `x == 65535` means the cursor left.

  Browser to server:

    * move: `<<x::16, y::16>>`, both in `0..65534`, as a fraction of the
      canvas width and height, so screens of any size share one canvas.
  """

  def welcome(id), do: <<1, id::32>>

  def batch(online, entries) do
    body = for {id, x, y} <- entries, into: <<>>, do: <<id::32, x::16, y::16>>
    <<2, online::32, length(entries)::32, body::binary>>
  end

  def decode_move(<<x::16, y::16>>), do: {:ok, x, y}
  def decode_move(_), do: :error

  @doc "Decodes a server message. Used by tests and the load test."
  def decode(<<1, id::32>>), do: {:welcome, id}

  def decode(<<2, online::32, count::32, body::binary-size(count * 8)>>) do
    entries = for <<id::32, x::16, y::16 <- body>>, do: {id, x, y}
    {:batch, online, entries}
  end

  def decode(_), do: :error
end
