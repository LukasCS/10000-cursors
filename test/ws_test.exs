defmodule Cursors.WSTest do
  use ExUnit.Case, async: true

  alias Cursors.{Protocol, WS}

  test "accept key matches the example in RFC 6455 section 1.3" do
    assert WS.accept_key("dGhlIHNhbXBsZSBub25jZQ==") == "s3pPLMBiTxaQ9kYGzzhZRbK+xOo="
  end

  test "masked frames from a client parse back to the original payload" do
    for size <- [0, 1, 4, 5, 125, 126, 127, 65_535, 65_536, 100_000] do
      payload = :crypto.strong_rand_bytes(size)
      frame = WS.masked_frame(2, payload)
      assert {:ok, %{fin: true, opcode: 2, payload: ^payload}, <<>>} = WS.parse(frame, 200_000)
    end
  end

  test "unmasked server frames use the right length encoding" do
    assert <<0x82, 4, _::binary-size(4)>> = WS.frame(2, "abcd")
    assert <<0x82, 126, 200::16, _::binary>> = WS.frame(2, :binary.copy("a", 200))
    assert <<0x82, 127, 70_000::64, _::binary>> = WS.frame(2, :binary.copy("a", 70_000))
  end

  test "parse waits for more bytes when a frame is cut anywhere" do
    frame = WS.masked_frame(2, "hello world")

    for cut <- 0..(byte_size(frame) - 1) do
      assert WS.parse(binary_part(frame, 0, cut)) == :more
    end
  end

  test "parse keeps the bytes after the first frame" do
    two = WS.masked_frame(2, "one") <> WS.masked_frame(2, "two")
    assert {:ok, %{payload: "one"}, rest} = WS.parse(two)
    assert {:ok, %{payload: "two"}, <<>>} = WS.parse(rest)
  end

  test "frames larger than the limit are refused" do
    assert {:error, :too_large} = WS.parse(WS.masked_frame(2, :binary.copy("a", 2_000)), 1_024)
  end

  test "batch messages encode and decode" do
    entries = [{1, 0, 0}, {42, 65_534, 123}, {7, 65_535, 65_535}]
    assert {:batch, 3, ^entries} = Protocol.decode(Protocol.batch(3, entries))
    assert {:welcome, 99} = Protocol.decode(Protocol.welcome(99))
    assert {:ok, 10, 20} = Protocol.decode_move(<<10::16, 20::16>>)
    assert :error = Protocol.decode_move(<<1, 2, 3>>)
  end
end
