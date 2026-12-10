defmodule Cursors.Application do
  @moduledoc false
  use Application

  @impl true
  def start(_type, _args) do
    port = Application.fetch_env!(:cursors, :port)
    tick_ms = Application.fetch_env!(:cursors, :tick_ms)

    shards = System.schedulers_online()

    children =
      [Cursors.Board] ++
        Enum.map(0..(shards - 1), &{Cursors.Fanout, &1}) ++
        [{Cursors.Ticker, tick_ms: tick_ms}, {Cursors.Listener, port: port}]

    Supervisor.start_link(children, strategy: :rest_for_one, name: Cursors.Supervisor)
  end
end
