defmodule Cursors.MixProject do
  use Mix.Project

  def project do
    [
      app: :cursors,
      version: "1.0.0",
      elixir: "~> 1.15",
      start_permanent: Mix.env() == :prod,
      deps: []
    ]
  end

  def application do
    [extra_applications: [:logger, :crypto], mod: {Cursors.Application, []}]
  end
end
