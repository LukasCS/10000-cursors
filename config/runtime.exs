import Config

if config_env() == :test do
  # Port 0 lets the OS pick a free port, so tests never clash with a running server.
  config :cursors, port: 0, tick_ms: 20
else
  config :cursors,
    port: String.to_integer(System.get_env("PORT", "4000")),
    tick_ms: String.to_integer(System.get_env("TICK_MS", "50"))
end
