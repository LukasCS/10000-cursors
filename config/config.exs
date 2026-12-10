import Config

config :logger, level: :info

if config_env() == :test do
  config :logger, level: :warning
end
