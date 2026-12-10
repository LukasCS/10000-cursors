#!/usr/bin/env bash
# Runs the load-test matrix used for the numbers in README.md.
# Each run gets a freshly started server. Results go to bench-results/*.json.
set -euo pipefail
cd "$(dirname "$0")/.."

PORT="${PORT:-4200}"
SECONDS_PER_RUN="${SECONDS_PER_RUN:-20}"
export LANG="${LANG:-C.UTF-8}"
export ELIXIR_ERL_OPTIONS="${ELIXIR_ERL_OPTIONS:-+fnu}"
mkdir -p bench-results
MIX_ENV=prod mix compile >/dev/null
mix compile >/dev/null

# clients movers move_hz
RUNS=(
  "1000 100 10"
  "5000 100 10"
  "10000 0 10"
  "10000 100 10"
  "10000 1000 10"
  "19000 100 10"
)

for run in "${RUNS[@]}"; do
  read -r clients movers hz <<<"$run"
  MIX_ENV=prod PORT="$PORT" mix run --no-halt >"bench-results/server-$clients-$movers.log" 2>&1 &
  server=$!
  for _ in $(seq 1 50); do curl -sf "http://127.0.0.1:$PORT/healthz" >/dev/null && break; sleep 0.2; done

  echo "== $clients clients, $movers moving at $hz Hz"
  mix cursors.loadtest --port "$PORT" --clients "$clients" --movers "$movers" \
    --move-hz "$hz" --seconds "$SECONDS_PER_RUN" \
    --json "bench-results/$clients-clients-$movers-movers.json" | tail -9

  kill "$server"; wait "$server" 2>/dev/null || true
  sleep 2
done
