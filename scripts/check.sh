#!/usr/bin/env bash
# Headless check: runs the tests, starts the server, fetches the page and the
# stats, runs a small load test against it, then stops the server.
set -euo pipefail
cd "$(dirname "$0")/.."

PORT="${PORT:-4100}"
export LANG="${LANG:-C.UTF-8}"
export ELIXIR_ERL_OPTIONS="${ELIXIR_ERL_OPTIONS:-+fnu}"

echo "== tests"
mix test

echo "== start server on port $PORT"
MIX_ENV=prod mix compile >/dev/null
MIX_ENV=prod PORT="$PORT" mix run --no-halt >/tmp/cursors-check.log 2>&1 &
SERVER=$!
trap 'kill $SERVER 2>/dev/null || true' EXIT

for _ in $(seq 1 50); do
  curl -sf "http://127.0.0.1:$PORT/healthz" >/dev/null && break
  sleep 0.2
done

echo "== page"
curl -sf "http://127.0.0.1:$PORT/" | grep -q "<canvas" && echo "page has a canvas: ok"

echo "== stats"
curl -sf "http://127.0.0.1:$PORT/stats" && echo

if command -v node >/dev/null && node -e 'process.exit(typeof WebSocket === "function" ? 0 : 1)'; then
  echo "== page script (run in Node against the server)"
  node scripts/page_smoke.mjs "127.0.0.1:$PORT"
else
  echo "== page script skipped (needs Node 22 or newer)"
fi

echo "== small load test (200 cursors, 20 moving, 5 s)"
mix cursors.loadtest --port "$PORT" --clients 200 --movers 20 --seconds 5 | tee /tmp/cursors-check-load.txt
grep -q "probe updates" /tmp/cursors-check-load.txt
grep -q "still connected at end" /tmp/cursors-check-load.txt

echo "== check passed"
