# 10,000 Cursors

Every visitor's mouse cursor, live, on one shared canvas. Open the page in
several windows (or send the link to friends) and each cursor shows up on
everyone's screen as it moves.

Built in **Elixir and OTP with no outside packages**: the HTTP server, the
WebSocket protocol (RFC 6455), the broadcast loop and the load test are all
written here on top of the standard library (`:gen_tcp`, ETS, processes).

**See it: https://lukascs.github.io/10000-cursors/** (a recording of a real run on 2026-12-15: the checks and two Chrome
windows sharing cursors through the server, played back step by step with the full output and pictures. The page
needs its Elixir server, which GitHub Pages cannot run; run it yourself with "Run it" below.)

## How it works

```
browser --move (4 bytes)--> Conn process --> ETS: position + "changed" table
                                                     |
                          Ticker (every 50 ms) takes the changed cursors,
                          encodes ONE frame, hands it to 4 fan-out shards
                                                     |
browser <--same frame--- Fanout shard writes it straight into each socket
```

- **One process per connection** (`Cursors.Conn`). It reads the HTTP request
  with the VM's built-in HTTP parser, upgrades to a WebSocket and stores the
  cursor's moves in ETS. Moves never go through a single process.
- **Batching** (`Cursors.Ticker`). 20 times a second, all cursors that moved
  are encoded into one binary message (8 bytes per cursor). If a cursor moved
  twice in one tick, only its newest position is sent.
- **Parallel fan-out** (`Cursors.Fanout`). Clients are split into one shard
  per CPU core. Each shard writes the same frame directly into its clients'
  sockets with `:erlang.port_command/3`, instead of waking one process per
  client per tick.
- **Backpressure.** A new tick starts only after every shard finished the
  previous one. Under heavy load ticks come less often instead of delay piling
  up in queues.
- **Slow clients.** If more than 1 MB is queued for one client (it is not
  reading), the server closes it; the page reconnects and gets a fresh
  snapshot.
- **Joins are ordered.** A new client is registered by its fan-out shard,
  which sends the welcome, then a snapshot of all cursors, then every
  broadcast after that, so no update is missed or applied out of order.

Wire format (all big-endian): browser to server `<<x::16, y::16>>`; server to
browser `<<1, id::32>>` (welcome) and `<<2, online::32, count::32, entries>>`
with entries `<<id::32, x::16, y::16>>` (`x = 65535` means the cursor left).
Coordinates are fractions of the canvas (0 to 65534), so screens of any size
share one canvas.

## Run it

Tested with Elixir 1.17 on Erlang/OTP 25, 26 and 27 (the CI runs the tests on all three).

```bash
MIX_ENV=prod mix run --no-halt        # http://localhost:4000
PORT=8080 TICK_MS=50 MIX_ENV=prod mix run --no-halt
```

Other endpoints: `/stats` (JSON counters: online, fan-out time, ticks,
memory), `/healthz`.

## Tests and checks

```bash
mix test               # 16 tests: WebSocket framing, protocol, and a live server
scripts/check.sh       # tests + start the server + fetch page and stats
                       # + run the page's own JavaScript in Node against it
                       # + a 200-cursor load test
scripts/bench.sh       # the load-test runs below, results in bench-results/
```

`python scripts/see_it_run.py` (Docker, Playwright, Chrome) runs `scripts/check.sh` in
`scripts/Dockerfile.check` (Elixir 1.17, OTP 27), then opens the page in two Chrome
windows against the server in Docker: both count 2 online, moving the mouse in one
draws its cursor in the other, closing one takes it off the count. 8 of 8 on
2026-12-11. `--bench` adds `scripts/bench.sh`.

![Window B in Chrome showing the cursor of window A](docs/two-windows.png)

The server tests open real WebSocket connections and check that a move from
one client reaches another, a new client gets existing cursors, a cursor that
disconnects is removed for everyone, bad input is ignored, oversized frames
close the connection with code 1009, and ping gets pong.

## Load test

`mix cursors.loadtest` opens N WebSocket connections (each a simulated cursor
that keeps reading every broadcast), makes M of them move 10 times a second,
and adds two probe connections: probe A moves 10 times a second, probe B
measures how long each of A's moves takes to arrive. That is the delay one
visitor sees on another visitor's cursor, including the wait for the next
50 ms tick.

### Measured results

Machine: one cloud VM, 4 vCPU (Intel Xeon @ 2.10GHz), 16 GB RAM, Linux.
Erlang/OTP 25, Elixir 1.17. **The server and the load generator ran on the same
4 cores**, so the load generator took a large share of the CPU. Each run: fresh
server, 20 s of measurement after all clients connected.

| Connected cursors | Moving (10 Hz) | Connect failures | Disconnected during run | Delay p50 | p95 | p99 | max | Server memory |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1,000 | 100 | 0 | 0 | 27.2 ms | 50.6 ms | 53.3 ms | 54.0 ms | 35.8 MiB |
| 5,000 | 100 | 0 | 0 | 37.9 ms | 62.8 ms | 69.4 ms | 70.8 ms | 71.0 MiB |
| 10,000 | 0 | 0 | 0 | 53.1 ms | 79.2 ms | 88.4 ms | 91.5 ms | 113.8 MiB |
| 10,000 | 100 | 0 | 0 | 64.5 ms | 93.5 ms | 101.9 ms | 108.5 ms | 115.1 MiB |
| 10,000 | 1,000 | 0 | 0 | 53.6 ms | 139.1 ms | 331.7 ms | 406.0 ms | 187.1 MiB |
| 19,000 | 100 | 0 | 0 | 70.5 ms | 132.0 ms | 161.0 ms | 190.3 ms | 191.7 MiB |

Other numbers from the same runs:

- **10,000 cursors, 1,000 moving:** the server received 194,314 moves in 20 s
  (about 9,700 per second) and wrote 273.7 MB/s of updates to the simulated
  clients. Of 190 probe moves, 188 arrived and 2 were replaced by a newer
  position in the same tick (by design).
- **Fan-out time** (one shard writing one frame to its clients): mean 2.8 ms
  at 1,000 cursors, 28.5 ms at 10,000 idle cursors, 69.7 ms at 19,000.
- **At 19,000 cursors** fan-out took longer than the 50 ms tick, so the
  backpressure lowered the rate to 261 ticks in 20 s (about 13 per second)
  instead of 20. The delay stayed bounded (p99 161 ms) instead of growing.
- **Connecting** 10,000 clients took 3.5 to 10.5 s, in batches of 500.

19,000 is the largest run because this VM allows at most 20,000 open files
per process, and each connection is one open file on the server. The highest
number one instance can hold was not reached; it was limited by that setting,
not by the server.

### A bug found on OTP 26 and 27, and the laptop runs

Run on a laptop on 2026-12-11 with Elixir 1.17 and **OTP 27**, 6 of the 16 tests
failed and no browser got a single cursor: every WebSocket closed right after
the upgrade. With OTP 25, as on the build machine, all 16 passed. The cause:
the fan-out shards write into the sockets with `:erlang.port_command/3`, and
since OTP 26 the TCP driver reads each send request as a header carrying a
reference, then the data. The raw frame without that header was refused and
the port closed with `einval`. `Cursors.Fanout` now adds the header on OTP 26
and newer (the same header `prim_inet:send/3` builds) and writes as before on
OTP 25. After the fix: 16 of 16 tests on OTP 25, 26 and 27, and on all three a
client that never reads gets the same treatment (with `nosuspend`, 17 writes
of 1 KB accepted, the next 1,983 refused instead of blocking the shard).

The load-test matrix was then run twice on the laptop (Intel Core Ultra 9
275HX), in Docker limited to 4 CPUs, OTP 27, open-file limit 100,000; raw
files in `bench-results/laptop-2026-12-11-run1/` and `-run2/`. Second run:

| Connected cursors | Moving (10 Hz) | Connect failures | Delay p50 | p95 | p99 | max | Server memory |
|---:|---:|---:|---:|---:|---:|---:|---:|
| 1,000 | 100 | 0 | 23.7 ms | 47.9 ms | 66.1 ms | 86.9 ms | 63.9 MiB |
| 5,000 | 100 | 0 | 28.5 ms | 171.0 ms | 450.2 ms | 503.1 ms | 100.1 MiB |
| 10,000 | 0 | 0 | 42.1 ms | 63.2 ms | 68.4 ms | 69.2 ms | 145.2 MiB |
| 10,000 | 100 | 0 | 55.0 ms | 527.3 ms | 716.2 ms | 834.2 ms | 147.2 MiB |
| 10,000 | 1,000 | 0 | 56.2 ms | 240.2 ms | 814.1 ms | 1,103.5 ms | 200.7 MiB |
| 19,000 | 100 | 0 | 65.7 ms | 108.7 ms | 162.7 ms | 170.9 ms | 231.6 MiB |

The medians are close to the build machine's; the slow tail is not steady here.
In the first run the 10,000-with-1,000-moving case lost 110 connections while
connecting and its p50 was 520 ms, while the same case run alone, on a fresh
container, had 0 failures and p50 41.8 ms, p99 106.8 ms. Docker on Windows runs
in a WSL 2 virtual machine on a laptop that is doing other work, so these
numbers say what the server does there, not its limit.

## Project layout

```
lib/cursors/application.ex   supervision tree
lib/cursors/listener.ex      TCP listen socket and acceptor pool
lib/cursors/conn.ex          one process per connection: HTTP, WebSocket upgrade, moves
lib/cursors/ws.ex            WebSocket handshake key, frame encode/parse, masking
lib/cursors/protocol.ex      binary message format
lib/cursors/board.ex         ETS tables: positions, changes, clients, shards
lib/cursors/ticker.ex        batching and backpressure
lib/cursors/fanout.ex        parallel writes to sockets, joins, slow clients
lib/cursors/stats.ex         counters served at /stats
lib/cursors/client.ex        small WebSocket client used by tests and load test
lib/mix/tasks/cursors.loadtest.ex   the load test
priv/static/index.html       the canvas page (plain JavaScript)
scripts/                     check, benchmark, and page smoke test
```

## License

MIT
