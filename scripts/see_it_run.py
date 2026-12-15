"""Checks everything a visitor is told, against the real thing.

    python scripts/see_it_run.py           checks and the page in Chrome
    python scripts/see_it_run.py --bench   the same, plus the load-test matrix of the README (about 4 minutes)

1. In Docker (scripts/Dockerfile.check: Elixir 1.17, OTP 27, Node 24) on a copy of the project, limited to 4 CPUs:
   scripts/check.sh (mix test, the server, the page's script in Node, a 200-cursor load test).
2. With --bench: scripts/bench.sh in the same container with an open-file limit of 100,000; the JSON results are
   copied to bench-results/.
3. The page in Chrome, two windows: the server runs in Docker. Both windows count 2 online, and when the mouse
   moves in one window the other window draws that cursor (pixels read back from its canvas).

The page needs its server, so there is no published page to check. Needs Docker, Playwright and Chrome.
Exit code 1 when a check fails.
"""
import json
import os
import pathlib
import re
import shutil
import subprocess
import sys
import tempfile
import time
import urllib.request

from playwright.sync_api import sync_playwright

ROOT = pathlib.Path(__file__).resolve().parent.parent
sys.stdout.reconfigure(encoding="utf-8", errors="replace")
IMAGE = "cursors-check"
LIVE = "cursors-see-it-run"
COPY = "mkdir /w && cd /src && tar --exclude=_build --exclude=deps -cf - . | tar -xf - -C /w && cd /w"
results = []
RECORD = os.environ.get("RECORD_SHOTS")   # set by tools/record_run.py: the whole check output and more pictures


def snap(page, name):
    if RECORD:
        page.screenshot(path=str(pathlib.Path(RECORD) / f"{name}.png"))


def check(name, good, detail=""):
    results.append(bool(good))
    print(("ok   " if good else "FAIL ") + name, detail, flush=True)


def docker_checks(bench):
    built = subprocess.run(["docker", "build", "-q", "-f", str(ROOT / "scripts" / "Dockerfile.check"), "-t", IMAGE, str(ROOT / "scripts")],
                           capture_output=True, timeout=1200)
    check("the check image builds (Elixir 1.17, OTP 27, Node 24)", built.returncode == 0, built.stderr.decode(errors="replace")[-300:])
    out = tempfile.mkdtemp(prefix="cursors-")
    try:
        script = COPY + " && scripts/check.sh > /tmp/check.txt 2>&1; echo \"check exit $?\"; cat /tmp/check.txt"
        if bench:
            script += "; rm -f bench-results/*.json; ulimit -n 100000; scripts/bench.sh; echo \"bench exit $?\"; cp bench-results/*.json /out/"
        ran = subprocess.run(["docker", "run", "--rm", "--cpus=4", "--ulimit", "nofile=100000:100000", "-v", f"{ROOT}:/src:ro", "-v", f"{out}:/out",
                              IMAGE, "bash", "-c", script], capture_output=True, timeout=2400)
        said = ran.stdout.decode("utf-8", "replace")
        if RECORD:
            print(said, flush=True)
        tests = re.search(r"(\d+) tests, 0 failures", said)
        check("scripts/check.sh passes: tests, page, stats, the page's script in Node, 200-cursor load test",
              "check exit 0" in said and "== check passed" in said and tests, tests.group(0) if tests else said[-2000:])
        if bench:
            check("scripts/bench.sh runs the whole matrix", "bench exit 0" in said, "")
            for f in sorted(pathlib.Path(out).glob("*.json")):
                shutil.copy(f, ROOT / "bench-results" / f.name)
                d = json.loads(f.read_text())
                lat = d["latency_ms"]
                print(f"     {d['clients']:>6} clients {d['movers']:>5} moving: failures {d['connect_failures']}, still connected {d['still_connected']},"
                      f" p50 {lat['p50']} p95 {lat['p95']} p99 {lat['p99']} max {lat['max']} ms, memory {d['server']['memory_bytes'] / 2**20:.1f} MiB,"
                      f" ticks {d['server']['ticks']}, connect {d['connect_ms'] / 1000:.1f} s")
    finally:
        shutil.rmtree(out, ignore_errors=True)


PAINTED = """() => { const c = document.getElementById('c'); const d = c.getContext('2d').getImageData(0, 0, c.width, c.height).data;
  let n = 0; for (let i = 0; i < d.length; i += 4) if (d[i] > 200 || d[i + 1] > 200 || d[i + 2] > 200) n++; return n; }"""


def two_windows(browser):
    subprocess.run(["docker", "rm", "-f", LIVE], capture_output=True, timeout=60)
    script = COPY + " && MIX_ENV=prod mix compile >/dev/null && MIX_ENV=prod PORT=4000 exec mix run --no-halt"
    started = subprocess.run(["docker", "run", "-d", "--name", LIVE, "-p", "127.0.0.1:14000:4000", "-v", f"{ROOT}:/src:ro", IMAGE, "bash", "-c", script],
                             capture_output=True, timeout=300)
    if started.returncode:
        check("the server starts in Docker", False, started.stderr.decode(errors="replace")[-300:])
        return
    try:
        up = False
        for _ in range(240):
            try:
                up = urllib.request.urlopen("http://127.0.0.1:14000/healthz", timeout=2).status == 200
                break
            except OSError:
                time.sleep(1)
        check("the server starts in Docker", up)
        if not up:
            return
        problems = []
        a = browser.new_page(viewport={"width": 1000, "height": 700})
        b = browser.new_page(viewport={"width": 1000, "height": 700})
        for page in (a, b):
            page.on("pageerror", lambda e: problems.append(str(e)))
            page.goto("http://127.0.0.1:14000/")
        for page in (a, b):
            page.wait_for_function("document.getElementById('online').textContent === '2'", timeout=15000)
        check("both windows connect and count 2 online", True, f"window A is {a.text_content('#me')}, window B is {b.text_content('#me')}")
        b.wait_for_timeout(300)
        snap(b, "1-window-b-before")
        before = b.evaluate(PAINTED)
        for step in range(20):
            a.mouse.move(200 + step * 25, 200 + step * 10)
            a.wait_for_timeout(30)
        b.wait_for_timeout(400)
        after = b.evaluate(PAINTED)
        stats = json.loads(urllib.request.urlopen("http://127.0.0.1:14000/stats", timeout=5).read())
        check("moving the mouse in window A draws A's cursor in window B", after > before + 20,
              f"bright pixels in B: {before} before, {after} after; server moves_in {stats.get('moves_in')}")
        b.screenshot(path=ROOT / "docs" / "two-windows.png")
        snap(a, "3-window-a")
        a.close()
        b.wait_for_function("document.getElementById('online').textContent === '1'", timeout=15000)
        check("closing window A takes it off window B's count", True)
        snap(b, "4-window-b-alone")
        check("no script errors", not problems, "; ".join(problems))
    finally:
        subprocess.run(["docker", "rm", "-f", LIVE], capture_output=True, timeout=60)


def main():
    docker_checks("--bench" in sys.argv)
    (ROOT / "docs").mkdir(exist_ok=True)
    with sync_playwright() as p:
        browser = p.chromium.launch(channel="chrome", headless=True)
        two_windows(browser)
        browser.close()
    print(sum(results), "of", len(results))
    return 0 if all(results) else 1


if __name__ == "__main__":
    sys.exit(main())
