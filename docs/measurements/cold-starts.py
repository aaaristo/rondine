#!/usr/bin/env python3
"""Measures cold starts of deployed Rondine apps.

    python3 cold-starts.py <rounds> <minutes> <name>=<address> ...
    python3 cold-starts.py 12 20 aws=https://... azure=https://...

`GET /` of each app has to answer with the number of requests that its instance has answered before, as in
https://aaaristo.github.io/rondine/look-up/cold-starts/. A first answer of 0 is a cold start; other first answers are
counted, but left out. Azure sends a request of its own while it starts an instance, so for an app whose `/` needs no
sign-in, write `azure:1=https://...`: there, 1 is the first answer.

If the apps need a sign-in, put the token into TOKEN. It has to stay valid for the whole measurement.
Each request uses a new connection. The time runs from the end of the TLS handshake to the first byte of the answer.
"""
import math, os, statistics, subprocess, sys, time
from concurrent.futures import ThreadPoolExecutor

WARM = 5  # warm requests after each first one


def ask(url):
    config = f'url = "{url}"\n'
    if token := os.environ.get("TOKEN"):
        config += f'header = "authorization: Bearer {token}"\n'
    write = "\n%{http_code} %{time_appconnect} %{time_connect} %{time_starttransfer}"
    out = subprocess.run(["curl", "-s", "-m", "90", "-w", write, "--config", "-"], input=config, capture_output=True, text=True).stdout
    body, _, numbers = out.rpartition("\n")
    code, tls, tcp, first = numbers.split()
    return body.strip(), int(code), (float(first) - (float(tls) or float(tcp))) * 1000


def visit(app):
    """The time of a cold start and the usual time of a warm request, or None for what there isn't."""
    name, first_answer, url = app
    body, code, ms = ask(url)
    warm = [t for _, c, t in (ask(url) for _ in range(WARM)) if c == 200]
    if code != 200:
        print(f"{name}: HTTP {code} {body[:80]}", file=sys.stderr)
    return (ms if code == 200 and body == first_answer else None), (statistics.median(warm) if warm else None)


def p95(values):
    return sorted(values)[math.ceil(0.95 * len(values)) - 1]


def main():
    if len(sys.argv) < 4:
        sys.exit(__doc__)
    rounds, minutes, apps = int(sys.argv[1]), float(sys.argv[2]), []
    for arg in sys.argv[3:]:
        name, url = arg.split("=", 1)
        name, _, first_answer = name.partition(":")
        apps.append((name, first_answer or "0", url.rstrip("/") + "/"))
    results = {a: [] for a in apps}
    for r in range(rounds):
        if r:
            time.sleep(minutes * 60)
        with ThreadPoolExecutor(4) as pool:
            for app, result in zip(apps, pool.map(visit, apps)):
                results[app].append(result)
        print(f"round {r + 1} of {rounds}", file=sys.stderr)
    print("app, cold starts, extra time (median, p95), warm request (median), all in ms")
    for app, rows in results.items():
        extra = [cold - warm for cold, warm in rows if cold is not None and warm is not None]
        warm = [w for _, w in rows if w is not None]
        times = f"{statistics.median(extra):.0f}, {p95(extra):.0f}" if extra else "-, -"
        print(f"{app[0]}, {len(extra)}, {times}, {statistics.median(warm) if warm else float('nan'):.0f}")


main()
