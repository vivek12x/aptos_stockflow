"""N concurrent shoppers through nginx. ~85% check out a cart directly, ~10% reserve then check out,
~5% reserve and abandon (exercises expiry). Every request + response is recorded for replay."""
import asyncio
import json
import multiprocessing as mp
import os
import random
import sys
import time
import uuid
from collections import Counter

import httpx

from harness.common import API, OUT
from harness.generator import CITIES, HOT_SKUS, SKUS

N = int(sys.argv[1]) if len(sys.argv) > 1 else 5000
IN_FLIGHT = 500
PROCS = 8  # one Python process can't keep 500 connections busy; it inflated p95 from 1.4 s to 10 s
# httpx's pool goes quadratic with thousands of queued waiters, so each process caps in-flight requests
gate = None


RETRIES = 20  # like a real client: on "no server" (502) or a dropped connection, retry the SAME key


async def call(http, log, path, body):
    key = str(uuid.uuid4())
    t, tries = time.perf_counter(), 0
    while True:
        async with gate:
            try:
                r = await http.post(path, json=body, headers={"Idempotency-Key": key})
                code, text = r.status_code, r.text
            except httpx.HTTPError as e:
                code, text = 0, repr(e)
        # 202 IN_PROGRESS = first call still running (or its server died): ask again with the same key
        if (code not in (0, 502, 503, 504) and '"IN_PROGRESS"' not in text) or tries == RETRIES:
            break
        tries += 1
        await asyncio.sleep(0.5)
    log.append({"path": path, "key": key, "body": body, "code": code, "resp": text,
                "ms": (time.perf_counter() - t) * 1000, "retries": tries})
    return code, text


async def shopper(http, log, rng):
    lat, lon = rng.choice(CITIES)
    cart = {"customer": {"lat": lat + rng.uniform(-2, 2), "lon": lon + rng.uniform(-2, 2)},
            "lines": [{"sku": s, "qty": 1} for s in rng.sample(SKUS, rng.choice([1, 1, 2, 3]))]}
    if rng.random() < 0.4:  # 40% of shoppers want a headline item
        cart["lines"][0] = {"sku": rng.choice(HOT_SKUS), "qty": 1}
    r = rng.random()
    if r < 0.85:
        await call(http, log, "/checkout", cart)
        return
    code, text = await call(http, log, "/reservations", cart)
    if code == 201 and r < 0.95:
        await call(http, log, "/checkout", {"reservation_id": json.loads(text)["reservation_id"]})


async def run_share(seed, n):
    global gate
    gate = asyncio.Semaphore(IN_FLIGHT // PROCS)
    rng, log = random.Random(seed), []
    async with httpx.AsyncClient(base_url=API, timeout=120,
                                 limits=httpx.Limits(max_connections=IN_FLIGHT // PROCS)) as http:
        await asyncio.gather(*(shopper(http, log, random.Random(rng.random())) for _ in range(n)))
    return log


def worker(seed, n, q):
    q.put(asyncio.run(run_share(seed, n)))


def main():
    q, t = mp.Queue(), time.perf_counter()
    procs = [mp.Process(target=worker, args=(i, N // PROCS + (i < N % PROCS), q)) for i in range(PROCS)]
    for p in procs:
        p.start()
    log = [x for _ in procs for x in q.get()]
    for p in procs:
        p.join()
    took = time.perf_counter() - t
    # APPEND=1 keeps earlier waves, so replay_keys also covers requests sent while servers died
    with open(OUT / "requests.jsonl", "a" if os.environ.get("APPEND") else "w") as f:
        f.write("".join(json.dumps(x) + "\n" for x in log))
    ms = sorted(x["ms"] for x in log)
    print(f"{len(log)} requests in {took:.1f}s, p50 {ms[len(ms)//2]:.0f} ms, p95 {ms[int(len(ms)*.95)]:.0f} ms")
    print(f"  retried with the same key: {sum(x['retries'] > 0 for x in log)} requests, "
          f"{sum(x['retries'] for x in log)} retries")
    for (path, code), n in sorted(Counter((x["path"], x["code"]) for x in log).items()):
        print(f"  {path:14} {code}  {n}")


if __name__ == "__main__":
    main()
