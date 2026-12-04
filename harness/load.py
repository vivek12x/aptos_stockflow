"""N concurrent shoppers through nginx. ~85% check out a cart directly, ~10% reserve then check out,
~5% reserve and abandon (exercises expiry). Every request + response is recorded for replay."""
import asyncio
import json
import random
import sys
import time
import uuid
from collections import Counter

import httpx

from harness.common import API, OUT
from harness.generator import CITIES, SKUS

N = int(sys.argv[1]) if len(sys.argv) > 1 else 5000
IN_FLIGHT = 500
# httpx's pool goes quadratic with thousands of queued waiters, so the client caps in-flight requests
gate = None


async def call(http, log, path, body):
    key = str(uuid.uuid4())
    async with gate:
        t = time.perf_counter()
        try:
            r = await http.post(path, json=body, headers={"Idempotency-Key": key})
            code, text = r.status_code, r.text
        except httpx.HTTPError as e:
            code, text = 0, repr(e)
    log.append({"path": path, "key": key, "body": body, "code": code, "resp": text,
                "ms": (time.perf_counter() - t) * 1000})
    return code, text


async def shopper(http, log, rng):
    lat, lon = rng.choice(CITIES)
    cart = {"customer": {"lat": lat + rng.uniform(-2, 2), "lon": lon + rng.uniform(-2, 2)},
            "lines": [{"sku": s, "qty": 1} for s in rng.sample(SKUS, rng.choice([1, 1, 2, 3]))]}
    r = rng.random()
    if r < 0.85:
        await call(http, log, "/checkout", cart)
        return
    code, text = await call(http, log, "/reservations", cart)
    if code == 201 and r < 0.95:
        await call(http, log, "/checkout", {"reservation_id": json.loads(text)["reservation_id"]})


async def main():
    global gate
    gate = asyncio.Semaphore(IN_FLIGHT)
    rng, log = random.Random(1), []
    t = time.perf_counter()
    async with httpx.AsyncClient(base_url=API, timeout=120,
                                 limits=httpx.Limits(max_connections=IN_FLIGHT)) as http:
        await asyncio.gather(*(shopper(http, log, random.Random(rng.random())) for _ in range(N)))
    took = time.perf_counter() - t
    (OUT / "requests.jsonl").write_text("\n".join(json.dumps(x) for x in log))
    ms = sorted(x["ms"] for x in log)
    print(f"{len(log)} requests in {took:.1f}s, p50 {ms[len(ms)//2]:.0f} ms, p95 {ms[int(len(ms)*.95)]:.0f} ms")
    for (path, code), n in sorted(Counter((x["path"], x["code"]) for x in log).items()):
        print(f"  {path:14} {code}  {n}")


if __name__ == "__main__":
    asyncio.run(main())
