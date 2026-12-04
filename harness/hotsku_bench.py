"""One hot SKU at one node: throughput and p95 of reserve-1-unit with 1/4/8/16 shard rows.
Runs straight against Postgres (no HTTP) so the row lock, not the web tier, is what we measure.
Uses several processes so Python isn't the bottleneck."""
import asyncio
import json
import multiprocessing as mp
import os
import sys
import time

import psycopg

from harness.common import OUT

URL = os.environ.get("BENCH_DB", "postgresql:///aptos_bench")
UNITS, CLIENTS, PROCS = 4000, 500, 4


def setup(shards):
    from app.store.db import SCHEMA
    with psycopg.connect(URL, autocommit=True) as c:
        c.execute("DROP TABLE IF EXISTS schema_meta, heartbeats, stock_ledger, idempotency_keys, orders, reservation_lines, "
                  "reservations, stock_shards, nodes CASCADE")
        c.execute(SCHEMA)
        c.execute("INSERT INTO nodes VALUES ('W1','warehouse',12.9,77.6)")
        c.execute("INSERT INTO stock_shards VALUES ('HOT','W1',0,2,2,0,0)")
        for s in range(1, shards + 1):
            q = UNITS // shards + (1 if s <= UNITS % shards else 0)
            c.execute("INSERT INTO stock_shards VALUES ('HOT','W1',%s,%s,%s,0,0)", (s, q, q))


def worker(n_clients, per_client, q):
    from app.store.db import open_pool, reserve

    async def go():
        pool = await open_pool(URL, 25)
        lat = []

        async def client():
            for _ in range(per_client):
                t = time.perf_counter()
                await reserve(pool, 12.9, 77.6, [{"sku": "HOT", "qty": 1}])
                lat.append(time.perf_counter() - t)
        await asyncio.gather(*(client() for _ in range(n_clients)))
        await pool.close()
        return lat
    q.put(asyncio.run(go()))


def bench(shards):
    setup(shards)
    q, per_proc = mp.Queue(), CLIENTS // PROCS
    per_client = UNITS // CLIENTS
    procs = [mp.Process(target=worker, args=(per_proc, per_client, q)) for _ in range(PROCS)]
    t = time.perf_counter()
    for p in procs: p.start()
    lat = sorted(x for _ in procs for x in q.get())
    took = time.perf_counter() - t
    for p in procs: p.join()
    with psycopg.connect(URL) as c:
        a, r, s, i = c.execute("SELECT sum(available), sum(reserved), sum(sold), sum(initial) FROM stock_shards "
                               "WHERE shard_no >= 1").fetchone()
        safety = c.execute("SELECT available FROM stock_shards WHERE shard_no = 0").fetchone()[0]
    assert a + r + s == i == UNITS and r == len(lat) and safety == 2, "sharding broke the invariant"
    return {"shards": shards, "reservations": len(lat), "per_sec": len(lat) / took,
            "p95_ms": lat[int(len(lat) * .95)] * 1000}


def main():
    try:
        psycopg.connect(URL).close()
    except psycopg.OperationalError:  # create the bench database on the same server
        info = psycopg.conninfo.conninfo_to_dict(URL)
        with psycopg.connect(**{**info, "dbname": "postgres"}, autocommit=True) as c:
            c.execute(f'CREATE DATABASE "{info["dbname"]}"')
    res = [bench(n) for n in (int(x) for x in (sys.argv[1:] or ["1", "4", "8", "16"]))]
    print(f"{UNITS} units, {CLIENTS} concurrent clients, {PROCS} processes")
    print(f"{'shards':>6} {'res/s':>8} {'p95 ms':>8}  gain")
    for r in res:
        print(f"{r['shards']:>6} {r['per_sec']:>8.0f} {r['p95_ms']:>8.0f}  {r['per_sec'] / res[0]['per_sec']:.2f}x")
    (OUT / "hotsku.json").write_text(json.dumps(res, indent=1))
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt
    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(9, 3.5))
    xs = [str(r["shards"]) for r in res]
    ax1.bar(xs, [r["per_sec"] for r in res], color="#2a6fdb"); ax1.set_title("reservations / s"); ax1.set_xlabel("shards")
    ax2.bar(xs, [r["p95_ms"] for r in res], color="#d9822b"); ax2.set_title("p95 latency (ms)"); ax2.set_xlabel("shards")
    fig.suptitle(f"Hot SKU: {UNITS} units, {CLIENTS} concurrent clients")
    fig.tight_layout()
    path = os.path.join(os.path.dirname(__file__), "..", "docs", "charts", "hotsku.png")
    fig.savefig(path, dpi=120)
    print("chart:", os.path.normpath(path))


if __name__ == "__main__":
    main()
