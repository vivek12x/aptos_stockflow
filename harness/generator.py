"""Seed 5 warehouses + 200 stores, 50 scarce SKUs (~1,200 sellable units), safety stock on stores."""
import random
import sys

import psycopg

from harness.common import DB

SEED = int(sys.argv[1]) if len(sys.argv) > 1 else 42
SKUS = [f"SKU{i:02d}" for i in range(50)]
CITIES = [(28.61, 77.21), (19.08, 72.88), (12.97, 77.59), (13.08, 80.27), (22.57, 88.36)]  # W1..W5


def main():
    rng = random.Random(SEED)
    nodes = [(f"W{i+1}", "warehouse", lat, lon) for i, (lat, lon) in enumerate(CITIES)]
    for i in range(200):
        lat, lon = rng.choice(CITIES)
        nodes.append((f"S{i+1}", "store", lat + rng.uniform(-1.5, 1.5), lon + rng.uniform(-1.5, 1.5)))

    rows = []  # (sku, node, shard, qty)
    for sku in SKUS:
        for w in nodes[:5]:
            if rng.random() < 0.7:
                rows.append((sku, w[0], 1, rng.randint(1, 4)))
        for s in rng.sample(nodes[5:], 8):
            rows.append((sku, s[0], 1, rng.randint(1, 2)))
            rows.append((sku, s[0], 0, rng.randint(1, 2)))  # store safety stock
    with psycopg.connect(DB, autocommit=True) as c:
        c.execute("TRUNCATE stock_ledger, idempotency_keys, orders, reservation_lines, reservations, "
                  "stock_shards, nodes")
        with c.cursor() as cur:
            cur.executemany("INSERT INTO nodes VALUES (%s,%s,%s,%s)", nodes)
            cur.executemany("INSERT INTO stock_shards VALUES (%s,%s,%s,%s,%s,0,0)",
                            [(s, n, sh, q, q) for s, n, sh, q in rows])
            # every (sku, node) needs a shard 0 row (safety may be 0) and a shard 1 row
            cur.execute("""INSERT INTO stock_shards
                           SELECT sku, node_id, x.shard, 0, 0, 0, 0 FROM (SELECT DISTINCT sku, node_id FROM stock_shards) k
                           CROSS JOIN (VALUES (0), (1)) x(shard) ON CONFLICT DO NOTHING""")
        sellable = c.execute("SELECT sum(initial) FROM stock_shards WHERE shard_no >= 1").fetchone()[0]
    print(f"seeded {len(nodes)} nodes, {len(SKUS)} SKUs, {sellable} sellable units")


if __name__ == "__main__":
    main()
