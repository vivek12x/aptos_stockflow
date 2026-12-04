"""Greedy (nearest node per line) vs optimiser.
  python -m harness.alloc_bench          offline: random flash-sale carts over the generated network
  python -m harness.alloc_bench --sale   sale-wide: every confirmed order from the last live run"""
import random
import sys

import psycopg

from app.engine.optimizer import greedy, haversine_km, optimise
from harness.common import DB
from harness.generator import CITIES, SKUS


def row(name, plans):
    n = len(plans)
    return (f"{name:22} split {100 * sum(p['shipments'] > 1 for p in plans) / n:5.1f}%   "
            f"shipments/order {sum(p['shipments'] for p in plans) / n:.3f}   "
            f"km/order {sum(p['distance_km'] for p in plans) / n:8.1f}")


def offline(n=2000):
    rng = random.Random(3)
    nodes = [(lat, lon) for lat, lon in CITIES] + [
        (lat + rng.uniform(-1.5, 1.5), lon + rng.uniform(-1.5, 1.5)) for lat, lon in (rng.choice(CITIES) for _ in range(200))]
    stock = {f"N{i}": {s: rng.randint(1, 3) for s in rng.sample(SKUS, 6 if i >= 5 else 35)} for i in range(len(nodes))}
    g, o = [], []
    for _ in range(n):
        lat, lon = rng.choice(CITIES)
        lat, lon = lat + rng.uniform(-2, 2), lon + rng.uniform(-2, 2)
        demand = {s: 1 for s in rng.sample(SKUS, rng.choice([2, 3, 4]))}
        dist = {f"N{i}": haversine_km(lat, lon, a, b) for i, (a, b) in enumerate(nodes)}
        gp, op = greedy(demand, stock, dist), optimise(demand, stock, dist)
        if gp and op:
            g.append(gp); o.append(op)
    print(f"{len(o)} multi-line carts over {len(nodes)} nodes")
    print(row("greedy", g)); print(row("optimiser", o))
    assert sum(p["shipments"] > 1 for p in o) < sum(p["shipments"] > 1 for p in g), "must beat greedy"
    print("PASS  split-shipment rate strictly below greedy")


def sale():
    with psycopg.connect(DB) as c:
        ex = [r[0] for r in c.execute("SELECT explanation FROM orders WHERE step = 'CONFIRMED' AND explanation IS NOT NULL")]
    g = [e["greedy_baseline"] for e in ex if e["greedy_baseline"]]
    o = [e["chosen"] for e in ex]
    print(f"{len(ex)} confirmed orders; re-planned at checkout: {sum(e['replanned_at_checkout'] for e in ex)}")
    print(row("greedy (same moment)", g)); print(row("our allocation", o))


if __name__ == "__main__":
    sale() if "--sale" in sys.argv else offline()
