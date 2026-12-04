import random
from itertools import combinations

from app.engine.optimizer import greedy, optimise

SPEC_STOCK = {"W1": {"A": 1, "B": 1}, "S7": {"C": 1}, "W2": {"A": 1, "B": 1, "C": 1}}
SPEC_DIST = {"W1": 10, "S7": 5, "W2": 40}
SPEC_DEMAND = {"A": 1, "B": 1, "C": 1}


def test_spec_example_beats_greedy():
    g = greedy(SPEC_DEMAND, SPEC_STOCK, SPEC_DIST)
    o = optimise(SPEC_DEMAND, SPEC_STOCK, SPEC_DIST)
    assert (g["shipments"], g["distance_km"]) == (2, 15)
    assert o["nodes"] == ["W2"] and o["shipments"] == 1 and o["optimal"]


def test_uncoverable_returns_none():
    assert optimise({"Z": 1}, SPEC_STOCK, SPEC_DIST) is None


def brute(demand, stock, dist):
    nodes = list(stock)
    for k in range(1, len(nodes) + 1):
        ok = [s for s in combinations(nodes, k)
              if all(sum(stock[n].get(sku, 0) for n in s) >= q for sku, q in demand.items())]
        if ok:
            return k, min(sum(dist[n] for n in s) for s in ok)
    return None


def random_case(rng):
    skus = "ABCDE"
    nodes = [f"N{i}" for i in range(rng.randint(2, 10))]
    stock = {n: {s: rng.randint(0, 3) for s in skus if rng.random() < 0.5} for n in nodes}
    dist = {n: rng.randint(1, 100) for n in nodes}
    demand = {s: rng.randint(1, 3) for s in rng.sample(skus, rng.randint(1, 4))}
    return demand, stock, dist


def test_matches_bruteforce_and_never_worse_than_greedy():
    rng = random.Random(7)
    for _ in range(500):
        demand, stock, dist = random_case(rng)
        o, b = optimise(demand, stock, dist), brute(demand, stock, dist)
        if b is None or b[0] > 4:
            continue
        assert (o["shipments"], o["distance_km"]) == b
        assert o["optimal"]
        # plan actually covers demand from real stock
        for sku, q in demand.items():
            assert sum(o["assign"][n].get(sku, 0) for n in o["assign"]) == q
        for n, lines in o["assign"].items():
            assert all(stock[n][s] >= q for s, q in lines.items())
        g = greedy(demand, stock, dist)
        assert o["shipments"] <= g["shipments"]
