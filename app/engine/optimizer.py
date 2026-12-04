"""Allocation optimiser (PLAN §12). Pure functions, no I/O.

demand: {sku: qty}
stock:  {node_id: {sku: usable_qty}}   usable = sellable shards only (shard >= 1)
dist:   {node_id: km to customer}
"""
from itertools import combinations
from math import asin, cos, radians, sin, sqrt

MAX_CANDIDATES = 20
MAX_K = 4


def haversine_km(lat1, lon1, lat2, lon2):
    dlat, dlon = radians(lat2 - lat1), radians(lon2 - lon1)
    a = sin(dlat / 2) ** 2 + cos(radians(lat1)) * cos(radians(lat2)) * sin(dlon / 2) ** 2
    return 2 * 6371 * asin(sqrt(a))


def _plan(assign, dist, optimal, **search):
    nodes = sorted(assign)
    return {
        "nodes": nodes,
        "assign": assign,
        "shipments": len(nodes),
        "distance_km": sum(dist[n] for n in nodes),
        "optimal": optimal,
        "search": search,
    }


def _assign(demand, subset, stock, dist):
    """Each SKU takes from its nearest node in the subset first; drop nodes that ship nothing."""
    assign = {}
    for sku, qty in sorted(demand.items()):
        for n in sorted(subset, key=lambda n: (dist[n], n)):
            take = min(qty, stock[n].get(sku, 0))
            if take:
                assign.setdefault(n, {})[sku] = take
                qty -= take
            if not qty:
                break
        if qty:
            return None
    return assign


def greedy(demand, stock, dist):
    """Baseline: nearest node per line (the retailer's old behaviour)."""
    assign = _assign(demand, list(stock), stock, dist)
    return assign and _plan(assign, dist, False)


def _greedy_cover(demand, cands, stock, dist):
    left, chosen = dict(demand), []
    while any(left.values()):
        pool = [n for n in cands if n not in chosen]
        best = max(pool, key=lambda n: (sum(min(q, stock[n].get(s, 0)) for s, q in left.items()),
                                        -dist[n]), default=None)
        if best is None or not sum(min(q, stock[best].get(s, 0)) for s, q in left.items()):
            return None
        chosen.append(best)
        for s in left:
            left[s] -= min(left[s], stock[best].get(s, 0))
    return _assign(demand, chosen, stock, dist)


def optimise(demand, stock, dist):
    """Fewest shipments, then shortest total distance, then smallest sorted node ids.
    Returns None if the cart cannot be covered at all."""
    demand = {s: q for s, q in demand.items() if q > 0}
    cover = lambda n: sum(min(q, stock[n].get(s, 0)) for s, q in demand.items())
    all_cands = [n for n in stock if cover(n) > 0]
    cands = sorted(all_cands, key=lambda n: (-cover(n), dist[n], n))[:MAX_CANDIDATES]
    exact_scope = len(all_cands) <= MAX_CANDIDATES
    checked = 0

    for k in range(1, min(MAX_K, len(cands)) + 1):
        best, best_key = None, None
        for subset in combinations(cands, k):
            d = sum(dist[n] for n in subset)
            if best_key and d > best_key[0]:
                continue  # pruning: can't beat best at this k
            checked += 1
            if all(sum(stock[n].get(s, 0) for n in subset) >= q for s, q in demand.items()):
                key = (d, tuple(sorted(subset)))
                if best_key is None or key < best_key:
                    best, best_key = subset, key
        if best:
            # minimal k: every node in best ships something, so assignment keeps k nodes
            return _plan(_assign(demand, best, stock, dist), dist, exact_scope,
                         candidates=len(cands), subsets_checked=checked, stopped_at_k=k)

    assign = _greedy_cover(demand, all_cands, stock, dist)
    return assign and _plan(assign, dist, False, candidates=len(cands),
                            subsets_checked=checked, stopped_at_k=None)
