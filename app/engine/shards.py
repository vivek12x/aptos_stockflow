"""Hot-SKU shard choice (PLAN §13). Pure."""


def probe_order(shards, ref_int):
    """Start at hash(ref) % N so concurrent shoppers spread across shard rows, then wrap around."""
    if not shards:
        return []
    i = ref_int % len(shards)
    return shards[i:] + shards[:i]


def split(rows, qty):
    """Sweep path: take qty from (shard, available) rows in shard order. None if not enough."""
    out = []
    for shard, avail in rows:
        t = min(avail, qty)
        if t:
            out.append((shard, t))
            qty -= t
        if not qty:
            return out
    return None
