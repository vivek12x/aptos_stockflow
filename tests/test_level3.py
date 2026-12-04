import asyncio

import psycopg

from app.engine.optimizer import explain, optimise
from app.saga import advance, start
from app.store.db import OutOfStock, open_pool, reserve, reshard
from tests.conftest import TEST_URL, run
from tests.test_saga import FakeProvider

SPEC_STOCK = {"W1": {"A": 1, "B": 1}, "S7": {"C": 1}, "W2": {"A": 1, "B": 1, "C": 1}}
SPEC_DIST = {"W1": 10, "S7": 5, "W2": 40}
DEMAND = {"A": 1, "B": 1, "C": 1}


def test_explain_spec_example_and_counterfactual_is_true():
    plan = optimise(DEMAND, SPEC_STOCK, SPEC_DIST)
    e = explain(DEMAND, SPEC_STOCK, SPEC_DIST, {}, plan)
    assert e["chosen"]["nodes"] == ["W2"] and e["greedy_baseline"]["shipments"] == 2
    reasons = {r["node"]: r["reason"] for r in e["rejected"]}
    assert "cannot cover C" in reasons["W1"] and "cannot cover A, B" in reasons["S7"]
    cf = e["counterfactual"]
    assert cf["nodes"] == ["W1"] and cf["missing"] == {"C": 1}
    # apply the counterfactual: W1 really does win
    fixed = {**SPEC_STOCK, "W1": {"A": 1, "B": 1, "C": 1}}
    assert optimise(DEMAND, fixed, SPEC_DIST)["nodes"] == ["W1"]


def test_explain_names_safety_stock():
    stock = {"S12": {"A": 1}, "W2": {"A": 2}}
    plan = optimise({"A": 2}, stock, {"S12": 1, "W2": 50})
    e = explain({"A": 2}, stock, {"S12": 1, "W2": 50}, {"S12": {"A": 2}}, plan)
    assert e["rejected"][0]["reason"] == "A blocked by safety stock (3 on hand, safety 2, needed 2)"


def shard_rows(sku, node):
    with psycopg.connect(TEST_URL) as c:
        return c.execute("SELECT shard_no, initial, available, reserved, sold FROM stock_shards "
                         "WHERE sku=%s AND node_id=%s ORDER BY shard_no", (sku, node)).fetchall()


def test_sharded_sku_concurrent_reservations_keep_invariant(db):
    db("W1", 12.9, 77.6, {"H": (40, 3)})

    async def go():
        p = await open_pool(TEST_URL, 30)
        await reshard(p, "H", 8)

        async def one(qty):
            try:
                await reserve(p, 12.9, 77.6, [{"sku": "H", "qty": qty}])
                return qty
            except OutOfStock:
                return 0
        got = await asyncio.gather(*(one(1 if i % 5 else 4) for i in range(60)))  # qty 4 hits the sweep path
        await p.close()
        return sum(got)
    held = run(go())
    rows = shard_rows("H", "W1")
    assert rows[0] == (0, 3, 3, 0, 0)  # safety shard untouched
    assert len(rows) == 9
    assert held == sum(r[3] for r in rows) <= 40
    assert sum(r[2] + r[3] + r[4] for r in rows[1:]) == 40


def test_replan_at_checkout_upgrades_to_one_shipment(db):
    # at reservation time only split stock exists; W2 gets a full set before checkout
    db("W1", 12.9, 77.6, {"A": (1, 0)})
    db("S7", 12.91, 77.6, {"B": (1, 0)})
    db("W2", 13.2, 77.6, {"A": (0, 0), "B": (0, 0)})

    async def go():
        p = await open_pool(TEST_URL)
        r = await reserve(p, 12.9, 77.6, [{"sku": "A", "qty": 1}, {"sku": "B", "qty": 1}])
        assert sorted(r["plan"]) == ["S7", "W1"]
        with psycopg.connect(TEST_URL, autocommit=True) as c:  # restock arrives at W2
            c.execute("UPDATE stock_shards SET initial = 1, available = 1 WHERE node_id = 'W2' AND shard_no = 1")
        o = await advance(p, FakeProvider("CHARGED"), await start(p, r["reservation_id"]))
        async with p.connection() as c:
            why = (await (await c.execute("SELECT explanation FROM orders WHERE id=%s",
                                          (o["order_id"],))).fetchone())[0]
        await p.close()
        return o, why
    o, why = run(go())
    assert list(o["allocation"]) == ["W2"] and why["replanned_at_checkout"]
    with psycopg.connect(TEST_URL) as c:
        # held units at W1/S7 went back; W2 sold; nothing left reserved; totals intact
        assert c.execute("SELECT node_id, available, reserved, sold FROM stock_shards WHERE shard_no=1 "
                         "ORDER BY node_id, sku").fetchall() == [
            ("S7", 1, 0, 0), ("W1", 1, 0, 0), ("W2", 0, 0, 1), ("W2", 0, 0, 1)]


def test_hot_sku_is_detected_and_sharded_automatically(db):
    from app.workers.hotspot import detect_once
    db("W1", 12.9, 77.6, {"HOT": (200, 2), "COLD": (200, 2)})

    async def go():
        p = await open_pool(TEST_URL, 20)
        await asyncio.gather(*(reserve(p, 12.9, 77.6, [{"sku": "HOT", "qty": 1}]) for _ in range(60)))
        await reserve(p, 12.9, 77.6, [{"sku": "COLD", "qty": 1}])
        first, again = await detect_once(p), await detect_once(p)
        await p.close()
        return first, again
    first, again = run(go())
    assert first == ["HOT"] and again == []  # resharded once, cold SKU left alone
    rows = shard_rows("HOT", "W1")
    assert len(rows) == 9 and rows[0] == (0, 2, 2, 0, 0)
    assert sum(r[2] for r in rows[1:]) == 140 and sum(r[3] for r in rows[1:]) == 60
