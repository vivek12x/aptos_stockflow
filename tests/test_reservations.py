import asyncio

import psycopg

from app.store.db import OutOfStock, expire_batch, open_pool, reserve
from tests.conftest import TEST_URL, run, stock


async def two_replicas():
    return await open_pool(TEST_URL, 20), await open_pool(TEST_URL, 20)


def test_last_unit_race_two_replicas(db):
    db("W1", 12.9, 77.6, {"B": (1, 0)})

    async def go():
        p1, p2 = await two_replicas()

        async def attempt(i):
            try:
                await reserve(p1 if i % 2 else p2, 12.9, 77.6, [{"sku": "B", "qty": 1}])
                return True
            except OutOfStock:
                return False
        wins = await asyncio.gather(*(attempt(i) for i in range(50)))
        await p1.close(); await p2.close()
        return sum(wins)
    assert run(go()) == 1
    assert stock("B", "W1") == (0, 1, 0)


def test_safety_stock_untouched(db):
    db("W1", 12.9, 77.6, {"A": (1, 2)})  # 1 sellable, 2 safety

    async def go():
        p = await open_pool(TEST_URL)
        try:
            await reserve(p, 12.9, 77.6, [{"sku": "A", "qty": 2}])
            return "reserved"
        except OutOfStock:
            return "409"
        finally:
            await p.close()
    assert run(go()) == "409"
    assert stock("A", "W1", shard=0) == (2, 0, 0)


def test_expiry_without_api_call_and_no_double_release(db):
    db("W1", 12.9, 77.6, {"A": (10, 0)})

    async def go():
        p1, p2 = await two_replicas()
        for _ in range(5):
            await reserve(p1, 12.9, 77.6, [{"sku": "A", "qty": 1}])
        async with p1.connection() as c:  # time travel instead of waiting 5 minutes
            await c.execute("UPDATE reservations SET expires_at = now() - interval '1 second'")
        n = sum(await asyncio.gather(expire_batch(p1), expire_batch(p2)))
        await p1.close(); await p2.close()
        return n
    assert run(go()) == 5
    assert stock("A", "W1") == (10, 0, 0)
    with psycopg.connect(TEST_URL) as c:
        # ledger replays to current stock
        assert c.execute("SELECT sum(d_available), sum(d_reserved) FROM stock_ledger").fetchone() == (0, 0)
        assert c.execute("SELECT count(*) FROM reservations WHERE status='EXPIRED'").fetchone()[0] == 5


def test_picks_one_node_over_split(db):
    db("W1", 13.0, 77.6, {"A": (5, 0), "B": (5, 0)})
    db("S7", 12.95, 77.6, {"C": (5, 0)})
    db("W2", 13.3, 77.6, {"A": (5, 0), "B": (5, 0), "C": (5, 0)})

    async def go():
        p = await open_pool(TEST_URL)
        r = await reserve(p, 12.9, 77.6, [{"sku": s, "qty": 1} for s in "ABC"])
        await p.close()
        return r
    assert list(run(go())["plan"]) == ["W2"]
