"""Crash the saga at every point, let 'the other replica' recover, check nothing leaked."""
import asyncio
import json

import psycopg
import pytest

import app.saga as saga
from app.idempotency import idempotent
from app.store.db import open_pool, reserve
from app.workers.recovery import recover_pass
from tests.conftest import TEST_URL, run, stock
from tests.test_saga import FakeProvider


class Crash(BaseException):
    """kill -9 stand-in: not an Exception, so no handler in the app catches it."""


def expire_leases():
    with psycopg.connect(TEST_URL, autocommit=True) as c:
        c.execute("UPDATE orders SET lease_until = now() - interval '1 second'")


def assert_clean():
    with psycopg.connect(TEST_URL) as c:
        assert c.execute("SELECT coalesce(sum(reserved),0) FROM stock_shards").fetchone()[0] == 0
        assert c.execute("SELECT count(*) FROM orders WHERE step NOT IN "
                         "('CONFIRMED','PAYMENT_DECLINED','FAILED')").fetchone()[0] == 0
        # ledger replays to current stock, per shard
        assert c.execute("""SELECT count(*) FROM stock_shards s LEFT JOIN (
                              SELECT sku, node_id, shard_no, sum(d_available) a, sum(d_reserved) r, sum(d_sold) d
                                FROM stock_ledger GROUP BY 1,2,3) l USING (sku, node_id, shard_no)
                             WHERE s.available != s.initial + coalesce(l.a,0)
                                OR s.reserved != coalesce(l.r,0) OR s.sold != coalesce(l.d,0)""").fetchone()[0] == 0


def crash_and_recover(monkeypatch, provider, arm):
    """arm(monkeypatch) installs the crash. Returns the final order."""
    async def go():
        p = await open_pool(TEST_URL)
        r = await reserve(p, 12.9, 77.6, [{"sku": "A", "qty": 2}])
        oid = await saga.start(p, r["reservation_id"])
        undo = arm(monkeypatch)
        try:
            await saga.advance(p, provider, oid)
        except Crash:
            pass
        undo()
        await asyncio.to_thread(expire_leases)
        assert await recover_pass(p, provider) <= 1
        o = await saga.get_order(p, oid)
        await p.close()
        return o
    return run(go())


def crash_on_nth(name, n):
    def arm(mp):
        real, calls = getattr(saga, name), [0]

        async def wrapped(*a, **k):
            calls[0] += 1
            if calls[0] == n:
                raise Crash()
            return await real(*a, **k)
        mp.setattr(saga, name, wrapped)
        return lambda: mp.setattr(saga, name, real)
    return arm


@pytest.mark.parametrize("n", [1, 2, 3, 4])  # before charge, after PAID, after ALLOCATED, after CONFIRMED
def test_crash_between_steps(db, monkeypatch, n):
    db("W1", 12.9, 77.6, {"A": (10, 1)})
    prov = FakeProvider("CHARGED")
    o = crash_and_recover(monkeypatch, prov, crash_on_nth("get_order", n))
    assert o["status"] == "CONFIRMED" and prov.calls == 1
    assert_clean()


def test_crash_mid_commit_transaction(db, monkeypatch):
    db("W1", 12.9, 77.6, {"A": (10, 1)})
    prov = FakeProvider("CHARGED")
    o = crash_and_recover(monkeypatch, prov, crash_on_nth("move", 1))
    assert o["status"] == "CONFIRMED" and prov.calls == 1
    assert_clean()


@pytest.mark.parametrize("charged_before_crash,final", [(True, "CONFIRMED"), (False, "FAILED")])
def test_crash_during_payment_call(db, monkeypatch, charged_before_crash, final):
    db("W1", 12.9, 77.6, {"A": (10, 1)})
    prov = FakeProvider("CHARGED")

    def arm(mp):
        real = prov.charge

        async def dying_charge(oid, amount):
            if charged_before_crash:
                await real(oid, amount)
            raise Crash()
        prov.charge = dying_charge
        return lambda: setattr(prov, "charge", real)
    o = crash_and_recover(monkeypatch, prov, arm)
    assert o["status"] == final
    assert prov.calls == (1 if charged_before_crash else 0)  # recovery queried, never re-charged
    assert_clean()


def test_live_lease_is_not_stolen(db):
    db("W1", 12.9, 77.6, {"A": (10, 1)})

    async def go():
        p = await open_pool(TEST_URL)
        r = await reserve(p, 12.9, 77.6, [{"sku": "A", "qty": 1}])
        await saga.start(p, r["reservation_id"])
        n = await recover_pass(p, FakeProvider("CHARGED"))
        await p.close()
        return n
    assert run(go()) == 0


# ---- idempotency ----

def test_inflight_retry_gets_same_answer_and_one_effect(db):
    async def go():
        p = await open_pool(TEST_URL)
        runs = []

        async def work(ref):
            runs.append(ref)
            await asyncio.sleep(0.3)
            return 201, {"id": str(ref)}
        a, b = await asyncio.gather(idempotent(p, "k-77", "checkout", {"x": 1}, work),
                                    idempotent(p, "k-77", "checkout", {"x": 1}, work))
        c = await idempotent(p, "k-77", "checkout", {"x": 1}, work)
        await p.close()
        return runs, a, b, c
    runs, a, b, c = run(go())
    assert len(runs) == 1
    assert a.body == b.body == c.body and a.status_code == b.status_code == c.status_code == 201


def test_same_key_different_body_is_422(db):
    async def go():
        p = await open_pool(TEST_URL)

        async def work(ref):
            return 201, {"ok": True}
        await idempotent(p, "k-1", "checkout", {"x": 1}, work)
        r = await idempotent(p, "k-1", "checkout", {"x": 2}, work)
        await p.close()
        return r
    r = run(go())
    assert r.status_code == 422 and json.loads(r.body)["error"] == "IDEMPOTENCY_KEY_REUSED"


def test_retry_after_first_call_crashed_returns_recovered_order(db, monkeypatch):
    db("W1", 12.9, 77.6, {"A": (10, 1)})
    prov = FakeProvider("CHARGED")

    async def go():
        p = await open_pool(TEST_URL)
        r = await reserve(p, 12.9, 77.6, [{"sku": "A", "qty": 1}])

        async def dying_work(oid):
            await saga.start(p, r["reservation_id"], oid)
            raise Crash()  # replica dies after creating the order
        try:
            await idempotent(p, "k-9", "checkout", {"r": 1}, dying_work)
        except Crash:
            pass

        async def recover_soon():
            await asyncio.sleep(0.3)
            await asyncio.to_thread(expire_leases)
            await recover_pass(p, prov)

        async def never(_):
            raise AssertionError("retry must not redo the work")
        retry, _ = await asyncio.gather(idempotent(p, "k-9", "checkout", {"r": 1}, never), recover_soon())
        await p.close()
        return retry
    retry = run(go())
    assert retry.status_code == 201 and json.loads(retry.body)["status"] == "CONFIRMED"
    assert_clean()


def test_provider_down_backs_off_and_is_flagged_stuck(db):
    from app.workers.recovery import stuck_payments
    db("W1", 12.9, 77.6, {"A": (10, 1)})
    prov = FakeProvider("TIMEOUT_CHARGED", down=True)

    async def go():
        p = await open_pool(TEST_URL)
        r = await reserve(p, 12.9, 77.6, [{"sku": "A", "qty": 1}])
        oid = await saga.start(p, r["reservation_id"])
        await saga.advance(p, prov, oid)
        waits = []
        for _ in range(3):
            await asyncio.to_thread(expire_leases)
            await recover_pass(p, prov)
            async with p.connection() as c:
                waits.append((await (await c.execute(
                    "SELECT round(extract(epoch FROM lease_until - now())) FROM orders")).fetchone())[0])
        async with p.connection() as c:
            await c.execute("UPDATE orders SET updated_at = now() - interval '6 minutes'")
        stuck = await stuck_payments(p)
        await p.close()
        return waits, stuck
    waits, stuck = run(go())
    assert [int(w) for w in waits] == [2, 4, 8]
    assert len(stuck) == 1
    assert stock("A", "W1") == (9, 1, 0)  # still held while unresolved
