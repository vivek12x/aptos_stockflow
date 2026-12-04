import httpx
import psycopg

from app.payments import HttpProvider, PaymentUnknown, ProviderDown
from app.saga import ReservationExpired, advance, start
from app.store.db import expire_batch, open_pool, reserve
from harness.mock_payment import app as mock
from tests.conftest import TEST_URL, run, stock


class FakeProvider:
    """outcome: CHARGED | DECLINED | TIMEOUT_CHARGED | TIMEOUT_NOT_CHARGED"""
    def __init__(self, outcome, down=False):
        self.outcome, self.down, self.charged, self.calls = outcome, down, set(), 0

    async def charge(self, oid, amount):
        self.calls += 1
        if self.outcome != "DECLINED" and self.outcome != "TIMEOUT_NOT_CHARGED":
            self.charged.add(oid)
        if self.outcome.startswith("TIMEOUT"):
            raise PaymentUnknown()
        return self.outcome

    async def status(self, oid):
        if self.down:
            raise ProviderDown()
        return "CHARGED" if oid in self.charged else "NOT_CHARGED"

    async def refund(self, oid):
        self.charged.discard(oid)


def checkout(provider, qty=2):
    async def go():
        p = await open_pool(TEST_URL)
        r = await reserve(p, 12.9, 77.6, [{"sku": "A", "qty": qty}])
        o = await advance(p, provider, await start(p, r["reservation_id"]))
        await p.close()
        return o
    return run(go())


def test_confirmed_moves_reserved_to_sold(db):
    db("W1", 12.9, 77.6, {"A": (10, 1)})
    o = checkout(FakeProvider("CHARGED"))
    assert o["status"] == "CONFIRMED" and o["allocation"] == {"W1": [{"sku": "A", "qty": 2}]}
    assert stock("A", "W1") == (8, 0, 2)


def test_decline_restores_stock_exactly(db):
    db("W1", 12.9, 77.6, {"A": (10, 1)})
    o = checkout(FakeProvider("DECLINED"))
    assert o["status"] == "PAYMENT_DECLINED"
    assert stock("A", "W1") == (10, 0, 0)


def test_unknown_pins_stock_then_resolves_charged(db):
    db("W1", 12.9, 77.6, {"A": (10, 1)})
    prov = FakeProvider("TIMEOUT_CHARGED")
    o = checkout(prov)
    assert o["status"] == "PAYMENT_UNKNOWN"
    assert stock("A", "W1") == (8, 2, 0)

    async def later():
        p = await open_pool(TEST_URL)
        async with p.connection() as c:  # expiry fires mid-payment: must NOT release
            await c.execute("UPDATE reservations SET expires_at = now() - interval '1 hour'")
        assert await expire_batch(p) == 0
        r = await advance(p, prov, o["order_id"])
        await p.close()
        return r
    assert run(later())["status"] == "CONFIRMED"
    assert stock("A", "W1") == (8, 0, 2)
    assert prov.calls == 1  # resolved by query, never re-charged


def test_unknown_not_charged_releases(db):
    db("W1", 12.9, 77.6, {"A": (10, 1)})
    prov = FakeProvider("TIMEOUT_NOT_CHARGED")
    o = checkout(prov)

    async def later():
        p = await open_pool(TEST_URL)
        prov.down = True  # provider unreachable: stay pinned
        assert (await advance(p, prov, o["order_id"]))["status"] == "PAYMENT_UNKNOWN"
        prov.down = False
        r = await advance(p, prov, o["order_id"])
        await p.close()
        return r
    assert run(later())["status"] == "FAILED"
    assert stock("A", "W1") == (10, 0, 0)


def test_expired_reservation_cannot_checkout(db):
    db("W1", 12.9, 77.6, {"A": (10, 0)})

    async def go():
        p = await open_pool(TEST_URL)
        r = await reserve(p, 12.9, 77.6, [{"sku": "A", "qty": 1}])
        async with p.connection() as c:
            await c.execute("UPDATE reservations SET expires_at = now() - interval '1 second'")
        try:
            await start(p, r["reservation_id"])
            return "started"
        except ReservationExpired:
            return "409"
        finally:
            await p.close()
    assert run(go()) == "409"


def test_http_client_against_mock_provider(monkeypatch):
    monkeypatch.setattr(mock, "DECLINE", 0.0)
    monkeypatch.setattr(mock, "TIMEOUT", 0.0)

    async def go():
        prov = HttpProvider("http://mock", transport=httpx.ASGITransport(app=mock.app))
        first = await prov.charge("o-1", 500)
        again = await prov.charge("o-1", 500)  # idempotent
        s1, s2 = await prov.status("o-1"), await prov.status("o-404")
        return first, again, s1, s2
    assert run(go()) == ("CHARGED", "CHARGED", "CHARGED", "NOT_CHARGED")
    assert len(mock.charges) == 1


def test_stale_owner_never_refunds_an_order_another_replica_confirmed(db):
    """Lease expired, recovery confirmed the order; the old owner wakes up in _allocate."""
    from app.saga import _allocate
    db("W1", 12.9, 77.6, {"A": (10, 1)})
    prov = FakeProvider("CHARGED")
    o = checkout(prov)
    assert o["status"] == "CONFIRMED"

    async def stale():
        p = await open_pool(TEST_URL)
        await _allocate(p, prov, o["order_id"])
        await p.close()
    run(stale())
    assert o["order_id"] in prov.charged  # not refunded
    assert stock("A", "W1") == (8, 0, 2)
