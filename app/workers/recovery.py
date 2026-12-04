"""Lease-based saga recovery (PLAN §10). Every replica runs this; SKIP LOCKED + leases mean
exactly one replica resumes a given order, and only after its owner's lease ran out."""
import asyncio
import logging

from app.saga import REPLICA, advance


async def claim_one(pool):
    async with pool.connection() as conn:
        cur = await conn.execute(
            """UPDATE orders SET lease_owner = %s, lease_until = now() + interval '15 seconds'
                WHERE id = (SELECT id FROM orders
                             WHERE step NOT IN ('CONFIRMED','PAYMENT_DECLINED','FAILED')
                               AND lease_until < now()
                             ORDER BY updated_at LIMIT 1 FOR UPDATE SKIP LOCKED)
               RETURNING id""", (REPLICA,))
        row = await cur.fetchone()
    return row and row[0]


async def recover_pass(pool, provider):
    """Resume every order whose lease expired. Returns how many were resumed."""
    n = 0
    while oid := await claim_one(pool):
        # an unresolvable PAYMENT_UNKNOWN keeps its fresh 15 s lease, so it's retried every ~15 s
        # shortcut: fixed 15 s retry, not exponential backoff; fine while the provider is answerable
        await advance(pool, provider, oid)
        n += 1
    return n


async def recovery_loop(pool, provider, every=2.0):
    while True:
        try:
            await recover_pass(pool, provider)
        except Exception:
            logging.exception("recovery pass failed")
        await asyncio.sleep(every)
