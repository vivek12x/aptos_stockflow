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


STUCK_AFTER = "5 minutes"


async def recover_pass(pool, provider):
    """Resume every order whose lease expired. Returns how many were resumed."""
    n = 0
    while oid := await claim_one(pool):
        order = await advance(pool, provider, oid)
        if order["status"] in ("PAYMENT_PENDING", "PAYMENT_UNKNOWN"):
            # provider unreachable: wait 2, 4, 8 ... up to 300 s before asking again; stock stays held
            async with pool.connection() as conn:
                await conn.execute(
                    """UPDATE orders SET attempts = attempts + 1,
                              lease_until = now() + least(power(2, attempts + 1), 300) * interval '1 second'
                        WHERE id = %s""", (oid,))
        n += 1
    return n


async def stuck_payments(pool):
    """Orders still unresolved after STUCK_AFTER: these need a human (shown in /metrics, logged)."""
    async with pool.connection() as conn:
        cur = await conn.execute(
            f"""SELECT id FROM orders WHERE step IN ('PAYMENT_PENDING','PAYMENT_UNKNOWN')
                  AND updated_at < now() - interval '{STUCK_AFTER}'""")
        return [str(r[0]) for r in await cur.fetchall()]


async def recovery_loop(pool, provider, every=2.0):
    while True:
        try:
            await recover_pass(pool, provider)
            if stuck := await stuck_payments(pool):
                logging.warning("ALERT %d payments unresolved for over %s: %s", len(stuck), STUCK_AFTER, stuck[:5])
        except Exception:
            logging.exception("recovery pass failed")
        await asyncio.sleep(every)
