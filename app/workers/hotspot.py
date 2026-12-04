"""Automatic hot-SKU detection. Every few seconds, count reservations per SKU in a short window;
a SKU over the threshold that still has one shard gets split into HOT_SHARDS shards.
Only one replica runs a pass at a time (advisory lock), so they never reshard together."""
import asyncio
import logging
import os

from app.store.db import reshard

WINDOW_S = int(os.environ.get("HOT_WINDOW_S", "10"))
THRESHOLD = int(os.environ.get("HOT_THRESHOLD", "50"))  # reservations per window
HOT_SHARDS = int(os.environ.get("HOT_SHARDS", "8"))


async def detect_once(pool):
    async with pool.connection() as conn:
        got = (await (await conn.execute("SELECT pg_try_advisory_lock(43)")).fetchone())[0]
        if not got:
            return []
        try:
            cur = await conn.execute(
                """SELECT l.sku FROM stock_ledger l
                    WHERE l.cause = 'reserve' AND l.at > now() - %s * interval '1 second'
                    GROUP BY l.sku HAVING count(*) >= %s
                      AND (SELECT max(shard_no) FROM stock_shards s WHERE s.sku = l.sku) < %s
                      AND (SELECT sum(available) FROM stock_shards s WHERE s.sku = l.sku AND shard_no >= 1) >= %s""",
                (WINDOW_S, THRESHOLD, HOT_SHARDS, 2 * HOT_SHARDS))
            hot = [r[0] for r in await cur.fetchall()]
        finally:
            await conn.execute("SELECT pg_advisory_unlock(43)")
    for sku in hot:
        await reshard(pool, sku, HOT_SHARDS)
        logging.warning("hot SKU %s detected: split into %d shards", sku, HOT_SHARDS)
    return hot


async def hotspot_loop(pool, every=5.0):
    while True:
        try:
            await detect_once(pool)
        except Exception:
            logging.exception("hotspot pass failed")
        await asyncio.sleep(every)
