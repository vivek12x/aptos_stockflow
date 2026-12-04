"""All SQL lives here. Every stock change goes through move(), which is conditional and logged."""
import os
import uuid
from datetime import timedelta
from pathlib import Path

from psycopg_pool import AsyncConnectionPool

from app.engine.optimizer import haversine_km, optimise

DATABASE_URL = os.environ.get("DATABASE_URL", "postgresql:///aptos")
HOLD = timedelta(seconds=int(os.environ.get("HOLD_SECONDS", "300")))
SCHEMA = (Path(__file__).parent / "schema.sql").read_text()


class OutOfStock(Exception):
    pass


async def open_pool(url=DATABASE_URL, size=int(os.environ.get("DB_POOL_SIZE", "10"))):
    pool = AsyncConnectionPool(url, min_size=1, max_size=size, open=False)
    await pool.open()
    async with pool.connection() as conn:
        await conn.execute("SELECT pg_advisory_lock(42)")  # two replicas booting: one runs DDL at a time
        await conn.execute(SCHEMA)
        await conn.execute("SELECT pg_advisory_unlock(42)")
    return pool


async def move(cur, sku, node, shard, d_avail, d_res, d_sold, cause, ref):
    """Conditional stock movement + ledger row. Returns False (0 rows) if it would go negative."""
    await cur.execute(
        """UPDATE stock_shards
              SET available = available + %s, reserved = reserved + %s, sold = sold + %s
            WHERE sku = %s AND node_id = %s AND shard_no = %s
              AND available >= %s AND reserved >= %s AND sold >= %s""",
        (d_avail, d_res, d_sold, sku, node, shard, -d_avail, -d_res, -d_sold))
    if cur.rowcount != 1:
        return False
    await cur.execute(
        """INSERT INTO stock_ledger (sku, node_id, shard_no, d_available, d_reserved, d_sold, cause, ref_id)
           VALUES (%s,%s,%s,%s,%s,%s,%s,%s)""",
        (sku, node, shard, d_avail, d_res, d_sold, cause, ref))
    return True


async def plan_for(conn, lat, lon, demand):
    """Read usable stock (sellable shards only) and run the optimiser."""
    cur = await conn.execute(
        """SELECT s.node_id, s.sku, sum(s.available), n.lat, n.lon
             FROM stock_shards s JOIN nodes n ON n.id = s.node_id
            WHERE s.sku = ANY(%s) AND s.shard_no >= 1 AND s.available > 0
            GROUP BY s.node_id, s.sku, n.lat, n.lon""", (list(demand),))
    stock, dist = {}, {}
    for node, sku, qty, nlat, nlon in await cur.fetchall():
        stock.setdefault(node, {})[sku] = int(qty)
        dist[node] = haversine_km(lat, lon, nlat, nlon)
    return optimise(demand, stock, dist)


async def reserve(pool, lat, lon, lines, tries=3, res_id=None):
    """Reserve a cart at the optimiser's nodes. Raises OutOfStock after `tries` lost races."""
    demand = {}
    for line in lines:
        demand[line["sku"]] = demand.get(line["sku"], 0) + line["qty"]
    res_id = res_id or uuid.uuid4()
    for _ in range(tries):
        async with pool.connection() as conn:
            plan = await plan_for(conn, lat, lon, demand)
            if plan is None:
                raise OutOfStock()
            try:
                async with conn.transaction():
                    cur = conn.cursor()
                    await cur.execute(
                        """INSERT INTO reservations (id, status, customer_lat, customer_lon, expires_at)
                           VALUES (%s, 'HELD', %s, %s, now() + %s) RETURNING expires_at""",
                        (res_id, lat, lon, HOLD))
                    expires_at = (await cur.fetchone())[0]
                    # sorted (sku, node) lock order: two reservations can never deadlock
                    for sku, node in sorted((s, n) for n, ls in plan["assign"].items() for s in ls):
                        qty = plan["assign"][node][sku]
                        # shortcut: always shard 1; Phase 6 adds hot-SKU shard selection
                        if not await move(cur, sku, node, 1, -qty, qty, 0, "reserve", res_id):
                            raise _LostRace()
                        await cur.execute(
                            "INSERT INTO reservation_lines VALUES (%s,%s,%s,1,%s)",
                            (res_id, sku, node, qty))
            except _LostRace:
                continue  # someone took the stock first: re-read and re-plan
            return {"reservation_id": str(res_id), "expires_at": expires_at.isoformat(),
                    "plan": plan["assign"]}
    raise OutOfStock()


class _LostRace(Exception):
    pass


async def release_lines(cur, res_ids, cause):
    """Move reserved → available for every line of these reservations, in lock order."""
    await cur.execute(
        """SELECT reservation_id, sku, node_id, shard_no, qty FROM reservation_lines
            WHERE reservation_id = ANY(%s) ORDER BY sku, node_id, shard_no""", (list(res_ids),))
    for rid, sku, node, shard, qty in await cur.fetchall():
        assert await move(cur, sku, node, shard, qty, -qty, 0, cause, rid), "reserved went negative"


async def expire_batch(pool, limit=100):
    """One sweeper pass. SKIP LOCKED: replicas sweep in parallel without double releases."""
    async with pool.connection() as conn, conn.transaction():
        cur = conn.cursor()
        await cur.execute(
            """SELECT id FROM reservations
                WHERE status = 'HELD' AND expires_at < now()
                ORDER BY expires_at LIMIT %s FOR UPDATE SKIP LOCKED""", (limit,))
        ids = [r[0] for r in await cur.fetchall()]
        if ids:
            await release_lines(cur, ids, "expire")
            await cur.execute("UPDATE reservations SET status = 'EXPIRED' WHERE id = ANY(%s)", (ids,))
        return len(ids)
