"""All SQL lives here. Every stock change goes through move(), which is conditional and logged."""
import os
import uuid
from datetime import timedelta
from pathlib import Path

from psycopg.errors import DeadlockDetected
from psycopg_pool import AsyncConnectionPool

from app.engine.optimizer import haversine_km, optimise
from app.engine.shards import probe_order, split

DATABASE_URL = os.environ.get("DATABASE_URL", "postgresql:///aptos")
HOLD = timedelta(seconds=int(os.environ.get("HOLD_SECONDS", "300")))
SCHEMA = (Path(__file__).parent / "schema.sql").read_text()
SCHEMA_VERSION = 2  # bump when schema.sql changes


class OutOfStock(Exception):
    pass


async def open_pool(url=DATABASE_URL, size=int(os.environ.get("DB_POOL_SIZE", "10"))):
    pool = AsyncConnectionPool(url, min_size=1, max_size=size, open=False)
    await pool.open()
    async with pool.connection() as conn:
        await conn.execute("SELECT pg_advisory_lock(42)")  # two replicas booting: one runs DDL at a time
        try:
            applied = False
            if (await (await conn.execute("SELECT to_regclass('schema_meta')")).fetchone())[0]:
                cur = await conn.execute("SELECT max(version) FROM schema_meta")
                applied = (await cur.fetchone())[0] == SCHEMA_VERSION
            if not applied:
                await conn.execute(SCHEMA)
                await conn.execute("DELETE FROM schema_meta")
                await conn.execute("INSERT INTO schema_meta VALUES (%s)", (SCHEMA_VERSION,))
            await conn.commit()
        finally:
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


async def snapshot(conn, lat, lon, skus, mine=None):
    """-> stock {node: {sku: usable}}, dist {node: km}, safety {node: {sku: safety_qty}}.
    usable = available on sellable shards (+ `mine`: units this order already holds)."""
    cur = await conn.execute(
        """SELECT s.node_id, s.sku,
                  sum(s.available) FILTER (WHERE s.shard_no >= 1),
                  sum(s.initial)   FILTER (WHERE s.shard_no = 0), n.lat, n.lon
             FROM stock_shards s JOIN nodes n ON n.id = s.node_id
            WHERE s.sku = ANY(%s) GROUP BY s.node_id, s.sku, n.lat, n.lon""", (list(skus),))
    stock, dist, safety = {}, {}, {}
    for node, sku, usable, safe, nlat, nlon in await cur.fetchall():
        usable = int(usable or 0) + (mine or {}).get(node, {}).get(sku, 0)
        if usable:
            stock.setdefault(node, {})[sku] = usable
        if safe:
            safety.setdefault(node, {})[sku] = int(safe)
        if usable or safe:
            dist[node] = haversine_km(lat, lon, nlat, nlon)
    for node, lines in (mine or {}).items():  # held stock at a node with nothing else left
        for sku, q in lines.items():
            if node not in dist:
                raise RuntimeError("held node missing from snapshot")
            stock.setdefault(node, {}).setdefault(sku, q)
    return stock, dist, safety


async def plan_for(conn, lat, lon, demand):
    stock, dist, _ = await snapshot(conn, lat, lon, demand)
    return optimise(demand, stock, dist)


async def take(cur, sku, node, qty, ref, to, cause):
    """Take qty of free stock at (sku, node) into `to` ('reserved' | 'sold').
    Fast path / probe: one conditional UPDATE per shard, starting at hash(ref).
    Sweep: lock all shards in shard order and take from several. -> [(shard, qty)] or None."""
    d = (qty, 0) if to == "reserved" else (0, qty)
    await cur.execute("SELECT shard_no FROM stock_shards WHERE sku = %s AND node_id = %s AND shard_no >= 1 "
                      "ORDER BY shard_no", (sku, node))
    for shard in probe_order([r[0] for r in await cur.fetchall()], ref.int):
        if await move(cur, sku, node, shard, -qty, *d, cause, ref):
            return [(shard, qty)]
    await cur.execute("SELECT shard_no, available FROM stock_shards WHERE sku = %s AND node_id = %s "
                      "AND shard_no >= 1 ORDER BY shard_no FOR UPDATE", (sku, node))
    parts = split(await cur.fetchall(), qty)
    for shard, q in parts or []:
        assert await move(cur, sku, node, shard, -q, *((q, 0) if to == "reserved" else (0, q)), cause, ref)
    return parts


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
                        parts = await take(cur, sku, node, plan["assign"][node][sku], res_id,
                                           "reserved", "reserve")
                        if parts is None:
                            raise _LostRace()
                        for shard, q in parts:  # remember the shard: release/commit go back to it
                            await cur.execute("INSERT INTO reservation_lines VALUES (%s,%s,%s,%s,%s)",
                                              (res_id, sku, node, shard, q))
            except (_LostRace, DeadlockDetected):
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


async def reshard(pool, sku, count):
    """Spread each node's free sellable stock of `sku` over shards 1..count. Held/sold units stay on
    their shard. Per-row initial changes, but every (sku, node) total is unchanged."""
    async with pool.connection() as conn, conn.transaction():
        cur = conn.cursor()
        await cur.execute("""SELECT node_id, shard_no, available, reserved, sold FROM stock_shards
                              WHERE sku = %s AND shard_no >= 1 ORDER BY node_id, shard_no FOR UPDATE""", (sku,))
        nodes = {}
        for node, shard, avail, res, sold in await cur.fetchall():
            nodes.setdefault(node, {})[shard] = (avail, res, sold)
        for node, shards in nodes.items():
            free = sum(a for a, _, _ in shards.values())
            for shard_no in range(1, max(count, max(shards)) + 1):
                _, res, sold = shards.get(shard_no, (0, 0, 0))
                share = free // count + (1 if shard_no <= free % count else 0) if shard_no <= count else 0
                await cur.execute(
                    """INSERT INTO stock_shards VALUES (%(sku)s, %(n)s, %(s)s, %(i)s, %(a)s, %(r)s, %(d)s)
                       ON CONFLICT (sku, node_id, shard_no) DO UPDATE
                       SET initial = %(i)s, available = %(a)s, reserved = %(r)s, sold = %(d)s""",
                    {"sku": sku, "n": node, "s": shard_no, "i": share + res + sold, "a": share, "r": res, "d": sold})
        return {"sku": sku, "shards": count, "nodes": len(nodes)}
