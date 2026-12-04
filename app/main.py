import asyncio
from contextlib import asynccontextmanager

from pathlib import Path

from fastapi import FastAPI
from fastapi.responses import HTMLResponse

from app.api.admin import router as admin
from app.api.checkout import router as checkout
from app.api.reservations import router as reservations
from app.payments import HttpProvider
from app.saga import REPLICA
from app.store.db import open_pool
from app.workers.hotspot import hotspot_loop
from app.workers.recovery import recovery_loop, stuck_payments
from app.workers.sweeper import sweeper_loop


async def heartbeat_loop(pool):
    while True:
        try:
            async with pool.connection() as conn:
                await conn.execute("""INSERT INTO heartbeats VALUES (%s, now())
                                      ON CONFLICT (replica) DO UPDATE SET seen_at = now()""", (REPLICA,))
        except Exception:
            pass  # a missed beat only shows this server as down for a moment
        await asyncio.sleep(1)


@asynccontextmanager
async def lifespan(app):
    app.state.pool = await open_pool()
    app.state.provider = HttpProvider()
    workers = [asyncio.create_task(sweeper_loop(app.state.pool)),
               asyncio.create_task(recovery_loop(app.state.pool, app.state.provider)),
               asyncio.create_task(hotspot_loop(app.state.pool)),
               asyncio.create_task(heartbeat_loop(app.state.pool))]
    yield
    for w in workers:
        w.cancel()
    await app.state.pool.close()


app = FastAPI(lifespan=lifespan)
app.include_router(reservations)
app.include_router(checkout)
app.include_router(admin)


@app.get("/health")
async def health():
    async with app.state.pool.connection() as conn:
        await conn.execute("SELECT 1")
    return {"ok": True}


@app.get("/metrics")
async def metrics():
    """Counters from the source of truth, so both replicas report the same numbers."""
    async with app.state.pool.connection() as conn:
        orders = dict(await (await conn.execute("SELECT step, count(*) FROM orders GROUP BY 1")).fetchall())
        res = dict(await (await conn.execute("SELECT status, count(*) FROM reservations GROUP BY 1")).fetchall())
        moves = dict(await (await conn.execute("SELECT cause, count(*) FROM stock_ledger GROUP BY 1")).fetchall())
        stock = await (await conn.execute(
            """SELECT sum(available), sum(reserved), sum(sold) FROM stock_shards WHERE shard_no >= 1""")).fetchone()
        beats = await (await conn.execute(
            "SELECT replica, now() - seen_at < interval '3 seconds' FROM heartbeats ORDER BY replica")).fetchall()
        replans = (await (await conn.execute(
            "SELECT count(*) FROM orders WHERE (explanation->>'replanned_at_checkout')::bool")).fetchone())[0]
    return {"orders_by_step": orders, "reservations_by_status": res, "stock_moves_by_cause": moves,
            "replanned_at_checkout": replans, "stuck_payments": len(await stuck_payments(app.state.pool)),
            "stock": dict(zip(("available", "reserved", "sold"), (int(x or 0) for x in stock))),
            "replicas": {r: alive for r, alive in beats}, "served_by": REPLICA}


DASHBOARD = (Path(__file__).parent / "dashboard.html").read_text()


@app.get("/dashboard", response_class=HTMLResponse)
async def dashboard():
    return DASHBOARD
