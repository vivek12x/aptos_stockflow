import asyncio
from contextlib import asynccontextmanager

from fastapi import FastAPI

from app.api.admin import router as admin
from app.api.checkout import router as checkout
from app.api.reservations import router as reservations
from app.payments import HttpProvider
from app.store.db import open_pool
from app.workers.recovery import recovery_loop
from app.workers.sweeper import sweeper_loop


@asynccontextmanager
async def lifespan(app):
    app.state.pool = await open_pool()
    app.state.provider = HttpProvider()
    workers = [asyncio.create_task(sweeper_loop(app.state.pool)),
               asyncio.create_task(recovery_loop(app.state.pool, app.state.provider))]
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
        replans = (await (await conn.execute(
            "SELECT count(*) FROM orders WHERE (explanation->>'replanned_at_checkout')::bool")).fetchone())[0]
    return {"orders_by_step": orders, "reservations_by_status": res, "stock_moves_by_cause": moves,
            "replanned_at_checkout": replans}
