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
