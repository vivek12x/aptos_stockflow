import asyncio
from contextlib import asynccontextmanager

from fastapi import FastAPI

from app.api.reservations import router as reservations
from app.store.db import open_pool
from app.workers.sweeper import sweeper_loop


@asynccontextmanager
async def lifespan(app):
    app.state.pool = await open_pool()
    sweeper = asyncio.create_task(sweeper_loop(app.state.pool))
    yield
    sweeper.cancel()
    await app.state.pool.close()


app = FastAPI(lifespan=lifespan)
app.include_router(reservations)


@app.get("/health")
async def health():
    async with app.state.pool.connection() as conn:
        await conn.execute("SELECT 1")
    return {"ok": True}
