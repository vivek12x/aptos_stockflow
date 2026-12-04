import asyncio
import logging

from app.store.db import expire_batch


async def sweeper_loop(pool, every=1.0):
    while True:
        try:
            while await expire_batch(pool) == 100:
                pass  # backlog: keep draining before sleeping
        except Exception:
            logging.exception("sweeper pass failed")  # keep looping; next pass retries
        await asyncio.sleep(every)
