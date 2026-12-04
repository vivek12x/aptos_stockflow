"""Fake payment provider. Idempotent on order_id. 15% decline, 5% timeout (charged or not, at random)."""
import asyncio
import os
import random

from fastapi import FastAPI
from fastapi.responses import JSONResponse
from pydantic import BaseModel

DECLINE = float(os.environ.get("DECLINE_RATE", "0.15"))
TIMEOUT = float(os.environ.get("TIMEOUT_RATE", "0.05"))
HANG_SECONDS = float(os.environ.get("HANG_SECONDS", "5"))  # longer than the client timeout

app = FastAPI()
charges = {}  # order_id -> {"status": CHARGED|DECLINED|REFUNDED, "amount_minor": int}


class Charge(BaseModel):
    order_id: str
    amount_minor: int


@app.post("/charge")
async def charge(c: Charge):
    if c.order_id in charges:  # idempotent: a retry never charges twice
        return charges[c.order_id]
    r = random.random()
    if r < DECLINE:
        charges[c.order_id] = {"status": "DECLINED", "amount_minor": c.amount_minor}
    elif r < DECLINE + TIMEOUT:
        if random.random() < 0.5:
            charges[c.order_id] = {"status": "CHARGED", "amount_minor": c.amount_minor}
        await asyncio.sleep(HANG_SECONDS)
        return charges.get(c.order_id, {"status": "ERROR"})
    else:
        charges[c.order_id] = {"status": "CHARGED", "amount_minor": c.amount_minor}
    return charges[c.order_id]


@app.get("/charges/{order_id}")
async def status(order_id: str):
    if order_id not in charges:
        return JSONResponse({"status": "NOT_FOUND"}, status_code=404)
    return charges[order_id]


@app.post("/refunds/{order_id}")
async def refund(order_id: str):
    if charges.get(order_id, {}).get("status") in ("CHARGED", "REFUNDED"):
        charges[order_id]["status"] = "REFUNDED"
        return charges[order_id]
    return JSONResponse({"status": "NOT_FOUND"}, status_code=404)
