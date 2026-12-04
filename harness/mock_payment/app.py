"""Fake payment provider. Idempotent on order_id. 15% decline, 5% timeout (charged or not, at random)."""
import asyncio
import json
import os
import random
import sqlite3

from fastapi import FastAPI
from fastapi.responses import JSONResponse
from pydantic import BaseModel

DECLINE = float(os.environ.get("DECLINE_RATE", "0.15"))
TIMEOUT = float(os.environ.get("TIMEOUT_RATE", "0.05"))
HANG_SECONDS = float(os.environ.get("HANG_SECONDS", "5"))  # longer than the client timeout

app = FastAPI()


class Charges:
    """order_id -> {"status", "amount_minor"}, kept in SQLite so a provider restart forgets nothing
    (a real provider is durable; an in-memory one would make recovery release paid orders)."""

    def __init__(self, path):
        self.db = sqlite3.connect(path, check_same_thread=False, isolation_level=None)
        self.db.execute("CREATE TABLE IF NOT EXISTS charges (order_id TEXT PRIMARY KEY, data TEXT)")

    def __contains__(self, oid):
        return self.get(oid) is not None

    def __getitem__(self, oid):
        return self.get(oid)

    def __setitem__(self, oid, value):
        self.db.execute("INSERT OR REPLACE INTO charges VALUES (?, ?)", (oid, json.dumps(value)))

    def get(self, oid, default=None):
        row = self.db.execute("SELECT data FROM charges WHERE order_id = ?", (oid,)).fetchone()
        return json.loads(row[0]) if row else default

    def __len__(self):
        return self.db.execute("SELECT count(*) FROM charges").fetchone()[0]


charges = Charges(os.environ.get("CHARGES_DB", ":memory:"))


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
    c = charges.get(order_id, {})
    if c.get("status") in ("CHARGED", "REFUNDED"):
        charges[order_id] = {**c, "status": "REFUNDED"}
        return charges[order_id]
    return JSONResponse({"status": "NOT_FOUND"}, status_code=404)
