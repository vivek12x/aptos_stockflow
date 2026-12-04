"""Idempotency-Key handling (PLAN §11). The key is claimed with an INSERT, so only one call owns it.
The key row stores the id (order or reservation) the first call creates, so a crashed first call
still ends with an answer once recovery finishes that order."""
import asyncio
import hashlib
import json
import uuid

from fastapi.responses import Response

from app.engine.saga import TERMINAL, http_code

WAIT_SECONDS = 30


def _resp(code, text):
    return Response(text, status_code=code, media_type="application/json")


async def _finish(pool, key, code, body):
    async with pool.connection() as conn:
        await conn.execute(
            """UPDATE idempotency_keys SET status = 'DONE', response_code = %s, response_body = %s
                WHERE key = %s AND status = 'IN_PROGRESS'""", (code, json.dumps(body), key))
        cur = await conn.execute("SELECT response_code, response_body FROM idempotency_keys WHERE key = %s",
                                 (key,))
        return _resp(*await cur.fetchone())  # whichever write won is what everyone gets


async def idempotent(pool, key, endpoint, body, work):
    """work(ref_id) -> (http_code, dict). Same key + same body → same bytes back."""
    h = hashlib.sha256(json.dumps([endpoint, body], sort_keys=True).encode()).hexdigest()
    ref = uuid.uuid4()
    async with pool.connection() as conn:
        cur = await conn.execute(
            """INSERT INTO idempotency_keys (key, endpoint, request_hash, status, order_id)
               VALUES (%s, %s, %s, 'IN_PROGRESS', %s) ON CONFLICT (key) DO NOTHING RETURNING key""",
            (key, endpoint, h, ref))
        first = await cur.fetchone() is not None

    if first:
        try:
            code, out = await work(ref)
        except Exception:
            async with pool.connection() as conn:  # nothing durable was created: free the key for a retry
                await conn.execute(
                    """DELETE FROM idempotency_keys k WHERE key = %s AND status = 'IN_PROGRESS'
                         AND NOT EXISTS (SELECT 1 FROM orders WHERE id = k.order_id)""", (key,))
            raise
        return await _finish(pool, key, code, out)

    for _ in range(int(WAIT_SECONDS * 10)):
        async with pool.connection() as conn:
            cur = await conn.execute(
                """SELECT k.endpoint, k.request_hash, k.status, k.response_code, k.response_body,
                          o.id, o.step, o.payment_status, o.amount_minor, o.allocation
                     FROM idempotency_keys k LEFT JOIN orders o ON o.id = k.order_id
                    WHERE k.key = %s""", (key,))
            row = await cur.fetchone()
        if row is None:  # first call failed before creating anything; client may retry
            return _resp(409, json.dumps({"error": "RETRY"}))
        ep, rh, status, code, text, oid, step, pay, amount, alloc = row
        if (ep, rh) != (endpoint, h):
            return _resp(422, json.dumps({"error": "IDEMPOTENCY_KEY_REUSED"}))
        if status == "DONE":
            return _resp(code, text)
        if oid and step in TERMINAL:  # first call died; recovery finished the order
            return await _finish(pool, key, http_code(step), {
                "order_id": str(oid), "status": step, "payment_status": pay,
                "amount_minor": amount, "allocation": alloc})
        await asyncio.sleep(0.1)
    # shortcut: a reservation whose first call crashed stays IN_PROGRESS; client should use a new key
    return _resp(202, json.dumps({"order_id": str(oid) if oid else None, "status": "IN_PROGRESS"}))
