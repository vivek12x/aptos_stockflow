"""Idempotency-Key handling (PLAN §11). The key is claimed with an INSERT, so only one call owns it.
The key row stores the id (order or reservation) the first call creates, so a crashed first call
still ends with an answer once recovery finishes that order."""
import asyncio
import hashlib
import json
import uuid

from fastapi.responses import Response

from app.engine.saga import TERMINAL, http_code

WAIT_SECONDS = 8  # then answer IN_PROGRESS and let the client retry; must stay below nginx read timeout
# a first call that created nothing in this long has died (a reservation commits in well under 1 s)
STALE_SECONDS = 10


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
        return await _run(pool, key, ref, work)

    for _ in range(int(WAIT_SECONDS * 10)):
        async with pool.connection() as conn:
            cur = await conn.execute(
                """SELECT k.endpoint, k.request_hash, k.status, k.response_code, k.response_body,
                          o.id, o.step, o.payment_status, o.amount_minor, o.allocation,
                          r.id, r.expires_at, k.created_at < now() - %s * interval '1 second'
                     FROM idempotency_keys k LEFT JOIN orders o ON o.id = k.order_id
                     LEFT JOIN reservations r ON r.id = k.order_id
                    WHERE k.key = %s""", (STALE_SECONDS, key))
            row = await cur.fetchone()
        if row is None:  # first call failed before creating anything and freed the key
            return await idempotent(pool, key, endpoint, body, work)
        ep, rh, status, code, text, oid, step, pay, amount, alloc, rid, expires, stale = row
        if (ep, rh) != (endpoint, h):
            return _resp(422, json.dumps({"error": "IDEMPOTENCY_KEY_REUSED"}))
        if status == "DONE":
            return _resp(code, text)
        if oid and step in TERMINAL:  # first call died; recovery finished the order
            return await _finish(pool, key, http_code(step), {
                "order_id": str(oid), "status": step, "payment_status": pay,
                "amount_minor": amount, "allocation": alloc})
        if rid:  # first call died after its reservation committed: rebuild the answer from it
            return await _finish(pool, key, 201, await _reservation_body(pool, rid, expires))
        if not oid and stale and (new := await _take_over(pool, key)):
            return await _run(pool, key, new, work)  # first call died before creating anything
        await asyncio.sleep(0.1)
    return _resp(202, json.dumps({"order_id": str(oid) if oid else None, "status": "IN_PROGRESS"}))


async def _run(pool, key, ref, work):
    try:
        code, out = await work(ref)
    except Exception:
        async with pool.connection() as conn:  # nothing durable was created: free the key for a retry
            await conn.execute(
                """DELETE FROM idempotency_keys k WHERE key = %s AND status = 'IN_PROGRESS'
                     AND NOT EXISTS (SELECT 1 FROM orders WHERE id = k.order_id)""", (key,))
        raise
    return await _finish(pool, key, code, out)


async def _take_over(pool, key):
    """Claim a key whose first call died before creating an order or reservation. Only one retry
    wins (the UPDATE re-checks everything); it gets a fresh id and redoes the work."""
    new = uuid.uuid4()
    async with pool.connection() as conn:
        cur = await conn.execute(
            """UPDATE idempotency_keys k SET order_id = %s, created_at = now()
                WHERE key = %s AND status = 'IN_PROGRESS'
                  AND created_at < now() - %s * interval '1 second'
                  AND NOT EXISTS (SELECT 1 FROM orders WHERE id = k.order_id)
                  AND NOT EXISTS (SELECT 1 FROM reservations WHERE id = k.order_id)
               RETURNING key""", (new, key, STALE_SECONDS))
        return new if await cur.fetchone() else None


async def _reservation_body(pool, rid, expires):
    async with pool.connection() as conn:
        cur = await conn.execute(
            "SELECT node_id, sku, sum(qty) FROM reservation_lines WHERE reservation_id = %s "
            "GROUP BY 1, 2 ORDER BY 1, 2", (rid,))
        plan = {}
        for node, sku, qty in await cur.fetchall():
            plan.setdefault(node, {})[sku] = int(qty)
    return {"reservation_id": str(rid), "expires_at": expires.isoformat(), "plan": plan}
