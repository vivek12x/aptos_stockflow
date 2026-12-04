"""Checkout saga runner. Each step is saved (guarded by the current step) BEFORE its side effect,
so any replica can resume any order from its saved step."""
import json
import os
import socket
import uuid

from app.engine.saga import (ALLOCATED, CONFIRMED, FAILED, PAID, PAYMENT_DECLINED,
                             PAYMENT_PENDING, PAYMENT_UNKNOWN, RESERVATION_CONFIRMED, TERMINAL)
from app.payments import PaymentUnknown, ProviderDown
from app.engine.optimizer import explain, optimise
from app.store.db import move, release_lines, snapshot, take

REPLICA = os.environ.get("REPLICA_ID", socket.gethostname())
LEASE = "15 seconds"
# shortcut: one flat unit price; add a prices table if per-SKU amounts are needed
PRICE_MINOR = int(os.environ.get("PRICE_MINOR", "100000"))


class ReservationExpired(Exception):
    pass


async def _step(cur, oid, frm, to, **fields):
    """Guarded transition; also renews our lease. False = someone already moved it."""
    sets = "".join(f", {k} = %({k})s" for k in fields)
    await cur.execute(
        f"""UPDATE orders SET step = %(to)s, updated_at = now(),
                   lease_owner = %(me)s, lease_until = now() + interval '{LEASE}'{sets}
             WHERE id = %(oid)s AND step = %(frm)s""",
        {"to": to, "frm": frm, "oid": oid, "me": REPLICA,
         **{k: json.dumps(v) if isinstance(v, dict) else v for k, v in fields.items()}})
    return cur.rowcount == 1


async def start(pool, reservation_id, oid=None):
    """HELD → CHECKOUT (the sweeper can no longer expire it) and create the order, in one tx."""
    oid = oid or uuid.uuid4()
    async with pool.connection() as conn, conn.transaction():
        cur = conn.cursor()
        await cur.execute(
            """UPDATE reservations SET status = 'CHECKOUT'
                WHERE id = %s AND status = 'HELD' AND expires_at > now()""", (reservation_id,))
        if cur.rowcount != 1:
            raise ReservationExpired()
        await cur.execute("SELECT coalesce(sum(qty), 0) FROM reservation_lines WHERE reservation_id = %s",
                          (reservation_id,))
        amount = (await cur.fetchone())[0] * PRICE_MINOR
        await cur.execute(
            """INSERT INTO orders (id, reservation_id, step, amount_minor, payment_status, lease_owner, lease_until)
               VALUES (%s, %s, %s, %s, 'NONE', %s, now() + interval '15 seconds')""",
            (oid, reservation_id, RESERVATION_CONFIRMED, amount, REPLICA))
    return oid


async def _release(pool, oid, frm, to, payment_status):
    """Compensation: give the held stock back and close the order, in one tx."""
    async with pool.connection() as conn, conn.transaction():
        cur = conn.cursor()
        if not await _step(cur, oid, frm, to, payment_status=payment_status):
            return False
        await cur.execute("SELECT reservation_id FROM orders WHERE id = %s", (oid,))
        rid = (await cur.fetchone())[0]
        await release_lines(cur, [rid], "release")
        await cur.execute("UPDATE reservations SET status = 'RELEASED' WHERE id = %s", (rid,))
    return True


class _SwapFailed(Exception):
    pass


async def _apply(cur, oid, lines, target):
    """Turn held stock into sold stock for `target` {node: {sku: qty}}, in (sku, node) lock order.
    Held units the target doesn't use go back to available; units it needs beyond what we hold
    are taken from free stock with conditional updates (raises _SwapFailed if they're gone)."""
    held = {}
    for _, sku, node, shard, qty, *_ in lines:
        held.setdefault((sku, node), []).append((shard, qty))
    keys = set(held) | {(s, n) for n, ls in target.items() for s in ls}
    for sku, node in sorted(keys):
        need = target.get(node, {}).get(sku, 0)
        for shard, qty in held.get((sku, node), []):
            use = min(qty, need)
            need -= use
            if use and not await move(cur, sku, node, shard, 0, -use, use, "commit", oid):
                raise RuntimeError("held stock missing")
            if qty - use and not await move(cur, sku, node, shard, qty - use, use - qty, 0, "swap", oid):
                raise RuntimeError("held stock missing")
        if need and await take(cur, sku, node, need, oid, "sold", "swap") is None:
            raise _SwapFailed()


async def _allocate(pool, provider, oid):
    """Re-plan with (stock we hold + stock free now); swap only if strictly better (PLAN §12.5).
    Then reserved → sold, and store the explanation as the decision was made."""
    async with pool.connection() as conn:
        cur = await conn.execute(
            """SELECT l.reservation_id, l.sku, l.node_id, l.shard_no, l.qty, r.customer_lat, r.customer_lon
                 FROM orders o JOIN reservation_lines l ON l.reservation_id = o.reservation_id
                 JOIN reservations r ON r.id = o.reservation_id
                WHERE o.id = %s""", (oid,))
        lines = await cur.fetchall()
        mine, demand = {}, {}
        for _, sku, node, _, qty, *_ in lines:
            mine.setdefault(node, {})[sku] = mine.get(node, {}).get(sku, 0) + qty
            demand[sku] = demand.get(sku, 0) + qty
        lat, lon = lines[0][5], lines[0][6]
        stock, dist, safety = await snapshot(conn, lat, lon, demand, mine)
        best = optimise(demand, stock, dist)
        held_plan = {"nodes": sorted(mine), "assign": mine, "shipments": len(mine),
                     "distance_km": sum(dist[n] for n in mine), "search": best["search"]}
        better = (best["shipments"], best["distance_km"]) < (held_plan["shipments"], held_plan["distance_km"])
        held_plan["optimal"] = best["optimal"] and not better

        for plan, replanned in ([(best, True)] if better else []) + [(held_plan, False)]:
            alloc = {n: [{"sku": s, "qty": q} for s, q in sorted(ls.items())]
                     for n, ls in sorted(plan["assign"].items())}
            why = {**explain(demand, stock, dist, safety, plan), "replanned_at_checkout": replanned}
            try:
                async with conn.transaction():
                    cur = conn.cursor()
                    await _apply(cur, oid, lines, plan["assign"])
                    if not await _step(cur, oid, PAID, ALLOCATED, allocation=alloc, explanation=why):
                        raise _Moved()
                    await cur.execute("UPDATE reservations SET status = 'COMMITTED' WHERE id = %s",
                                      (lines[0][0],))
                return
            except _SwapFailed:
                continue  # better stock vanished: keep the plan we hold
            except _Moved:
                return
            except RuntimeError:
                break
    # refund only if we won PAID -> FAILED: another replica may already have confirmed this order
    # shortcut: a crash between this commit and the refund leaves a charged FAILED order; add a refund retry worker if seen
    if await _release(pool, oid, PAID, FAILED, "REFUNDED"):
        await provider.refund(str(oid))


class _Moved(Exception):
    pass


async def get_order(pool, oid):
    async with pool.connection() as conn:
        cur = await conn.execute(
            "SELECT id, step, payment_status, amount_minor, allocation FROM orders WHERE id = %s", (oid,))
        row = await cur.fetchone()
    return row and {"order_id": str(row[0]), "status": row[1], "payment_status": row[2],
                    "amount_minor": row[3], "allocation": row[4]}


async def advance(pool, provider, oid):
    """Drive the order forward from its saved step. Stops at a terminal step, or at PAYMENT_UNKNOWN
    (client gets 202; recovery resolves it). Only RESERVATION_CONFIRMED charges: from PAYMENT_PENDING
    the call may already have reached the provider, so we query instead of re-charging."""
    while True:
        order = await get_order(pool, oid)
        step = order["status"]
        if step in TERMINAL:
            return order

        if step == RESERVATION_CONFIRMED:
            async with pool.connection() as conn:
                if not await _step(conn.cursor(), oid, RESERVATION_CONFIRMED, PAYMENT_PENDING):
                    continue
            try:
                result = await provider.charge(str(oid), order["amount_minor"])
            except PaymentUnknown:
                result = None
            async with pool.connection() as conn:
                cur = conn.cursor()
                if result == "CHARGED":
                    await _step(cur, oid, PAYMENT_PENDING, PAID, payment_status="CHARGED")
                elif result is None:
                    await _step(cur, oid, PAYMENT_PENDING, PAYMENT_UNKNOWN, payment_status="UNKNOWN")
            if result is None:  # outside the block, so the step is committed first
                return await get_order(pool, oid)
            if result == "DECLINED":
                await _release(pool, oid, PAYMENT_PENDING, PAYMENT_DECLINED, "DECLINED")

        elif step in (PAYMENT_PENDING, PAYMENT_UNKNOWN):
            try:
                status = await provider.status(str(oid))
            except ProviderDown:
                return order  # stock stays pinned; recovery retries later
            if status == "CHARGED":
                async with pool.connection() as conn:
                    await _step(conn.cursor(), oid, step, PAID, payment_status="CHARGED")
            else:
                await _release(pool, oid, step, FAILED, "NONE")

        elif step == PAID:
            await _allocate(pool, provider, oid)

        elif step == ALLOCATED:
            async with pool.connection() as conn:
                await _step(conn.cursor(), oid, ALLOCATED, CONFIRMED)
