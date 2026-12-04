import uuid

from fastapi import APIRouter, Header, HTTPException, Request
from pydantic import BaseModel, Field, model_validator

from app.api.reservations import Customer, Line
from app.engine.saga import http_code
from app.idempotency import idempotent
from app.saga import ReservationExpired, advance, get_order, start
from app.store.db import OutOfStock, reserve

router = APIRouter()


class CheckoutBody(BaseModel):
    """Either an existing reservation, or a cart (reserve + checkout in one call)."""
    reservation_id: uuid.UUID | None = None
    customer: Customer | None = None
    lines: list[Line] | None = Field(None, min_length=1, max_length=50)

    @model_validator(mode="after")
    def one_style(self):
        if (self.reservation_id is None) == (self.customer is None or self.lines is None):
            raise ValueError("give reservation_id, or customer + lines")
        return self


@router.post("/checkout")
async def checkout(body: CheckoutBody, request: Request,
                   idempotency_key: str = Header(min_length=1, max_length=200)):
    pool, provider = request.app.state.pool, request.app.state.provider

    async def work(oid):
        try:
            rid = body.reservation_id or (await reserve(
                pool, body.customer.lat, body.customer.lon,
                [l.model_dump() for l in body.lines]))["reservation_id"]
            order = await advance(pool, provider, await start(pool, rid, oid))
        except OutOfStock:
            return 409, {"error": "OUT_OF_STOCK"}
        except ReservationExpired:
            return 409, {"error": "RESERVATION_EXPIRED"}
        return http_code(order["status"]), order
    return await idempotent(pool, idempotency_key, "checkout", body.model_dump(mode="json"), work)


@router.get("/orders/{order_id}")
async def order(order_id: uuid.UUID, request: Request):
    o = await get_order(request.app.state.pool, order_id)
    if not o:
        raise HTTPException(404)
    return o


@router.get("/orders/{order_id}/allocation/explain")
async def explain_allocation(order_id: uuid.UUID, request: Request):
    async with request.app.state.pool.connection() as conn:
        cur = await conn.execute("SELECT explanation FROM orders WHERE id = %s", (order_id,))
        row = await cur.fetchone()
    if not row:
        raise HTTPException(404)
    if row[0] is None:
        raise HTTPException(409, "order not allocated yet")
    return {"order_id": str(order_id), **row[0]}
