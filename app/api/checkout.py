import uuid

from fastapi import APIRouter, Header, HTTPException, Request
from fastapi.responses import JSONResponse
from pydantic import BaseModel, Field, model_validator

from app.api.reservations import Customer, Line
from app.engine.saga import http_code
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
    # shortcut: key required but not yet deduplicated; Phase 4 adds the idempotency table
    pool, provider = request.app.state.pool, request.app.state.provider
    try:
        rid = body.reservation_id or (await reserve(
            pool, body.customer.lat, body.customer.lon,
            [l.model_dump() for l in body.lines]))["reservation_id"]
        order = await advance(pool, provider, await start(pool, rid))
    except OutOfStock:
        return JSONResponse({"error": "OUT_OF_STOCK"}, status_code=409)
    except ReservationExpired:
        return JSONResponse({"error": "RESERVATION_EXPIRED"}, status_code=409)
    return JSONResponse(order, status_code=http_code(order["status"]))


@router.get("/orders/{order_id}")
async def order(order_id: uuid.UUID, request: Request):
    o = await get_order(request.app.state.pool, order_id)
    if not o:
        raise HTTPException(404)
    return o
