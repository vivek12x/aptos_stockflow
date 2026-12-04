from fastapi import APIRouter, Header, Request
from pydantic import BaseModel, Field

from app.idempotency import idempotent
from app.store.db import OutOfStock, reserve

router = APIRouter()


class Customer(BaseModel):
    lat: float = Field(ge=-90, le=90)
    lon: float = Field(ge=-180, le=180)


class Line(BaseModel):
    sku: str = Field(min_length=1)
    qty: int = Field(gt=0, le=100)


class ReserveBody(BaseModel):
    customer: Customer
    lines: list[Line] = Field(min_length=1, max_length=50)


@router.post("/reservations", status_code=201)
async def create_reservation(body: ReserveBody, request: Request,
                             idempotency_key: str = Header(min_length=1, max_length=200)):
    async def work(ref):
        try:
            return 201, await reserve(request.app.state.pool, body.customer.lat, body.customer.lon,
                                      [l.model_dump() for l in body.lines], res_id=ref)
        except OutOfStock:
            return 409, {"error": "OUT_OF_STOCK"}
    return await idempotent(request.app.state.pool, idempotency_key, "reservations",
                            body.model_dump(mode="json"), work)
