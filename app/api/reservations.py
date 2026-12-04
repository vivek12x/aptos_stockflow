from fastapi import APIRouter, Header, Request
from fastapi.responses import JSONResponse
from pydantic import BaseModel, Field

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
    # shortcut: key required but not yet deduplicated; Phase 4 adds the idempotency table
    try:
        return await reserve(request.app.state.pool, body.customer.lat, body.customer.lon,
                             [l.model_dump() for l in body.lines])
    except OutOfStock:
        return JSONResponse({"error": "OUT_OF_STOCK"}, status_code=409)
