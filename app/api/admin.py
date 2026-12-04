from fastapi import APIRouter, Header, Request
from pydantic import BaseModel, Field

from app.idempotency import idempotent
from app.store.db import reshard

router = APIRouter()


class Shards(BaseModel):
    count: int = Field(ge=1, le=64)


@router.post("/admin/skus/{sku}/shards")
async def set_shards(sku: str, body: Shards, request: Request,
                     idempotency_key: str = Header(min_length=1, max_length=200)):
    # shortcut: no auth on admin routes; put them behind an internal network or a token before prod
    async def work(_):
        return 200, await reshard(request.app.state.pool, sku, body.count)
    return await idempotent(request.app.state.pool, idempotency_key, f"shards:{sku}",
                            body.model_dump(), work)


@router.get("/stock/{sku}")
async def stock(sku: str, request: Request):
    async with request.app.state.pool.connection() as conn:
        cur = await conn.execute(
            """SELECT node_id, sum(available) FILTER (WHERE shard_no >= 1), sum(reserved), sum(sold),
                      sum(initial) FILTER (WHERE shard_no = 0), count(*) FILTER (WHERE shard_no >= 1)
                 FROM stock_shards WHERE sku = %s GROUP BY node_id ORDER BY node_id""", (sku,))
        return [{"node": n, "available": a, "reserved": r, "sold": s, "safety": f, "shards": c}
                for n, a, r, s, f, c in await cur.fetchall()]
