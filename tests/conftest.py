import asyncio
import os

import psycopg
import pytest

from app.store.db import SCHEMA

TEST_URL = os.environ.get("TEST_DATABASE_URL", "postgresql:///aptos_test")
TABLES = "schema_meta, heartbeats, stock_ledger, idempotency_keys, orders, reservation_lines, reservations, stock_shards, nodes"


@pytest.fixture
def db():
    """Fresh schema. seed(node_id, lat, lon, {sku: (sellable, safety)})."""
    with psycopg.connect(TEST_URL, autocommit=True) as c:
        c.execute(f"DROP TABLE IF EXISTS {TABLES} CASCADE")
        c.execute(SCHEMA)

    def seed(node, lat, lon, skus):
        with psycopg.connect(TEST_URL, autocommit=True) as c:
            c.execute("INSERT INTO nodes VALUES (%s,'warehouse',%s,%s) ON CONFLICT DO NOTHING",
                      (node, lat, lon))
            for sku, (sellable, safety) in skus.items():
                for shard, qty in ((0, safety), (1, sellable)):
                    c.execute("INSERT INTO stock_shards VALUES (%s,%s,%s,%s,%s,0,0)",
                              (sku, node, shard, qty, qty))
    return seed


def stock(sku, node, shard=1):
    with psycopg.connect(TEST_URL) as c:
        return c.execute("SELECT available, reserved, sold FROM stock_shards "
                         "WHERE sku=%s AND node_id=%s AND shard_no=%s", (sku, node, shard)).fetchone()


def run(coro):
    return asyncio.run(coro)
