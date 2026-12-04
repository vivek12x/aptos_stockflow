-- Nodes: 5 warehouses + 200 stores
CREATE TABLE IF NOT EXISTS nodes (
  id   TEXT PRIMARY KEY,
  kind TEXT NOT NULL CHECK (kind IN ('warehouse','store')),
  lat  DOUBLE PRECISION NOT NULL,
  lon  DOUBLE PRECISION NOT NULL
);

-- shard 0 = safety stock, never touched by online code; shards >= 1 are sellable
CREATE TABLE IF NOT EXISTS stock_shards (
  sku       TEXT NOT NULL,
  node_id   TEXT NOT NULL REFERENCES nodes(id),
  shard_no  INT  NOT NULL CHECK (shard_no >= 0),
  initial   INT  NOT NULL,
  available INT  NOT NULL CHECK (available >= 0),
  reserved  INT  NOT NULL CHECK (reserved  >= 0),
  sold      INT  NOT NULL CHECK (sold      >= 0),
  PRIMARY KEY (sku, node_id, shard_no),
  CHECK (available + reserved + sold = initial)
);

CREATE TABLE IF NOT EXISTS reservations (
  id           UUID PRIMARY KEY,
  status       TEXT NOT NULL CHECK (status IN ('HELD','CHECKOUT','COMMITTED','RELEASED','EXPIRED')),
  customer_lat DOUBLE PRECISION,
  customer_lon DOUBLE PRECISION,
  expires_at   TIMESTAMPTZ NOT NULL,
  created_at   TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS reservations_held_expiry ON reservations (expires_at) WHERE status = 'HELD';

CREATE TABLE IF NOT EXISTS reservation_lines (
  reservation_id UUID NOT NULL REFERENCES reservations(id),
  sku      TEXT NOT NULL,
  node_id  TEXT NOT NULL,
  shard_no INT  NOT NULL CHECK (shard_no >= 1),
  qty      INT  NOT NULL CHECK (qty > 0)
);
CREATE INDEX IF NOT EXISTS reservation_lines_res ON reservation_lines (reservation_id);

CREATE TABLE IF NOT EXISTS orders (
  id             UUID PRIMARY KEY,
  reservation_id UUID REFERENCES reservations(id),
  step           TEXT NOT NULL,
  amount_minor   BIGINT NOT NULL,
  payment_status TEXT,
  lease_owner    TEXT,
  lease_until    TIMESTAMPTZ,
  allocation     JSONB,
  explanation    JSONB,
  updated_at     TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS orders_open_lease ON orders (lease_until)
  WHERE step NOT IN ('CONFIRMED','PAYMENT_DECLINED','FAILED');

CREATE TABLE IF NOT EXISTS idempotency_keys (
  key           TEXT PRIMARY KEY,
  endpoint      TEXT NOT NULL,
  request_hash  TEXT NOT NULL,
  status        TEXT NOT NULL CHECK (status IN ('IN_PROGRESS','DONE')),
  order_id      UUID,
  response_code INT,
  response_body TEXT,                -- exact bytes, so replays are byte-identical
  created_at    TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Append-only: one row per stock movement, written in the same transaction
CREATE TABLE IF NOT EXISTS stock_ledger (
  seq         BIGSERIAL PRIMARY KEY,
  sku         TEXT NOT NULL,
  node_id     TEXT NOT NULL,
  shard_no    INT  NOT NULL,
  d_available INT  NOT NULL,
  d_reserved  INT  NOT NULL,
  d_sold      INT  NOT NULL,
  cause       TEXT NOT NULL CHECK (cause IN ('reserve','release','expire','commit','swap')),
  ref_id      UUID,
  at          TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- added after Phase 7: retry count for payment checks (growing backoff)
ALTER TABLE orders ADD COLUMN IF NOT EXISTS attempts INT NOT NULL DEFAULT 0;
CREATE INDEX IF NOT EXISTS stock_ledger_recent ON stock_ledger (at, cause);

-- added after Phase 7: one row per app server, refreshed every second (dashboard liveness)
CREATE TABLE IF NOT EXISTS heartbeats (
  replica TEXT PRIMARY KEY,
  seen_at TIMESTAMPTZ NOT NULL
);

-- Bump SCHEMA_VERSION in db.py when this file changes. Booting servers skip DDL when it matches,
-- because even "IF NOT EXISTS" DDL takes table locks that deadlocked live checkouts on restart.
CREATE TABLE IF NOT EXISTS schema_meta (version INT NOT NULL);
