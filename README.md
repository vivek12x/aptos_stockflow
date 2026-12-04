# Omnichannel Inventory Reservation and Allocation

Reserves, pays for and allocates flash-sale orders across 5 warehouses and 200 stores, on two
stateless replicas behind nginx, with zero oversell and recovery from `kill -9` at any moment.
Design reasoning: [`docs/design.md`](docs/design.md).

## Run it

Requirements: Docker (Docker Desktop, OrbStack or Colima) and Python 3.12+ for the harness.

```bash
docker compose up -d --build          # postgres, mock-payment, api-1, api-2, nginx on :8080
python3 -m venv .venv && .venv/bin/pip install -r requirements.txt -r requirements-harness.txt
./harness/chaos.sh                    # full Definition of Done run, about 6 minutes
```

`chaos.sh` seeds data, fires 5,000 concurrent shoppers through nginx, `kill -9`s api-1 three
seconds in, checks invariants, replays 500 idempotency keys, restarts api-1, waits for reserved
stock to reach 0 within 6 minutes, audits the full stock ledger and prints the allocation report.

Unit and integration tests need a local Postgres with a database named `aptos_test`:

```bash
createdb aptos_test && .venv/bin/python -m pytest -q
```

Benchmarks: `python -m harness.alloc_bench` (greedy vs optimiser) and
`python -m harness.hotsku_bench` (needs local Postgres; writes `docs/charts/hotsku.png`).

## API

| Method | Path | Notes |
|---|---|---|
| POST | `/reservations` | `Idempotency-Key` required. 201 / 409 OUT_OF_STOCK / 422 key reused |
| POST | `/checkout` | `{reservation_id}` or `{customer, lines}`. 201 CONFIRMED, 402 PAYMENT_DECLINED, 202 PAYMENT_UNKNOWN (poll the order), 409 OUT_OF_STOCK / RESERVATION_EXPIRED |
| GET | `/orders/{id}` | saga step, payment status, allocation |
| GET | `/orders/{id}/allocation/explain` | why these nodes: greedy baseline, rejected nodes, counterfactual |
| GET | `/stock/{sku}` | per node: available, reserved, sold, safety, shard count |
| POST | `/admin/skus/{sku}/shards` | `{count}`: split a hot SKU's stock over N shard rows |
| GET | `/health`, `/metrics` | DB reachable; counters by saga step, reservation status, stock move |

## Results (last run)

| Check | Result |
|---|---|
| 5,000 concurrent shoppers, api-1 killed mid-run | every invariant PASS, no 5xx |
| 500 replayed idempotency keys | 500 byte-identical, 0 new orders |
| Reserved stock after kill | 0 within 6 minutes |
| Ledger audit | full history replayed, never negative, safety shard never touched |
| Split-shipment rate, 2,000 random carts | greedy 96.7% → optimiser 11.6% |
| Split-shipment rate, live sale | greedy 32.6% → ours 23.4% (31 orders upgraded at checkout) |
| Hot SKU, 1 → 16 shards | 878 → 4,981 reservations/s (5.7x), p95 751 → 122 ms |

![hot SKU benchmark](docs/charts/hotsku.png)

## Layout

```
app/engine/    pure logic: optimizer (k-subset search, greedy, explain), saga states, shard choice
app/store/     schema.sql (invariant as CHECK constraints), db.py (every stock move conditional + ledgered)
app/saga.py    checkout saga runner, compensations, re-plan at checkout
app/workers/   sweeper (expiry, SKIP LOCKED), recovery (leases)
app/api/       FastAPI routes; app/idempotency.py
harness/       generator, mock_payment, load, chaos, replay, invariant/history checks, benchmarks
tests/         race, expiry, saga outcomes, crash at every step, idempotency, Level 3
```

## Known limits

- One flat unit price (`PRICE_MINOR`); no per-SKU price table.
- Exact allocation only within the top 20 candidate nodes and up to 4 shipments; otherwise a greedy
  cover, flagged `optimal: false`.
- Straight-line distance; no road distance or carrier cost.
- Unresolved `PAYMENT_UNKNOWN` is retried every ~15 s (lease length), not with exponential backoff.
- A reservation call whose replica dies mid-request leaves its key `IN_PROGRESS`; the client must
  use a new key (the reservation transaction rolled back, so no stock leaks).
- Hot SKUs are sharded by an admin call; no automatic detection.
- Admin routes have no auth. Postgres is a single instance.

## Next week

Per-SKU prices, exponential backoff with alerting on long-unknown payments, automatic hot-SKU
detection from lock-wait metrics, road-distance costs, auth on admin routes, Postgres HA.
