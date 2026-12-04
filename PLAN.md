# P1 Implementation Plan: Omnichannel Inventory Reservation and Allocation

Target: **Level 1 + Level 2 + Level 3**, plus a novelty layer that most entries will not have.
Every section ends with **"Explain it yourself"**: the 2 or 3 sentences you should be able to say to the panel without notes.

---

## Table of contents

1. The problem in plain words
2. What we deliver (level by level)
3. Key decisions, made before coding
4. Architecture
5. Data model
6. Reservation flow
7. Expiry without any API call
8. Checkout saga
9. Payment "unknown"
10. Crash recovery after kill -9
11. Idempotency
12. Allocation optimiser
13. Level 3a: Hot-SKU sharded counters
14. Level 3b: Allocation explanation API
15. Novelty layer
16. API reference
17. Harness and tests (proof for every Definition of Done item)
18. Repo layout
19. Build phases and commit plan
20. Left out on purpose
21. Risks
22. Panel Q&A prep
23. Glossary

---

## 1. The problem in plain words

A fashion retailer ran a 10 minute flash sale on 50 scarce SKUs and:

1. **Oversold 1,800 units** → two shoppers got the same last unit.
2. **Split orders into 3 to 4 shipments** → the system picked the nearest node per line, not the best set of nodes.
3. **Locked stock for hours** → abandoned carts never released their holds.

We own the engine that **reserves, pays for, and allocates** every order, across **two replicas**, where either replica can be killed with `kill -9` at any moment.

**The four hard problems hidden inside:**

| # | Hard problem | Our one-line answer |
|---|---|---|
| 1 | Zero oversell without a global lock | Conditional row updates in Postgres, one row per SKU per node (or per shard) |
| 2 | Payment timeout is neither success nor failure | An explicit `PAYMENT_UNKNOWN` state, resolved by asking the provider |
| 3 | Allocation is set cover; greedy splits shipments | Exact search by shipment count with a stated bound |
| 4 | Recovering a saga after a crash | Every step saved before acting, leases, and a recovery worker on every replica |

> **Explain it yourself:** "The task looks like a checkout API, but the real work is four problems: no oversell under concurrency, a payment state that is unknown, an optimisation problem in allocation, and crash recovery. I designed for those four first."

---

## 2. What we deliver (level by level)

| Level | Requirement | How we meet it | Section |
|---|---|---|---|
| L1 | Reserve with expiry, zero oversell on two replicas | Conditional updates + sweeper with `SKIP LOCKED` | 6, 7 |
| L1 | Checkout saga with undo on decline | Persisted state machine with compensations | 8 |
| L1 | Idempotency keys on every write | `idempotency_keys` table, wait-for-first-call | 11 |
| L2 | Correct payment "unknown" handling | `PAYMENT_UNKNOWN` + provider query | 9 |
| L2 | Allocation beats greedy | Exact k-node search, benchmark table | 12 |
| L2 | Recovers after kill -9, no leaked reservations | Leases + recovery worker + crash-point tests | 10 |
| L3 | Hot-SKU handling with measured throughput gain | Sharded stock counters + benchmark chart | 13 |
| L3 | Allocation explanation API ("why this node") | Stored explanation with counterfactuals | 14 |

---

## 3. Key decisions, made before coding

These go in the design doc's **Assumptions** section. The spec leaves them open, so we decide on purpose.

| Question | Decision | Reason |
|---|---|---|
| Where is stock reserved? | At **specific nodes**, chosen by the optimiser at reservation time | The harness checks `sold + reserved + available = initial` **per SKU and node** |
| Safety stock | Stored in a separate **safety shard (shard 0)** that online orders can never touch | Safety is enforced by structure, not by remembering a WHERE clause |
| What is one shipment? | One node = one shipment | "Fewest shipments" becomes "fewest nodes" |
| Distance | Straight-line km from node to customer location in the request | Deterministic and simple; road distance left out |
| Money | Integer minor units (paise / cents) | No floating point errors |
| Hold duration | 5 minutes, configurable | Spec |
| Two checkout styles | `POST /checkout` with a `reservation_id`, **or** with cart lines directly (reserve + checkout in one call) | The "last-unit race" example checks out without a prior reservation |

**The tension we name up front:** reserving at a node early can lock in a worse plan; choosing nodes late risks stock vanishing. We do both: **reserve early, re-plan at checkout**, and swap only if strictly better (Section 12.5).

> **Explain it yourself:** "I reserve at node level because the invariant is per node. To avoid being stuck with an early choice, checkout re-runs the optimiser with my own reserved stock plus whatever is free now, and swaps only if the new plan is strictly better."

---

## 4. Architecture

```
                   ┌───────────┐
   client ───────► │   nginx   │  round-robin load balancer
                   └─────┬─────┘
            ┌────────────┴────────────┐
      ┌─────▼─────┐             ┌─────▼─────┐
      │  api-1    │             │  api-2    │
      │ ───────── │             │ ───────── │
      │ HTTP API  │             │ HTTP API  │
      │ sweeper   │             │ sweeper   │
      │ recovery  │             │ recovery  │
      └─────┬─────┘             └─────┬─────┘
            └────────────┬────────────┘
                   ┌─────▼─────┐          ┌────────────────────────┐
                   │ Postgres  │          │ mock-payment (harness) │
                   │ (single   │          │ 15% decline            │
                   │  source   │          │ 5% timeout, unknown    │
                   │  of truth)│          │ queryable + refunds    │
                   └───────────┘          └────────────────────────┘
```

**Components**

| Component | Job | Why it exists |
|---|---|---|
| nginx | Spreads requests across replicas | Proves two replicas work together |
| api-1 / api-2 | Identical, stateless. Each runs the API, an expiry sweeper and a recovery worker | Any replica can die; the other carries on |
| Postgres | All state: stock, reservations, orders, idempotency, ledger | One source of truth with transactions and row locks |
| mock-payment | Fake provider with declines, timeouts and a status query | Lets us test the "unknown" path honestly |

**Why no Redis or Kafka:** every hard guarantee here (no oversell, no double release, durable saga state) needs transactions. Postgres gives them in one place. Adding Redis would create two sources of truth that can disagree after a crash.

**Stack:** Python 3.12, FastAPI, psycopg 3 (async pool), Postgres 16, nginx, pytest, httpx, matplotlib (harness charts).

> **Explain it yourself:** "Replicas hold no state. Everything lives in Postgres, so killing a replica loses nothing. Both replicas run the same background workers, and Postgres row locks with SKIP LOCKED make sure they never step on each other."

---

## 5. Data model

```sql
-- Nodes: 5 warehouses + 200 stores
CREATE TABLE nodes (
  id        TEXT PRIMARY KEY,          -- 'W1', 'S7'
  kind      TEXT NOT NULL,             -- 'warehouse' | 'store'
  lat       DOUBLE PRECISION NOT NULL,
  lon       DOUBLE PRECISION NOT NULL
);

-- Stock, split into shards. shard 0 = safety stock (never touched online).
-- Normal SKUs have shard 0 + 1 sellable shard. Hot SKUs have shard 0 + N sellable shards.
CREATE TABLE stock_shards (
  sku        TEXT NOT NULL,
  node_id    TEXT NOT NULL REFERENCES nodes(id),
  shard_no   INT  NOT NULL,
  initial    INT  NOT NULL,
  available  INT  NOT NULL CHECK (available >= 0),
  reserved   INT  NOT NULL CHECK (reserved  >= 0),
  sold       INT  NOT NULL CHECK (sold      >= 0),
  PRIMARY KEY (sku, node_id, shard_no),
  CHECK (available + reserved + sold = initial)   -- the invariant, enforced by the DB
);

CREATE TABLE reservations (
  id          UUID PRIMARY KEY,
  status      TEXT NOT NULL,        -- HELD | CHECKOUT | COMMITTED | RELEASED | EXPIRED
  customer_lat DOUBLE PRECISION, customer_lon DOUBLE PRECISION,
  expires_at  TIMESTAMPTZ NOT NULL,
  created_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX ON reservations (expires_at) WHERE status = 'HELD';

CREATE TABLE reservation_lines (
  reservation_id UUID REFERENCES reservations(id),
  sku TEXT, node_id TEXT, shard_no INT, qty INT CHECK (qty > 0)
);

-- One row per order = the saga's persisted state
CREATE TABLE orders (
  id              UUID PRIMARY KEY,
  reservation_id  UUID REFERENCES reservations(id),
  step            TEXT NOT NULL,     -- see state machine, Section 8
  amount_minor    BIGINT NOT NULL,
  payment_status  TEXT,              -- NONE | CHARGED | DECLINED | UNKNOWN | REFUNDED
  lease_owner     TEXT,
  lease_until     TIMESTAMPTZ,
  allocation      JSONB,             -- final plan
  explanation     JSONB,             -- Level 3b
  updated_at      TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX ON orders (lease_until) WHERE step NOT IN ('CONFIRMED','PAYMENT_DECLINED','FAILED');

CREATE TABLE idempotency_keys (
  key            TEXT PRIMARY KEY,
  endpoint       TEXT NOT NULL,
  request_hash   TEXT NOT NULL,
  status         TEXT NOT NULL,      -- IN_PROGRESS | DONE
  order_id       UUID,
  response_code  INT,
  response_body  JSONB,
  created_at     TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Append-only audit ledger: one row per stock movement, written in the same transaction
CREATE TABLE stock_ledger (
  seq        BIGSERIAL PRIMARY KEY,
  sku TEXT, node_id TEXT, shard_no INT,
  d_available INT, d_reserved INT, d_sold INT,
  cause      TEXT,                   -- reserve | release | expire | commit | swap
  ref_id     UUID,                   -- reservation or order id
  at         TIMESTAMPTZ NOT NULL DEFAULT now()
);
```

**Three things to notice**

1. **The invariant is a DB constraint.** Even if our code has a bug, Postgres rejects any write where `available + reserved + sold ≠ initial`.
2. **Safety stock is shard 0.** Online code only ever touches `shard_no >= 1`, so "no node falls below safety stock" holds by construction.
3. **Every stock movement is in the ledger.** The history checker (Section 15) replays it to prove the invariant held at every moment, not just at the end.

> **Explain it yourself:** "I let the database enforce the invariant with a CHECK constraint, I keep safety stock in its own shard that online code can't reach, and I log every stock movement in an append-only ledger so I can audit the full history."

---

## 6. Reservation flow

`POST /reservations` with `Idempotency-Key`, body `{customer: {lat, lon}, lines: [{sku, qty}]}`

**Steps**

1. **Read usable stock** for the cart's SKUs: sum of `available` over shards ≥ 1, per (sku, node).
2. **Run the optimiser** (Section 12) → a plan like `{W2: [A×1, B×1, C×1]}`.
3. **One transaction:**
   - For each (sku, node) in the plan, **sorted by (sku, node)** so two transactions can never deadlock:
     ```sql
     UPDATE stock_shards
        SET available = available - $qty, reserved = reserved + $qty
      WHERE sku = $sku AND node_id = $node AND shard_no = $shard
        AND available >= $qty
     RETURNING shard_no;
     ```
     (Shard choice is explained in Section 13. For normal SKUs there is only shard 1.)
   - **If any update touches 0 rows**, someone took the stock first → rollback, re-read stock, re-plan (max 3 tries) → else **409 OUT_OF_STOCK**.
   - Insert `reservations` (HELD, expires in 5 min), `reservation_lines`, and ledger rows.
4. Return **201** `{reservation_id, expires_at, plan}`.

**Simulate it: last-unit race**

SKU B has 1 unit at W1. Shopper 1 hits api-1, shopper 2 hits api-2, same millisecond.

```
api-1: UPDATE ... WHERE available >= 1   → gets the row lock first, available 1 → 0, 1 row  ✅ 201
api-2: UPDATE ... WHERE available >= 1   → waits for lock, re-checks: available 0, 0 rows ❌ 409
Result: sold + reserved = 1, never 2.
```

**Why there is no global lock:** each UPDATE locks only its own row (one SKU at one node, one shard). Shoppers buying different SKUs, or the same SKU at different nodes, never wait on each other.

> **Explain it yourself:** "The check and the decrement are one atomic SQL statement, so 'check then act' races can't happen. Locks are per row, so there is no global lock. If I lose the race I re-plan with fresh stock, and only then return 409."

---

## 7. Expiry without any API call

Each replica runs a **sweeper loop every 1 second**:

```sql
BEGIN;
SELECT id FROM reservations
 WHERE status = 'HELD' AND expires_at < now()
 ORDER BY expires_at
 LIMIT 100
 FOR UPDATE SKIP LOCKED;
-- for each: move its lines' qty from reserved back to available (same shard),
-- write ledger rows, set status = 'EXPIRED'
COMMIT;
```

- **`SKIP LOCKED`**: if api-1 is already releasing a reservation, api-2 skips it instead of waiting or releasing it twice.
- **Only `HELD` expires.** A reservation in checkout is `CHECKOUT` and is never swept (Section 8). This closes the "expired while paying" trap.

**Simulate it**

W1 has 10 units of A. A cart reserves 3 and the shopper leaves.

```
t = 0s     available 7, reserved 3
t = 300s   expires_at passes
t ≤ 301s   a sweeper picks it up → available 10, reserved 0, status EXPIRED
```

> **Explain it yourself:** "Expiry is a background job on every replica, not an API call. SKIP LOCKED lets both replicas sweep in parallel without double releases. And only HELD reservations can expire, so stock is never released while a payment is in flight."

---

## 8. Checkout saga

`POST /checkout` with `Idempotency-Key`, body `{reservation_id}` or `{customer, lines}` (reserve + checkout in one call).

**State machine** (each arrow = one saved state change, done **before** the side effect)

```
 STARTED
   │ confirm reservation (HELD → CHECKOUT)
   ▼
 RESERVATION_CONFIRMED
   │ save intent, then call provider
   ▼
 PAYMENT_PENDING ──────────── timeout / crash ───────► PAYMENT_UNKNOWN
   │            │                                         │ query provider
   │ charged    │ declined                       charged ◄┤├► not charged
   ▼            ▼                                         │
 PAID        PAYMENT_DECLINED  (release stock) ◄──────────┘ (release stock → FAILED)
   │ re-plan + commit reserved → sold
   ▼
 ALLOCATED
   │
   ▼
 CONFIRMED  (201)
```

**Each step and its undo**

| Step | Action | On failure, undo exactly what was done |
|---|---|---|
| 1. Confirm reservation | `UPDATE reservations SET status='CHECKOUT' WHERE id=$1 AND status='HELD' AND expires_at > now()` | 0 rows → reservation expired → 409, nothing to undo |
| 2. Payment intent | Save `PAYMENT_PENDING` **before** calling the provider | n/a |
| 3. Charge | `POST /charge {order_id, amount}` (order id = provider idempotency key) | **Declined** → release stock, `PAYMENT_DECLINED` (402) |
| 4. Allocate | Re-plan (Section 12.5), then `reserved → sold` on the chosen shards | Allocation can't normally fail (stock is held). If it does: **refund**, release, `FAILED` |
| 5. Confirm | `CONFIRMED`, reservation `COMMITTED` | n/a |

**Simulate it: payment declined**

```
W1: A available 10.  Cart reserves 2 → available 8, reserved 2.
Checkout → CHECKOUT → PAYMENT_PENDING → provider says DECLINED
Undo: reserved 2 → available  → available 10, reserved 0
Order state PAYMENT_DECLINED, no allocation. Stock back to its prior level. ✅
```

> **Explain it yourself:** "Checkout is a saga: a sequence of steps where each one is saved before it acts, and each has an undo. Because the state is in Postgres, any replica can pick up where another one died."

---

## 9. Payment "unknown"

A timeout means the provider **may or may not** have charged the card. Guessing either way is wrong:

- Guess "failed" and release stock → customer is charged but gets nothing, and the stock may be sold again.
- Guess "success" and ship → we ship goods that were never paid for.

**Our rule:** neither. The order goes to `PAYMENT_UNKNOWN`, the stock **stays pinned** (reservation is `CHECKOUT`, so the sweeper can't touch it), and the client gets **202 Accepted** with the order id to poll.

**Resolution (by the recovery worker, Section 10):**

```
GET /charges/{order_id}  on the provider
  → charged      → continue to ALLOCATED → CONFIRMED
  → not found    → release stock → FAILED
  → provider down → retry with exponential backoff, stock stays pinned
```

**Why we can safely ask:** we always charge with `order_id` as the provider's idempotency key, so "was order X charged?" has a definite answer, and a retry can never charge twice.

**Crash during the call itself:** the saved state is `PAYMENT_PENDING`. Recovery treats `PAYMENT_PENDING` with an expired lease **exactly like unknown**: query first, never blindly re-charge.

> **Explain it yourself:** "A timeout is a third outcome, so I model it as its own state. I keep the stock pinned and ask the provider, which works because every charge carries the order id as an idempotency key. A crash mid-call is treated the same way."

---

## 10. Crash recovery after kill -9

**What is persisted:** the `orders.step` column (where the saga is), the reservation status, and the ledger. Nothing important lives in memory.

**Who resumes:** whichever replica grabs the **lease** first.

- The replica running a saga sets `lease_owner = me, lease_until = now() + 15s` and renews it after each step.
- Every replica runs a **recovery loop every 2 seconds**:
  ```sql
  UPDATE orders
     SET lease_owner = $me, lease_until = now() + interval '15 seconds'
   WHERE id = (
     SELECT id FROM orders
      WHERE step NOT IN ('CONFIRMED','PAYMENT_DECLINED','FAILED')
        AND lease_until < now()
      ORDER BY updated_at
      LIMIT 1
      FOR UPDATE SKIP LOCKED)
  RETURNING id, step;
  ```
- It then runs the handler for that step: `RESERVATION_CONFIRMED` → charge, `PAYMENT_PENDING`/`PAYMENT_UNKNOWN` → query provider, `PAID` → allocate, and so on.

**Why repeating a step is safe:** every state change is guarded by the current state, e.g. `UPDATE orders SET step='ALLOCATED' WHERE id=$1 AND step='PAID'`. If the step already happened, the guard matches 0 rows and recovery moves on.

**Simulate it: crash mid-saga**

```
t = 0s    api-1 charges payment → saves PAID (lease until t=15s)
t = 0.1s  kill -9 api-1
t = 15s   lease expires
t ≤ 17s   api-2 recovery claims the order, sees PAID → allocates → CONFIRMED
          No stock stays reserved. Invariant holds. ✅
```

**The 6 minute check:** after the panel kills a replica, `HELD` reservations expire within 5 min (sweeper on the surviving replica), and `CHECKOUT` sagas finish within ~20 s via recovery. So reserved stock reaches 0 well inside 6 minutes.

> **Explain it yourself:** "Every replica can resume any saga. Leases decide who owns it right now; when the owner dies, its lease runs out and another replica takes over from the saved step. Steps are guarded by the current state, so running one twice does nothing."

---

## 11. Idempotency

Every write (`POST /reservations`, `POST /checkout`) needs an `Idempotency-Key` header.

**Flow**

```
1. INSERT INTO idempotency_keys (key, endpoint, request_hash, status, order_id)
   VALUES ($k, $ep, $hash, 'IN_PROGRESS', $new_order_id)
   ON CONFLICT (key) DO NOTHING;

2. Inserted?  → I am the first call. Do the work. At the end:
                UPDATE ... SET status='DONE', response_code, response_body.

3. Conflict?  → read the row:
     request_hash differs     → 422 (same key, different request)
     DONE                     → return stored code + body (identical response)
     IN_PROGRESS              → poll every 100 ms, up to 30 s, then return the stored result
```

**Crash case:** if the first call's replica dies, its key stays `IN_PROGRESS`. But the key is linked to the `order_id`, and that order is a saga that recovery will finish. The waiting retry sees the order reach a final state and returns the result built from it.

**Simulate it**

```
POST /checkout  Idempotency-Key: k-77   → starts work (order o-1)
POST /checkout  Idempotency-Key: k-77   (retry, 50 ms later) → IN_PROGRESS → waits
first call finishes → 201 {order_id: o-1}
retry returns          201 {order_id: o-1}    Only one order exists. ✅
```

> **Explain it yourself:** "The key is claimed with an insert, so only one call can own it. Retries either get the stored response or wait for it. Because the key points at an order, even a crash of the first call ends with the same answer once recovery finishes."

---

## 12. Allocation optimiser

### 12.1 The goal

Pick nodes so the order ships in the **fewest shipments first**, then the **shortest total distance**, using only stock above safety.

### 12.2 Why greedy is wrong

```
Order: 1×A, 1×B, 1×C
W1 (10 km): A, B      S7 (5 km): C      W2 (40 km): A, B, C

Greedy (nearest node per line): A→W1, B→W1, C→S7  = 2 shipments, 15 km  ❌
Optimal: everything from W2                        = 1 shipment,  40 km  ✅
```

Greedy optimises each line alone. The real problem is **set cover**: choose the smallest set of nodes that together cover every line. Set cover is NP-hard in general, so we need a bounded search.

### 12.3 Our algorithm: search by shipment count

```
1. Candidates = nodes with usable stock (shards ≥ 1) of at least one cart SKU.
2. Rank candidates by (units of demand they can cover DESC, distance ASC, node_id ASC).
3. Keep the top M = 20.  (If there are ≤ 20 candidates, the search is globally exact.)
4. For k = 1, 2, 3, 4:
       for every k-subset of candidates (in ranked order):
           skip if its distance sum ≥ best distance found at this k   ← pruning
           feasible? for every SKU: sum of usable stock in subset ≥ qty
           if feasible and shorter: best = subset
       if best found at this k: STOP   (fewer shipments always wins)
5. Assign quantities inside the chosen subset: each SKU takes from its nearest node first.
6. Nothing feasible within k ≤ 4: fall back to greedy cover and flag optimal = false.
```

**Why stopping at the first feasible k is correct:** at the minimal k, every chosen node must ship something; otherwise a smaller subset would have been feasible and found earlier.

### 12.4 Cost and bound (put this in the design doc)

| k | Subsets of 20 | Work |
|---|---|---|
| 1 | 20 | trivial |
| 2 | 190 | trivial |
| 3 | 1,140 | < 1 ms |
| 4 | 4,845 | ~ a few ms in Python |

**Worst case: 6,195 subset checks per order.** The bound is a fixed number, not a time limit, so the result is deterministic and repeatable.

**Tie-break:** shorter total distance, then lexicographically smaller sorted node ids.

### 12.5 Re-plan at checkout

At the saga's allocate step we run the optimiser again with **(my reserved quantities + stock that is free right now)**. If the new plan is **strictly better** (fewer shipments, or same shipments and shorter), we swap in one transaction: reserve the new shards with conditional updates, release the old ones. If any conditional update fails, we keep the original plan. We count upgrades for the sale-wide report.

> **Explain it yourself:** "Allocation is set cover, so nearest-node-per-line splits orders. I search node subsets by size, 1, then 2, then 3, then 4, and stop at the first size that works, picking the shortest distance at that size. I cap candidates at 20, which bounds the search at about 6,000 checks, and I report whether the answer is proven optimal."

---

## 13. Level 3a: Hot-SKU sharded counters

### 13.1 The problem

In a flash sale, thousands of shoppers hit **the same SKU at the same node**. They all update **one row**, so Postgres makes them wait in line for that row's lock. Throughput collapses to "one transaction at a time" for that SKU.

### 13.2 The idea

Split the sellable stock of a hot (sku, node) into **N shard rows**. Different shoppers update different rows, so they no longer queue on one lock.

```
Before:  (A, W1, shard 1) available 1000          ← every shopper locks this row

After:   (A, W1, shard 0) safety      2
         (A, W1, shard 1) available 125
         (A, W1, shard 2) available 125
         ...
         (A, W1, shard 8) available 125            ← shoppers spread over 8 rows
```

### 13.3 How a reservation picks a shard

1. **Fast path:** start shard = `hash(reservation_id) % N + 1`. Try a single conditional UPDATE on that shard. Most flash-sale lines are qty 1, so this almost always succeeds.
2. **Probe:** if that shard is empty, try the next shards in order, one conditional UPDATE each.
3. **Sweep path:** if no single shard has enough (e.g. qty 5 and shards are nearly empty), lock all shards of that (sku, node) **in shard order** with `SELECT ... FOR UPDATE ORDER BY shard_no` and take from several.
4. The `reservation_lines` row records **which shard** was used, so release and commit go back to the same shard.

**Deadlock safety:** lines are always processed in (sku, node) order; within a key, the sweep path locks shards in shard order. Postgres deadlock detection is the last safety net: a detected deadlock aborts one transaction, which we retry.

### 13.4 Turning it on

- `POST /admin/skus/{sku}/shards {count: 8}` redistributes sellable stock across N shards in one transaction (the invariant holds per shard, so it holds for the sum).
- The data generator marks the 50 flash-sale SKUs as hot at the start of the run, which is realistic: retailers know their flash-sale SKUs in advance.

### 13.5 Measured gain (required by Level 3)

`harness/hotsku_bench.py`:

- 1 SKU, 1 node, 4,000 units, 500 concurrent clients reserving 1 unit each.
- Runs with **1, 4, 8 and 16 shards**.
- Prints a table and saves a chart: reservations per second and p95 latency for each shard count.
- Also re-checks the invariant after each run: sharding must not break correctness.

We report **whatever we measure**, including where the gain flattens out (more shards than concurrent connections gives nothing).

### 13.6 Why sharding and not a queue per SKU

| Option | Pros | Cons |
|---|---|---|
| **Sharded counters (chosen)** | Stays in Postgres, same transactions, no new component | Stock spread across shards can leave a small "stranded" remainder per shard, handled by the sweep path |
| Queue per SKU | Perfect ordering, no lock contention | New component (broker), extra latency, and the queue consumer becomes the bottleneck and a new failure point |

> **Explain it yourself:** "Hot SKUs serialise on a single row lock. I split that row into shards so shoppers update different rows in parallel. Each shard keeps the invariant, so the sum does too. I chose this over a queue because it adds no new component, and I measured the gain instead of assuming it."

---

## 14. Level 3b: Allocation explanation API

`GET /orders/{id}/allocation/explain`

The explanation is **computed and stored at allocation time**, because stock keeps changing. Asking "why" an hour later must describe the decision **as it was made**.

**Example response**

```json
{
  "order_id": "o-123",
  "chosen": { "nodes": ["W2"], "shipments": 1, "distance_km": 40 },
  "optimal": true,
  "search": { "candidates": 14, "subsets_checked": 105, "stopped_at_k": 1 },
  "greedy_baseline": { "nodes": ["W1", "S7"], "shipments": 2, "distance_km": 15 },
  "rejected": [
    { "node": "W1", "reason": "cannot cover C; would need a second shipment" },
    { "node": "S7", "reason": "cannot cover A, B; would need a second shipment" },
    { "node": "S12", "reason": "A blocked by safety stock (3 on hand, safety 2, needed 2)" }
  ],
  "counterfactual": "W1 would have won (1 shipment, 10 km) with 1 more unit of C above safety stock.",
  "replanned_at_checkout": false
}
```

**How each part is produced**

| Field | Source |
|---|---|
| `chosen`, `optimal`, `search` | Recorded by the optimiser run |
| `greedy_baseline` | Greedy plan computed alongside, for comparison |
| `rejected` | Each nearby candidate node, with the first rule it failed: stock, safety stock, coverage, or distance |
| `counterfactual` | For each smaller subset than the chosen one, compute the **missing units** to make it feasible; report the smallest gap |

**Why it matters for Aptos:** store associates and support teams constantly get "why did my order ship from far away?" This answers it in plain words, and the counterfactual tells merchandisers exactly which stock move would have saved a shipment.

> **Explain it yourself:** "I store the explanation when the decision is made, because stock changes afterwards. It shows the chosen plan, the greedy plan for comparison, why each nearby node lost, and the smallest stock change that would have produced a better plan."

---

## 15. Novelty layer

What we add on top of the levels, and why most entries won't have it.

| # | Idea | What it proves | Why others likely won't have it |
|---|---|---|---|
| 1 | **Named traps in the design doc before code** (expiry vs unknown payment, early vs late node choice, crash during the payment call) | We found the hard core first, which is the rubric's "Strong" descriptor word for word | Most designs discover these during coding, or never |
| 2 | **DB CHECK constraint on the invariant** | Even buggy code can't silently break it | Most rely only on application code |
| 3 | **Safety stock as shard 0** | "Never below safety stock" holds by structure | Most use a WHERE clause they must remember everywhere |
| 4 | **Crash-point testing** | A test kills the saga after **every** step, runs recovery, checks invariants: all crash points, not one demo | Most show a single kill -9 |
| 5 | **Ledger + history checker** | Replays every stock movement and proves the invariant held at every moment, not just at the end | Most check final totals only |
| 6 | **Re-plan at checkout** | Early reservation without being stuck with an early plan | Most allocate once |
| 7 | **Sale-wide allocation report** | Replays the whole flash sale through greedy, optimiser, and optimiser + re-plan; reports split-shipment rate, shipments per order, and total km | Turns "beats greedy" into a business number |
| 8 | **Counterfactual explanations** | Tells the business which stock move would have saved a shipment | Most explanation APIs just echo the chosen node |

> **Explain it yourself:** "My novelty is in proof and explanation. The database enforces the invariant, I test a crash at every saga step, I audit the full stock history, and I quantify the allocation gain across the whole sale instead of per order."

---

## 16. API reference

| Method | Path | Idempotency-Key | Responses |
|---|---|---|---|
| POST | `/reservations` | required | 201 reservation, 409 OUT_OF_STOCK, 422 key reused with different body |
| POST | `/checkout` | required | 201 CONFIRMED, 402 PAYMENT_DECLINED, 202 PAYMENT_UNKNOWN, 409 OUT_OF_STOCK / RESERVATION_EXPIRED |
| GET | `/orders/{id}` | n/a | order state, allocation |
| GET | `/orders/{id}/allocation/explain` | n/a | Section 14 |
| GET | `/stock/{sku}` | n/a | per node: available, reserved, sold, safety |
| POST | `/admin/skus/{sku}/shards` | required | redistribute into N shards |
| GET | `/health` | n/a | DB reachable, workers alive |
| GET | `/metrics` | n/a | counters: reservations, oversell attempts blocked, expiries, saga recoveries, unknown payments, p95 |

**Example: checkout with lines (reserve + checkout in one call)**

```http
POST /checkout
Idempotency-Key: k-77
Content-Type: application/json

{ "customer": { "lat": 12.97, "lon": 77.59 },
  "lines": [ { "sku": "A", "qty": 1 }, { "sku": "B", "qty": 1 } ] }
```

```http
201 Created
{ "order_id": "o-123", "status": "CONFIRMED",
  "allocation": { "W2": [ { "sku": "A", "qty": 1 }, { "sku": "B", "qty": 1 } ] } }
```

---

## 17. Harness and tests

### 17.1 Harness (`harness/`, separate from app code)

| File | Job |
|---|---|
| `generator.py` | 5 warehouses + 200 stores with coordinates; 50 SKUs; ~1,200 sellable units; safety stock per store; marks flash SKUs hot |
| `mock_payment/` | FastAPI service: 15% decline, 5% timeout (charged or not, at random), `GET /charges/{order_id}`, refunds; idempotent on order id |
| `load.py` | 5,000 concurrent checkouts through nginx, random idempotency keys, records every request and response |
| `chaos.sh` | `docker kill -s KILL api-1` mid-run, restart later |
| `replay_keys.py` | Replays 500 random idempotency keys, compares responses byte for byte, checks no new orders appeared |
| `invariant_check.py` | Per SKU and node: `sold + reserved + available = initial`; no node below safety; no allocation to a node without stock; after 6 min, reserved = 0 |
| `history_check.py` | Replays `stock_ledger`, proves it rebuilds current stock and never went negative or below safety at any point |
| `alloc_bench.py` | Split-shipment test set: greedy vs optimiser table, plus the sale-wide report |
| `hotsku_bench.py` | Shards 1 / 4 / 8 / 16: throughput, p95, chart |

### 17.2 Automated tests (`tests/`)

| Test | What it breaks on purpose |
|---|---|
| `test_last_unit_race` | 50 parallel checkouts for 1 unit across 2 app instances → exactly one 201 |
| `test_expiry` | Reserve, advance time, sweeper runs, stock restored without any API call |
| `test_expiry_vs_checkout` | Expiry fires during payment → must NOT release (CHECKOUT pinned) |
| `test_decline_undo` | Decline restores stock exactly to the prior level |
| `test_unknown_charged` / `test_unknown_not_charged` | Both outcomes of a timeout |
| `test_crash_points` | Crash after **each** saga step, run recovery, assert invariants and no leaked reservation |
| `test_idempotency_inflight` | Retry while the first call is still running → same order id and status |
| `test_idempotency_body_mismatch` | Same key, different body → 422 |
| `test_optimizer_vs_greedy` | Spec example + random cases; never more shipments than greedy |
| `test_optimizer_vs_bruteforce` | On small cases, matches an exhaustive solver exactly |
| `test_safety_stock` | Store with 3 on hand, safety 2 → request for 2 goes elsewhere |
| `test_shards_invariant` | Concurrent reservations on a sharded SKU; sum over shards stays correct |
| `test_explain` | Explanation is stored, and its counterfactual is actually correct |

### 17.3 Definition of Done → proof

| DoD item | Proof |
|---|---|
| 5,000 concurrent checkouts, invariant holds per SKU and node | `load.py` + `invariant_check.py` |
| No node below safety; no allocation without stock | `invariant_check.py`, shard 0 design, `history_check.py` |
| 500 replayed keys: identical responses, no new orders | `replay_keys.py` |
| Kill a replica mid-run; after 6 min reserved = 0 | `chaos.sh` + `invariant_check.py --after 360s` |
| Split-shipment rate strictly below greedy | `alloc_bench.py` table |

---

## 18. Repo layout

```
aptos-p1/
├── app/
│   ├── engine/            pure logic, no I/O, easy to unit test
│   │   ├── optimizer.py       k-subset search, greedy baseline, counterfactuals
│   │   ├── saga.py            state machine: steps, guards, compensations
│   │   └── shards.py          shard selection (fast / probe / sweep)
│   ├── api/               FastAPI routes
│   │   ├── reservations.py
│   │   ├── checkout.py
│   │   ├── orders.py
│   │   └── admin.py
│   ├── workers/
│   │   ├── sweeper.py         expiry loop
│   │   └── recovery.py        lease-based saga recovery + payment reconciliation
│   ├── store/
│   │   ├── schema.sql         tables + CHECK constraints
│   │   └── db.py              queries
│   ├── payments.py            provider client with timeout
│   └── main.py
├── harness/               generator, mock_payment/, load, chaos, replay, checkers, benchmarks
├── tests/
├── docs/
│   ├── design.md              1–2 pages, YOUR reasoning
│   └── charts/                benchmark outputs
├── docker-compose.yml     postgres, api-1, api-2, nginx, mock-payment
├── nginx.conf
├── Dockerfile
├── PLAN.md                (this file)
└── README.md              how to run, known limits, next week
```

**Why `engine/` has no I/O:** the hard logic (optimiser, saga transitions, shard choice) is pure functions, so it's fast to test and easy to explain line by line.

---

## 19. Build phases and commit plan

Commit at least every 2 hours from **your** GitHub account. Each phase ends with a commit.

| # | Phase | Output | Commit message |
|---|---|---|---|
| 0 | Setup and design v1 | repo, `schema.sql`, design doc v1 with decisions and named traps | `design: hard core, decisions, schema with invariant constraints` |
| 1 | Optimiser | `optimizer.py`, greedy baseline, brute-force check, `alloc_bench.py` | `engine: k-subset allocation beats greedy` |
| 2 | Reservations + expiry | conditional updates, sweeper, ledger, race tests | `reservations: zero oversell, SKIP LOCKED expiry` |
| 3 | Saga + payments | state machine, mock payment, decline undo, unknown handling | `checkout: persisted saga, unknown payment state` |
| 4 | Recovery + idempotency | leases, recovery loop, crash-point tests, idempotency | `recovery: leases, crash-point tests, idempotent writes` |
| 5 | Deploy + harness | docker compose (2 replicas + nginx), load, chaos, replay, invariant check | `deploy: compose, harness, chaos run` |
| 6 | Level 3 | shards + `hotsku_bench.py`, explanation API, history checker, sale-wide report | `level3: sharded hot SKUs, explain API, history audit` |
| 7 | Finish | README, final design doc, charts, unzip-and-run check | `docs: README, design, benchmark results` |

---

## 20. Left out on purpose

| Left out | Why | Risk that remains |
|---|---|---|
| Real payment gateway, auth | Out of scope for the core problem | None for the harness |
| Road distance, shipping cost | Straight-line distance is deterministic | Plans may differ from real carrier cost |
| Partial fulfilment, backorders, returns | Not required | Orders that can't be fully covered get 409 |
| More than 4 shipments or 20 candidates | Keeps the search bounded | Rare huge orders fall back to greedy cover, flagged `optimal: false` |
| Automatic hot-SKU detection | SKUs are flagged before the sale | A surprise hot SKU runs unsharded until flagged |
| Multi-region Postgres | One DB is enough to prove the design | DB itself is a single point of failure |

---

## 21. Risks

| Risk | Impact | Mitigation |
|---|---|---|
| Oversell in the live run | **Automatic fail** | Conditional updates, DB CHECK, history checker, race tests |
| Unknown payment never resolves | Reserved stock not 0 at 6 min | Provider query with backoff; mock always answerable; documented real-world policy (hold + alert) |
| Deadlocks under load | 5xx errors | Sorted lock order, ordered shard sweep, retry on deadlock |
| Python too slow for 5,000 checkouts | Slow harness run | Async I/O, connection pool, optimiser in pure Python with small bounds |
| Panel asks about a choice you can't defend | Lower trade-off score | Section 22 + the "Explain it yourself" lines |

---

## 22. Panel Q&A prep

**Q: Why not lock the inventory table during checkout?**
A: That's a global lock: every shopper waits for every other shopper. I lock one row (one SKU at one node, one shard) with a conditional update, so unrelated shoppers never wait.

**Q: Why not Redis for reservations with TTL?**
A: Redis expiry isn't transactional with the stock change. A crash between "key expired" and "stock returned" leaks stock. Postgres does both in one transaction.

**Q: What if the sweeper expires a reservation while the customer is paying?**
A: It can't. Checkout first moves the reservation from HELD to CHECKOUT, and the sweeper only touches HELD.

**Q: The provider charged the card, then your replica died before saving. What happens?**
A: The saved state is PAYMENT_PENDING. Recovery treats that as unknown and asks the provider. The answer is "charged", so it continues to allocation. It never charges again, because the order id is the provider's idempotency key.

**Q: Why leases and not a leader replica?**
A: A leader is a single point of failure and needs an election. Leases let any replica resume any saga, and failure detection is just "the lease ran out".

**Q: How do you know your allocation is optimal?**
A: It is exact within the top 20 candidates for up to 4 shipments, because I check every subset by size and stop at the smallest feasible size. The response says `optimal: true` and how many subsets were checked. If fewer than 20 nodes qualify, it's globally exact.

**Q: Why sharded counters over a queue per SKU?**
A: No new component, same transactions, and I measured the gain. A queue adds a broker, latency and a new failure point.

**Q: What happens if both replicas die?**
A: Nothing is lost: state is in Postgres. When either restarts, the recovery loop resumes every unfinished saga and the sweeper releases expired holds.

**Q: Why reserve at a node instead of at network level?**
A: The invariant is per node, and a network-level hold can promise stock that no single plan can deliver. I reserve at nodes and re-plan at checkout so I'm not stuck with the first plan.

**Q: What did you leave out, and what's the risk?**
A: Section 20, with the risk for each.

---

## 23. Glossary

| Term | Plain meaning |
|---|---|
| **Oversell** | Selling more units than exist |
| **Conditional update** | `UPDATE ... WHERE available >= qty`: the check and the change happen as one atomic step |
| **Row lock** | Postgres blocks other writers on one row until the transaction ends |
| **SKIP LOCKED** | "If someone else is working on this row, skip it", so parallel workers don't collide |
| **Saga** | A long operation split into steps, each saved and each with an undo |
| **Compensation** | The undo for a step (release stock, refund payment) |
| **Lease** | A time-limited claim: "I own this saga until time T" |
| **Idempotency key** | A client-chosen id that makes a retried request return the original result |
| **Set cover** | Choose the fewest sets (nodes) that together cover all items (order lines) |
| **Sharded counter** | One logical counter split across several rows to reduce lock contention |
| **Counterfactual** | "What would have had to be different for another answer to win" |
| **Ledger** | Append-only log of every stock movement, used for auditing |

---

> **Reminder:** the rules require the design doc to be your own reasoning. Use this plan as source material, then write `docs/design.md` in your own words, and practise the "Explain it yourself" lines out loud before the panel.
