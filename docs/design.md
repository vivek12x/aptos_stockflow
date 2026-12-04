# StockFlow design

> **How this file works.** The facts, numbers and decision tables were filled in from the code and
> test runs. Every block marked **✍️ Your reasoning** must be written by me, in my own words,
> before submission. The rules require the design reasoning to be mine. Each prompt says what to
> cover; delete the prompt once written. Target length: 1 to 2 pages of my own text.

---

## 1. The problem and its hard core

A flash sale on 50 scarce items across 5 warehouses and 200 stores, served by two replicas that
can be killed at any moment. The old system oversold 1,800 units, split orders into 3 or 4
shipments, and leaked held stock for hours.

The checkout API is the easy part. Four problems underneath it decide the design:

| # | Hard problem | Answer in StockFlow |
|---|---|---|
| 1 | Zero oversell without a global lock | Conditional row update per (item, location, shard); `CHECK` constraint on the invariant |
| 2 | A payment timeout is neither success nor failure | Explicit `PAYMENT_UNKNOWN` state; stock stays held; ask the provider by order id |
| 3 | Allocation is set cover; greedy splits shipments | Exact branch and bound: fewest shipments, then distance |
| 4 | Resuming a saga after `kill -9` | Every step saved before it acts; leases; recovery loop on every replica |

✍️ **Your reasoning:** why these four, and not "build the endpoints", are the real problem. Which
one did you find hardest, and why? (3 to 4 sentences.)

---

## 2. Assumptions (the spec left these open)

| Question | Decision |
|---|---|
| Where is stock reserved? | At specific locations, chosen at reservation time; re-planned at checkout |
| Safety stock | Its own shard (shard 0) that selling code never touches |
| What is one shipment? | One location = one shipment |
| Distance | Straight-line km from location to customer |
| Money | Integer minor units |
| Hold time | 5 minutes |
| Checkout styles | With a `reservation_id`, or with cart lines (reserve + pay in one call) |
| Price | One flat unit price (`PRICE_MINOR`) |

✍️ **Your reasoning:** pick the two assumptions that matter most and say why you chose them over
the alternative (for example, reserving at a location instead of network-wide).

---

## 3. Named traps, found before coding

| Trap | What would go wrong | How StockFlow avoids it |
|---|---|---|
| Hold expires while the customer is paying | Stock released and resold mid-payment | Checkout moves the hold to `CHECKOUT`; the sweeper only expires `HELD` |
| Replica dies during the payment call | Recovery doesn't know if the card was charged | `PAYMENT_PENDING` with an expired lease is treated like `PAYMENT_UNKNOWN`: query, never re-charge |
| Early location choice locks in a worse plan | More shipments than necessary | Re-plan at checkout with held + free stock; swap only if strictly better |
| A retried request runs twice | Double reservation or double charge | Idempotency key claimed by `INSERT`; provider charge keyed by order id |
| Replica dies after claiming a key | Retries wait forever | Stale-key takeover after 10 s if nothing was created |

✍️ **Your reasoning:** pick one trap and walk through it step by step as you would to the panel.

---

## 4. Architecture

Two identical, stateless FastAPI replicas behind nginx. Postgres holds all state. Each replica runs
four background loops: expiry sweeper, saga recovery, hot-item detection, heartbeat. A mock payment
provider (15% decline, 5% timeout, durable, queryable) stands in for the real one.

No Redis or Kafka: every guarantee needs a transaction, and a second store could disagree with
Postgres after a crash.

✍️ **Your reasoning:** why one Postgres is acceptable here, and what you would change for
production (single point of failure).

---

## 5. Key decisions and trade-offs

| Decision | Chosen | Rejected alternative | Cost of the choice |
|---|---|---|---|
| Oversell protection | Conditional `UPDATE ... WHERE available >= qty` | Global lock; read-then-write | Contention on one row for hot items (handled by shards) |
| Expiry | Sweeper with `SKIP LOCKED` on every replica | Redis TTL | Up to 1 s late |
| Unknown payment | Hold + query provider | Assume failed / assume success | Stock held while unresolved (alert after 5 min) |
| Allocation | Exact branch and bound, 20,000-step budget | Greedy; top-20 exhaustive | Falls back above 4 shipments or past the budget |
| Crash recovery | Leases + recovery on every replica | Leader replica | Up to 15 s before another replica takes over |
| Hot items | Sharded counters, auto-detected | Queue per item | Units can strand across shards (sweep path handles it) |
| Failover | nginx: 1 s connect, 5 s read timeout | Defaults (60 s) | Requests in flight on a dead server wait up to 5 s |

✍️ **Your reasoning:** for the three rows you consider most important, explain in your own words
why the chosen option beats the rejected one.

---

## 6. Evidence

| Claim | Proof |
|---|---|
| No oversell under concurrency | 50 parallel attempts on 1 unit through 2 replicas → 1 winner; DB `CHECK` |
| Invariant held at every moment, not just at the end | Ledger replay (`history_check.py`) |
| Survives `kill -9` at any step | Crash test at every saga step; hard kill test (random kills, both replicas, payment provider) |
| Money is right | Reconciliation: every confirmed order charged, every failed or declined one not |
| Idempotency | 500 replayed keys → identical bytes, 0 new orders |
| Allocation beats greedy | Split shipments 96.7% → 11.6% (2,000 carts); proven optimal on 640 of 645 live orders |
| Hot-item handling helps | 823 → 4,689 reservations/s with 16 shards (5.7x) |

✍️ **Your reasoning:** which piece of evidence convinces you most, and which claim is weakest.

---

## 7. What I measured and fixed

Found by measurement during load and kill tests, not guessed:

- p95 of 10.5 s came from the load generator, not the servers (server p95 1.4 s).
- nginx ran out of file handles at 500 clients (HTTP 500s).
- Schema setup on restart took table locks and deadlocked live checkouts.
- CI pulled a different `opentelemetry-api` than local; fixed by pinning every dependency.
- A killed container goes silent, so nginx waited 60 s; now 1 s connect, 5 s read.
- Keys orphaned by a crash mid-reservation hung retries; now taken over after 10 s.

✍️ **Your reasoning:** what this taught you about testing distributed systems (2 to 3 sentences).

---

## 8. Left out on purpose, and the risk that remains

| Left out | Risk |
|---|---|
| Per-item prices | Amounts are illustrative |
| Road distance and carrier cost | Plans may differ from real shipping cost |
| More than 4 shipments in the exact search | Large orders get a fallback plan marked `optimal: false` |
| Postgres high availability | The database is a single point of failure |
| Auth on the admin route | Anyone who reaches it can reshard |
| Merging shards after a sale | Extra rows stay until cleaned up |
| Paging for stuck payments | Alert is in logs and `/metrics` only |

✍️ **Your reasoning:** what you would build next week, and why that order.
