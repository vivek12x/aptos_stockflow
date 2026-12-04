# StockFlow

StockFlow reserves stock, takes payment and picks the shipping location for every order in a
flash sale. It runs on two app servers at once, and either one can be killed at any moment
without losing an order or a unit of stock.

## The problem

A shop has 5 warehouses and 200 stores. During a 10-minute sale on 50 scarce items, the old
system sold the same last unit to two people, shipped one order in 3 or 4 boxes, and let
abandoned carts lock stock for hours.

Throughout this README, think of it as a toy shop: a few big storerooms, many small shops,
scarce toys, thousands of kids arriving at once, and two shopkeepers who can faint at any moment.

## Architecture

```
                   ┌───────────┐
   shoppers ─────► │   nginx   │  sends each request to either server
                   └─────┬─────┘
            ┌────────────┴────────────┐
      ┌─────▼─────┐             ┌─────▼─────┐
      │  api-1    │             │  api-2    │   identical, keep nothing in memory
      │ HTTP API  │             │ HTTP API  │
      │ sweeper   │             │ sweeper   │   releases expired holds
      │ recovery  │             │ recovery  │   finishes orders a dead server left behind
      │ hotspot   │             │ hotspot   │   splits busy items into shards
      │ heartbeat │             │ heartbeat │   "I'm alive", for the dashboard
      └─────┬─────┘             └─────┬─────┘
            └────────────┬────────────┘
                   ┌─────▼─────┐          ┌──────────────────┐
                   │ Postgres  │          │ mock payment     │
                   │ all state │          │ 15% decline      │
                   └───────────┘          │ 5% timeout       │
                                          └──────────────────┘
```

nginx spreads requests over two identical servers. All state lives in Postgres, so killing a
server loses nothing. The mock payment provider declines and times out on purpose, so the hard
cases can be tested. There is no Redis or Kafka: every guarantee needs a transaction, and one
database gives one source of truth.

Stack: Python 3.12, FastAPI, psycopg 3, Postgres 16, nginx, Docker Compose, pytest.

---

## Level 1: reserve, pay, never oversell

- **Hold with expiry.** Toy shop: a held toy gets a 5-minute sticky note, and a helper puts it
  back when the note runs out. StockFlow: reservations expire after 5 minutes through a sweeper
  on each server; `SKIP LOCKED` means two servers never release the same hold.
- **No overselling.** Toy shop: two kids grab the last toy, and only the hand that finds it still
  there wins. StockFlow: stock is taken with one `UPDATE ... WHERE available >= qty`, and
  Postgres rejects any write that breaks `available + reserved + sold = initial`.
- **Undo on decline.** Toy shop: paying happens in written-down steps, so a declined card puts the
  toy back exactly where it was. StockFlow: checkout is a saga saved step by step, and a decline
  releases the held stock.
- **Idempotency.** Toy shop: every order has a ticket number, so asking twice never buys twice.
  StockFlow: every write needs an `Idempotency-Key`; a repeat gets the exact same response.

## Level 2: payment unknown, smarter boxes, crash recovery

- **Payment unknown.** Toy shop: the card machine freezes, so the shop keeps the toy held and
  phones the bank instead of guessing. StockFlow: a timeout becomes `PAYMENT_UNKNOWN`, stock stays
  held, and recovery asks the provider by order id, so a card is never charged twice.
- **Fewer boxes.** Toy shop: a car, a doll and a ball ship in one box from the storeroom that has
  all three, not three boxes from the three nearest shops. StockFlow: allocation is set cover,
  fewest boxes first, then shortest distance, with an exact search over every location. It
  re-plans at checkout if a better option opened up.
- **Crash recovery.** Toy shop: when a shopkeeper faints mid-order, the other one reads the
  notebook and finishes it. StockFlow: each order has a 15-second lease, and a recovery loop on
  every server resumes any order whose owner died, from its last saved step.

## Level 3: hot items and "why this location?"

- **Hot items.** Toy shop: 500 kids at one shelf are slow, so the toy is split across 8 to 16
  small shelves. StockFlow: a busy item's stock is split into shard rows, detected automatically
  at more than 50 reservations in 10 seconds. Measured: 823 → 4,689 reservations per second with
  16 shards (5.7x), p95 812 ms → 138 ms.
- **Explanation API.** Toy shop: the shop explains why your box came from far away, and what one
  extra toy at the near shop would have changed. StockFlow: `GET /orders/{id}/allocation/explain`
  returns the chosen plan, the nearest-location plan for comparison, why each nearby location
  lost, and the smallest stock change that would have saved a box. It is saved when the decision
  is made.

![hot item benchmark](docs/charts/hotsku.png)

---

## How it was built: the phases

| Phase | What was built |
|---|---|
| 0 | Project setup; database schema with the stock rule enforced as a Postgres `CHECK` constraint; safety stock in its own shard |
| 1 | Allocation optimiser, nearest-location baseline, and tests against a brute-force solver |
| 2 | Reservations with conditional updates, the expiry sweeper, the stock ledger, and last-unit race tests |
| 3 | Checkout saga, mock payment provider, undo on decline, and the `PAYMENT_UNKNOWN` state |
| 4 | Idempotency keys, lease-based recovery, and a crash test at every saga step |
| 5 | Docker Compose with two servers and nginx; load test, kill test, key replay and stock checks |
| 6 | Level 3: sharded hot items, explanation API, re-plan at checkout, and the stock history audit |
| 7 | README, `/metrics` endpoint, and a check that a clean copy builds and runs |

## Extra things we implemented

Added after the planned phases. Full write-up, including known limits:
[`docs/improvements.md`](docs/improvements.md). Design reasoning and trade-offs:
[`docs/design.md`](docs/design.md).

- **Live dashboard** at `/dashboard`: server liveness, stock, orders and stuck payments, updated
  every second.
- **Automatic hot-item detection**: busy items are split into shards with no admin call.
- **Exact allocation over every location** (branch and bound): 640 of 645 live orders proven
  optimal, and an instant "out of stock" answer.
- **Growing retry delay** for unresolved payments (2, 4, 8 … 300 s), with an alert after 5 minutes.
- **Harsher kill test**: random kills three times, the payment provider killed, then both servers
  killed at once.
- **Fast failover**: nginx gives up on a dead server in 1 s instead of 60 s.
- **Money reconciliation**: every finished order is checked against the payment provider, which
  is now durable and is also killed in the hard test.
- **Hot items in the real sale**: three headline items are auto-sharded during the kill test.
- **Abandoned-key takeover**: a retry finishes a request whose server died before saving anything.
- **Latency fix**: found that the slow p95 came from the load generator; p95 10.5 s → 1.9 s.
- **Bugs found and fixed under load**: nginx file-handle limit (500 errors), deadlocks from
  schema setup on restart, and CI dependency drift.
- **One-command run and CI**: `./run_all.sh`, and GitHub Actions on every push.

---

## Live view

`http://localhost:8080/dashboard` shows, every second, which servers are alive, the stock on the
shelves, held and sold, orders by step, and any payments that need a person.

During a synthetic sale of about 5,000 shoppers, both servers up. Most stock is already sold,
and 47 orders are waiting for the payment provider to confirm:

![dashboard during a sale](docs/charts/dashboard_live.png)

One minute after `kill -9` on api-1, with shoppers still arriving. api-2 kept serving, and all
47 unconfirmed payments were resolved without api-1:

![dashboard with api-1 down](docs/charts/dashboard_kill.png)

---

## Results

| Check | Result |
|---|---|
| 5,000 shoppers at once, api-1 killed mid-sale | every stock check passes, no server errors |
| Random kills 3 times, then both servers killed at once | every stock check passes, every unfinished order completed after restart |
| 500 repeated requests with the same key | 500 identical responses, 0 new orders |
| Held stock after a kill | back to 0 within 6 minutes |
| Stock history audit | every movement replayed, never negative, safety stock untouched |
| Orders split into several boxes, 2,000 test carts | 96.7% nearest-location → 11.6% StockFlow |
| Live orders proven optimal | 640 of 645 |
| Hot item, 1 → 16 shards | 5.7x more reservations per second |
| Latency, 5,000 shoppers | p95 1.9 s (mostly the 2 s payment timeout) |

---

## Running it

You need Docker (Docker Desktop, OrbStack or Colima) and Python 3.12 or newer.

```bash
./run_all.sh
```

This starts StockFlow, runs the tests, the kill test and both benchmarks, and prints
`ALL PASSED` at the end. Open `http://localhost:8080/dashboard` while it runs. For random kills
and both servers killed at once:

```bash
MODE=hard ./run_all.sh
```

To stop everything:

```bash
docker compose down
```

GitHub Actions runs the tests on every push. Running the workflow by hand also runs the hard kill
test.
