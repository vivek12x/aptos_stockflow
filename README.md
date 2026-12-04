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

A kid asks the shopkeeper to hold a toy, and it gets a 5-minute sticky note; a helper walks round
every second and puts back any toy whose note has run out. If two kids grab the last toy at the
same moment, only the hand that finds it still there wins. Paying happens in written-down steps,
so a declined card puts the toy back exactly where it was. Every order carries a ticket number, so
asking twice never buys twice. **In StockFlow:** reservations expire after 5 minutes through a
background sweeper (`SKIP LOCKED`, so two servers never release the same hold). Stock is taken
with one conditional `UPDATE ... WHERE available >= qty`, and Postgres itself rejects any write
that breaks `available + reserved + sold = initial`. Checkout is a saga saved step by step, with
an undo for a decline. Every write needs an `Idempotency-Key`, and a repeat gets the exact same
response back.

## Level 2: payment unknown, smarter boxes, crash recovery

When the card machine freezes, nobody knows if it charged, so the shop keeps the toy held and
phones the bank to ask instead of guessing. When a kid wants a car, a doll and a ball, the shop
sends one box from the storeroom that has all three, not three boxes from the three nearest
shops. When a shopkeeper faints mid-order, the other one reads the notebook and finishes it.
**In StockFlow:** a payment timeout becomes `PAYMENT_UNKNOWN`. Stock stays held and recovery asks
the provider, using the order id so a charge can never happen twice. Allocation is solved as set
cover: fewest boxes first, then shortest distance, using an exact search over every location;
it re-plans at checkout if a better option opened up. Each order has a 15-second lease, and a
recovery loop on every server resumes any order whose owner died, from its last saved step.

## Level 3: hot items and "why this location?"

When 500 kids queue at one shelf for the same toy, the shop splits that toy across 8 to 16 small
shelves so many kids can grab at once. And when a kid asks "why did my box come from so far?",
the shop explains: the near shop had no ball, another shop's dolls were emergency spares, and one
more ball at the near shop would have changed the answer. **In StockFlow:** a busy item's stock is
split into shard rows, detected automatically when an item gets more than 50 reservations in 10
seconds. Measured: 823 → 4,689 reservations per second with 16 shards (5.7x), with p95 latency
from 812 ms to 138 ms. `GET /orders/{id}/allocation/explain` returns the chosen plan, the
nearest-location plan for comparison, why each nearby location lost, and the smallest stock change
that would have saved a box. It is saved when the decision is made.

![hot item benchmark](docs/charts/hotsku.png)

---

## How it was built: the phases

**Phase 0: setup and rules.** Before opening the shop, we wrote down the one rule nobody may
break: toys on the shelf + toys held + toys sold must always equal the toys we started with. The
database enforces it, so even a mistake in the code cannot break it.

**Phase 1: choosing the boxes.** We taught the shop to pick the fewest boxes for each order, and
checked it against a slow helper who tries every possible combination, to make sure it never gets
it wrong.

**Phase 2: holding toys.** Kids can now hold a toy with a 5-minute sticky note, and a helper puts
expired toys back. We had 50 kids grab the last toy at once: exactly one got it.

**Phase 3: paying.** We added a pretend card machine that sometimes says no and sometimes
freezes. A "no" puts the toy back. A freeze keeps the toy held until the bank answers.

**Phase 4: never twice, never lost.** Every order got a ticket number so repeats are harmless, and
the notebook-and-pass system so the other shopkeeper can finish any order. We made a shopkeeper
faint at every single step, and every order still finished correctly.

**Phase 5: the real shop.** We opened the full shop with two shopkeepers and a doorman, sent
5,000 kids in at once, and made a shopkeeper faint mid-sale. Every check passed.

**Phase 6: the extras.** We split busy shelves so more kids can grab at once, taught the shop to
explain its box choices, and kept a diary of every toy that moved so we can prove nothing went
wrong at any moment.

**Phase 7: tidy up.** We wrote this guide and checked that a fresh copy of the shop opens and runs
from scratch.

**After Phase 7: making it stand out.** We found that the slow timings came from the person timing
the kids, not the shop. We gave the doorman more doors, let the shop search every location
exactly, made the bank calls wait longer each time, let the shop find busy shelves by itself,
added a live screen, and made both shopkeepers faint at once. Details:
[`docs/improvements.md`](docs/improvements.md).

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
