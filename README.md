# StockFlow

StockFlow reserves stock, takes payment and picks the shipping location for every order in a
flash sale. It runs on two app servers at once, and either one can be killed at any moment
without losing an order or a unit of stock.

## The problem

A shop has 5 warehouses and 200 stores. During a 10-minute sale on 50 scarce items, the old
system did three things wrong:

1. It sold the same last unit to two people (1,800 units oversold).
2. It shipped one order in 3 or 4 boxes, because it picked the nearest location for each item
   separately.
3. Abandoned carts kept stock locked for hours.

## Think of it as a toy shop

There are a few big storerooms and many small shops. Toys are scarce and thousands of kids come
at once. There are two shopkeepers, and either one can suddenly faint. Every section below starts
with the toy-shop version, then says what StockFlow actually does.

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
      └─────┬─────┘             └─────┬─────┘
            └────────────┬────────────┘
                   ┌─────▼─────┐          ┌──────────────────┐
                   │ Postgres  │          │ mock payment     │
                   │ all state │          │ 15% decline      │
                   └───────────┘          │ 5% timeout       │
                                          └──────────────────┘
```

- **nginx** spreads requests over the two servers. If one dies, nginx retries on the other.
  That is safe because every write carries an idempotency key (see Level 1).
- **api-1 and api-2** run the same code. Each also runs two background loops: the sweeper and
  recovery.
- **Postgres** holds everything: stock, reservations, orders, idempotency keys and a log of
  every stock movement. Killing a server loses nothing, because nothing lives in its memory.
- **Mock payment** is a fake card provider. It declines some charges and times out on others, so
  the hard cases can be tested.

No Redis or Kafka. Every guarantee here needs a transaction, and one database gives one source
of truth.

Stack: Python 3.12, FastAPI, psycopg 3, Postgres 16, nginx, Docker Compose, pytest.

---

## Level 1: never cheat, never lose things

### Hold an item, and let go if the shopper leaves

**Toy shop:** you ask the shopkeeper to hold a toy, and they put a 5-minute sticky note on it. A
helper walks around every second, peels off old notes and puts those toys back. Nobody has to ask
the helper. It just happens.

**StockFlow:** `POST /reservations` holds stock for 5 minutes. A sweeper on each server runs
every second and returns expired holds to the shelf. It uses `SKIP LOCKED`, so the two servers
never release the same hold twice.

### Never sell the same last unit twice

**Toy shop:** one toy is left and two kids reach for it at the same moment. The rule is that you
only get the toy if it is still there when your hand touches it. The first hand wins. The second
hand finds an empty shelf.

**StockFlow:** taking stock is one database statement:
`UPDATE ... SET available = available - qty WHERE available >= qty`. The check and the take
happen together, so nothing can slip in between. Only that one row is locked, so shoppers buying
different items never wait for each other. The database also refuses any change where
`available + reserved + sold` stops equalling the starting stock.

### If payment fails, put the item back

**Toy shop:** paying has steps: hold the toy, pay, hand it over. Before each step the shopkeeper
writes in a notebook what they are about to do. If the card is declined, the toy goes back on the
shelf exactly as it was.

**StockFlow:** checkout is a saga, a chain of steps saved in Postgres before each one runs. A
declined card releases the held stock and returns 402. Once checkout starts, the hold is marked
`CHECKOUT`, so the sweeper cannot expire it while the customer is paying.

### Asking twice does not buy twice

**Toy shop:** every order comes with a ticket number. If you repeat your order because you were
not sure you were heard, the shopkeeper sees the same number and hands you the same receipt.

**StockFlow:** every write needs an `Idempotency-Key` header. The first request claims the key.
A repeat gets back the exact same response, byte for byte. The same key with a different body
gets 422. A repeat that arrives while the first is still running waits for its answer.

---

## Level 2: the tricky cases

### The card machine froze

**Toy shop:** you tap your card and the machine freezes. Nobody knows if it charged. Guessing
"no" might take your money and give you nothing. Guessing "yes" might give away a toy that was
never paid for. So the shop keeps the toy held and phones the bank to ask.

**StockFlow:** a timeout puts the order in `PAYMENT_UNKNOWN`. The stock stays held and the
client gets 202. Recovery later asks the provider "was order X charged?". Every charge carries
the order id, so the answer is always clear and a retry can never charge twice. Charged means the
order is finished. Not charged means the stock goes back.

### One box instead of four

**Toy shop:** you want a car, a doll and a ball. The lazy way takes each toy from the nearest
shop, which means three boxes. The smart way notices that one storeroom has all three, so one
box, even if it is a bit farther away.

**StockFlow:** this is a set cover problem. The optimiser tries every combination of 1 location,
then 2, then 3, then 4, and stops at the first size that can fill the order. Within that size it
picks the shortest total distance. It looks at the 20 best candidate locations, so the worst case
is about 6,000 checks per order. When it can prove the answer is the best one, it says
`optimal: true`.

At checkout it runs again with the stock the order holds plus anything that became free. It
switches plans only if the new one is strictly better.

### A server dies in the middle of an order

**Toy shop:** shopkeeper 1 faints halfway through your order. Shopkeeper 2 opens the notebook,
sees "step 3 done, step 4 next", and finishes it. Each shopkeeper carries a "this order is mine
for 15 seconds" pass. When the fainted shopkeeper's pass runs out, the other one may take over.

**StockFlow:** each order has a lease. Every server runs a recovery loop every 2 seconds that
picks up any unfinished order whose lease has expired and continues from the saved step. Every
step only runs if the order is still at the step before it, so doing a step twice changes
nothing.

---

## Level 3: going further

### Too many shoppers at one shelf

**Toy shop:** 500 kids want the same toy and they all queue at one shelf. Split the toys across
16 small shelves and 16 kids can grab at once.

**StockFlow:** a popular item's stock is split across several rows (shards). Each reservation
starts at a shard chosen from its id, tries the next one if that is empty, and if no single shard
has enough, locks them all in order and takes from several. Each held unit remembers its shard.

Measured with 4,000 units and 500 shoppers at once:

| Shards | Reservations per second | p95 latency | Speed-up |
|---:|---:|---:|---:|
| 1 | 823 | 812 ms | 1.0x |
| 4 | 2,805 | 225 ms | 3.4x |
| 8 | 4,017 | 158 ms | 4.9x |
| 16 | 4,689 | 138 ms | 5.7x |

The gain flattens after 8 shards, because by then the row lock is no longer the bottleneck. The
stock totals are checked after every run.

![hot item benchmark](docs/charts/hotsku.png)

### Why did my order ship from so far away?

**Toy shop:** you ask why your box came from the far storeroom. The shop says: the near shop
had no ball; this other shop had dolls but those were the emergency spares; and if the near shop
had one more ball, you would have got it from there.

**StockFlow:** `GET /orders/{id}/allocation/explain` returns:

- the chosen locations, number of boxes and distance
- what the nearest-location-per-item approach would have done
- why each nearby location lost (missing items, or blocked by safety stock)
- the smallest stock change that would have saved a box (the counterfactual)

The explanation is saved at the moment the decision is made, because stock changes afterwards.

---

## Extra safety

| Toy shop | StockFlow |
|---|---|
| Emergency toys in a locked box nobody can sell | Safety stock lives in shard 0, which selling code never touches |
| A diary of every toy that moved | Every stock change writes a row to `stock_ledger`; `history_check.py` replays it and proves stock never went negative |
| A rule the shop itself enforces | The database rejects any write that breaks `available + reserved + sold = initial` |

---

## Results

| Check | Result |
|---|---|
| 5,000 shoppers at once, api-1 killed mid-sale | all stock checks pass, no server errors |
| 500 repeated requests with the same key | 500 identical responses, 0 new orders |
| Held stock after the kill | back to 0 within 6 minutes |
| Stock log audit | full history replayed, never negative, safety stock untouched |
| Orders split into several boxes, 2,000 test carts | 96.7% with nearest-location → 11.6% with StockFlow |
| Orders split into several boxes, live sale | 32.6% → 23.4% (31 orders improved at checkout) |
| Hot item, 1 → 16 shards | 5.7x more reservations per second |

---

## Phases completed

| Phase | What was built | Status |
|---|---|---|
| 0 | Project setup, database schema with the stock rule enforced by Postgres | Done |
| 1 | Optimiser, nearest-location baseline, tests against a brute-force solver | Done |
| 2 | Reservations, expiry sweeper, stock log, last-unit race tests | Done |
| 3 | Checkout saga, mock payment provider, decline undo, unknown payment | Done |
| 4 | Idempotency keys, lease-based recovery, a crash test at every step | Done |
| 5 | Docker Compose with 2 servers and nginx, load test, kill test, replay, stock checks | Done |
| 6 | Level 3: sharded hot items, explain API, re-plan at checkout, stock history audit | Done |
| 7 | README, metrics endpoint, clean-copy run check | Done |

---

## Running it

### What you need

- Docker (Docker Desktop, OrbStack or Colima)
- Python 3.12 or newer
- Postgres 16 on your machine, only for the unit tests and the hot-item benchmark

### Steps

1. Start Docker. With Colima:
   ```bash
   colima start
   ```
2. Start StockFlow (Postgres, mock payment, api-1, api-2, nginx on port 8080):
   ```bash
   docker compose up -d --build
   ```
3. Check that it is up:
   ```bash
   curl localhost:8080/health
   ```
4. Install the Python packages for tests and the test harness:
   ```bash
   python3 -m venv .venv && .venv/bin/pip install -r requirements.txt -r requirements-harness.txt
   ```
5. Run the unit and integration tests (needs a local database called `aptos_test`):
   ```bash
   createdb aptos_test && .venv/bin/python -m pytest -q
   ```
6. Run the full sale with a server kill (about 6 minutes):
   ```bash
   ./harness/chaos.sh
   ```
   This loads the data, sends 5,000 shoppers, kills api-1 three seconds in, checks stock, replays
   500 keys, restarts api-1, waits for held stock to reach 0, audits the stock log and prints the
   allocation report. It exits with an error if any check fails.
7. Run the benchmarks:
   ```bash
   .venv/bin/python -m harness.alloc_bench
   ```
   ```bash
   .venv/bin/python -m harness.hotsku_bench
   ```
8. Stop everything:
   ```bash
   docker compose down
   ```

## API

| Method | Path | What it does |
|---|---|---|
| POST | `/reservations` | Hold stock. 201 held, 409 out of stock, 422 key reused with a different body |
| POST | `/checkout` | Pay for a reservation (`reservation_id`) or a cart (`customer` + `lines`). 201 confirmed, 402 declined, 202 payment being checked, 409 out of stock or hold expired |
| GET | `/orders/{id}` | Order status, payment status and where it ships from |
| GET | `/orders/{id}/allocation/explain` | Why those locations were chosen |
| GET | `/stock/{sku}` | Per location: available, held, sold, safety stock, number of shards |
| POST | `/admin/skus/{sku}/shards` | Split an item's stock into N shards |
| GET | `/health` | Database reachable |
| GET | `/metrics` | Counts of orders by step, holds by status and stock moves by cause |

Both POST endpoints need an `Idempotency-Key` header.

Example:

```http
POST /checkout
Idempotency-Key: k-77
Content-Type: application/json

{ "customer": { "lat": 12.97, "lon": 77.59 },
  "lines": [ { "sku": "SKU01", "qty": 1 }, { "sku": "SKU02", "qty": 1 } ] }
```

## Code layout

```
app/engine/    logic with no database or network: optimiser, saga steps, shard choice
app/store/     schema.sql and every database query
app/saga.py    checkout steps, undo, re-plan at checkout
app/workers/   sweeper and recovery loops
app/api/       HTTP routes
harness/       data generator, mock payment, load test, kill test, checks, benchmarks
tests/         28 tests: races, expiry, payment outcomes, crashes, idempotency, Level 3
```

## Known limits

- Every unit has the same price (`PRICE_MINOR`).
- The best plan is guaranteed only within the top 20 locations and up to 4 boxes. Past that,
  StockFlow uses a simpler plan and marks it `optimal: false`.
- Distance is a straight line, not road distance.
- An unresolved payment is re-checked every 15 seconds, not with a growing delay.
- Hot items are split by an admin call, not detected automatically.
- The admin route has no login. Postgres is a single instance.

## Next steps

Per-item prices, growing retry delays with an alert for long-unresolved payments, automatic
hot-item detection, road distance, a login for admin routes, and a standby Postgres.
