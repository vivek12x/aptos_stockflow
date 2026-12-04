# StockFlow: improvements after Phase 7

Everything here was added after the 8 planned phases were finished. Each entry says what was
wrong or missing, the toy-shop version, what changed, and how it was checked.

| # | Improvement | Result |
|---|---|---|
| 1 | Find and fix the slow p95 | p95 10.5 s → 1.9 s, run time 36 s → 9 s |
| 2 | Fix server errors under real load | 44 errors → 0 |
| 3 | Exact allocation over every location | proven optimal on 640 of 645 live orders (was capped at 20 candidates) |
| 4 | Growing retry delay for unresolved payments + alert | 2, 4, 8 … 300 s; alert after 5 minutes |
| 5 | Automatic hot-item detection | a busy item is split into 8 shards with no admin call |
| 6 | Live dashboard | `http://localhost:8080/dashboard` shows servers, stock and orders every second |
| 7 | Harsher kill test | random kills 3 times, then both servers killed at once |
| 8 | One-command run and CI | `./run_all.sh`, GitHub Actions on every push |
| 9 | Deadlocks when a server restarted mid-sale | schema setup skipped when already applied |
| 10 | CI failed while local tests passed | every dependency pinned to the exact version |
| 11 | Requests hung 60 s after a server was killed | fail over in 1 s; run with a kill 201 s → 18 s |
| 12 | Retries stuck when a server died mid-reservation | a retry takes over the abandoned key |
| 13 | Money reconciliation, durable payment provider | every finished order checked against the provider, provider killed mid-sale |
| 14 | Hot items in the main sale | 3 headline items auto-sharded during the real kill test |

---

## 1. The slow p95 was the test, not StockFlow

**Toy shop:** the shop looked slow, but the real problem was the one person timing every kid
with one stopwatch. They couldn't keep up, so every kid looked slow.

**What was wrong:** the 5,000-shopper run reported p95 = 10.5 s, even for requests that never
touched payment. Two guesses were wrong first:

- CPU in the optimiser: fixed something real (see 3) but did not move p95.
- The servers: sampling showed them under 3% CPU, with every database connection waiting on the
  client.

Logging nginx's own timing settled it: the servers answered in **p50 3 ms, p95 1.36 s**. The load
generator was one Python process trying to drive 500 connections.

**What changed:** `harness/load.py` now splits the shoppers across 8 processes. nginx logs
`rt=` (whole request) and `urt=` (app server time) for every request.

**Result:** the run takes 9 s instead of 36 s, and p95 is 1.9 s. Most of that p95 is the 2 s
payment timeout, which is expected.

## 2. Server errors that only appeared under real load

**Toy shop:** the doorman could only hold 1,024 doors open at once. With 500 kids, each needing
two doors (one in, one to the shopkeeper), he ran out and turned kids away.

**What was wrong:** once the load generator was fixed, 44 requests got HTTP 500. They came from
nginx itself ("Too many open files"), not from the app. The container's limit was 1,024 file
handles, and every proxied request uses two.

**What changed:** `worker_rlimit_nofile 65535` in `nginx.conf` and a matching `ulimits` entry in
`docker-compose.yml`.

**Result:** 0 errors in 5,074 requests.

## 3. Exact allocation over every location

**Toy shop:** before, the shop only looked at its 20 most promising storerooms, so sometimes it
could not promise it had found the best box. Now it asks "who has the rarest toy in this order?",
and only looks at plans that include one of those places. That shrinks the search so much that
it can check every place.

**What was wrong:** with more than 20 locations stocking a cart's items, the answer was marked
`optimal: false`. Sold-out carts also ran the full search before returning 409.

**What changed** (`app/engine/optimizer.py`):

- A fast exit: if the total stock of any item is below the request, return "out of stock"
  straight away.
- Branch and bound over all locations. Any valid plan must include a location that holds the
  item with the fewest holders, so the search branches only on those. It stops early once a
  plan with fewer boxes, or the same boxes and shorter distance, is known.
- A fixed budget of 20,000 search steps keeps the time bounded. Past that, it falls back to the
  old top-20 search and says `optimal: false`.

**Result:** 640 of 645 live orders proven optimal. The other 5 needed more than 4 boxes. The
500 random cases are still checked against a brute-force solver, plus a new test with 61
locations.

## 4. Growing retry delay for unresolved payments

**Toy shop:** if the bank's phone is busy, don't ring every 15 seconds forever. Wait 2 seconds,
then 4, then 8, up to 5 minutes. If it's still unknown after 5 minutes, tell a manager.

**What changed** (`app/workers/recovery.py`): each failed check doubles the wait, up to 300 s,
stored in a new `orders.attempts` column. Payments unresolved for over 5 minutes are logged as
`ALERT` and counted as `stuck_payments` in `/metrics`. The stock stays held the whole time.

**Checked by:** `test_provider_down_backs_off_and_is_flagged_stuck` (waits of 2, 4, 8 s,
flagged after 5 minutes, stock still held).

## 5. Automatic hot-item detection

**Toy shop:** a helper watches the queues. When one shelf gets more than 50 kids in 10 seconds,
the helper splits it into 8 small shelves without asking anyone.

**What changed** (`app/workers/hotspot.py`): every 5 seconds, one server (chosen by a Postgres
advisory lock) counts reservations per item in the last 10 seconds from the stock log. An item
over 50 that still has one shard, and enough stock to split, is spread over 8 shards. The
thresholds are set with `HOT_THRESHOLD`, `HOT_WINDOW_S` and `HOT_SHARDS`.

**Checked by:** `test_hot_sku_is_detected_and_sharded_automatically` (a hot item is split
once, a quiet item is left alone, totals and safety stock are unchanged).

## 6. Live dashboard

**Toy shop:** a big screen in the shop shows which shopkeepers are awake, how many toys are on
the shelves, held and sold, and how many orders are waiting on the bank.

**What changed:** `GET /dashboard` (`app/dashboard.html`) reads `/metrics` every second.
Each server writes a heartbeat row every second (new `heartbeats` table), so "alive" comes from
the database, not from guessing. `/metrics` now also returns stock totals, server liveness and
which server answered.

**Checked by:** killing api-1 by hand; the dashboard showed it as down within 3 seconds.

## 7. Harsher kill test

**Toy shop:** instead of one shopkeeper fainting once, shopkeepers faint at random three times,
then both faint at the same moment. When they wake up, a second wave of kids arrives.

**What changed:** `MODE=hard ./harness/chaos.sh` kills a random server at a random moment three
times, then kills both servers at once, restarts them, and sends a second wave of shoppers. The
replay test covers requests from both waves. `MODE=single` (the default) is the original test.

**Result** (after fixes 9 to 12): 6,082 requests across both waves with 0 server errors (no
500, 502 or 504). 2,152 requests were retried with the same key while servers were down, and every
one got a final answer. All stock checks passed, 500 of 500 replays were identical, held stock
reached 0, and the full stock history replayed cleanly.

## 8. One-command run and CI

**Toy shop:** one button that opens the shop, runs every check, and prints a report.

**What changed:**

- `./run_all.sh` starts Docker if needed, starts StockFlow, runs the tests (against the Docker
  Postgres, so no local Postgres is needed any more), the kill test and both benchmarks. Output
  goes to `harness/out/`.
- `.github/workflows/ci.yml` runs the tests on every push. Triggering it by hand also runs the
  hard kill test and uploads the logs.
- The tests read `TEST_DATABASE_URL` and the hot-item benchmark reads `BENCH_DB`, so both work
  against any Postgres.

## 9. Deadlocks when a server restarted mid-sale

**Toy shop:** every time a shopkeeper woke up, they rearranged the shelf labels before serving
anyone, even if the labels were already right. While they did it, nobody could touch those shelves.

**What was wrong:** the hard kill test produced 4 HTTP 500s, all `deadlock detected`. Each server
ran the full schema setup at start-up. `ALTER TABLE ... IF NOT EXISTS` and
`CREATE INDEX IF NOT EXISTS` still take table-wide locks even when there is nothing to do, and
those locks collided with live checkouts.

**What changed:** a `schema_meta` table records the schema version. A starting server runs the
setup only if the version does not match (`SCHEMA_VERSION` in `app/store/db.py`).

## 10. CI failed while local tests passed

**Toy shop:** the recipe said "flour" but not which brand, and the other kitchen's flour
behaved differently.

**What was wrong:** `requirements.txt` pinned only the 7 main packages. GitHub resolved a newer
`opentelemetry-api` than this machine had, and FastAPI crashed inside its own telemetry code.

**What changed:** every dependency is pinned to the exact version that passes locally
(matplotlib, which only the benchmark uses, stays in `requirements-harness.txt`). Checked in a
fresh environment built from the file alone: 32 tests passed.

## 11. Requests hung after a server was killed

**Toy shop:** when a shopkeeper fainted, the doorman kept knocking on their door for a whole
minute before trying the other one.

**What was wrong:** a killed container does not refuse connections; it goes silent. nginx waited
its default 60 s to connect, and requests already sent to the dead server waited 60 s for a
reply. The first wave of shoppers after a kill had p95 = 60 s.

**What changed:** `proxy_connect_timeout 1s` and `proxy_read_timeout 5s` in `nginx.conf` (first
10 s, then halved). To keep every legitimate answer under 5 s, a retry now waits up to 4 s (was
30 s) for the first call, then answers `IN_PROGRESS`; the load generator, like a real client, asks again with the
same key. A 10 s nginx fail window was also tried and was slower, so it stays at 1 s.

**Result:** 3,000 shoppers with api-1 killed one second in: 201 s → 18 s, every request
completed.

## 12. Retries stuck when a server died mid-reservation

**Toy shop:** a kid's ticket was marked "being handled" by a shopkeeper who fainted before
writing anything down. Every time the kid asked, they were told "still being handled", forever.

**What was wrong:** if a server died after claiming an idempotency key but before creating the
reservation or order, the key stayed `IN_PROGRESS` for good. The hard kill test's replay step hung
for 28 minutes on such keys.

**What changed** (`app/idempotency.py`):

- If the reservation was committed before the crash, a retry rebuilds the answer from it.
- If nothing was created and the key is over 10 s old, a retry claims it with one guarded
  `UPDATE` (only one retry can win) and does the work.
- The replay check skips recorded `IN_PROGRESS` answers, because they were never final.

**Checked by:** two new tests (a retry takes over and reserves exactly once; a retry after a
committed reservation returns it without reserving again) and the hard kill test below.

## 13. Money reconciliation and a durable payment provider

**Toy shop:** at closing time, the shop checks its notebook against the bank statement: every toy
handed over was paid for, and nobody was charged for a toy they didn't get. And the bank keeps its
records even if its lights go out.

**What was wrong:** the mock provider kept charges in memory. If it restarted, a status query would
say "not charged" for a card that was charged, and recovery would release stock for a paid order.
Nothing checked that orders and payments agreed.

**What changed:**

- The mock provider stores charges in SQLite on a Docker volume, like a real provider would.
- `invariant_check.py --money` asks the provider about every finished order: every `CONFIRMED`
  order must be charged, and every declined or failed one must not be (or must be refunded).
- `MODE=hard` now also kills the payment provider mid-sale.
- The first hard run with this check caught a real bug. A server whose lease had run out kept
  working on an order that another server had already confirmed, then refunded it. Now the refund
  only happens if this server wins the guarded `PAID → FAILED` step
  (`test_stale_owner_never_refunds_an_order_another_replica_confirmed`).

**Result:** 6,187 requests across both waves. 1,278 confirmed, 247 declined, 402 failed (charges
lost while the provider was down). Every one of them agrees with the provider, and no order was
left unresolved.

## 14. Hot items in the main sale

**Toy shop:** the busy-shelf helper was only ever tested in a practice room. Now the real sale has
three headline toys that 40% of kids want.

**What changed:** the generator adds `HOT1`, `HOT2` and `HOT3` (60 units at each warehouse), and
40% of shoppers want one. During the kill test the hot-item detector splits all three into 8
shards on its own, and the run reports it.

## Known limits

- Requests already sent to a server when it is killed wait up to 5 s before nginx retries them
  elsewhere.
- One flat unit price; straight-line distance.
- Exact allocation up to 4 shipments and 20,000 search steps; past that, a fallback marked
  `optimal: false`.
- One Postgres instance; no auth on the admin route.
- Shards are never merged back after a sale.
- Stuck-payment alerts go to logs and `/metrics`, not a pager.
