# CLAUDE.md: aptos-p1 (Omnichannel Inventory Reservation and Allocation)

Time-boxed competition build. PLAN.md is the source of truth. Read the relevant section before touching an area.

## Stack
Python 3.12, FastAPI, psycopg 3 (async pool), Postgres 16, nginx, pytest, httpx, matplotlib (harness only).
No Redis, no Kafka, no new components. All state lives in Postgres.

## Non-negotiables (an oversell is an automatic fail)
- Stock changes only through conditional updates: `UPDATE ... WHERE available >= $qty`. Never read-then-write.
- `CHECK (available + reserved + sold = initial)` on `stock_shards`. Never drop or loosen it.
- Safety stock is shard 0. Online code only touches `shard_no >= 1`.
- Lock order: lines sorted by (sku, node_id); shards locked in shard_no order. Retry on deadlock.
- Every stock movement writes a `stock_ledger` row in the same transaction.
- Sweeper expires only `HELD` reservations, using `FOR UPDATE SKIP LOCKED`.
- Saga: save the step **before** the side effect. Every transition is guarded by `WHERE step = <current>`.
- Payment timeout → `PAYMENT_UNKNOWN`, stock stays pinned, query the provider. Never blindly re-charge. `order_id` is the provider idempotency key.
- `PAYMENT_PENDING` with an expired lease is handled exactly like `PAYMENT_UNKNOWN`.
- Every write endpoint requires `Idempotency-Key`: same key with a different body → 422; in progress → wait.
- Money is integer minor units. No floats.

## Layout (PLAN §18)
- `app/engine/`: pure logic, **no I/O** (optimizer, saga, shards).
- `app/api`, `app/workers`, `app/store`: I/O lives here.
- `harness/` stays separate from app code. Tests go in `tests/`.

## Optimiser rules (PLAN §12)
Fewest nodes first, then shortest total distance, then node ids sorted lexicographically.
k = 1..4 over the top 20 candidates; stop at the first feasible k. Otherwise fall back to greedy with `optimal: false`.

## Working style
- Build phase by phase in the order of PLAN §19. Finish and test one phase before starting the next.
- Smallest change that works. No features beyond PLAN.md.
- After each phase, run the tests that phase adds.
- `docs/design.md` must be the user's own reasoning. Only suggest edits; never write it for them.
- Never commit or push yourself. Commits must come from the user's own GitHub account.

## Commit cadence (competition rule: at least one commit every 2 hours)
At the start of each task and whenever you finish a piece of work, run `git log -1 --format=%cr` (or note the absence of commits).
- More than ~90 minutes since the last commit, or a phase just finished: end your reply with one casual line that names a good commit point, e.g.
  "Reservations and the sweeper pass their tests now, so this is a clean point to commit: `reservations: zero oversell, SKIP LOCKED expiry`."
  Use the matching message from the PLAN §19 table.
- More than ~1h45m: put that line first, not last.
- Keep it to one natural sentence tied to the work just done. Don't nag, don't repeat it within the same stretch of work.
