# StockFlow design

## 1. The problem and why it is hard

This project is for a flash sale on 50 scarce items across 5 warehouses and 200 stores, running on two app servers that can be killed at any moment. The old system oversold 1,800 units, split single orders into 3 or 4 separate shipments, and left held stock locked for hours.

Writing the FastAPI endpoints (/reservations and /checkout) is the easy part. Anyone can wire up JSON routes in an hour. The real work is underneath, where four problems decide whether the system actually holds up:

1. Stopping oversells without a global lock. Stock is updated with a conditional row update per item, location, and shard (`UPDATE ... WHERE available >= qty`), and a Postgres CHECK constraint enforces `available + reserved + sold = initial`.
2. Handling payment timeouts. A timeout is neither success nor failure, so it goes into an explicit `PAYMENT_UNKNOWN` state. The stock stays held while we ask the payment provider by order id.
3. Picking where to ship from. Greedy nearest-location picking splits multi-item orders into too many boxes, so the allocator uses exact branch and bound to pick the fewest shipments first and shortest distance second.
4. Recovering after `kill -9`. Every step of the checkout saga is saved to Postgres before the action runs, with a 15-second lease so the other server can pick it up if the owner dies.

Out of these four, I found crash recovery around payment timeouts the hardest. When a server gets killed right in the middle of a charge call, everything in memory is gone and you have no way to know if the payment provider received the request. Saving `PAYMENT_PENDING` before calling the provider and having recovery query `GET /charges/{order_id}` instead of ever charging again is what makes it safe.

## 2. Assumptions

The spec left a few things open, so I made these choices up front:

- Stock is reserved at specific locations (warehouses or stores) when a reservation is created, and then re-planned at checkout.
- Safety stock lives in its own shard (shard 0), and selling code only ever touches shard 1 and above.
- One location equals one shipment.
- Distance is straight-line km from the location to the customer.
- Money is stored as integer minor units, with one flat unit price (`PRICE_MINOR`).
- Holds last 5 minutes.
- Checkout works either with an existing `reservation_id`, or directly with cart lines (reserve and pay in one call).

Two of these mattered most.

First, reserving at specific locations instead of one big network pool. The stock rule `available + reserved + sold = initial` has to hold for every item at every location, so picking locations up front keeps the math honest. The risk is locking into a worse plan if stock opens up somewhere else a minute later. To fix that, checkout runs the optimiser again using the stock the order already holds plus whatever is free right now, and only swaps if the new plan is strictly better.

Second, putting safety stock in shard 0. Instead of hoping every future SQL query remembers to subtract a safety buffer in a WHERE clause, the table structure itself makes it impossible for an online order to touch safety stock.

## 3. Traps I caught before coding

Before writing the code, I mapped out a few ways things could go wrong:

- A hold expires while the customer is paying. Checkout moves the reservation from `HELD` to `CHECKOUT`, and the expiry sweeper only touches `HELD` rows.
- A server dies during the payment call. Recovery treats an expired `PAYMENT_PENDING` lease the same as `PAYMENT_UNKNOWN`: it asks the provider, never charges again.
- An early location choice locks in extra shipments. Checkout re-plans with held plus free stock and swaps only if strictly better.
- A retried request runs twice. The idempotency key is claimed with an INSERT, and the provider charge is keyed by `order_id`.
- A server dies right after claiming an idempotency key, before creating an order or reservation. After 10 seconds, a retry takes over the stale key and runs the request.

Here is how the second trap works step by step when a server dies mid-payment:

1. When checkout starts, the server moves the reservation from `HELD` to `CHECKOUT` so the sweeper will not expire it, and inserts an order at `RESERVATION_CONFIRMED`.
2. Before calling the payment provider, it updates the order to `PAYMENT_PENDING` in Postgres with a 15-second lease.
3. Suppose `kill -9` hits that server right after it sends `/charge`, before it can save the response.
4. After 15 seconds, the other server's recovery loop sees the expired lease on `PAYMENT_PENDING`. Because it knows a charge call might have already gone out, it never calls `/charge` again.
5. Instead, it calls `GET /charges/{order_id}`. If the provider says `CHARGED`, recovery moves the order to `PAID` and finishes allocating the stock. If the provider says `NOT_CHARGED` (404), recovery releases the held stock and marks the order `FAILED`.

## 4. Architecture

Two identical, stateless FastAPI servers sit behind nginx, and Postgres holds all state. Each server runs four background loops: the expiry sweeper, saga recovery, hot-item detection, and a 1-second heartbeat. A mock payment provider (15% decline, 5% timeout, durable and queryable) stands in for a real gateway.

There is no Redis or Kafka. Every guarantee needs a transaction, and adding a second store would mean two places that could disagree after a crash.

For a 10-minute flash sale on 50 items, one Postgres database is fast enough and keeps the design simple. Reserving stock, claiming an idempotency key, moving a saga step, and writing to the stock ledger all happen in regular SQL transactions. For real production, though, one Postgres node is a single point of failure: if that machine goes down, checkout stops. In production I would run Postgres with a hot standby (primary plus synchronous replica with automatic failover) and put a connection pooler like PgBouncer in front of it.

## 5. Key decisions and trade-offs

There were a few places where I had to pick one approach over another:

- Conditional `UPDATE ... WHERE available >= qty` instead of a global lock or read-then-write. Reading stock in Python and updating it afterwards races when two servers run at once, and a global lock slows everyone down. A conditional update lets Postgres enforce the rule atomically, and for hot items, splitting stock into shards spreads updates across multiple rows.
- Sweeper with `SKIP LOCKED` on every server instead of Redis TTLs. It can be up to 1 second late, but it stays inside Postgres transactions.
- Holding stock and querying the provider on `PAYMENT_UNKNOWN` instead of guessing success or failure. Guessing failure risks double-charging on retry, and guessing success risks giving away unpaid stock. The trade-off is that stock stays held until resolved (recovery backs off from 2 s up to 300 s, and logs an alert after 5 minutes).
- Exact branch and bound with a 20,000-step budget instead of greedy or a fixed top-20 cap. Greedy picks the nearest location per item and splits orders into extra boxes. Branch and bound branches on the item with the fewest holders and prunes worse plans early, while the 20,000-step budget keeps it bounded (falling back to top-20 exhaustive above 4 shipments or past the budget).
- Leases plus a recovery loop on every server instead of electing a leader. It takes up to 15 seconds for the other server to take over, but there is no leader election to break.
- Auto-detected sharded counters instead of a per-item queue. Units can get stranded across shards, which the sweep path handles.
- Tight nginx timeouts (1 s connect, 5 s read) instead of the 60 s defaults, so a killed container fails over quickly.

## 6. Evidence from tests

Here is what the tests and benchmarks showed:

- Concurrency: 50 parallel attempts on 1 unit through 2 servers produced 1 winner, enforced by the DB CHECK constraint.
- Stock invariant: replaying the stock ledger in `history_check.py` confirmed stock never went negative and safety stock was never touched.
- Crash survival: crash tests at every saga step and the hard kill test (random kills 3 times, killing the payment provider, and killing both app servers at once) finished all unfinished orders after restart.
- Money reconciliation: every confirmed order matched a charge at the payment provider, and every failed or declined order did not.
- Idempotency: 500 replayed keys returned identical response bytes and created 0 new orders.
- Allocation: split shipments dropped from 96.7% to 11.6% across 2,000 test carts, and 640 of 645 live orders were proven optimal.
- Hot items: throughput went from 823 to 4,689 reservations/s with 16 shards (5.7x).

What convinces me most is the hard kill test combined with the ledger replay and money reconciliation. Killing containers at random, killing the payment provider, and killing both app servers at once, and still seeing every order finish cleanly with matching money and stock, shows the whole system works together under real chaos.

The weakest claim is how much the allocator saves in real shipping costs. The drop from 96.7% to 11.6% split shipments and 640 of 645 optimal orders are real numbers, but the model uses straight-line distance (`haversine_km`) and treats every location as one flat shipment. Real road distance, carrier rates, and warehouse packing limits would change which plan is actually cheapest.

## 7. What I measured and fixed

Running load and kill tests turned up several issues I would not have guessed from reading the code:

- A 10.5 s p95 came from my own single-process load generator, not the servers (nginx logs showed server p95 was 1.4 s). Splitting the load generator across 8 processes brought it down to 1.9 s.
- nginx ran out of file handles at 500 clients and threw HTTP 500s, fixed by raising `worker_rlimit_nofile` to 65535.
- Running `CREATE TABLE IF NOT EXISTS` on every server restart took table locks and deadlocked live checkouts, fixed by checking `schema_meta` first.
- CI pulled a different `opentelemetry-api` version than local, fixed by pinning dependencies.
- A killed container goes silent instead of refusing connections, so nginx waited 60 s until I changed it to 1 s connect and 5 s read.
- Keys orphaned by a crash mid-reservation hung retries until I added stale-key takeover after 10 s.

This taught me to measure before guessing. Checking nginx's own timing (`rt=` vs `urt=`) immediately showed where the slow p95 was coming from, and running real load exposed problems that unit tests never hit.

## 8. Left out on purpose and what I would do next

Some things were left out on purpose for this project: per-item prices, road distance and carrier costs, exact search past 4 shipments, Postgres high availability, auth on `/admin/skus/{sku}/shards`, merging shards back down after a sale, and real paging for stuck payments (right now it only logs and shows up in `/metrics`).

If I had another week, I would build them in this order:

1. Postgres high availability (primary plus standby with automatic failover), because right now the database is the single point of failure.
2. Auth on the admin resharding route and real paging for stuck payments, since both are small changes that prevent big operational problems.
3. Per-item pricing and real carrier/road-distance costs in the allocator, so amounts and shipping plans match real business rules.
4. A background job to merge shards back down once a flash sale ends, so extra rows do not stay in `stock_shards` forever.
