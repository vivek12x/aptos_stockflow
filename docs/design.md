# StockFlow design

## 1. What I was solving

A retailer runs a 10-minute flash sale on 50 scarce items, with stock spread over 5 warehouses and 200 stores. Their old system went wrong in three ways. It sold 1,800 units it did not have, it shipped single orders in 3 or 4 boxes, and abandoned carts kept stock locked for hours.

The API itself is small: reserve stock, check out, look at an order. What made the project hard were the problems underneath it:

1. Two servers must never sell the same last unit, and I didn't want a global lock that turns the whole sale into one queue.
2. A payment call that times out has not succeeded and has not failed. If I guess wrong, either the customer pays twice or someone gets stock for free.
3. Picking where to ship from is a set cover problem. Picking the nearest location for each item is exactly what split orders into several boxes.
4. A server can be killed between any two lines of code, and the other server has to be able to finish whatever it left behind.

Of these, the one I spent the most time on was the fourth one combined with the second: a server dying in the middle of a charge.

## 2. Assumptions I made

The spec left some things open, so I decided them early:

1. Stock is reserved at specific locations when the reservation is made, not from one network-wide pool. The rule "available + reserved + sold = initial" has to hold for every item at every location, and this keeps it checkable. To avoid getting stuck with an early, worse choice, checkout runs the optimiser again and switches only if it finds a strictly better plan.
2. Safety stock lives in its own row (shard 0) that selling code never reads. I preferred this to a `WHERE` clause that every future query would have to remember.
3. One location is one shipment, so "fewest shipments" means "fewest locations".
4. Distance is straight-line kilometres to the customer.
5. Money is stored in integer minor units with one flat price per unit.
6. Holds last 5 minutes.
7. Checkout accepts either a reservation id or the cart lines directly, because the last-unit race in the spec checks out without reserving first.

## 3. How it is put together

```
 shoppers ──► nginx ──┬──► api-1 ─┐
                      └──► api-2 ─┼──► Postgres (all state)
                                  └──► payment provider (mock)
```

nginx splits traffic between two identical FastAPI servers. Neither server keeps anything important in memory; everything lives in Postgres. That is the whole reason a `kill -9` is survivable: the other server reads the same database and carries on.

Each server also runs four small background loops:

1. A sweeper that releases expired holds every second.
2. A recovery loop that picks up orders whose owner has gone quiet.
3. A hot-item detector that splits an item's stock into shards when it gets busy.
4. A heartbeat, so the dashboard can show which servers are alive.

I left out Redis and Kafka on purpose. Every guarantee in this system needs a transaction. With a second store, a crash at the wrong moment leaves two sources of truth that disagree. One Postgres was fast enough for this sale, and in production I would give it a hot standby rather than add another store.

The mock payment provider declines 15% of charges and times out on 5%. It stores charges on disk, so it remembers them after a restart, and it can be asked whether a given order was charged.

## 4. The data

The main table is `stock_shards`, with one row per item, location and shard. It has a Postgres `CHECK` that `available + reserved + sold = initial`, and every column must stay at zero or above. Even if my code had a bug, the database would refuse to oversell.

Around it are:

1. `reservations` and `reservation_lines`: what is held, where it came from, and when the hold expires.
2. `orders`: which checkout step each order is on, who is working on it, and until when (the lease).
3. `idempotency_keys`: each key with the exact response it produced.
4. `stock_ledger`: every stock movement and why it happened, written in the same transaction as the movement itself. This lets me replay the whole sale afterwards.

## 5. How each part works

### 5.1 Not overselling

Taking stock is a single statement:

```sql
UPDATE stock_shards SET available = available - :qty, reserved = reserved + :qty
 WHERE sku = :sku AND node_id = :node AND shard_no = :shard AND available >= :qty
```

If two servers go for the last unit, Postgres locks the row. One update changes it, and the other finds `available >= qty` is now false and changes nothing. There is never a moment where Python has read a number that is already out of date.

### 5.2 Holds that actually expire

A hold lasts 5 minutes. Both servers run the sweeper, and they use `FOR UPDATE SKIP LOCKED`, so they share the work and never release the same hold twice. When checkout starts, the reservation moves from `HELD` to `CHECKOUT`. The sweeper only looks at `HELD`, so stock can't be released while someone is paying.

### 5.3 Checkout as a list of saved steps

An order moves through these steps:

```
RESERVATION_CONFIRMED → PAYMENT_PENDING → PAID → ALLOCATED → CONFIRMED
                                       ↘ PAYMENT_DECLINED
                                       ↘ PAYMENT_UNKNOWN → PAID … or FAILED
```

I followed two rules throughout:

1. Save the step before doing the thing. For example, the order is marked `PAYMENT_PENDING` in Postgres before the provider is called.
2. Every move is guarded: `UPDATE orders SET step = :to WHERE id = :id AND step = :from`. If nothing changed, someone else already moved this order and this server backs off. Undo actions like releasing stock or refunding only happen after winning that move.

### 5.4 When the payment answer is unknown

A timeout moves the order to `PAYMENT_UNKNOWN`, and the stock stays held. Recovery then asks the provider "was order X charged?" and never charges again. Charges are keyed by order id anyway, so a duplicate call couldn't double-charge.

If the provider is down, recovery waits longer between tries: 2 s, 4 s, 8 s, up to 5 minutes. After 5 minutes it logs an alert and counts the order as a stuck payment in `/metrics`.

### 5.5 Picking up after a crash

The server working on an order holds a 15-second lease on it. If the lease runs out, the recovery loop on either server claims the order and continues from the saved step.

The careful case is a server that died while the order said `PAYMENT_PENDING`. The charge may or may not have reached the provider, so recovery treats it exactly like an unknown payment: ask, don't charge.

I chose leases over electing a leader because there is nothing to elect and nothing to fail over. Both servers recover, and the guarded steps stop them from doing the same work twice.

### 5.6 Asking twice gives the same answer

Every write needs an `Idempotency-Key`. The first request claims it with an `INSERT`, and the response is stored byte for byte. A repeat with the same key and body gets those exact bytes back; a repeat with a different body gets a 422.

If the repeat arrives while the first request is still running, it waits up to 4 seconds, then answers "in progress" so the client can ask again. If the first request's server died, the retry rebuilds the answer from the order or reservation it created. If it created nothing and the key is more than 10 seconds old, the retry takes the key over and does the work itself.

### 5.7 Choosing where to ship from

The goal is the fewest shipments first, then the shortest distance. The search works like this:

1. If any item doesn't have enough stock anywhere, answer "out of stock" immediately.
2. Take the item held by the fewest locations. Every valid plan must include one of them, so only those are worth trying first.
3. Keep the best plan found so far and drop any branch that can't beat it.
4. Stop after 20,000 steps or past 4 shipments, fall back to a simpler search, and mark the answer as not proven optimal.

At checkout the search runs again over the stock the order already holds plus whatever is free now, and switches only if the result is strictly better.

### 5.8 Hot items

When thousands of people want the same item, they all wait on the same row. I split that item's stock at each location into several rows (shards). Each buyer starts at a shard picked from a hash of their reservation and moves on to the others, so no unit is stranded in a shard nobody checks.

The detector does this by itself: more than 50 reservations in 10 seconds splits the item into 8 shards. A Postgres advisory lock makes sure only one server does the split.

### 5.9 "Why did my order ship from there?"

`GET /orders/{id}/allocation/explain` shows the plan that was chosen, what the nearest-location approach would have done, why each nearby location lost, and the smallest stock change that would have saved a box. It is saved at the moment of the decision, so it explains what really happened, not a recalculation.

## 6. What happens when things break

1. **Two servers want the last unit.** One wins and the other gets a 409.
2. **A server is killed before or after calling the payment provider.** Within 15 seconds the other server takes over and asks the provider what happened.
3. **The provider times out or goes down.** The stock stays held and recovery keeps asking, waiting longer each time.
4. **A client retries.** It gets the same answer and no second order.
5. **Both servers are killed at once.** Nothing is lost, because it is all in Postgres, and every order finishes after the restart.
6. **A killed server stops answering.** nginx gives up on it after 1 second to connect or 5 seconds to reply, and sends the request to the other server.

## 7. What I traded away

1. The sweeper can be up to a second late. I accepted that to keep expiry inside Postgres transactions instead of using Redis timeouts.
2. An unknown payment keeps stock held until it is resolved. That is slower than guessing, but guessing loses money or stock.
3. The exact search has a budget, so very large orders get a "good" plan rather than a proven best one.
4. Recovery can take up to 15 seconds to notice a dead server. That is the price of not running a leader election.
5. Shards add rows and need a sweep path for leftover units.
6. One Postgres is simple, but it is a single point of failure.

## 8. How I know it works

1. I ran 50 buyers for one unit through both servers at once. Exactly one got it.
2. In the hard test I killed a random server three times, killed the payment provider, then killed both servers together, and sent a second wave of shoppers afterwards. Every order finished.
3. After that run I checked every finished order against the payment provider. All 1,278 confirmed orders were charged, and none of the 649 declined or failed ones were.
4. I replayed 500 requests with their original keys. All 500 answers came back identical, and no new orders were created.
5. Held stock dropped to zero within 325 seconds of the test ending.
6. Replaying the full stock ledger showed stock never went negative and safety stock was never touched.
7. On 2,000 random carts, orders split into several boxes went from 96.7% with the nearest-location approach to 11.6%. On live orders, 640 out of 645 plans were proven optimal.
8. Splitting a hot item over 16 shards took it from 823 to 4,689 reservations per second.

## 9. Bugs that only real load found

Unit tests passed the whole time. These only showed up when I ran the full system under load and kills:

1. The p95 latency looked like 10.5 s. nginx's own timing showed the servers were answering in about 1.4 s, and the slow part was my single-process load generator. Spreading it over 8 processes brought the reported p95 down to 1.9 s.
2. At 500 clients nginx ran out of file handles and returned 500 errors. I raised its limit.
3. A server restarting mid-sale re-ran schema setup, which took table locks and deadlocked live checkouts. Now it checks a version number first and skips setup.
4. CI installed a newer library version than my machine had and crashed. I pinned every dependency.
5. A killed container doesn't refuse connections; it just goes silent, so nginx waited 60 seconds. I cut that to 1 second to connect and 5 to reply.
6. A server dying right after claiming an idempotency key left retries waiting forever. That is why retries can now take over a stale key.
7. The money check caught a server whose lease had run out refunding an order that the other server had already confirmed. Now a refund only happens after winning the move to `FAILED`.

## 10. What is missing and what I'd do next

If I had another week, in this order:

1. Give Postgres a synchronous standby with automatic failover, since it is the one thing that can stop the whole sale.
2. Close a small gap in refunds. If a server dies right after marking an order failed but before sending the refund, the customer stays charged. A `REFUND_PENDING` step that recovery retries would fix it.
3. Put auth on the admin resharding route and send stuck-payment alerts to a pager instead of just logs.
4. Use real road distance, carrier rates and per-item prices.
5. Merge shards back together once a sale cools down.
