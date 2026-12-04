"""DoD checks. --wait-reserved N: poll up to N seconds for reserved stock to reach 0."""
import sys
import time

import psycopg

from harness.common import DB

CHECKS = {
    "sold + reserved + available = initial, per SKU and node": """
        SELECT sku, node_id FROM stock_shards GROUP BY 1,2
        HAVING sum(sold) + sum(reserved) + sum(available) != sum(initial)""",
    "no node below safety stock (shard 0 untouched)": """
        SELECT sku, node_id FROM stock_shards WHERE shard_no = 0 AND (available != initial)""",
    "sold at each node = what confirmed orders allocated there": """
        WITH alloc AS (
          SELECT a.key AS node_id, l->>'sku' AS sku, sum((l->>'qty')::int) AS qty
            FROM orders o, jsonb_each(o.allocation) a, jsonb_array_elements(a.value) l
           WHERE o.step IN ('ALLOCATED','CONFIRMED') GROUP BY 1,2),
        sold AS (SELECT sku, node_id, sum(sold) AS qty FROM stock_shards GROUP BY 1,2)
        SELECT coalesce(a.sku, s.sku), coalesce(a.node_id, s.node_id) FROM alloc a
          FULL JOIN sold s USING (sku, node_id)
         WHERE coalesce(a.qty, 0) != coalesce(s.qty, 0)""",
    "every allocation node had initial stock": """
        SELECT o.id FROM orders o, jsonb_each(o.allocation) a
         WHERE NOT EXISTS (SELECT 1 FROM stock_shards s WHERE s.node_id = a.key AND s.initial > 0)""",
}


def main():
    wait = int(sys.argv[sys.argv.index("--wait-reserved") + 1]) if "--wait-reserved" in sys.argv else None
    ok = True
    with psycopg.connect(DB, autocommit=True) as c:
        for name, sql in CHECKS.items():
            rows = c.execute(sql).fetchall()
            print(f"{'PASS' if not rows else 'FAIL'}  {name}" + (f"  e.g. {rows[:3]}" if rows else ""))
            ok &= not rows
        if wait is not None:
            deadline = time.time() + wait
            while (r := c.execute("SELECT coalesce(sum(reserved),0) FROM stock_shards").fetchone()[0]) and time.time() < deadline:
                time.sleep(5)
            print(f"{'PASS' if not r else 'FAIL'}  reserved = 0 within {wait}s (now {r})")
            ok &= not r
        print(c.execute("""SELECT step, count(*) FROM orders GROUP BY 1 ORDER BY 1""").fetchall())
    sys.exit(0 if ok else 1)


if __name__ == "__main__":
    main()
