"""Replay stock_ledger in order and prove, per SKU and node, that stock never went negative, the
safety shard was never touched, and the replay rebuilds today's numbers exactly."""
import sys

import psycopg

from harness.common import DB


def main():
    with psycopg.connect(DB) as c:
        if c.execute("SELECT count(*) FROM stock_ledger WHERE shard_no = 0").fetchone()[0]:
            print("FAIL  ledger touched a safety shard"); sys.exit(1)
        # sellable totals per (sku, node): resharding moves units between shard rows, not in or out
        state = {(s, n): [i, 0, 0] for s, n, i in c.execute(
            "SELECT sku, node_id, sum(initial) FROM stock_shards WHERE shard_no >= 1 GROUP BY 1,2")}
        bad, rows = [], 0
        with c.cursor(name="ledger") as cur:  # server-side cursor: ledger can be large
            cur.execute("SELECT seq, sku, node_id, d_available, d_reserved, d_sold FROM stock_ledger ORDER BY seq")
            for seq, sku, node, da, dr, ds in cur:
                st = state[(sku, node)]
                st[0] += da; st[1] += dr; st[2] += ds
                rows += 1
                if min(st) < 0:
                    bad.append((seq, sku, node, tuple(st)))
        now = {(s, n): [a, r, d] for s, n, a, r, d in c.execute(
            """SELECT sku, node_id, sum(available), sum(reserved), sum(sold) FROM stock_shards
                WHERE shard_no >= 1 GROUP BY 1,2""")}
    drift = [k for k in now if now[k] != state[k]]
    print(f"{'PASS' if not bad else 'FAIL'}  {rows} ledger rows replayed, never negative" + (f" e.g. {bad[:3]}" if bad else ""))
    print(f"{'PASS' if not drift else 'FAIL'}  replay rebuilds current stock" + (f" e.g. {drift[:3]}" if drift else ""))
    print("PASS  safety shard never touched")
    sys.exit(1 if bad or drift else 0)


if __name__ == "__main__":
    main()
