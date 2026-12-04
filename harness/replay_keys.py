"""Replay 500 recorded idempotency keys: responses must be byte-identical, and no new orders appear."""
import json
import random

import httpx
import psycopg

from harness.common import API, DB, OUT


def main(n=500):
    log = [json.loads(l) for l in (OUT / "requests.jsonl").read_text().splitlines() if l]
    sample = random.Random(7).sample([x for x in log if x["code"] in (201, 202, 402, 409)
                                      and '"IN_PROGRESS"' not in x["resp"]], n)  # IN_PROGRESS was never final
    count = lambda: psycopg.connect(DB).execute(
        "SELECT (SELECT count(*) FROM orders), (SELECT count(*) FROM reservations)").fetchone()
    before = count()
    bad = []
    with httpx.Client(base_url=API, timeout=60) as http:
        for x in sample:
            r = http.post(x["path"], json=x["body"], headers={"Idempotency-Key": x["key"]})
            if (r.status_code, r.text) != (x["code"], x["resp"]):
                bad.append((x["key"], x["code"], r.status_code))
    after = count()
    print(f"replayed {n}: {n - len(bad)} identical, {len(bad)} different; "
          f"orders/reservations before {before} after {after}")
    assert not bad, bad[:5]
    assert before == after, "replay created new orders"
    print("PASS")


if __name__ == "__main__":
    main()
