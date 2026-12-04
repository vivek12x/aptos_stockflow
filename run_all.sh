#!/usr/bin/env bash
# One command: start Docker, start StockFlow, run every test, the kill test and both benchmarks.
# Results land in harness/out/ and docs/charts/. Exits non-zero if anything fails.
#   MODE=hard ./run_all.sh   for random kills + both servers killed at once
set -euo pipefail
cd "$(dirname "$0")"
PY=.venv/bin/python
PG=postgresql://aptos:aptos@localhost:5433

if ! docker info >/dev/null 2>&1; then
  command -v colima >/dev/null && colima start || { echo "start Docker first"; exit 1; }
fi
[ -x "$PY" ] || python3 -m venv .venv
$PY -m pip install -q -r requirements.txt -r requirements-harness.txt

docker compose up -d --build
until curl -sf localhost:8080/health >/dev/null; do sleep 1; done
echo "StockFlow is up: http://localhost:8080/dashboard"

docker compose exec -T postgres psql -U aptos -tc "SELECT 1 FROM pg_database WHERE datname='aptos_test'" \
  | grep -q 1 || docker compose exec -T postgres createdb -U aptos aptos_test
TEST_DATABASE_URL=$PG/aptos_test $PY -m pytest -q

./harness/chaos.sh | tee harness/out/chaos.log
$PY -m harness.alloc_bench | tee harness/out/alloc_bench.log
BENCH_DB=$PG/aptos_bench $PY -m harness.hotsku_bench | tee harness/out/hotsku_bench.log
echo "ALL PASSED"
