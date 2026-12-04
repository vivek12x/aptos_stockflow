#!/usr/bin/env bash
# Full DoD run under failure.
#   MODE=single (default): kill -9 api-1 once, mid-load.
#   MODE=hard: kill a random server at a random moment 3 times, then kill BOTH at once.
# Then: invariants, replay 500 keys, reserved = 0 within 6 minutes, ledger audit, allocation report.
set -euo pipefail
cd "$(dirname "$0")/.."
PY=${PY:-.venv/bin/python}
N=${N:-5000}
MODE=${MODE:-single}

kill9() { echo ">>> $(date +%T) kill -9 $*"; docker kill -s KILL "$@" >/dev/null; }

chaos_single() { sleep "${KILL_AFTER:-3}"; kill9 api-1; }

chaos_hard() {
  for _ in 1 2 3; do
    sleep "0.$((RANDOM % 9 + 1))"
    victim=api-$((RANDOM % 2 + 1))
    kill9 "$victim"; sleep 1
    echo ">>> $(date +%T) restart $victim"; docker start "$victim" >/dev/null
  done
  kill9 mock-payment; sleep 2   # the card provider dies too: in-flight charges become UNKNOWN
  echo ">>> $(date +%T) restart mock-payment"; docker start mock-payment >/dev/null
  sleep 1
  kill9 api-1 api-2; sleep 3
  echo ">>> $(date +%T) restart both"; docker start api-1 api-2 >/dev/null
}

$PY -m harness.generator
start=$(date +%s)
$PY -m harness.load "$N" &
LOAD=$!
"chaos_$MODE"
wait $LOAD
[ "$MODE" = hard ] && APPEND=1 $PY -m harness.load "$((N / 5))"   # second wave after both servers came back
$PY -m harness.invariant_check
$PY -m harness.replay_keys
docker start api-1 api-2 mock-payment >/dev/null
left=$(( 360 - ($(date +%s) - start) ))
$PY -m harness.invariant_check --money --wait-reserved $(( left > 0 ? left : 0 ))
$PY -m harness.history_check
$PY -m harness.alloc_bench --sale
