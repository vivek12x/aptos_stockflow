#!/usr/bin/env bash
# Full DoD run: seed, load with api-1 killed (kill -9) mid-run, replay keys, invariants, reserved = 0 by 6 min.
set -euo pipefail
cd "$(dirname "$0")/.."
PY=${PY:-.venv/bin/python}
N=${N:-5000}
$PY -m harness.generator
start=$(date +%s)
$PY -m harness.load "$N" &
LOAD=$!
sleep "${KILL_AFTER:-3}"
echo ">>> kill -9 api-1"; docker kill -s KILL api-1
wait $LOAD
$PY -m harness.invariant_check
$PY -m harness.replay_keys
echo ">>> restart api-1"; docker start api-1
left=$(( 360 - ($(date +%s) - start) ))
$PY -m harness.invariant_check --wait-reserved $(( left > 0 ? left : 0 ))
$PY -m harness.history_check
$PY -m harness.alloc_bench --sale
