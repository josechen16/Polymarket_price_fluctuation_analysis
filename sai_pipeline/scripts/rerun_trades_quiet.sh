#!/bin/sh
# Quiet rerun of the trades main variants (Nov 28): the final run's trades repetitions overlapped app launches
# at 18:41-18:47, so the same command is repeated with nothing else running. Results go to results_quiet_trades.json
# and plan_quiet_trades_*.txt; the published and results_final_* files are not touched. Load sampled every 30 s.
set -e
cd "$(dirname "$0")/.."
PY=.venv/bin/python
( while true; do
    printf '%s load=%s swap_used=%s\n' "$(date +%H:%M:%S)" "$(sysctl -n vm.loadavg | awk '{print $2}')" \
      "$(sysctl -n vm.swapusage | awk '{print $6}')"
    sleep 30
  done >> logs/quiet_trades_load.log ) &
SAMPLER=$!
trap 'kill $SAMPLER 2>/dev/null' EXIT
echo "=== $(date +%H:%M:%S) start" > logs/quiet_trades.log
$PY scripts/benchmark_joins.py --workload trades --scales 1 4 8 --reps 5 --variants range_smj bucketed window \
  --results-name quiet_trades >> logs/quiet_trades.log 2>&1
echo "=== $(date +%H:%M:%S) end" >> logs/quiet_trades.log
