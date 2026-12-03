#!/bin/sh
set -e
cd "$(dirname "$0")/.."
mkdir -p logs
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
