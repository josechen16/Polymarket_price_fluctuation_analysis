#!/bin/sh
# Rerun the join benchmark on the post-fix inputs after the lake moved out of iCloud sync (data.nosync, November 27).
# Same settings as the published run and the November 26 rerun (rerun_benchmark_postfix.sh), reusing its inputs.
# The benchmark writes results_<workload>.json and plan_<workload>_*.txt in place; this script saves them as
# results_clean_*, plan_clean_*, tables_clean.md and join_scaling_clean.png, then restores the published files
# from reports/benchmark/pre_clockfix/. Machine load is sampled every 30 s into logs/bench4_load.log.
set -e
cd "$(dirname "$0")/.."
PY=.venv/bin/python
B=reports/benchmark
log() { echo "=== $(date +%H:%M:%S) $*" >> logs/bench4_driver.log; }

( while true; do
    printf '%s load=%s fileproviderd=%s dataless_inputs=%s\n' "$(date +%H:%M:%S)" \
      "$(sysctl -n vm.loadavg | awk '{print $2}')" \
      "$(ps -Ao pcpu,comm | awk '/fileproviderd/ {s+=$1} END {print s+0}')" \
      "$(find data/lake/bench_inputs -flags +dataless -type f | wc -l | tr -d ' ')"
    sleep 30
  done >> logs/bench4_load.log ) &
SAMPLER=$!
trap 'kill $SAMPLER 2>/dev/null' EXIT

log start prices range_smj bucketed window reps=5
$PY scripts/benchmark_joins.py --workload prices --scales 1 4 8 --reps 5 --variants range_smj bucketed window > logs/bench4_prices_main.log 2>&1
log start trades range_smj bucketed window reps=5
$PY scripts/benchmark_joins.py --workload trades --scales 1 4 8 --reps 5 --variants range_smj bucketed window > logs/bench4_trades_main.log 2>&1
log start prices range_broadcast reps=3
$PY scripts/benchmark_joins.py --workload prices --scales 1 4 8 --reps 3 --variants range_broadcast > logs/bench4_prices_broadcast.log 2>&1
log start trades range_broadcast reps=1 scales 1 4
$PY scripts/benchmark_joins.py --workload trades --scales 1 4 --reps 1 --variants range_broadcast > logs/bench4_trades_broadcast.log 2>&1
$PY - <<'EOF'
import json
p = "reports/benchmark/results_trades.json"
r = json.load(open(p))
r["failures"] = [{"scale": 8, "variant": "range_broadcast", "label": "not rerun (out of memory on Nov 19)",
                  "note": "ran out of memory after ~19 min on the pre-fix inputs; see pre_clockfix/results_trades.json"}]
r["inputs"].setdefault("8", json.load(open("reports/benchmark/pre_clockfix/results_trades.json"))["inputs"]["8"])
json.dump(r, open(p, "w"), indent=2)
EOF
$PY scripts/plot_benchmark.py > logs/bench4_plot.log 2>&1
log plotted, saving as clean and restoring published files
for w in prices trades; do
  mv $B/results_$w.json $B/results_clean_$w.json
  for f in $B/plan_${w}_*.txt; do mv "$f" "$B/plan_clean_${f#$B/plan_}"; done
done
mv $B/tables.md $B/tables_clean.md
mv $B/join_scaling.png $B/join_scaling_clean.png
cp $B/pre_clockfix/results_prices.json $B/pre_clockfix/results_trades.json $B/pre_clockfix/tables.md $B/pre_clockfix/join_scaling.png $B/
for f in $B/pre_clockfix/plan_prices_*.txt $B/pre_clockfix/plan_trades_*.txt; do cp "$f" $B/; done
log end
