#!/bin/sh
# Rerun the join benchmark on inputs rebuilt after the November 19 play-clock fix (run November 26).
# Same settings as the published run (logs/bench2_driver.log): 5 reps for range/bucketed/window,
# 3 for broadcast on prices, 1 for broadcast on trades. Broadcast on 8x trades is not rerun: it ran out of
# memory after ~19 minutes on November 19, and that result is kept in reports/benchmark/pre_clockfix/.
set -e
cd "$(dirname "$0")/.."
PY=.venv/bin/python
B=reports/benchmark
mkdir -p $B/pre_clockfix
cp $B/results_prices.json $B/results_trades.json $B/tables.md $B/join_scaling.png $B/pre_clockfix/
for f in $B/plan_prices_*.txt $B/plan_trades_*.txt; do cp "$f" $B/pre_clockfix/; done
rm $B/results_prices.json $B/results_trades.json
[ -d data/lake/bench_inputs_pre_clockfix ] || mv data/lake/bench_inputs data/lake/bench_inputs_pre_clockfix
log() { echo "=== $(date +%H:%M:%S) $*" >> logs/bench3_driver.log; }
log start prices range_smj bucketed window reps=5
$PY scripts/benchmark_joins.py --workload prices --scales 1 4 8 --reps 5 --variants range_smj bucketed window > logs/bench3_prices_main.log 2>&1
log start trades range_smj bucketed window reps=5
$PY scripts/benchmark_joins.py --workload trades --scales 1 4 8 --reps 5 --variants range_smj bucketed window > logs/bench3_trades_main.log 2>&1
log start prices range_broadcast reps=3
$PY scripts/benchmark_joins.py --workload prices --scales 1 4 8 --reps 3 --variants range_broadcast > logs/bench3_prices_broadcast.log 2>&1
log start trades range_broadcast reps=1 scales 1 4
$PY scripts/benchmark_joins.py --workload trades --scales 1 4 --reps 1 --variants range_broadcast > logs/bench3_trades_broadcast.log 2>&1
$PY - <<'EOF'
import json
p = "reports/benchmark/results_trades.json"
r = json.load(open(p))
r["failures"] = [{"scale": 8, "variant": "range_broadcast", "label": "not rerun (out of memory on Nov 19)",
                  "note": "ran out of memory after ~19 min on the pre-fix inputs; see pre_clockfix/results_trades.json"}]
r["inputs"].setdefault("8", json.load(open("reports/benchmark/pre_clockfix/results_trades.json"))["inputs"]["8"])
json.dump(r, open(p, "w"), indent=2)
EOF
$PY scripts/plot_benchmark.py > logs/bench3_plot.log 2>&1
log end
