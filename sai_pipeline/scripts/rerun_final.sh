#!/bin/sh
set -e
cd "$(dirname "$0")/.."
mkdir -p logs
PY=.venv/bin/python
B=reports/benchmark
log() { echo "=== $(date +%H:%M:%S) $*" >> logs/final_driver.log; }

( while true; do
    printf '%s load=%s swap_used=%s\n' "$(date +%H:%M:%S)" "$(sysctl -n vm.loadavg | awk '{print $2}')" \
      "$(sysctl -n vm.swapusage | awk '{print $6}')"
    sleep 30
  done >> logs/final_load.log ) &
SAMPLER=$!
trap 'kill $SAMPLER 2>/dev/null' EXIT

[ -d data/lake/bench_inputs_20261126 ] || mv data/lake/bench_inputs data/lake/bench_inputs_20261126
log start prices range_smj bucketed window reps=5
$PY scripts/benchmark_joins.py --workload prices --scales 1 4 8 --reps 5 --variants range_smj bucketed window > logs/final_prices_main.log 2>&1
log start trades range_smj bucketed window reps=5
$PY scripts/benchmark_joins.py --workload trades --scales 1 4 8 --reps 5 --variants range_smj bucketed window > logs/final_trades_main.log 2>&1
log start prices range_broadcast reps=3
$PY scripts/benchmark_joins.py --workload prices --scales 1 4 8 --reps 3 --variants range_broadcast > logs/final_prices_broadcast.log 2>&1
log start trades range_broadcast reps=1 scales 1 4
$PY scripts/benchmark_joins.py --workload trades --scales 1 4 --reps 1 --variants range_broadcast > logs/final_trades_broadcast.log 2>&1
$PY - <<'EOF'
import json
p = "reports/benchmark/results_trades.json"
r = json.load(open(p))
r["failures"] = [{"scale": 8, "variant": "range_broadcast", "label": "not rerun (out of memory on Nov 19)",
                  "note": "ran out of memory after ~19 min on the pre-fix inputs; see pre_clockfix/results_trades.json"}]
json.dump(r, open(p, "w"), indent=2)
EOF
$PY scripts/plot_benchmark.py > logs/final_plot.log 2>&1
log plotted, saving as final and restoring published files
for w in prices trades; do
  mv $B/results_$w.json $B/results_final_$w.json
  for f in $B/plan_${w}_*.txt; do mv "$f" "$B/plan_final_${f#$B/plan_}"; done
done
mv $B/tables.md $B/tables_final.md
mv $B/join_scaling.png $B/join_scaling_final.png
cp $B/pre_clockfix/results_prices.json $B/pre_clockfix/results_trades.json $B/pre_clockfix/tables.md $B/pre_clockfix/join_scaling.png $B/
for f in $B/pre_clockfix/plan_prices_*.txt $B/pre_clockfix/plan_trades_*.txt; do cp "$f" $B/; done

log start UI captures
[ -d data/spark-events_20261127 ] || mv data/spark-events data/spark-events_20261127
sh scripts/capture_ui_runs.sh > logs/final_ui.log 2>&1
APP=$($PY -c "import json; print(json.load(open('reports/figures/spark_ui/index.json'))['pipeline_after']['app_id'])")
$PY scripts/extract_stage_boundaries.py --app "$APP" > logs/final_boundaries.log 2>&1
log end
