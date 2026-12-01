#!/bin/sh
# Record event logs for the runs the report's Spark UI screenshots come from, then screenshot each slowest stage.
#   pipeline_after       the current pipeline (cache on, one-pass quarantine, window join), both seasons
#   pipeline_no_cache    the same with every cache() disabled: the "before" of the caching fix
#   bench_trades_x4_broadcast / bench_trades_x4_window   the join benchmark's bottleneck and its fix, 4x trades
# Pipeline runs publish under data/lake/uicapture/ so the real lake's latest run is untouched.
set -e
cd "$(dirname "$0")/.."
PY=.venv/bin/python
EV=data/spark-events
mkdir -p $EV
export SPARK_EVENTLOG_DIR=$EV
app() { ls -t $EV | head -1 | sed 's/^eventlog_v2_//; s/\.zstd$//; s/\.lz4$//; s/\.inprogress$//'; }

$PY scripts/spark_pipeline.py --lake-subdir uicapture > logs/ui_pipeline_after.log 2>&1
A1=$(app)
$PY scripts/spark_pipeline.py --lake-subdir uicapture --no-cache > logs/ui_pipeline_no_cache.log 2>&1
A2=$(app)
$PY scripts/benchmark_joins.py --workload trades --scales 4 --reps 1 --variants range_broadcast \
    --results-name uicapture_trades_broadcast > logs/ui_bench_broadcast.log 2>&1
A3=$(app)
$PY scripts/benchmark_joins.py --workload trades --scales 4 --reps 1 --variants window \
    --results-name uicapture_trades_window > logs/ui_bench_window.log 2>&1
A4=$(app)
unset SPARK_EVENTLOG_DIR
$PY scripts/capture_spark_ui.py --label "$A1=pipeline_after" --label "$A2=pipeline_no_cache" \
    --label "$A3=bench_trades_x4_broadcast" --label "$A4=bench_trades_x4_window" > logs/ui_capture.log 2>&1
cat logs/ui_capture.log

# Added November 27: raw data size in memory, and the pipeline at 2/4/8/10 cores (about 25 minutes).
$PY scripts/measure_raw_size.py > logs/raw_size.log 2>&1
cat logs/raw_size.log | grep -v WARN
$PY scripts/measure_core_scaling.py > logs/core_scaling.log 2>&1
tail -40 logs/core_scaling.log
