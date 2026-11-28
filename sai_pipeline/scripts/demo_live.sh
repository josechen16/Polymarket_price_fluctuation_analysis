#!/bin/sh
# Live demo: run the full pipeline on one season with the Spark UI open at http://127.0.0.1:4040.
# Publishes under data/lake/demo/runs/ so the real lake's latest run is untouched. The session stays open
# after the run (press Enter to stop), so the finished jobs, stages and SQL plans can still be shown.
# Optional: SEASON=2025-26 sh scripts/demo_live.sh
cd "$(dirname "$0")/.."
exec .venv/bin/python scripts/spark_pipeline.py --seasons "${SEASON:-2024-25}" --lake-subdir demo --ui --hold-ui
