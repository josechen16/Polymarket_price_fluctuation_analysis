#!/bin/sh
cd "$(dirname "$0")/.."
exec .venv/bin/python scripts/spark_pipeline.py --seasons "${SEASON:-2024-25}" --lake-subdir demo --ui --hold-ui
