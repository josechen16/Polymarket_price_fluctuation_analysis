"""What does caching buy the pipeline? Lecture 14; the proposal promised a before/after comparison.

    python scripts/bench_caching.py --reps 3

Runs the full two-season pipeline (local disk, window join) alternately with its cache() calls on
and off (spark_pipeline.py --no-cache), --reps times each, after one discarded warm-up run. Every run
publishes under <lake>/_cache_bench/runs/ (never visible to real consumers), and that namespace is
deleted at the end. Wall time and the per-step timings come from each run's committed manifest. The
pipeline runs several actions over the same DataFrames (counts, validation, writes), so without
caching each action recomputes the lineage from the raw Parquet. Results go to
reports/caching_benchmark.json.
"""
from __future__ import annotations

import argparse
from datetime import datetime, timezone
import json
import shutil
import statistics
import subprocess
import sys

from lake import LOCAL_LAKE, MANIFEST, ROOT, new_run_id, require

NAMESPACE = "_cache_bench"


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--reps", type=int, default=3)
    args = parser.parse_args()
    space = LOCAL_LAKE / NAMESPACE
    require(not space.exists(), f"{space} exists; delete it first")
    runs = []
    try:
        order = [("cache", True)] + [(mode, on) for _ in range(args.reps) for mode, on in [("cache", True), ("no_cache", False)]]
        for i, (mode, on) in enumerate(order):
            run_id = new_run_id(f"cachebench-{mode}-")
            cmd = [sys.executable, str(ROOT / "scripts/spark_pipeline.py"), "--lake-subdir", NAMESPACE, "--run-id", run_id]
            done = subprocess.run(cmd + ([] if on else ["--no-cache"]), capture_output=True, text=True)
            require(done.returncode == 0, f"{mode} run failed:\n{done.stderr[-2000:]}")
            manifest = json.loads((space / "runs" / run_id / MANIFEST).read_text())
            require(manifest["cache"] == on, "manifest does not record the cache setting")
            record = {"mode": mode, "warmup": i == 0, "run_id": run_id, "elapsed_seconds": manifest["elapsed_seconds"],
                      "timings_seconds": manifest["timings_seconds"], "counts": manifest["counts"]}
            runs.append(record)
            print(f"{mode:9s} warmup={i == 0}  {record['elapsed_seconds']:7.1f}s  {record['timings_seconds']}", flush=True)
        measured = [r for r in runs if not r["warmup"]]
        counts = {json.dumps(r["counts"], sort_keys=True) for r in measured}
        require(len(counts) == 1, "cache and no-cache runs produced different row counts")
        summary = {}
        for mode in ["cache", "no_cache"]:
            rs = [r for r in measured if r["mode"] == mode]
            summary[mode] = {"elapsed_median_s": statistics.median(r["elapsed_seconds"] for r in rs),
                             "elapsed_all_s": [r["elapsed_seconds"] for r in rs],
                             "step_median_s": {k: statistics.median(r["timings_seconds"][k] for r in rs)
                                               for k in rs[0]["timings_seconds"]}}
        summary["slowdown_without_cache"] = round(summary["no_cache"]["elapsed_median_s"] / summary["cache"]["elapsed_median_s"], 2)
        result = {"measured_at_utc": datetime.now(timezone.utc).isoformat(), "reps": args.reps, "storage": "local",
                  "strategy": "window", "identical_counts": True, "summary": summary, "runs": runs}
        (ROOT / "reports/caching_benchmark.json").write_text(json.dumps(result, indent=2))
        print(json.dumps(summary, indent=2))
    finally:
        if space.name == NAMESPACE:            # never delete anything but the benchmark namespace
            shutil.rmtree(space, ignore_errors=True)


if __name__ == "__main__":
    main()
