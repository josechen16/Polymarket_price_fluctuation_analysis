from __future__ import annotations

import argparse
import json
import statistics
import time
from datetime import datetime, timezone

from lake import ROOT, Storage, lake_root, make_spark, new_run_id, require
from spark_pipeline import write_table

TABLE = "gold_minute_features"
STEPS = ["write_data", "readback_validate", "list_objects", "commit", "reader_resolve", "reader_manifest", "reader_prefix"]


def timed(fn):
    t0 = time.perf_counter()
    out = fn()
    return out, time.perf_counter() - t0


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--storage", choices=["local", "minio"], default="local")
    parser.add_argument("--reps", type=int, default=5)
    args = parser.parse_args()
    spark = make_spark("nba-publication-latency", "local[8]", 16, args.storage)
    source = Storage(spark, lake_root("local"))
    bench = Storage(spark, lake_root(args.storage) + "/_publication_bench")
    try:
        require(not bench.committed_runs(), f"{bench.uri('runs')} is not empty; delete it first")
        src_run = source.latest_committed()
        df = spark.read.parquet(source.uri("runs", src_run, TABLE)).cache()
        rows = df.count()
        runs = []
        for rep in range(args.reps + 1):
            run_id = new_run_id("pubbench-")
            t = {}
            _, t["write_data"] = timed(lambda: write_table(df, bench, run_id, TABLE, ["season", "game_month"]))
            n, t["readback_validate"] = timed(lambda: spark.read.parquet(bench.uri("runs", run_id, TABLE)).count())
            require(n == rows, f"read back {n} rows, expected {rows}")
            objects, t["list_objects"] = timed(lambda: bench.list_objects("runs", run_id, TABLE))
            _, t["commit"] = timed(lambda: bench.commit(run_id, {"objects": {TABLE: objects}, "rows": rows}))
            (latest, manifest), t["reader_resolve"] = timed(lambda: (lambda r: (r, bench.manifest(r)))(bench.latest_committed()))
            require(latest == run_id, "the run just committed should be the latest")
            keys = [bench.uri(o["key"]) for o in manifest["objects"][TABLE]]
            n, t["reader_manifest"] = timed(lambda: spark.read.option("basePath", bench.uri("runs", run_id, TABLE))
                                            .parquet(*keys).count())
            require(n == rows, f"manifest read gave {n} rows, expected {rows}")
            _, t["reader_prefix"] = timed(lambda: spark.read.parquet(bench.uri("runs", run_id, TABLE)).count())
            refused = False
            try:
                bench.commit(run_id, {"objects": {}})
            except ValueError:
                refused = True
            require(refused, "a second commit of the same run must be refused")
            if rep:
                runs.append({"rep": rep, "committed_runs_in_namespace": rep + 1, "objects": len(objects),
                             **{k: round(v, 4) for k, v in t.items()}})
            print(f"rep {rep}: " + "  ".join(f"{k}={v:.3f}s" for k, v in t.items()), flush=True)

        med = {s: statistics.median(r[s] for r in runs) for s in STEPS}
        protocol = med["readback_validate"] + med["list_objects"] + med["commit"]
        result = {"storage": args.storage, "lake": bench.root, "measured_at_utc": datetime.now(timezone.utc).isoformat(),
                  "table": TABLE, "rows": rows, "source_run": src_run, "reps": args.reps,
                  "median_seconds": {k: round(v, 4) for k, v in med.items()},
                  "protocol_overhead_seconds": round(protocol, 4),
                  "protocol_overhead_pct_of_write": round(100 * protocol / med["write_data"], 1),
                  "commit_ms": round(1000 * med["commit"], 1),
                  "double_commit_refused_every_rep": True, "runs": runs}
        out = ROOT / "reports/publication_latency.json"
        history = json.loads(out.read_text()) if out.exists() else []
        history = [h for h in history if h["storage"] != args.storage] + [result]
        out.write_text(json.dumps(history, indent=2))
        print(json.dumps({k: v for k, v in result.items() if k != "runs"}, indent=2))
    finally:
        if bench.root.endswith("/_publication_bench"):
            bench.fs.delete(bench._Path(bench.root), True)
        spark.stop()


if __name__ == "__main__":
    main()
