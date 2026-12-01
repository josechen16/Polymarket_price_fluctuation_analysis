"""Check that two committed runs hold identical tables (bidirectional exceptAll, an exact multiset test).

    python scripts/compare_storage.py                       # latest local vs latest MinIO -> reports/storage_comparison.json
    python scripts/compare_storage.py --left local:<run_id> --right local --out reports/strategy_comparison.json

A side is `local` or `minio`, optionally `:<run_id>`; without a run id the latest committed run is used.
"""
from __future__ import annotations

import argparse
import json

from lake import ROOT, Storage, lake_root, make_spark

TABLES = ["gold_aligned_prices", "gold_minute_features", "silver_market_prices", "silver_trade_minutes", "quarantine"]


def side(spec: str, spark):
    storage, _, run = spec.partition(":")
    store = Storage(spark, lake_root(storage))
    run = run or store.latest_committed()
    store.manifest(run)                      # refuses an uncommitted run
    return storage, store, run


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--left", default="local")
    parser.add_argument("--right", default="minio")
    parser.add_argument("--out", default="reports/storage_comparison.json")
    args = parser.parse_args()
    needs_minio = "minio" in (args.left.split(":")[0], args.right.split(":")[0])
    spark = make_spark("nba-compare-runs", "local[8]", 16, "minio" if needs_minio else "local")
    try:
        (ls, left, lr), (rs, right, rr) = side(args.left, spark), side(args.right, spark)
        out = {"left": f"{ls}:{lr}", "right": f"{rs}:{rr}",
               "left_strategy": left.manifest(lr).get("strategy"), "right_strategy": right.manifest(rr).get("strategy"),
               "comparison": "bidirectional exceptAll (exact multiset)", "tables": {}}
        for table in TABLES:
            a, b = spark.read.parquet(left.uri("runs", lr, table)), spark.read.parquet(right.uri("runs", rr, table))
            out["tables"][table] = {"rows": a.count(), "left_minus_right": a.exceptAll(b).count(),
                                    "right_minus_left": b.exceptAll(a).count()}
        out["identical"] = all(v["left_minus_right"] == 0 == v["right_minus_left"] for v in out["tables"].values())
        (ROOT / args.out).write_text(json.dumps(out, indent=2))
        print(json.dumps(out, indent=2))
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
