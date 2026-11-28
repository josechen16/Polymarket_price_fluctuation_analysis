"""Failure-injection test of the snapshot publication protocol (local disk or MinIO).

    python scripts/test_publication.py --storage local
    python scripts/test_publication.py --storage minio

1. Crash after all data is written but before the manifest (spark_pipeline --fail-before-commit).
   Expect: the run's data objects exist, there is no manifest, the set of committed runs and
   the latest committed run are unchanged, and a consumer asking for that run is refused.
2. Try to commit a run id that is already committed. Expect: refused, manifest unchanged.
Results are appended to reports/publication_tests.json.
"""
from __future__ import annotations

import argparse
from datetime import datetime, timezone
import json
import subprocess
import sys

from lake import ROOT, Storage, lake_root, make_spark, new_run_id, require


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--storage", choices=["local", "minio"], default="local")
    args = parser.parse_args()
    crash_id = new_run_id("crashtest-")

    spark = make_spark("nba-publication-test", "local[2]", 4, args.storage)
    store = Storage(spark, lake_root(args.storage))
    before = store.committed_runs()
    require(before, "need at least one committed run first (run spark_pipeline.py)")
    latest_before = store.latest_committed()
    spark.stop()

    crashed = subprocess.run([sys.executable, str(ROOT / "scripts/spark_pipeline.py"), "--storage", args.storage,
                              "--run-id", crash_id, "--fail-before-commit"], capture_output=True, text=True)

    spark = make_spark("nba-publication-test", "local[2]", 4, args.storage)
    store = Storage(spark, lake_root(args.storage))
    try:
        results = {"storage": args.storage, "lake": store.root, "tested_at_utc": datetime.now(timezone.utc).isoformat()}
        data_written = store.exists("runs", crash_id, "gold_aligned_prices")
        after = store.committed_runs()
        try:
            store.manifest(crash_id)
            consumer_refused = False
        except ValueError:
            consumer_refused = True
        results["crash_before_commit"] = {
            "run_id": crash_id, "pipeline_exit_code": crashed.returncode,
            "simulated_crash_message_seen": "fail-before-commit" in crashed.stderr,
            "data_objects_present": data_written, "manifest_present": store.exists("runs", crash_id, "_manifest.json"),
            "committed_runs_unchanged": after == before,
            "consumer_refused_uncommitted_run": consumer_refused}
        c = results["crash_before_commit"]
        c["latest_committed_unchanged"] = store.latest_committed() == latest_before
        c["passed"] = (c["pipeline_exit_code"] != 0 and c["simulated_crash_message_seen"] and c["data_objects_present"]
                       and not c["manifest_present"] and c["committed_runs_unchanged"] and c["latest_committed_unchanged"]
                       and c["consumer_refused_uncommitted_run"])

        target = latest_before
        original = store.read_text("runs", target, "_manifest.json")
        try:
            store.commit(target, {"note": "second commit attempt"})
            refused = False
        except Exception:  # noqa: BLE001 - ValueError from our check or an IOException from the store
            refused = True
        results["double_commit"] = {"run_id": target, "refused": refused,
                                    "manifest_unchanged": store.read_text("runs", target, "_manifest.json") == original}
        results["double_commit"]["passed"] = refused and results["double_commit"]["manifest_unchanged"]
        results["passed"] = c["passed"] and results["double_commit"]["passed"]
        path = ROOT / "reports/publication_tests.json"
        history = json.loads(path.read_text()) if path.exists() else []
        history.append(results)
        path.write_text(json.dumps(history, indent=2))
        print(json.dumps(results, indent=2))
        require(results["passed"], "publication protocol test FAILED")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
