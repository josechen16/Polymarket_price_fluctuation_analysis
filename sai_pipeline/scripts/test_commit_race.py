"""Race N concurrent publishers committing the same run, with the old and the new commit.

    python scripts/test_commit_race.py --storage local
    python scripts/test_commit_race.py --storage minio

Lecture 4's concurrency table: on raw S3 a second writer of the same key silently wins ("last write
wins"); Delta Lake avoids that with an atomic create-if-absent of the log entry. This test checks
which of the two our commit is.

  check_then_write   the original commit: "does _manifest.json exist?" then a Hadoop create() with
                     overwrite disabled. Two separate steps, so racing writers can all pass the check.
  atomic             Storage.commit: one create-if-absent (hard link on local disk, conditional
                     PUT with If-None-Match: * on MinIO).

Each trial releases N threads at once (a barrier) to commit N different manifests for one fresh run
id. A correct commit lets exactly one writer succeed, and the surviving manifest is that writer's.
"Lost acknowledged commits" counts writers that were told they committed but whose manifest is gone:
the silent last-write-wins failure. Everything happens under <lake>/_commit_race, which is deleted at
the end, so no reader ever sees these runs. Results are written to reports/commit_race.json.
"""
from __future__ import annotations

import argparse
from datetime import datetime, timezone
import json
import threading
import time

from lake import MANIFEST, ROOT, Storage, lake_root, make_spark, new_run_id, require


def check_then_write(store: Storage, run_id: str, manifest: dict):
    """The commit as it was before November 19: existence check, then create(overwrite=False)."""
    require(not store.exists("runs", run_id, MANIFEST), f"run {run_id} is already committed")
    store.write_text(json.dumps(manifest), "runs", run_id, MANIFEST, overwrite=False)


def atomic(store: Storage, run_id: str, manifest: dict):
    store.commit(run_id, manifest)


def trial(store: Storage, method, writers: int) -> dict:
    run_id = new_run_id("race-")
    barrier = threading.Barrier(writers)
    outcome = [None] * writers

    def writer(i):
        barrier.wait()
        t0 = time.perf_counter()
        try:
            method(store, run_id, {"writer": i, "run": run_id})
            outcome[i] = ("committed", time.perf_counter() - t0)
        except Exception as error:  # noqa: BLE001 - refusals arrive as ValueError or a Java IOException
            outcome[i] = (type(error).__name__ if not hasattr(error, "java_exception") else
                          error.java_exception.getClass().getSimpleName(), time.perf_counter() - t0)

    threads = [threading.Thread(target=writer, args=(i,)) for i in range(writers)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    winners = [i for i, (status, _) in enumerate(outcome) if status == "committed"]
    try:
        survivor = json.loads(store.read_text("runs", run_id, MANIFEST)).get("writer")
        valid_json = True
    except Exception:  # noqa: BLE001
        survivor, valid_json = None, False
    return {"run_id": run_id, "committed": len(winners), "survivor": survivor, "manifest_valid_json": valid_json,
            "lost_acknowledged_commits": len([w for w in winners if w != survivor]),
            "refusals": sorted({s for s, _ in outcome if s != "committed"}),
            "max_commit_ms": round(1000 * max(d for _, d in outcome), 1)}


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--storage", choices=["local", "minio"], default="local")
    parser.add_argument("--writers", type=int, default=8)
    parser.add_argument("--trials", type=int, default=50)
    args = parser.parse_args()
    spark = make_spark("nba-commit-race", "local[2]", 4, args.storage)
    store = Storage(spark, lake_root(args.storage) + "/_commit_race")
    try:
        require(not store.list_dirs("runs"), f"{store.uri('runs')} is not empty; delete it first")
        result = {"storage": args.storage, "lake": store.root, "writers": args.writers, "trials": args.trials,
                  "tested_at_utc": datetime.now(timezone.utc).isoformat(), "methods": {}}
        for name, method in [("check_then_write", check_then_write), ("atomic", atomic)]:
            trials = [trial(store, method, args.writers) for _ in range(args.trials)]
            summary = {
                "trials_with_exactly_one_commit": sum(t["committed"] == 1 for t in trials),
                "trials_with_several_commits": sum(t["committed"] > 1 for t in trials),
                "trials_with_no_commit": sum(t["committed"] == 0 for t in trials),
                "max_writers_told_committed": max(t["committed"] for t in trials),
                "lost_acknowledged_commits": sum(t["lost_acknowledged_commits"] for t in trials),
                "trials_with_invalid_manifest": sum(not t["manifest_valid_json"] for t in trials),
                "refusal_types": sorted({r for t in trials for r in t["refusals"]})}
            summary["correct"] = summary["trials_with_exactly_one_commit"] == args.trials and \
                summary["lost_acknowledged_commits"] == 0 and summary["trials_with_invalid_manifest"] == 0
            result["methods"][name] = {**summary, "trials": trials}
            print(name, json.dumps(summary), flush=True)
        out = ROOT / "reports/commit_race.json"
        history = json.loads(out.read_text()) if out.exists() else []
        history = [h for h in history if h["storage"] != args.storage] + [result]
        out.write_text(json.dumps(history, indent=2))
        require(result["methods"]["atomic"]["correct"], "atomic commit FAILED the race test")
    finally:
        if store.root.endswith("/_commit_race"):      # never delete anything but the race namespace
            store.fs.delete(store._Path(store.root), True)
        spark.stop()


if __name__ == "__main__":
    main()
