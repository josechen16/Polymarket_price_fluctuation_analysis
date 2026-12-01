"""Streaming replay of finished games with Spark Structured Streaming. Lectures 15-20.

    python scripts/stream_replay.py                    # all variants, about 10-15 minutes

Question: if the volatility features were computed as a stream instead of a batch, would they agree?
And what do the streaming guarantees (replayable source + checkpoint + idempotent sink) buy?

Input: one week of real in-game minute prices (gold_minute_features of the latest committed local run,
March 1-7 2025), sorted by event time (price_ts) and cut into files of 100 rows. A file source with
maxFilesPerTrigger=1 replays them one micro-batch per file, so the stream sees the week in order.
A last "flush" file with one far-future row (a dummy game, filtered out) advances the watermark so
every real window is finalized.

Query: per game, 5-minute tumbling event-time windows on price_ts: row count, min and max home price,
and the number of samples above 0.5 (all exact, so batch and stream can be compared row for row).
Append output mode with a watermark; a window is emitted once the watermark passes its end.
The batch reference is the same aggregation over all rows at once.

Variants
  clean              in-order replay, idempotent sink                      -> must equal batch exactly
  crash_idempotent   the process is killed inside foreachBatch after batch K's output is written but
                     before Spark marks the batch done; restarted from the checkpoint. The sink overwrites
                     output/batch_id=K, so the replayed batch replaces its own partial result -> equal
  crash_append       same crash, but a naive sink that appends -> batch K's windows appear twice
  late_short_wm      3% of rows (seeded) are delivered 5 files late (about an hour of event time);
                     watermark 15 minutes -> late rows are dropped, those windows differ from batch
  late_long_wm       same late rows, watermark 3 hours -> keeps rows up to 3 h late in event time, at the cost
                     of more state. "5 files late" is not a fixed event-time delay: across an overnight gap
                     it can mean the next night, so some rows are still dropped (measured: 63).

Sink output and checkpoints live under data/lake/_stream_bench (deleted at the end).
Results go to reports/stream_replay.json.
"""
from __future__ import annotations

import argparse
from datetime import datetime, timezone
import json
import os
import shutil
import subprocess
import sys

from lake import LOCAL_LAKE, ROOT, Storage, lake_root, local_uri, make_spark, require

SPACE = LOCAL_LAKE / "_stream_bench"
ROWS_PER_FILE = 100
WEEK = ("20250301", "20250307")
WINDOW = "5 minutes"
LATE_FRACTION, LATE_FILES = 0.03, 5
CRASH_AFTER_BATCH = 20


def SCHEMA():
    from pyspark.sql.types import DoubleType, StringType, StructField, StructType, TimestampType
    return StructType([StructField("espn_game_id", StringType()), StructField("price_ts", TimestampType()),
                       StructField("home_price", DoubleType())])


def aggregate(df, F):
    return (df.groupBy("espn_game_id", F.window("price_ts", WINDOW).alias("w"))
              .agg(F.count("*").alias("samples"), F.min("home_price").alias("min_price"),
                   F.max("home_price").alias("max_price"), F.sum((F.col("home_price") > 0.5).cast("int")).alias("above_half"))
              .select("espn_game_id", F.col("w.start").alias("window_start"), "samples", "min_price", "max_price", "above_half"))


def prepare(spark, F):
    """Write the replay files (in-order and with late rows) and the batch reference."""
    store = Storage(spark, lake_root("local"))
    run_id = store.latest_committed()
    manifest = store.manifest(run_id)
    keys = [store.uri(o["key"]) for o in manifest["objects"]["gold_minute_features"]]
    rows = (spark.read.option("basePath", store.uri("runs", run_id, "gold_minute_features")).parquet(*keys)
            .where(F.col("game_date").between(*WEEK)).select("espn_game_id", "price_ts", "home_price")
            .orderBy("price_ts", "espn_game_id").toPandas())
    require(len(rows) > 1000, f"only {len(rows)} rows in {WEEK}")
    rows["price_ts"] = rows["price_ts"].dt.tz_localize("UTC")     # session time zone is UTC; mark it explicitly
    rows["seq"] = range(len(rows))
    rows["file"] = rows["seq"] // ROWS_PER_FILE
    late = rows.sample(frac=LATE_FRACTION, random_state=7).index
    with_late = rows.copy()
    with_late.loc[late, "file"] = with_late.loc[late, "file"] + LATE_FILES
    flush = {"espn_game_id": "__flush__", "price_ts": rows["price_ts"].max() + __import__("pandas").Timedelta(days=1),
             "home_price": 0.5}
    for name, frame in (("in_order", rows), ("with_late", with_late)):
        folder = SPACE / "input" / name
        folder.mkdir(parents=True)
        n_files = int(frame["file"].max()) + 1
        for i in range(n_files):
            part = frame[frame["file"] == i][["espn_game_id", "price_ts", "home_price"]]
            part.to_parquet(folder / f"f{i:05d}.parquet", index=False, coerce_timestamps="us")
            os.utime(folder / f"f{i:05d}.parquet", (1_700_000_000 + i, 1_700_000_000 + i))   # file source orders by mtime
        part = __import__("pandas").DataFrame([flush])
        part.to_parquet(folder / f"f{n_files:05d}.parquet", index=False, coerce_timestamps="us")
        os.utime(folder / f"f{n_files:05d}.parquet", (1_700_000_000 + n_files, 1_700_000_000 + n_files))
    # The reference is the same aggregation as a batch over the same files.
    reference = aggregate(spark.read.schema(SCHEMA()).parquet(local_uri(SPACE / "input" / "in_order"))
                          .where(F.col("espn_game_id") != "__flush__"), F)
    reference.write.parquet(local_uri(SPACE / "reference"))
    lateness = (with_late.loc[late, "file"] - rows.loc[late, "file"])
    return {"source_run": run_id, "week": WEEK, "rows": len(rows), "games": int(rows["espn_game_id"].nunique()),
            "files": int(rows["file"].max()) + 2, "late_rows": len(late), "late_by_files": LATE_FILES,
            "late_by_event_minutes_median": round(float(
                (rows.set_index("file")["price_ts"].groupby(level=0).min().diff().median().total_seconds() / 60) * LATE_FILES), 1)}


def stream(args):
    """One streaming run (a subprocess, so a crash really kills the driver)."""
    from pyspark.sql import functions as F
    spark = make_spark("stream-replay", "local[4]", 4)
    source = (spark.readStream.schema(SCHEMA()).option("maxFilesPerTrigger", 1)
              .parquet(local_uri(SPACE / "input" / args.input)))
    windows = aggregate(source.withWatermark("price_ts", args.watermark), F)
    out = SPACE / args.variant / "output"
    marker = SPACE / args.variant / "crashed_once"

    def sink(batch, batch_id):
        batch = batch.where(F.col("espn_game_id") != "__flush__")
        target = local_uri(out / f"batch_id={batch_id}")
        if args.sink == "idempotent":
            batch.write.mode("overwrite").parquet(target)        # a replayed batch replaces its own output
        else:
            batch.write.mode("append").parquet(local_uri(out / "appended"))  # naive: a replay adds rows again
        if args.crash_after is not None and batch_id == args.crash_after and not marker.exists():
            marker.write_text(str(batch_id))
            os._exit(1)                                          # killed after writing, before Spark marks the batch done

    query = (windows.writeStream.outputMode("append").foreachBatch(sink)
             .option("checkpointLocation", local_uri(SPACE / args.variant / "checkpoint"))
             .trigger(availableNow=True).start())
    query.awaitTermination()
    progress = query.recentProgress
    state_rows = [p["stateOperators"][0]["numRowsTotal"] for p in progress if p.get("stateOperators")]
    dropped = [p["stateOperators"][0].get("numRowsDroppedByWatermark", 0) for p in progress if p.get("stateOperators")]
    print("RESULT " + json.dumps({"batches": len(progress), "max_state_rows": max(state_rows or [0]),
                                  "rows_dropped_by_watermark": sum(dropped)}), flush=True)
    spark.stop()


def launch(variant, input_name, watermark, sink, crash_after=None):
    cmd = [sys.executable, __file__, "stream", "--variant", variant, "--input", input_name, "--watermark", watermark,
           "--sink", sink] + (["--crash-after", str(crash_after)] if crash_after is not None else [])
    attempts = []
    for _ in range(3):
        p = subprocess.run(cmd, capture_output=True, text=True)
        line = next((l for l in p.stdout.splitlines() if l.startswith("RESULT ")), None)
        attempts.append({"exit_code": p.returncode, **(json.loads(line[7:]) if line else {})})
        if p.returncode == 0:
            break
        print(f"  {variant}: process exited with {p.returncode}; restarting from the checkpoint", flush=True)
    return attempts


def compare(spark, variant, F):
    out = SPACE / variant / "output"
    got = spark.read.parquet(local_uri(out / "appended")) if (out / "appended").exists() else spark.read.parquet(
        *[local_uri(p) for p in sorted(out.glob("batch_id=*"))])
    got = got.select("espn_game_id", "window_start", "samples", "min_price", "max_price", "above_half")
    ref = spark.read.parquet(local_uri(SPACE / "reference"))
    missing, extra = ref.exceptAll(got), got.exceptAll(ref)
    dup = got.groupBy("espn_game_id", "window_start").count().where("count > 1").count()
    # Windows present in both but with different values (late rows dropped from them).
    keys = ["espn_game_id", "window_start"]
    changed = missing.join(extra, keys, "inner").count()
    return {"reference_windows": ref.count(), "output_windows": got.count(), "missing_rows": missing.count(),
            "extra_rows": extra.count(), "duplicate_windows": dup, "windows_with_changed_values": changed,
            "equal_to_batch": missing.count() == 0 and extra.count() == 0}


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.parse_args()
    require(not SPACE.exists(), f"{SPACE} exists; delete it first")
    from pyspark.sql import functions as F
    spark = make_spark("stream-replay-setup", "local[4]", 4)
    result = {"measured_at_utc": datetime.now(timezone.utc).isoformat(), "window": WINDOW, "rows_per_file": ROWS_PER_FILE}
    try:
        result["input"] = prepare(spark, F)
        print("input:", result["input"], flush=True)
        variants = {"clean": ("in_order", "15 minutes", "idempotent", None),
                    "crash_idempotent": ("in_order", "15 minutes", "idempotent", CRASH_AFTER_BATCH),
                    "crash_append": ("in_order", "15 minutes", "append", CRASH_AFTER_BATCH),
                    "late_short_wm": ("with_late", "15 minutes", "idempotent", None),
                    "late_long_wm": ("with_late", "3 hours", "idempotent", None)}
        result["variants"] = {}
        for name, (input_name, watermark, sink, crash) in variants.items():
            attempts = launch(name, input_name, watermark, sink, crash)
            entry = {"input": input_name, "watermark": watermark, "sink": sink, "crash_after_batch": crash,
                     "attempts": attempts, **compare(spark, name, F)}
            result["variants"][name] = entry
            print(name, {k: entry[k] for k in ("equal_to_batch", "missing_rows", "extra_rows", "duplicate_windows",
                                                "windows_with_changed_values")},
                  "state", [a.get("max_state_rows") for a in attempts], flush=True)
        (ROOT / "reports/stream_replay.json").write_text(json.dumps(result, indent=2, default=str))
    finally:
        spark.stop()
        shutil.rmtree(SPACE, ignore_errors=True)


if __name__ == "__main__":
    if len(sys.argv) > 1 and sys.argv[1] == "stream":
        p = argparse.ArgumentParser()
        p.add_argument("_s")
        p.add_argument("--variant", required=True)
        p.add_argument("--input", required=True)
        p.add_argument("--watermark", required=True)
        p.add_argument("--sink", choices=["idempotent", "append"], required=True)
        p.add_argument("--crash-after", type=int)
        stream(p.parse_args())
    else:
        main()
