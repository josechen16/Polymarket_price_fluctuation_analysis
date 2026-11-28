"""Benchmark the as-of join strategies on identical inputs, after proving identical outputs.

    python scripts/benchmark_joins.py --workload prices --scales 1 4 8 --reps 3
    python scripts/benchmark_joins.py --workload trades --scales 1 4 8 --reps 3

Workloads:
  prices  in-game minute price samples (~137 per game, uniform across games)
  trades  individual in-game trades (median ~470 per game, max ~2,550: denser and skewed)
Inputs are the in-game rows and state intervals of every mapped game, prepared
once per scale factor and written to Parquet so every timed run starts from the same files.
Scale factor k > 1 replicates every game k times under synthetic game ids ("<id>~r<i>");
it is a synthetic scale-up of real games, not more real data.

Variants (broadcast joins are disabled except where named, to model state tables that do not fit
in executor memory):
  range_smj        game-id sort-merge join + range predicate   (baseline, predicted bottleneck)
  range_broadcast  same predicate, state intervals broadcast    (the original one-game plan)
  range_shj        same predicate, shuffle hash join: both sides shuffled by game, intervals hashed
                   per partition instead of sorted (hint "shuffle_hash"; added Nov 20)
  bucketed         (game, 60 s bucket) sort-merge join + exact range predicate
  window           union + per-game sort + last(ignorenulls)   (no range join)

Correctness gate: at each scale, every variant's output must match range_smj exactly
(bidirectional exceptAll at scale 1, order-independent full-row hash checksum + count above).
Timed action: a full write to Spark's "noop" sink, so all rows are computed but none stored.
Metrics: wall time, plus per-job stage metrics from the Spark REST API (shuffle read/write,
spill, executor run time, task-duration p50/p95/max as a skew indicator).
"""
from __future__ import annotations

import argparse
import json
import statistics
import time
import urllib.request

from pyspark.sql import functions as F

from joins import as_of_join, state_intervals
from lake import ROOT, make_spark, require
from spark_pipeline import in_game_window

SILVER = ROOT / "data/lake/silver"
BENCH = ROOT / "data/lake/bench_inputs"
OUT = ROOT / "reports/benchmark"
VARIANTS = ["range_smj", "range_broadcast", "bucketed", "window", "range_shj"]
MAIN_VARIANTS = VARIANTS[:4]   # the published benchmark; --results-name keeps a side run separate


def trade_rows(spark, mapping):
    """In-game individual trades, oriented to P(home) like prices (a trade of either token)."""
    paths = [str(ROOT / f"data/raw/polymarket/data/trades/trades-{s}.parquet")
             for s in [r.market_season for r in mapping.select("market_season").distinct().collect()]]
    keys = F.broadcast(mapping.select("condition_id", "espn_game_id", "first_token_id", "first_outcome_is_home"))
    is_home_token = (F.col("token_id") == F.col("first_token_id")) == F.col("first_outcome_is_home")
    return (spark.read.parquet(*paths).filter("price BETWEEN 0 AND 1").join(keys, "condition_id")
            .select("espn_game_id", "condition_id", "token_id",
                    F.expr("timestamp_micros(timestamp DIV 1000)").alias("price_ts"), "price",
                    F.when(is_home_token, F.col("price")).otherwise(1 - F.col("price")).alias("home_price")))


def prepare_inputs(spark, scales, workload):
    mapping = spark.read.parquet(str(SILVER / "game_market_map.parquet"))
    plays = (spark.read.parquet(str(SILVER / "espn_plays")).join(mapping.select("espn_game_id"), "espn_game_id", "left_semi")
             .withColumn("event_ts", F.col("wallclock_utc")))
    raw = spark.read.parquet(*[str(p) for p in (ROOT / "data/raw/polymarket/data/prices").glob("prices-*.parquet")])
    keys = F.broadcast(mapping.select("condition_id", "espn_game_id", "first_token_id", "first_outcome_is_home"))
    prices = (raw.filter("fidelity = 'minute' AND price BETWEEN 0 AND 1").join(keys, "condition_id")
              .filter(F.col("token_id") == F.col("first_token_id"))
              .select("espn_game_id", "condition_id", "token_id", F.expr("timestamp_micros(timestamp DIV 1000)").alias("price_ts"),
                      "price", F.when(F.col("first_outcome_is_home"), F.col("price")).otherwise(1 - F.col("price")).alias("home_price"))
              .dropDuplicates(["condition_id", "price_ts"]))
    base_prices = in_game_window(trade_rows(spark, mapping) if workload == "trades" else prices, plays)
    base_intervals = state_intervals(plays)
    sizes = {}
    for k in scales:
        target = BENCH / workload / f"x{k}"
        if not (target / "_READY").exists():
            replicas = spark.range(k).withColumnRenamed("id", "_r")
            rename = lambda df: (df.crossJoin(F.broadcast(replicas)).withColumn("espn_game_id",
                F.when(F.col("_r") == 0, F.col("espn_game_id")).otherwise(F.concat_ws("~r", "espn_game_id", F.col("_r").cast("string"))))
                .drop("_r"))
            rename(base_prices).repartition(16).write.mode("overwrite").parquet(str(target / "prices"))
            rename(base_intervals).repartition(16).write.mode("overwrite").parquet(str(target / "intervals"))
            (target / "_READY").write_text("ok")
        p = spark.read.parquet(str(target / "prices"))  # "prices" = the left side (prices or trades)
        i = spark.read.parquet(str(target / "intervals"))
        sizes[k] = {"prices": p.count(), "intervals": i.count(), "games": p.select("espn_game_id").distinct().count()}
    return sizes


def build(spark, variant, k, bucket_seconds, workload):
    prices = spark.read.parquet(str(BENCH / workload / f"x{k}" / "prices"))
    intervals = spark.read.parquet(str(BENCH / workload / f"x{k}" / "intervals"))
    if variant == "range_broadcast":
        return as_of_join("range", prices, F.broadcast(intervals))
    if variant == "range_shj":
        return as_of_join("range", prices, intervals.hint("shuffle_hash"))
    return as_of_join({"range_smj": "range"}.get(variant, variant), prices, intervals, bucket_seconds)


def checksum(df):
    cols = sorted(df.columns)
    row = df.select(F.count("*").alias("n"),
                    F.sum(F.xxhash64(*[F.col(c) for c in cols]).cast("decimal(38,0)")).alias("h")).first()
    return {"rows": row.n, "hash_sum": str(row.h)}


def rest(url):
    with urllib.request.urlopen(url, timeout=10) as response:
        return json.loads(response.read())


def stage_metrics(base, app, group):
    # The REST API is fed by an asynchronous listener; wait until the group's jobs are complete.
    for _ in range(50):
        jobs = [j for j in rest(f"{base}/api/v1/applications/{app}/jobs") if j.get("jobGroup") == group]
        if jobs and all(j["status"] in {"SUCCEEDED", "FAILED"} for j in jobs):
            break
        time.sleep(0.2)
    totals = dict(stages=0, tasks=0, executor_run_ms=0, shuffle_read_bytes=0, shuffle_write_bytes=0,
                  memory_spill_bytes=0, disk_spill_bytes=0, input_bytes=0)
    worst = {"stage": None, "p50_ms": 0, "p95_ms": 0, "max_ms": 0}
    for stage_id in sorted({s for j in jobs for s in j["stageIds"]}):
        for attempt in rest(f"{base}/api/v1/applications/{app}/stages/{stage_id}"):
            if attempt["status"] != "COMPLETE":
                continue  # skipped stages (reused shuffle output) did no work
            totals["stages"] += 1
            totals["tasks"] += attempt["numTasks"]
            totals["executor_run_ms"] += attempt["executorRunTime"]
            totals["shuffle_read_bytes"] += attempt["shuffleReadBytes"]
            totals["shuffle_write_bytes"] += attempt["shuffleWriteBytes"]
            totals["memory_spill_bytes"] += attempt["memoryBytesSpilled"]
            totals["disk_spill_bytes"] += attempt["diskBytesSpilled"]
            totals["input_bytes"] += attempt["inputBytes"]
            summary = rest(f"{base}/api/v1/applications/{app}/stages/{stage_id}/{attempt['attemptId']}"
                           f"/taskSummary?quantiles=0.5,0.95,1.0")["executorRunTime"]
            if summary[2] > worst["max_ms"]:
                worst = {"stage": stage_id, "p50_ms": summary[0], "p95_ms": summary[1], "max_ms": summary[2]}
    return {**totals, "slowest_stage_task_ms": worst}


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--workload", choices=["prices", "trades"], default="prices")
    parser.add_argument("--scales", type=int, nargs="+", default=[1, 4, 8])
    parser.add_argument("--reps", type=int, default=3)
    parser.add_argument("--variants", nargs="+", default=MAIN_VARIANTS, choices=VARIANTS)
    parser.add_argument("--bucket-seconds", type=int, default=60)
    parser.add_argument("--master", default="local[8]")
    parser.add_argument("--shuffle-partitions", type=int, default=32)
    parser.add_argument("--results-name", default=None,
                        help="write results_<name>.json and plan_<name>_*.txt instead of the workload's main files")
    args = parser.parse_args()
    OUT.mkdir(parents=True, exist_ok=True)
    spark = make_spark("nba-join-benchmark", args.master, args.shuffle_partitions, ui=True,
                       extra={"spark.sql.autoBroadcastJoinThreshold": "-1", "spark.ui.port": "4050",
                              "spark.sql.adaptive.enabled": "true"})
    sc = spark.sparkContext
    base, app = sc.uiWebUrl.rstrip("/"), sc.applicationId
    results = {"config": {**vars(args), "spark_version": spark.version, "aqe": True, "auto_broadcast": "disabled",
                          "timed_action": "write.format('noop')", "cache": "none between runs; inputs read from Parquet"},
               "inputs": {}, "correctness": {}, "runs": []}
    try:
        results["inputs"] = prepare_inputs(spark, args.scales, args.workload)
        print(json.dumps(results["inputs"], indent=2), flush=True)
        for k in args.scales:
            reference = build(spark, "range_smj", k, args.bucket_seconds, args.workload)
            ref_sum = checksum(reference)
            for variant in args.variants:
                df = build(spark, variant, k, args.bucket_seconds, args.workload)
                check = {"checksum": checksum(df)}
                check["checksum_equal"] = check["checksum"] == ref_sum
                if k == 1:
                    check["missing"] = reference.exceptAll(df).count()
                    check["extra"] = df.exceptAll(reference).count()
                require(check["checksum_equal"] and check.get("missing", 0) == 0 and check.get("extra", 0) == 0,
                        f"{variant} at x{k} differs from range_smj: {check}")
                results["correctness"][f"x{k}/{variant}"] = check
            print(f"x{k}: all variants identical ({ref_sum['rows']} rows)", flush=True)
            for rep in range(args.reps + 1):  # rep 0 is a JIT/file-cache warm-up and is not reported
                for variant in args.variants:
                    group = f"x{k}-{variant}-{rep}"
                    sc.setJobGroup(group, group)
                    t0 = time.perf_counter()
                    build(spark, variant, k, args.bucket_seconds, args.workload).write.format("noop").mode("overwrite").save()
                    wall = time.perf_counter() - t0
                    sc.setJobGroup("idle", "idle")
                    if rep == 0:
                        continue
                    metrics = stage_metrics(base, app, group)
                    results["runs"].append({"scale": k, "variant": variant, "rep": rep, "wall_seconds": round(wall, 3), **metrics})
                    print(f"x{k} {variant:16s} rep{rep} {wall:7.2f}s  shuffle_w={metrics['shuffle_write_bytes']/1e6:8.1f}MB "
                          f"spill={metrics['disk_spill_bytes']/1e6:6.1f}MB  task max/p50="
                          f"{metrics['slowest_stage_task_ms']['max_ms']:.0f}/{metrics['slowest_stage_task_ms']['p50_ms']:.0f}ms", flush=True)
        # Physical plans for the report (scale 1).
        for variant in args.variants:
            plan = build(spark, variant, 1, args.bucket_seconds, args.workload)._jdf.queryExecution().executedPlan().toString()
            (OUT / f"plan_{args.results_name or args.workload}_{variant}.txt").write_text(plan)
    finally:
        # Re-running a subset of variants replaces only those variants in an existing results file.
        name = args.results_name or args.workload
        previous = OUT / f"results_{name}.json"
        if not args.results_name and set(args.variants) != set(MAIN_VARIANTS) and previous.exists():
            old = json.loads(previous.read_text())
            results["runs"] = [r for r in old["runs"] if r["variant"] not in args.variants] + results["runs"]
            results["correctness"] = {**{k: v for k, v in old["correctness"].items()
                                         if k.split("/")[1] not in args.variants}, **results["correctness"]}
            results["config"]["merged_variants_rerun"] = args.variants
            results["inputs"] = {**old.get("inputs", {}), **results["inputs"]}   # keep sizes of scales not in this run
            if old.get("failures"):
                results["failures"] = old["failures"]
        summary = {}
        for run in results["runs"]:
            summary.setdefault(f"x{run['scale']}/{run['variant']}", []).append(run["wall_seconds"])
        results["summary"] = {key: {"median_s": statistics.median(v), "min_s": min(v), "max_s": max(v), "n": len(v)}
                              for key, v in summary.items()}
        (OUT / f"results_{name}.json").write_text(json.dumps(results, indent=2))
        spark.stop()
    print(json.dumps(results["summary"], indent=2))


if __name__ == "__main__":
    main()
