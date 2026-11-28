"""Run the reviewed one-game temporal join in Apache Spark and validate every row.

From the project folder: python scripts/spark_one_game.py --self-test
Requires Java 17+ and requirements-spark.txt. Uses local Spark, not a cluster.
No external services, credentials, DuckDB queries, or Python UDFs are used.
"""
from __future__ import annotations

import argparse
import csv
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import shutil
import sys
import time
import uuid

from pyspark.sql import SparkSession, Window, functions as F, types as T

ROOT = Path(__file__).resolve().parents[1]
STATE_COLUMNS = ["play_id", "sequence_number", "event_ts", "period", "clock_remaining",
                 "home_score", "away_score", "home_score_margin", "event_type"]
OUTPUT_COLUMNS = ["condition_id", "token_id", "price_ts", "price", "home_price_proxy",
                  *STATE_COLUMNS, "seconds_since_last_play"]
PLAY_SCHEMA = """espn_game_id STRING,play_id STRING,sequence_number LONG,wallclock_utc STRING,
    period INT,clock_remaining STRING,home_team STRING,away_team STRING,home_score INT,
    away_score INT,home_score_margin INT,event_type STRING,team_id STRING,
    scoring_play BOOLEAN,score_value INT,description STRING"""
REFERENCE_SCHEMA = """condition_id STRING,token_id STRING,price_ts TIMESTAMP,price DOUBLE,
    home_price_proxy DOUBLE,play_id STRING,sequence_number LONG,event_ts TIMESTAMP,
    period INT,clock_remaining STRING,home_score INT,away_score INT,home_score_margin INT,
    event_type STRING,seconds_since_last_play DOUBLE"""


def require(condition, message):
    if not condition:
        raise ValueError(message)


def make_spark(master="local[2]", shuffle_partitions=4, scratch=None):
    # Use the JDK already on PATH; macOS java_home need not know about Homebrew.
    if not os.environ.get("JAVA_HOME"):
        java = shutil.which("java")
        require(java is not None, "Java 17+ is required; java was not found on PATH")
        java_home = Path(java).resolve().parent.parent
        if (java_home / "release").exists():
            os.environ["JAVA_HOME"] = str(java_home)
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    builder = (SparkSession.builder.appName("nba-one-game-baseline").master(master)
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", str(shuffle_partitions))
        .config("spark.sql.parquet.outputTimestampType", "TIMESTAMP_MICROS")
        .config("spark.sql.legacy.parquet.nanosAsLong", "true")
        .config("spark.ui.enabled", "false")
        .config("spark.ui.showConsoleProgress", "false"))
    if master.startswith("local"):
        os.environ.setdefault("SPARK_LOCAL_IP", "127.0.0.1")
        builder = (builder.config("spark.driver.bindAddress", "127.0.0.1")
            .config("spark.driver.host", "127.0.0.1"))
    if scratch:
        scratch.mkdir(parents=True, exist_ok=True)
        builder = (builder.config("spark.local.dir", str(scratch))
            .config("spark.sql.warehouse.dir", str(scratch / "warehouse")))
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark


def canonical_intervals(plays):
    """Last sequence wins timestamp ties; intervals are [event_ts, next_event_ts)."""
    tied = Window.partitionBy("condition_id", "event_ts").orderBy(F.col("sequence_number").desc())
    ordered = Window.partitionBy("condition_id").orderBy("event_ts")
    return (plays.filter(F.col("event_ts").isNotNull())
        .withColumn("_rank", F.row_number().over(tied)).filter(F.col("_rank") == 1)
        .drop("_rank").withColumn("next_event_ts", F.lead("event_ts").over(ordered)))


def align_prices(prices, intervals, first_outcome_is_home=False):
    p, s = prices.alias("p"), F.broadcast(intervals).alias("s")
    predicate = ((F.col("p.condition_id") == F.col("s.condition_id"))
        & (F.col("p.price_ts") >= F.col("s.event_ts"))
        & (F.col("s.next_event_ts").isNull() | (F.col("p.price_ts") < F.col("s.next_event_ts"))))
    joined = p.join(s, predicate, "left")
    return joined.select(
        *[F.col(f"p.{name}") for name in ["condition_id", "token_id", "price_ts", "price"]],
        (F.col("p.price") if first_outcome_is_home else 1-F.col("p.price")).alias("home_price_proxy"),
        *[F.col(f"s.{name}") for name in STATE_COLUMNS],
        ((F.unix_micros("p.price_ts")-F.unix_micros("s.event_ts"))/1_000_000.0)
            .alias("seconds_since_last_play"))


def temporal_self_test(spark):
    """Exercise ties, exact boundaries, missing predecessors, other games, long gaps."""
    play_schema = "condition_id STRING,play_id STRING,sequence_number LONG,event_ts STRING,period INT,clock_remaining STRING,home_score INT,away_score INT,home_score_margin INT,event_type STRING"
    plays = spark.createDataFrame([
        ("A", "a1", 1, "2024-01-01T00:00:10Z", 1, "12:00", 0, 0, 0, "start"),
        ("A", "a2", 2, "2024-01-01T00:00:20Z", 1, "11:50", 2, 0, 2, "score"),
        ("A", "a3", 3, "2024-01-01T00:00:20Z", 1, "11:50", 2, 0, 2, "timeout"),
        ("B", "b1", 1, "2024-01-01T00:00:10Z", 1, "12:00", 0, 0, 0, "start"),
    ], play_schema).withColumn("event_ts", F.to_timestamp("event_ts"))
    prices = spark.createDataFrame([
        ("A", "before", "2024-01-01T00:00:09Z", 0.4),
        ("A", "first", "2024-01-01T00:00:10Z", 0.4),
        ("A", "boundary", "2024-01-01T00:00:20Z", 0.5),
        ("A", "break", "2024-01-01T00:10:20Z", 0.6),
        ("B", "other", "2024-01-01T00:00:20Z", 0.3),
        ("C", "unmatched", "2024-01-01T00:00:20Z", 0.2),
    ], "condition_id STRING,token_id STRING,price_ts STRING,price DOUBLE").withColumn("price_ts",F.to_timestamp("price_ts"))
    result = align_prices(prices, canonical_intervals(plays))
    actual = {r.token_id: (r.play_id,r.seconds_since_last_play) for r in result.collect()}
    expected = {"before": (None,None), "first": ("a1",0.0), "boundary": ("a3",0.0),
                "break": ("a3",600.0), "other": ("b1",10.0), "unmatched": (None,None)}
    require(actual == expected and result.count() == 6, f"Temporal boundary self-test failed: {actual}")
    home = align_prices(prices, canonical_intervals(plays), True)
    require(home.filter(F.col("home_price_proxy") != F.col("price")).count() == 0,
            "Home-first outcome orientation self-test failed")
    return {"passed": True, "cases": ["equal-timestamp sequence tie", "exact interval start/end",
        "missing predecessor", "cross-game isolation", "break age retained", "home-first orientation"]}


def file_sha256(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def export_csv(df, path):
    # This is a 148-row demonstration export, not a distributed large-data export.
    formatted = df.select(*[
        F.date_format(name, "yyyy-MM-dd'T'HH:mm:ss.SSSSSS'Z'").alias(name)
        if name in {"price_ts", "event_ts"} else F.col(name) for name in OUTPUT_COLUMNS])
    with path.open("x", newline="") as stream:
        writer = csv.writer(stream)
        writer.writerow(OUTPUT_COLUMNS)
        writer.writerows(tuple(r) for r in formatted.orderBy("price_ts").toLocalIterator())


def run(args):
    started = time.perf_counter()
    project = args.project_root.resolve()
    processed = project / "data/processed"
    raw = project / "data/raw/polymarket/data"
    mapping_path = processed / "sample_game_mapping.json"
    mapping = json.loads(mapping_path.read_text())
    price_path = raw / "prices/prices-2024-25.parquet"
    market_path = raw / "markets.parquet"
    play_path = processed / "espn_plays_401704628.csv"
    reference_path = processed / "sample_prices_with_game_state.csv"
    output_root = (args.output_root or processed / "spark").resolve()
    run_id = args.run_id or datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ") + "-" + uuid.uuid4().hex[:8]
    require(run_id not in {"", ".", ".."} and Path(run_id).name == run_id, "run-id must be a single safe directory name")
    run_dir = output_root / "runs" / run_id
    run_dir.mkdir(parents=True, exist_ok=False)
    scratch = ROOT.parent.parent / "work/spark" / run_id
    spark = make_spark(args.master, args.shuffle_partitions, scratch)
    try:
        validation = {"run_id": run_id, "spark_version": spark.version,
            "master": spark.sparkContext.master, "session_timezone": "UTC",
            "algorithm": "broadcast state intervals; left equi/range join",
            "expected_rows": 148,
            "boundary_self_test": temporal_self_test(spark) if args.self_test else {"run": False}}
        markets = (spark.read.parquet(str(market_path)).filter(F.col("condition_id") == mapping["condition_id"])
            .select("condition_id", "event_id", "game_start_time", "market_type", "outcomes", "token_ids").collect())
        require(len(markets) == 1, "Reviewed condition must map to one market")
        market = markets[0]
        require(market.market_type == "moneyline" and market.event_id == mapping["polymarket_event_id"], "Market identity changed")
        require(market.outcomes == ["Timberwolves", "Lakers"] and not mapping["first_outcome_is_home"], "Reviewed outcome orientation changed")
        require(market.token_ids[0] == mapping["first_token_id"], "First outcome token changed")
        require(datetime.fromisoformat(market.game_start_time) == datetime.fromisoformat(mapping["scheduled_tipoff_utc"].replace("Z", "+00:00")), "Scheduled tipoff mismatch")

        # Spark 4.0 cannot directly use Parquet TIMESTAMP(NANOS,true) as SQL Timestamp.
        # Read it as int64 nanoseconds, reject non-microsecond-aligned values, and use
        # integer DIV + timestamp_micros (never floating-point epoch conversion).
        source = (spark.read.parquet(str(price_path)).filter(F.col("condition_id") == mapping["condition_id"])
            .select("condition_id", "token_id", "fidelity", "timestamp", "price").cache())
        require(isinstance(source.schema["timestamp"].dataType, T.LongType), "Expected Parquet nanoseconds as LONG; review timestamp conversion")
        invalid = source.filter(F.col("timestamp").isNull() | F.col("token_id").isNull()
            | (F.col("token_id") != mapping["first_token_id"]) | F.col("price").isNull()
            | F.isnan("price") | (F.col("price") < 0) | (F.col("price") > 1)
            | (F.pmod("timestamp", F.lit(1000)) != 0)).count()
        require(invalid == 0, f"Found {invalid} invalid sample observations or lossy timestamps")
        validation["source_price_rows"] = source.count()
        prices = (source.filter(F.col("fidelity") == "minute")
            .select("condition_id", "token_id", F.expr("timestamp_micros(timestamp DIV 1000)").alias("price_ts"), "price"))
        conflicts = (prices.groupBy("condition_id", "token_id", "price_ts")
            .agg(F.countDistinct("price").alias("values")).filter(F.col("values") > 1).count())
        require(conflicts == 0, "Conflicting minute price observations")
        prices = prices.dropDuplicates()
        plays = (spark.read.option("header",True).option("mode","FAILFAST")
            .option("multiLine",True).option("escape",'"').schema(PLAY_SCHEMA).csv(str(play_path))
            .withColumn("event_ts", F.to_timestamp("wallclock_utc"))
            .withColumn("condition_id", F.lit(mapping["condition_id"])).cache())
        play_count = plays.count()
        require(play_count == 487, "Expected all 487 normalized sample plays")
        require(plays.filter(F.col("event_ts").isNull() | F.col("sequence_number").isNull()
            | (F.col("espn_game_id") != mapping["espn_game_id"]) | F.col("play_id").isNull()).count() == 0, "Missing or wrong game/play identity or wallclock")
        require(plays.select("play_id").distinct().count() == play_count, "Duplicate play IDs")
        require(plays.groupBy("event_ts", "sequence_number").count().filter(F.col("count") > 1).count() == 0, "Ambiguous event/sequence ties")
        # Scalar timestamp literals generated by Spark itself avoid Python timezone conversion.
        prices = prices.crossJoin(plays.agg(F.min("event_ts").alias("_first"),F.max("event_ts").alias("_last")))
        prices = prices.filter(F.col("price_ts").between(F.col("_first"), F.col("_last"))).drop("_first","_last").cache()
        intervals = canonical_intervals(plays)
        aligned = align_prices(prices, intervals, mapping["first_outcome_is_home"]).cache()
        actual_count = aligned.count()
        require(actual_count == 148 and actual_count == prices.count(), "Lost, duplicated, or unexpected in-game observations")
        require(aligned.filter(F.col("event_ts").isNull() | (F.col("event_ts") > F.col("price_ts"))).count() == 0, "Unmatched price or future event leakage")
        require(aligned.select("condition_id","token_id","price_ts").distinct().count() == actual_count, "Output keys are not unique")
        reference = (spark.read.option("header", True).option("mode", "FAILFAST")
            .option("multiLine",True).option("escape",'"')
            .schema(REFERENCE_SCHEMA).csv(str(reference_path)).select(*OUTPUT_COLUMNS))
        require(reference.count() == 148, "Reference row count changed")
        missing = reference.exceptAll(aligned.select(*OUTPUT_COLUMNS)).count()
        extra = aligned.select(*OUTPUT_COLUMNS).exceptAll(reference).count()
        require(missing == 0 and extra == 0, f"Reference mismatch: {missing} missing and {extra} extra/changed rows")
        validation.update({"normalized_plays": play_count, "actual_rows": actual_count,
            "reference_missing_rows": missing, "reference_extra_or_changed_rows": extra,
            "compared_columns": OUTPUT_COLUMNS, "comparison": "exact multiset equality; all 15 columns; no numeric tolerance",
            "invalid_sample_prices": invalid, "conflicting_minute_price_keys": conflicts,
            "future_event_rows": 0, "passed": True})
        (run_dir / "physical_plan.txt").write_text(aligned._jdf.queryExecution().toString())
        parquet_dir = run_dir / "aligned.parquet"
        aligned.write.mode("errorifexists").parquet(str(parquet_dir))
        roundtrip = spark.read.parquet(str(parquet_dir)).select(*OUTPUT_COLUMNS)
        require(roundtrip.exceptAll(reference).count() == 0 and reference.exceptAll(roundtrip).count() == 0, "Parquet round-trip changed output values")
        validation["parquet_roundtrip_exact_match"] = True
        export_csv(aligned, run_dir / "aligned.csv")
        validation["elapsed_seconds"] = round(time.perf_counter()-started, 3)
        validation["timing_note"] = "One local validation run including startup, optional self-tests, checks, and writes; not a benchmark or speedup measurement."
        (run_dir / "validation.json").write_text(json.dumps(validation, indent=2))
        inputs = {str(path.relative_to(project)): file_sha256(path) for path in
                  [price_path, market_path, play_path, reference_path, mapping_path, Path(__file__)]}
        manifest = {"snapshot_id": run_id, "committed_at_utc": datetime.now(timezone.utc).isoformat(),
            "storage_scope": "local filesystem only; no MinIO/replicated consistency claim",
            "source_input_sha256": inputs, "mapping": mapping, "rows": actual_count,
            "outputs": [{"path": str(path.relative_to(run_dir)), "bytes": path.stat().st_size,
                "sha256": file_sha256(path)} for path in sorted(run_dir.rglob("*"))
                if path.is_file() and not path.name.startswith(".")],
            "validation_passed": True}
        # Stage manifest bytes then make the committed name visible atomically without
        # overwriting an existing commit. This is a local filesystem protocol only.
        pending = run_dir / "manifest.pending.json"
        pending.write_text(json.dumps(manifest, indent=2))
        os.link(pending, run_dir / "manifest.committed.json")
        pending.unlink()
        print(json.dumps({"passed": True, "rows": actual_count, "exact_reference_match": True,
                          "output_directory": str(run_dir)}, indent=2), flush=True)
        return run_dir
    finally:
        spark.stop()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--project-root", type=Path, default=ROOT)
    parser.add_argument("--output-root", type=Path)
    parser.add_argument("--master", default="local[2]")
    parser.add_argument("--shuffle-partitions", type=int, default=4)
    parser.add_argument("--run-id")
    parser.add_argument("--self-test", action="store_true")
    args = parser.parse_args()
    require(args.shuffle_partitions > 0, "shuffle-partitions must be positive")
    run(args)


if __name__ == "__main__":
    main()
