"""Multi-game Spark pipeline: bronze Polymarket + silver ESPN -> validated gold snapshot.

    python scripts/spark_pipeline.py                      # local lake under data/lake
    python scripts/spark_pipeline.py --storage minio      # s3a://nba-lake on MinIO (see docker-compose.yml)

Tables written under <lake>/runs/<run_id>/ :
  silver_market_prices/   minute prices for mapped moneyline markets, cleaned, UTC microseconds
  silver_trade_minutes/   per-market per-minute trade counts and notional (coverage label kept)
  gold_aligned_prices/    each in-game price + the game state in effect at that moment
  gold_minute_features/   aligned prices + minute-to-minute price change + game-context flags
  quarantine/             rows excluded by validation, with a reason column
  _manifest.json          written last; its presence is what makes the run readable

Validation (all must pass before the manifest is written):
  * every in-window price is aligned to exactly one state, never a future play
  * output key (game, price_ts) is unique
  * the reviewed one-game reference (148 rows, 15 columns) is reproduced exactly
  * every table is read back from storage and its row count re-checked
"""
from __future__ import annotations

import argparse
import hashlib
import json
from pathlib import Path
import time

from pyspark.sql import DataFrame, Window, functions as F

from joins import STRATEGIES, as_of_join, state_intervals
from lake import ROOT, Storage, lake_root, local_uri, make_spark, new_run_id, require

REFERENCE = ROOT / "data/processed/sample_prices_with_game_state.csv"
REFERENCE_GAME = "401704628"
REFERENCE_COLUMNS = ["condition_id", "token_id", "price_ts", "price", "home_price_proxy", "play_id",
                     "sequence_number", "event_ts", "period", "clock_remaining", "home_score", "away_score",
                     "home_score_margin", "event_type", "seconds_since_last_play"]
REFERENCE_SCHEMA = """condition_id STRING,token_id STRING,price_ts TIMESTAMP,price DOUBLE,
    home_price_proxy DOUBLE,play_id STRING,sequence_number LONG,event_ts TIMESTAMP,period INT,
    clock_remaining STRING,home_score INT,away_score INT,home_score_margin INT,event_type STRING,
    seconds_since_last_play DOUBLE"""
CLOSE_MARGIN = 5          # |home - away| <= 5 points
LATE_SECONDS = 5 * 60     # final 5 minutes of regulation, or any overtime
REGULATION_SECONDS = 4 * 12 * 60


def input_uris(storage: str) -> dict:
    if storage == "local":
        raw = local_uri(ROOT / "data/raw/polymarket/data")
        silver = local_uri(ROOT / "data/lake/silver")
    else:
        base = lake_root(storage)
        raw, silver = f"{base}/bronze/polymarket/data", f"{base}/silver"
    return {"prices": f"{raw}/prices", "trades": f"{raw}/trades", "silver": silver}


def nanos_to_ts(column: str):
    # Integer DIV then timestamp_micros: no floating-point epoch conversion.
    return F.expr(f"timestamp_micros({column} DIV 1000)")


def load_silver(spark, uris, seasons: list[str] | None):
    games = spark.read.parquet(f"{uris['silver']}/espn_games.parquet")
    mapping = spark.read.parquet(f"{uris['silver']}/game_market_map.parquet")
    plays = spark.read.parquet(f"{uris['silver']}/espn_plays")
    if seasons:
        mapping = mapping.filter(F.col("season").isin(seasons))
        plays = plays.filter(F.col("season").isin(seasons))
    plays = plays.withColumn("event_ts", F.col("wallclock_utc"))
    return games, mapping, plays


def clean_prices(spark, uris, mapping: DataFrame, persist=lambda df: df):
    """Bronze prices -> (valid minute prices for mapped markets, quarantined rows).

    One pass over the raw files: the labelled rows are cached, and both outputs are derived from them, so
    writing the quarantine no longer rescans and re-filters the raw price files (it took 32 s of the run)."""
    market_seasons = [r.market_season for r in mapping.select("market_season").distinct().collect()]
    paths = [f"{uris['prices']}/prices-{s}.parquet" for s in market_seasons]
    keys = F.broadcast(mapping.select("condition_id", "espn_game_id", "season", "game_date",
                                      "first_token_id", "first_outcome_is_home"))
    raw = (spark.read.parquet(*paths).filter(F.col("fidelity") == "minute")
           .join(keys, "condition_id", "inner"))
    reason = (F.when(F.col("timestamp").isNull(), "missing_timestamp")
        .when(F.pmod("timestamp", F.lit(1000)) != 0, "sub_microsecond_timestamp")
        .when(F.col("price").isNull() | F.isnan("price"), "missing_price")
        .when((F.col("price") < 0) | (F.col("price") > 1), "price_outside_0_1")
        .when(F.col("token_id") != F.col("first_token_id"), "unexpected_token"))
    labelled = persist(raw.withColumn("quarantine_reason", reason))
    rows = labelled.filter(F.col("quarantine_reason").isNull()).select(
        "espn_game_id", "season", "game_date", "condition_id", "token_id", nanos_to_ts("timestamp").alias("price_ts"),
        "price", F.when(F.col("first_outcome_is_home"), F.col("price")).otherwise(1 - F.col("price")).alias("home_price"))
    # Same key with different values cannot be resolved silently: quarantine the key entirely.
    key = ["condition_id", "price_ts"]
    conflict_keys = persist(rows.groupBy(*key).agg(F.countDistinct("price").alias("_n")).filter("_n > 1").select(*key))
    conflicts = rows.join(conflict_keys, key, "left_semi").withColumn("quarantine_reason", F.lit("conflicting_values"))
    clean = rows.join(conflict_keys, key, "left_anti").dropDuplicates(key)
    quarantine = persist(labelled.filter(F.col("quarantine_reason").isNotNull())
        .select("espn_game_id", "condition_id", "token_id", F.col("timestamp").alias("timestamp_ns"),
                "price", "quarantine_reason")
        .unionByName(conflicts.select("espn_game_id", "condition_id", "token_id",
                                      (F.unix_micros("price_ts") * 1000).alias("timestamp_ns"), "price",
                                      "quarantine_reason")))
    return clean, quarantine


def trade_minutes(spark, uris, mapping: DataFrame):
    market_seasons = [r.market_season for r in mapping.select("market_season").distinct().collect()]
    paths = [f"{uris['trades']}/trades-{s}.parquet" for s in market_seasons]
    keys = F.broadcast(mapping.select("condition_id", "espn_game_id", "trades_coverage"))
    return (spark.read.parquet(*paths).join(keys, "condition_id", "inner")
        .withColumn("minute_ts", F.date_trunc("minute", nanos_to_ts("timestamp")))
        .groupBy("espn_game_id", "condition_id", "trades_coverage", "minute_ts")
        .agg(F.count("*").alias("trades"), F.sum(F.col("size") * F.col("price")).alias("notional_usdc"),
             F.sum("size").alias("shares")))


def in_game_window(prices: DataFrame, plays: DataFrame) -> DataFrame:
    """Keep prices between the first and last recorded play (inclusive) of their own game."""
    bounds = (plays.filter(F.col("event_ts").isNotNull()).groupBy("espn_game_id")
              .agg(F.min("event_ts").alias("_first"), F.max("event_ts").alias("_last")))
    return (prices.join(F.broadcast(bounds), "espn_game_id", "inner")
            .filter(F.col("price_ts").between(F.col("_first"), F.col("_last"))).drop("_first", "_last"))


def minute_features(aligned: DataFrame, trades: DataFrame, games: DataFrame, mapping: DataFrame) -> DataFrame:
    by_game = Window.partitionBy("espn_game_id").orderBy("price_ts")
    final = (games.select("espn_game_id", (F.col("home_final") > F.col("away_final")).alias("home_won"),
                          "home_team", "away_team", "season_type")
             .join(mapping.select("espn_game_id", "trades_coverage"), "espn_game_id"))
    remaining = F.greatest(F.lit(0.0), F.lit(float(REGULATION_SECONDS)) - F.col("game_seconds_elapsed"))
    trade_cols = trades.select("espn_game_id", F.col("minute_ts").alias("_minute"), "trades", "notional_usdc")
    return (aligned
        .withColumn("prev_price_ts", F.lag("price_ts").over(by_game))
        .withColumn("prev_home_price", F.lag("home_price").over(by_game))
        .withColumn("gap_seconds", (F.unix_micros("price_ts") - F.unix_micros("prev_price_ts")) / 1e6)
        .withColumn("home_price_change", F.col("home_price") - F.col("prev_home_price"))
        .withColumn("abs_change", F.abs("home_price_change"))
        .withColumn("abs_margin", F.abs("home_score_margin"))
        .withColumn("regulation_seconds_remaining", remaining)
        .withColumn("is_overtime", F.col("period") > 4)
        .withColumn("is_close", F.col("abs_margin") <= CLOSE_MARGIN)
        .withColumn("is_late", F.col("is_overtime") | (remaining <= LATE_SECONDS))
        # A state older than 3 minutes is a stoppage/break (timeouts, quarter breaks, halftime).
        .withColumn("is_break", F.col("seconds_since_last_play") > 180)
        .withColumn("margin_bucket", F.when(F.col("abs_margin") <= 3, "0-3").when(F.col("abs_margin") <= 7, "4-7")
                    .when(F.col("abs_margin") <= 12, "8-12").when(F.col("abs_margin") <= 20, "13-20").otherwise("21+"))
        .withColumn("_minute", F.date_trunc("minute", "price_ts"))
        .join(trade_cols, ["espn_game_id", "_minute"], "left").drop("_minute")
        .join(F.broadcast(final), "espn_game_id", "left"))


def reference_check(spark, aligned: DataFrame) -> dict:
    reference = (spark.read.option("header", True).option("mode", "FAILFAST").option("multiLine", True)
                 .option("escape", '"').schema(REFERENCE_SCHEMA).csv(str(REFERENCE)))
    ours = (aligned.filter(F.col("espn_game_id") == REFERENCE_GAME)
            .withColumnRenamed("home_price", "home_price_proxy").select(*REFERENCE_COLUMNS))
    missing, extra = reference.exceptAll(ours).count(), ours.exceptAll(reference).count()
    require(missing == 0 and extra == 0, f"one-game reference mismatch: {missing} missing, {extra} extra/changed")
    return {"game": REFERENCE_GAME, "rows": reference.count(), "missing": missing, "extra_or_changed": extra,
            "comparison": "exact multiset equality, 15 columns, no tolerance"}


def write_table(df: DataFrame, store: Storage, run_id: str, name: str, partition_by=None, files_per_partition=1):
    uri = store.uri("runs", run_id, name)
    if partition_by:
        # Compact: one file per partition value instead of one per task per partition.
        df = df.repartition(files_per_partition * 8, *partition_by).sortWithinPartitions(*partition_by)
        df.write.mode("errorifexists").partitionBy(*partition_by).parquet(uri)
    else:
        df.coalesce(1).write.mode("errorifexists").parquet(uri)
    return uri


def fingerprint(paths: list[Path]) -> dict:
    out = {}
    for path in paths:
        digest = hashlib.sha256()
        for file in sorted(path.rglob("*")) if path.is_dir() else [path]:
            if file.is_file():
                digest.update(file.name.encode())
                digest.update(file.read_bytes())
        out[str(path.relative_to(ROOT))] = digest.hexdigest()
    return out


def run(args):
    started = time.perf_counter()
    spark = make_spark("nba-pipeline", args.master, args.shuffle_partitions, args.storage, ui=args.ui)
    if args.ui:
        print(f"Spark UI: {spark.sparkContext.uiWebUrl}", flush=True)
    store = Storage(spark, lake_root(args.storage) + (f"/{args.lake_subdir}" if args.lake_subdir else ""))
    uris = input_uris(args.storage)
    # --no-cache turns every cache() below into a no-op, so each action recomputes its full lineage.
    persist = (lambda df: df.cache()) if args.cache else (lambda df: df)
    run_id = args.run_id or new_run_id()
    require(not store.exists("runs", run_id), f"run {run_id} already exists; run ids are never reused")
    timings = {}

    def timed(label, action):
        t0 = time.perf_counter()
        result = action()
        timings[label] = round(time.perf_counter() - t0, 3)
        return result

    try:
        games, mapping, plays = load_silver(spark, uris, args.seasons)
        mapping = persist(mapping)
        plays = persist(plays.join(mapping.select("espn_game_id"), "espn_game_id", "left_semi"))
        counts = {"mapped_games": mapping.count(), "plays": plays.count()}
        require(counts["mapped_games"] > 0, "no mapped games; run build_silver.py first")
        dupes = plays.groupBy("espn_game_id", "play_id").count().filter("count > 1").count()
        require(dupes == 0, f"{dupes} duplicate (game, play_id) keys in silver plays")

        prices, quarantine = clean_prices(spark, uris, mapping, persist)
        prices = persist(prices)
        counts["clean_minute_prices"] = timed("clean_prices", prices.count)
        counts["quarantined_prices"] = quarantine.count()
        in_game = persist(in_game_window(prices, plays))
        counts["in_game_prices"] = in_game.count()
        intervals = persist(state_intervals(plays))
        counts["state_intervals"] = intervals.count()

        aligned = persist(as_of_join(args.strategy, in_game, intervals, args.bucket_seconds))
        counts["aligned_rows"] = timed(f"as_of_join[{args.strategy}]", aligned.count)
        require(counts["aligned_rows"] == counts["in_game_prices"], "join lost or duplicated in-game prices")
        bad = aligned.filter(F.col("event_ts").isNull() | (F.col("event_ts") > F.col("price_ts"))).count()
        require(bad == 0, f"{bad} prices without a state or with a future state")
        keys = aligned.select("espn_game_id", "price_ts").distinct().count()
        require(keys == counts["aligned_rows"], "aligned output keys are not unique")
        validation = {"reference": reference_check(spark, aligned), "future_or_missing_state_rows": bad,
                      "unique_output_keys": True, "duplicate_play_keys": dupes}

        trades = persist(trade_minutes(spark, uris, mapping))
        counts["trade_minutes"] = trades.count()
        features = minute_features(aligned, trades, games, mapping)

        partition = ["season", "game_month"]
        with_month = lambda df: df.join(F.broadcast(mapping.select("espn_game_id", "season", "game_date")),
                                        "espn_game_id").withColumn("game_month", F.substring("game_date", 1, 6))
        timed("write_silver_prices", lambda: write_table(
            prices.withColumn("game_month", F.substring("game_date", 1, 6)), store, run_id, "silver_market_prices", partition))
        timed("write_trade_minutes", lambda: write_table(trades, store, run_id, "silver_trade_minutes"))
        timed("write_gold_aligned", lambda: write_table(with_month(aligned), store, run_id, "gold_aligned_prices", partition))
        timed("write_gold_features", lambda: write_table(with_month(features), store, run_id, "gold_minute_features", partition))
        timed("write_quarantine", lambda: write_table(quarantine, store, run_id, "quarantine"))

        # Read everything back from storage before publishing.
        readback, files, objects = {}, {}, {}
        expected = {"silver_market_prices": counts["clean_minute_prices"], "gold_aligned_prices": counts["aligned_rows"],
                    "gold_minute_features": counts["aligned_rows"], "silver_trade_minutes": counts["trade_minutes"],
                    "quarantine": counts["quarantined_prices"]}
        for table, n in expected.items():
            readback[table] = spark.read.parquet(store.uri("runs", run_id, table)).count()
            objects[table] = store.list_objects("runs", run_id, table)
            files[table] = {"files": len(objects[table]), "bytes": sum(o["bytes"] for o in objects[table])}
            require(readback[table] == n, f"{table}: wrote {n} rows but read back {readback[table]}")
        validation["readback_row_counts"] = readback

        if args.fail_before_commit:
            raise RuntimeError("--fail-before-commit: simulated crash after data write, before manifest")
        manifest = {"storage": args.storage, "lake_root": store.root, "strategy": args.strategy,
                    "bucket_seconds": args.bucket_seconds if args.strategy == "bucketed" else None,
                    "spark_version": spark.version, "master": args.master, "seasons": args.seasons,
                    "cache": args.cache, "shuffle_partitions": args.shuffle_partitions,
                    "counts": counts, "validation": validation, "table_files": files, "timings_seconds": timings,
                    # Consumers read exactly these objects, never a wildcard over the run prefix.
                    "objects": objects,
                    "elapsed_seconds": round(time.perf_counter() - started, 3),
                    "inputs_sha256": fingerprint([ROOT / "data/lake/silver/game_market_map.parquet",
                                                  ROOT / "data/lake/silver/espn_plays"]) if args.storage == "local" else
                                     "see bronze/silver object ETags in MinIO",
                    "definitions": {"close_game": f"|margin| <= {CLOSE_MARGIN}",
                                    "late_game": f"overtime or <= {LATE_SECONDS}s of regulation remaining",
                                    "break": "state age > 180s", "home_price": "P(home team wins) proxy from first-outcome token"}}
        store.commit(run_id, manifest)
        print(json.dumps({"committed_run": run_id, "lake": store.root, "counts": counts,
                          "elapsed_seconds": manifest["elapsed_seconds"]}, indent=2))
        return run_id
    finally:
        if args.ui and args.hold_ui:
            input(f"Run finished. Spark UI still open at {spark.sparkContext.uiWebUrl}; press Enter to stop. ")
        spark.stop()


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--storage", choices=["local", "minio"], default="local")
    parser.add_argument("--strategy", choices=STRATEGIES, default="window",
                        help="as-of join strategy; window carry-forward is fastest or tied in reports/benchmark_report.md")
    parser.add_argument("--bucket-seconds", type=int, default=60)
    parser.add_argument("--seasons", nargs="*", help="e.g. 2024-25 (default: every mapped season)")
    parser.add_argument("--master", default="local[8]")
    parser.add_argument("--shuffle-partitions", type=int, default=16)
    parser.add_argument("--run-id")
    parser.add_argument("--no-cache", dest="cache", action="store_false",
                        help="experiment: disable every cache() to measure what caching buys")
    parser.add_argument("--lake-subdir", default="",
                        help="experiment: publish under <lake>/<subdir>/runs/ so real consumers never see the run")
    parser.add_argument("--fail-before-commit", action="store_true", help="failure-injection test")
    parser.add_argument("--ui", action="store_true", help="enable the live Spark UI (http://127.0.0.1:4040)")
    parser.add_argument("--hold-ui", action="store_true",
                        help="with --ui: keep the session, and so the UI, open after the run until Enter is pressed")
    run(parser.parse_args())


if __name__ == "__main__":
    main()
