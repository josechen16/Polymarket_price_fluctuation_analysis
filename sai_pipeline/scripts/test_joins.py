"""Edge-case tests for the three as-of join strategies (no project data needed).

    python scripts/test_joins.py

Cases: equal-timestamp ties (highest sequence wins), price exactly at an event boundary,
price before the first play, cross-game isolation, long breaks (an interval spanning many
buckets), a price exactly at the last play (open-ended interval), and a price in a game with
no plays. Every strategy must return exactly the expected state for every price.
"""
from __future__ import annotations

from pyspark.sql import functions as F

from joins import STRATEGIES, as_of_join, state_intervals
from lake import make_spark, require

PLAY_SCHEMA = ("espn_game_id STRING,play_id STRING,sequence_number LONG,event_ts STRING,period INT,"
               "clock_remaining STRING,clock_seconds_remaining DOUBLE,game_seconds_elapsed DOUBLE,"
               "home_score INT,away_score INT,home_score_margin INT,event_type STRING")
PLAYS = [
    ("A", "a1", 1, "2024-01-01T00:00:10Z", 1, "12:00", 720.0, 0.0, 0, 0, 0, "start"),
    ("A", "a2", 2, "2024-01-01T00:00:20Z", 1, "11:50", 710.0, 10.0, 2, 0, 2, "score"),
    ("A", "a3", 3, "2024-01-01T00:00:20Z", 1, "11:50", 710.0, 10.0, 2, 0, 2, "timeout"),
    ("A", "a4", 4, "2024-01-01T00:20:00Z", 2, "12:00", 720.0, 720.0, 2, 0, 2, "period start"),
    ("A", "a5", 5, "2024-01-01T00:21:59.999999Z", 2, "11:00", 660.0, 780.0, 2, 3, -1, "score"),
    ("B", "b1", 1, "2024-01-01T00:00:10Z", 1, "12:00", 720.0, 0.0, 0, 0, 0, "start"),
]
PRICES = [  # token_id names the case; expected play_id (None = no state)
    ("A", "before_first", "2024-01-01T00:00:09Z", None),
    ("A", "at_first", "2024-01-01T00:00:10Z", "a1"),
    ("A", "tie_boundary", "2024-01-01T00:00:20Z", "a3"),
    ("A", "inside_long_break", "2024-01-01T00:10:20Z", "a3"),
    ("A", "break_last_microsecond", "2024-01-01T00:19:59.999999Z", "a3"),
    ("A", "next_period_start", "2024-01-01T00:20:00Z", "a4"),
    ("A", "bucket_edge_before", "2024-01-01T00:21:59.999998Z", "a4"),
    ("A", "at_last_play", "2024-01-01T00:21:59.999999Z", "a5"),
    ("B", "other_game", "2024-01-01T00:00:20Z", "b1"),
    ("C", "game_without_plays", "2024-01-01T00:00:20Z", None),
]


def main():
    spark = make_spark("nba-join-tests", "local[2]", 4,
                       extra={"spark.sql.autoBroadcastJoinThreshold": "-1"})
    try:
        plays = spark.createDataFrame(PLAYS, PLAY_SCHEMA).withColumn("event_ts", F.to_timestamp("event_ts"))
        prices = (spark.createDataFrame([(g, f"cond-{g}", t, ts, 0.5) for g, t, ts, _ in PRICES],
                                        "espn_game_id STRING,condition_id STRING,token_id STRING,price_ts STRING,price DOUBLE")
                  .withColumn("price_ts", F.to_timestamp("price_ts")).withColumn("home_price", 1 - F.col("price")))
        expected = {t: play for _, t, _, play in PRICES}
        intervals = state_intervals(plays)
        for strategy in STRATEGIES:
            for bucket_seconds in ([1, 60, 3600] if strategy == "bucketed" else [60]):
                rows = as_of_join(strategy, prices, intervals, bucket_seconds).collect()
                actual = {r.token_id: r.play_id for r in rows}
                require(len(rows) == len(PRICES), f"{strategy}: {len(rows)} rows for {len(PRICES)} prices")
                require(actual == expected, f"{strategy}/{bucket_seconds}s mismatch: "
                        f"{ {k: (actual.get(k), v) for k, v in expected.items() if actual.get(k) != v} }")
                print(f"PASS {strategy:8s} bucket={bucket_seconds}s ({len(rows)} cases)")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
