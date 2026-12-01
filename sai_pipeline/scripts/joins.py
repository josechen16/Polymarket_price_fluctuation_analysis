"""Point-in-time ("as-of") joins of market prices to the game state in effect at each price.

Every strategy answers the same question: for each sampled price, which play was the most
recent one at or before the price timestamp in the same game? All three must return
identical rows; benchmark_joins.py verifies that before timing them.

  range     equi-join on game id plus a range predicate on [event_ts, next_event_ts).
            Without broadcast this is a sort-merge join whose per-game work is
            (#prices x #intervals): the bottleneck predicted in the proposal.
  bucketed  each state interval is exploded into every fixed-width time bucket it overlaps
            (including the bucket of its exclusive end boundary's predecessor), prices get
            their single bucket, and the join is on (game id, bucket) plus the exact same
            range predicate. Candidates shrink from a whole game to ~one bucket.
  window    union prices and states, sort once per game, and carry the last state forward
            with last(..., ignorenulls). No range join at all; one shuffle by game id.
"""
from __future__ import annotations

from pyspark.sql import DataFrame, Window, functions as F

STATE_COLUMNS = ["play_id", "sequence_number", "event_ts", "period", "clock_remaining",
                 "clock_seconds_remaining", "game_seconds_elapsed", "home_score", "away_score",
                 "home_score_margin", "event_type"]
PRICE_COLUMNS = ["espn_game_id", "condition_id", "token_id", "price_ts", "price", "home_price"]
STRATEGIES = ("range", "bucketed", "window")


def state_intervals(plays: DataFrame) -> DataFrame:
    """One row per distinct event timestamp per game (highest sequence wins ties),
    valid on [event_ts, next_event_ts). The last interval per game is open-ended."""
    tied = Window.partitionBy("espn_game_id", "event_ts").orderBy(F.col("sequence_number").desc())
    ordered = Window.partitionBy("espn_game_id").orderBy("event_ts")
    return (plays.filter(F.col("event_ts").isNotNull())
        .withColumn("_rank", F.row_number().over(tied)).filter("_rank = 1").drop("_rank")
        .withColumn("next_event_ts", F.lead("event_ts").over(ordered))
        .select("espn_game_id", *STATE_COLUMNS, "next_event_ts"))


def _finish(df: DataFrame) -> DataFrame:
    return df.select(*PRICE_COLUMNS, *STATE_COLUMNS,
        ((F.unix_micros("price_ts") - F.unix_micros("event_ts")) / 1_000_000.0).alias("seconds_since_last_play"))


def _c(alias: str, name: str):
    return F.col(f"{alias}.{name}")


def _in_interval():
    """Exact point-in-time predicate shared by the range and bucketed joins (aliases p, s)."""
    return ((_c("p", "price_ts") >= _c("s", "event_ts"))
            & (_c("s", "next_event_ts").isNull() | (_c("p", "price_ts") < _c("s", "next_event_ts"))))


def _project():
    # Alias-qualified names: prices and intervals often share lineage (both derive from plays),
    # so DataFrame-bound column references would be ambiguous to Spark's analyzer.
    return [*[_c("p", c) for c in PRICE_COLUMNS], *[_c("s", c) for c in STATE_COLUMNS]]


def range_join(prices: DataFrame, intervals: DataFrame) -> DataFrame:
    joined = prices.alias("p").join(intervals.alias("s"),
                                    (_c("p", "espn_game_id") == _c("s", "espn_game_id")) & _in_interval(), "left")
    return _finish(joined.select(*_project()))


def bucketed_join(prices: DataFrame, intervals: DataFrame, bucket_seconds: int = 60) -> DataFrame:
    width = bucket_seconds * 1_000_000
    # Spark evaluates this division in double precision. That is safe here: epoch microseconds
    # (~1.7e15) are below 2**53, so they convert without loss, and a correctly rounded quotient
    # errs by at most half an ulp (~1.9e-9 buckets at 60 s; ~1.2e-7 at 1 s), several times smaller
    # than the 1-microsecond end-boundary margin of 1/width buckets (1.7e-8 at 60 s; 1e-6 at 1 s).
    # test_joins.py checks the microsecond-before-boundary cases at 1 s, 60 s and 3600 s.
    bucket = lambda ts: F.floor(F.unix_micros(ts) / F.lit(width)).cast("long")
    # The interval [start, end) overlaps buckets floor(start) .. floor(end - 1 microsecond).
    # The open-ended last interval of a game must reach that game's last price bucket, or a price
    # sampled after the final play would find no candidate (test_joins: other_game at 1 s buckets).
    # The per-game maximum is a tiny aggregate (one row per game), broadcast explicitly.
    last_price = F.broadcast(prices.groupBy("espn_game_id")
                             .agg(F.max(bucket(F.col("price_ts"))).alias("_last_price_bucket")))
    start_bucket = bucket(F.col("event_ts"))
    last_bucket = F.when(F.col("next_event_ts").isNull(),
                         F.greatest(start_bucket, F.coalesce(F.col("_last_price_bucket"), start_bucket))).otherwise(
        F.floor((F.unix_micros("next_event_ts") - 1) / F.lit(width)).cast("long"))
    exploded = (intervals.join(last_price, "espn_game_id", "left")
                .withColumn("bucket", F.explode(F.sequence(start_bucket, last_bucket))).drop("_last_price_bucket"))
    priced = prices.withColumn("bucket", bucket(F.col("price_ts")))
    joined = priced.alias("p").join(exploded.alias("s"), (_c("p", "espn_game_id") == _c("s", "espn_game_id"))
                                    & (_c("p", "bucket") == _c("s", "bucket")) & _in_interval(), "left")
    return _finish(joined.select(*_project()))


def window_join(prices: DataFrame, intervals: DataFrame) -> DataFrame:
    state_struct = F.struct(*[F.col(c) for c in STATE_COLUMNS])
    state_type = intervals.select(state_struct.alias("_state")).schema["_state"].dataType
    price_only = [c for c in PRICE_COLUMNS if c != "espn_game_id"]
    states = intervals.select("espn_game_id", F.col("event_ts").alias("_ts"), F.lit(0).alias("_kind"),
                              state_struct.alias("_state"),
                              *[F.lit(None).cast(prices.schema[c].dataType).alias(c) for c in price_only])
    priced = prices.select("espn_game_id", F.col("price_ts").alias("_ts"), F.lit(1).alias("_kind"),
                           F.lit(None).cast(state_type).alias("_state"), *price_only)
    # States sort before prices at equal timestamps, so a price exactly at an event sees that event.
    carry = (Window.partitionBy("espn_game_id").orderBy("_ts", "_kind")
             .rowsBetween(Window.unboundedPreceding, Window.currentRow))
    filled = (states.unionByName(priced)
              .withColumn("_state", F.last("_state", ignorenulls=True).over(carry))
              .filter("_kind = 1"))
    return _finish(filled.select(*PRICE_COLUMNS, *[F.col(f"_state.{c}").alias(c) for c in STATE_COLUMNS]))


def as_of_join(strategy: str, prices: DataFrame, intervals: DataFrame, bucket_seconds: int = 60) -> DataFrame:
    if strategy == "range":
        return range_join(prices, intervals)
    if strategy == "bucketed":
        return bucketed_join(prices, intervals, bucket_seconds)
    if strategy == "window":
        return window_join(prices, intervals)
    raise ValueError(f"unknown strategy {strategy!r}; choose from {STRATEGIES}")
