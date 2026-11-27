from pathlib import Path
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

BASE = Path(__file__).resolve().parent.parent
INPUT = str(BASE / "data/raw/polymarket/data/markets.parquet")
OUTPUT = str(BASE / "data/processed/full_season/nba_moneyline_markets")

NBA_TEAMS = [
    "Hawks", "Celtics", "Nets", "Hornets", "Bulls",
    "Cavaliers", "Mavericks", "Nuggets", "Pistons",
    "Warriors", "Rockets", "Pacers", "Clippers",
    "Lakers", "Grizzlies", "Heat", "Bucks",
    "Timberwolves", "Pelicans", "Knicks", "Thunder",
    "Magic", "76ers", "Suns", "Trail Blazers",
    "Kings", "Spurs", "Raptors", "Jazz", "Wizards"
]

def main():
    spark = (
        SparkSession.builder
        .appName("NBA_Full_Season_Markets")
        .master("local[*]")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "8")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("ERROR")

    markets = spark.read.parquet(INPUT)
    print("Total raw markets:", markets.count())

    valid_teams = F.array(*[F.lit(t) for t in NBA_TEAMS])

    team_outcomes = (
        (F.size(F.col("outcomes")) == 2)
        & F.array_contains(valid_teams, F.col("outcomes")[0])
        & F.array_contains(valid_teams, F.col("outcomes")[1])
        & (F.col("outcomes")[0] != F.col("outcomes")[1])
    )

    eligible = (
        F.col("season").isin("2024-25", "2025-26")
        & F.col("game_start_time").isNotNull()
    )

    moneyline = markets.filter(
        eligible
        & (
            (F.col("market_type") == "moneyline")
            | (
                (F.col("market_type") == "totals")
                & team_outcomes
            )
        )
    )

    print("\n=== MARKET TYPES INCLUDED ===")
    moneyline.groupBy("season", "market_type").count().show()

    print("\n=== MARKETS BY SEASON ===")
    moneyline.groupBy("season").count().orderBy("season").show()

    mapped = (
        moneyline.select(
            "condition_id",
            "event_id",
            "event_title",
            "game_start_time",
            "season",
            "trades_coverage",
            F.posexplode("outcomes").alias("outcome_index", "team"),
            "token_ids"
        )
        .withColumn(
            "token_id",
            F.element_at("token_ids", F.col("outcome_index") + 1)
        )
        .drop("token_ids")
    )

    invalid = mapped.filter(
        F.col("team").isNull()
        | F.col("token_id").isNull()
        | F.col("condition_id").isNull()
    ).count()

    if invalid:
        raise ValueError(f"Invalid token mappings: {invalid}")

    duplicates = (
        mapped.groupBy("condition_id", "outcome_index")
        .count()
        .filter(F.col("count") > 1)
        .count()
    )

    if duplicates:
        raise ValueError(f"Duplicate mappings: {duplicates}")

    print("\n=== TOKEN ROWS BY SEASON ===")
    mapped.groupBy("season").agg(
        F.count("*").alias("token_rows"),
        F.countDistinct("condition_id").alias("markets")
    ).orderBy("season").show()

    (
        mapped.repartition(4)
        .write.mode("overwrite")
        .parquet(OUTPUT)
    )

    print("\nSaved:", OUTPUT)
    spark.stop()


if __name__ == "__main__":
    main()
