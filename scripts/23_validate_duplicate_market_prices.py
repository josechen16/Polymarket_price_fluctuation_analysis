from pathlib import Path
import pandas as pd
import pyarrow.parquet as pq

ROOT = Path("data/processed/full_season")
PRICE_ROOT = Path("data/raw/polymarket/data/prices")

candidates = pd.read_csv(
    ROOT / "game_matching_candidates.csv",
    dtype={"espn_game_id": str, "condition_id": str}
)

final = pd.read_parquet(
    ROOT / "matched_games_final.parquet"
)

counts = candidates.groupby("espn_game_id")["condition_id"].nunique()
duplicate_ids = set(counts[counts > 1].index)

duplicates = candidates[
    candidates["espn_game_id"].isin(duplicate_ids)
].copy()

market_ids = set(duplicates["condition_id"])
selected_ids = set(final["condition_id"].astype(str))

print("Duplicate games:", len(duplicate_ids))
print("Candidate markets:", len(market_ids))

frames = []

for season in ["2024-25", "2025-26"]:
    path = PRICE_ROOT / f"prices-{season}.parquet"
    pf = pq.ParquetFile(path)

    print("\nScanning:", season)

    for batch in pf.iter_batches(
        batch_size=250000,
        columns=["condition_id", "token_id", "timestamp", "price"]
    ):
        chunk = batch.to_pandas()
        matched = chunk[
            chunk["condition_id"].isin(market_ids)
        ]

        if not matched.empty:
            frames.append(matched.copy())

prices = pd.concat(frames, ignore_index=True)

print("Matching price rows:", len(prices))

prices = prices.sort_values("timestamp")

stats = prices.groupby("condition_id").agg(
    price_observations=("price", "size"),
    min_price=("price", "min"),
    max_price=("price", "max"),
    unique_prices=("price", "nunique"),
    first_price=("price", "first"),
    final_price=("price", "last"),
    unique_tokens=("token_id", "nunique")
).reset_index()

stats["price_range"] = stats["max_price"] - stats["min_price"]

stats["flat_050"] = (
    (stats["unique_prices"] == 1)
    & (stats["min_price"].between(0.4999, 0.5001))
)

stats["selected"] = stats["condition_id"].isin(selected_ids)

report = duplicates.merge(
    stats, on="condition_id", how="left"
)

report.to_csv(
    ROOT / "duplicate_market_price_validation.csv",
    index=False
)

print("\n=== SELECTED VS UNSELECTED ===")
print(
    report.groupby("selected")[
        ["price_observations", "price_range", "unique_prices"]
    ].median()
)

print("\n=== FLAT 0.50 MARKETS ===")
print(
    report.groupby("selected")["flat_050"]
    .sum()
)

print("\n=== SELECTED MARKETS WITH LOWEST PRICE RANGE ===")
print(
    report[report["selected"]]
    .sort_values("price_range")
    [
        ["espn_game_id", "market_title",
         "price_range", "unique_prices",
         "first_price", "final_price"]
    ]
    .head(15)
    .to_string(index=False)
)

print("\nSaved: duplicate_market_price_validation.csv")
