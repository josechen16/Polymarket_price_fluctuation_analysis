from pathlib import Path
import numpy as np
import pandas as pd
import statsmodels.api as sm

BASE = Path(__file__).resolve().parent.parent
ROOT = BASE / "results/full_season/q3_price_settling"
EVENTS = BASE / "data/processed/full_season/event_price/scoring_events.parquet"

df = pd.read_parquet(ROOT / "q3_event_level.parquet")
events = pd.read_parquet(EVENTS)

for data in [df, events]:
    data["espn_game_id"] = data["espn_game_id"].astype(str)
    data["event_time"] = pd.to_datetime(
        data["event_time"], utc=True
    )

period_col = "period" if "period" in events.columns else "end_period"

bounds = (
    events.groupby(["espn_game_id", period_col])["event_time"]
    .agg(["min", "max"])
    .reset_index()
    .rename(columns={
        period_col: "period",
        "min": "quarter_first_score",
        "max": "quarter_last_score"
    })
)

df = df.merge(
    bounds,
    on=["espn_game_id", "period"],
    how="left",
    validate="many_to_one"
)

original_n = len(df)

df = df[
    (df["event_time"] - pd.Timedelta(minutes=1)
     >= df["quarter_first_score"])
    & (df["event_time"] + pd.Timedelta(minutes=5)
       <= df["quarter_last_score"])
    & df["period"].between(1, 4)
    & df["points_added"].between(1, 4)
    & df["direction"].isin([-1, 1])
].copy()

intervals = [
    ("0_1", "price_pre", "price_post_1m", 1),
    ("1_2", "price_post_1m", "price_post_2m", 1),
    ("2_3", "price_post_2m", "price_post_3m", 1),
    ("3_5", "price_post_3m", "price_post_5m", 2)
]

parts = []

for lag, before, after, duration in intervals:
    temp = df[[
        "espn_game_id", "points_added"
    ]].copy()

    temp["lag"] = lag
    temp["reaction_pp"] = (
        df["direction"]
        * (df[after] - df[before])
        * 100 / duration
    )

    temp["absolute_movement_pp"] = (
        (df[after] - df[before]).abs()
        * 100 / duration
    )

    parts.append(temp)

long = pd.concat(parts, ignore_index=True)
long = long.replace([np.inf, -np.inf], np.nan)
long = long.dropna()

lags = ["0_1", "1_2", "2_3", "3_5"]

X = pd.DataFrame(index=long.index)

for lag in lags:
    indicator = long["lag"].eq(lag).astype(float)

    if lag != "0_1":
        X[f"interval_{lag}"] = indicator

    X[f"points_{lag}"] = (
        indicator * long["points_added"]
    )

groups = long["espn_game_id"]
y = long["reaction_pp"]

# Absorb game fixed effects without creating thousands
# of game dummy variables.
X_within = X - X.groupby(groups).transform("mean")
y_within = y - y.groupby(groups).transform("mean")

model = sm.OLS(y_within, X_within).fit(
    cov_type="cluster",
    cov_kwds={
        "groups": groups,
        "use_correction": False
    }
)

(ROOT / "distributed_lag_regression.txt").write_text(
    model.summary().as_text()
)

ci = model.conf_int()

coefficients = pd.DataFrame({
    "coefficient": model.params,
    "standard_error": model.bse,
    "p_value": model.pvalues,
    "ci95_lower": ci[0],
    "ci95_upper": ci[1]
})

coefficients.to_csv(
    ROOT / "distributed_lag_coefficients.csv"
)

summary = (
    long.groupby("lag")
    .agg(
        mean_reaction_pp=("reaction_pp", "mean"),
        mean_absolute_movement_pp=(
            "absolute_movement_pp", "mean"
        ),
        n_observations=("reaction_pp", "size")
    )
    .reindex(lags)
    .reset_index()
)

summary.to_csv(
    ROOT / "distributed_lag_summary.csv",
    index=False
)

df.to_parquet(
    ROOT / "q3_within_quarter_sample.parquet",
    index=False
)

print("=== Q3 REVISED ANALYSIS ===")
print("Original events:", original_n)
print("Within-quarter events:", len(df))
print("Games:", groups.nunique())
print("Regression observations:", len(long))

print("\n=== INTERVAL REACTIONS ===")
print(summary.to_string(index=False))

print("\n=== REGRESSION COEFFICIENTS ===")
print(coefficients.round(6).to_string())

print("\nWithin R-squared:", model.rsquared)
print("\nSaved to:", ROOT)
