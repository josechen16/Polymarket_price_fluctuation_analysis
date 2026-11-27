from pathlib import Path
import numpy as np
import pandas as pd
import statsmodels.api as sm
import matplotlib.pyplot as plt

BASE = Path(__file__).resolve().parent.parent
DATA = BASE / "data/processed/full_season/event_price"
OUT = BASE / "results/full_season/q3_minute_lag"
OUT.mkdir(parents=True, exist_ok=True)

print("=== LOADING DATA ===")

prices = pd.read_parquet(DATA / "price_minutes")
events = pd.read_parquet(DATA / "scoring_events.parquet")

prices["espn_game_id"] = prices["espn_game_id"].astype(str)
events["espn_game_id"] = events["espn_game_id"].astype(str)

prices["minute_bucket"] = pd.to_datetime(
    prices["minute_bucket"], utc=True
)
prices["timestamp"] = pd.to_datetime(
    prices["timestamp"], utc=True
)
events["event_time"] = pd.to_datetime(
    events["event_time"], utc=True
)

prices = prices[
    prices["home_win_probability"].between(0, 1)
].copy()

events["period"] = pd.to_numeric(
    events["period"], errors="coerce"
)
events["score_value"] = pd.to_numeric(
    events["score_value"], errors="coerce"
)

spans = events.groupby("espn_game_id")["event_time"].agg(
    ["min", "max"]
)

bad_games = spans.index[
    (spans["max"] - spans["min"])
    > pd.Timedelta(hours=5)
]

events = events[
    ~events["espn_game_id"].isin(bad_games)
].copy()

prices = prices[
    ~prices["espn_game_id"].isin(bad_games)
].copy()

events = events[
    events["period"].between(1, 4)
].copy()

events = events.drop_duplicates(
    ["espn_game_id", "event_id"]
)

print("Price-minute rows:", len(prices))
print("Regulation scoring events:", len(events))
print("Abnormal games excluded:", len(bad_games))

print("\n=== BUILDING WITHIN-QUARTER MINUTES ===")

bounds = (
    events.groupby(["espn_game_id", "period"])
    ["event_time"]
    .agg(["min", "max"])
    .reset_index()
    .rename(columns={
        "min": "quarter_start",
        "max": "quarter_end"
    })
)

minutes = prices.merge(
    bounds,
    on="espn_game_id",
    how="inner"
)

minutes = minutes[
    minutes["timestamp"].between(
        minutes["quarter_start"],
        minutes["quarter_end"]
    )
].copy()

minutes = minutes.sort_values(
    ["espn_game_id", "period", "minute_bucket"]
)

minutes = minutes.drop_duplicates(
    ["espn_game_id", "period", "minute_bucket"]
)

print("Within-quarter price minutes:", len(minutes))

print("\n=== ALIGNING SCORE AND PRICE CHANGES ===")

parts = []

event_groups = {
    key: group.sort_values("event_time")
    for key, group in events.groupby(
        ["espn_game_id", "period"]
    )
}

for key, group in minutes.groupby(
    ["espn_game_id", "period"], sort=False
):
    group = group.sort_values("timestamp").copy()

    scoring = event_groups.get(key)

    if scoring is None or len(group) < 7:
        continue

    scoring = scoring[
        scoring["score_value"].between(1, 4)
    ].copy()

    event_ns = np.array(
        [x.value for x in scoring["event_time"]],
        dtype=np.int64
    )

    price_ns = np.array(
        [x.value for x in group["timestamp"]],
        dtype=np.int64
    )

    cumulative = np.r_[
        0.0,
        scoring["score_value"].cumsum().to_numpy()
    ]

    positions = np.searchsorted(
        event_ns, price_ns, side="right"
    )

    group["points"] = pd.Series(
        cumulative[positions],
        index=group.index
    ).diff()

    group["absolute_price_change_pp"] = (
        group["home_win_probability"].diff().abs() * 100
    )

    consecutive = (
        group["minute_bucket"].diff()
        == pd.Timedelta(minutes=1)
    )

    group["segment"] = (~consecutive).cumsum()

    group.loc[
        ~consecutive,
        ["points", "absolute_price_change_pp"]
    ] = np.nan

    for lag in range(6):
        group[f"points_lag_{lag}"] = (
            group.groupby("segment")["points"]
            .shift(lag)
        )

    parts.append(group)

if not parts:
    raise RuntimeError("No valid minute-level observations")

df = pd.concat(parts, ignore_index=True)

lag_cols = [
    f"points_lag_{lag}" for lag in range(6)
]

df = df.dropna(
    subset=["absolute_price_change_pp"] + lag_cols
).copy()

print("Final regression minutes:", len(df))
print("Final games:", df["espn_game_id"].nunique())

print("\n=== DISTRIBUTED LAG REGRESSION ===")

groups = df["espn_game_id"]
X = df[lag_cols].astype(float)
y = df["absolute_price_change_pp"].astype(float)

# Absorb game fixed effects.
X_within = X - X.groupby(groups).transform("mean")
y_within = y - y.groupby(groups).transform("mean")

model = sm.OLS(y_within, X_within).fit(
    cov_type="cluster",
    cov_kwds={
        "groups": groups,
        "use_correction": False
    }
)

ci = model.conf_int()

results = pd.DataFrame({
    "lag": range(6),
    "coefficient": model.params.to_numpy(),
    "standard_error": model.bse.to_numpy(),
    "p_value": model.pvalues.to_numpy(),
    "ci95_lower": ci[0].to_numpy(),
    "ci95_upper": ci[1].to_numpy()
})

results.to_csv(
    OUT / "minute_lag_coefficients.csv",
    index=False
)

(OUT / "minute_lag_regression.txt").write_text(
    model.summary().as_text()
)

summary = pd.DataFrame([{
    "observations": len(df),
    "games": groups.nunique(),
    "within_r_squared": model.rsquared,
    "mean_absolute_price_change_pp": y.mean(),
    "mean_points_per_interval": df["points"].mean()
}])

summary.to_csv(
    OUT / "minute_lag_summary.csv",
    index=False
)

df.to_parquet(
    OUT / "minute_regression_sample.parquet",
    index=False
)

print(results.round(6).to_string(index=False))

print("\n=== MODEL SUMMARY ===")
print(summary.to_string(index=False))

print("\n=== GENERATING FIGURE ===")

fig, ax = plt.subplots(figsize=(9, 5))

ax.errorbar(
    results["lag"],
    results["coefficient"],
    yerr=[
        results["coefficient"] - results["ci95_lower"],
        results["ci95_upper"] - results["coefficient"]
    ],
    fmt="o-",
    capsize=5
)

ax.axhline(0, linestyle="--", color="gray")
ax.set_xticks(range(6))
ax.set_xlabel("Scoring lag (minutes)")
ax.set_ylabel("Absolute price change (pp per point)")
ax.set_title("Minute-Level Distributed Lag Regression")
ax.grid(alpha=0.25)

fig.tight_layout()

fig.savefig(
    OUT / "q3_minute_distributed_lag.png",
    dpi=200
)

plt.close(fig)

print("\nSaved to:", OUT)
print("===== Q3 MINUTE MODEL COMPLETED =====")
