from pathlib import Path
import json
import numpy as np
import pandas as pd
import statsmodels.api as sm
import statsmodels.formula.api as smf
import matplotlib.pyplot as plt

BASE = Path(__file__).resolve().parent.parent
DATA = BASE / "data/processed/shared_lake"
OUT = BASE / "results/full_season/final_shared_lake"
OUT.mkdir(parents=True, exist_ok=True)

print("===== SHARED LAKE VALIDATION =====")

mapping = pd.read_parquet(
    DATA / "game_market_map.parquet"
)

gold = pd.read_parquet(
    DATA / "gold_minute_features.parquet"
)

assert mapping["espn_game_id"].is_unique
assert mapping["condition_id"].is_unique

gold["price_ts"] = pd.to_datetime(
    gold["price_ts"], utc=True
)

gold["event_ts"] = pd.to_datetime(
    gold["event_ts"], utc=True
)

gold["prev_price_ts"] = pd.to_datetime(
    gold["prev_price_ts"], utc=True
)

verified = mapping[
    mapping["winner_verified"].eq(True)
][["espn_game_id", "condition_id"]]

gold = gold.merge(
    verified,
    on=["espn_game_id", "condition_id"],
    how="inner",
    validate="many_to_one"
)

gold = gold[
    gold["home_price"].between(0, 1)
].copy()

gold = gold.sort_values(
    ["espn_game_id", "price_ts"]
)

assert not gold.duplicated(
    ["espn_game_id", "price_ts"]
).any()

print("Mapped games:", len(mapping))
print("Winner-verified games:", len(verified))
print("Gold observations:", len(gold))
print("Gold games:", gold["espn_game_id"].nunique())
print("Break rows:", gold["is_break"].sum())

# ==================================================
# Q1: MOMENTUM VS NET SCORE MARGIN
# ==================================================

print("\n===== Q1: MOMENTUM ANALYSIS =====")

raw = BASE / "data/raw/nba/full_season/games"

runs = []
missing_files = 0
abnormal_games = 0

for gid, prices in gold.groupby("espn_game_id"):

    path = raw / f"{gid}.json"

    if not path.exists():
        missing_files += 1
        continue

    with open(path) as f:
        payload = json.load(f)

    plays = payload.get("plays", [])

    if isinstance(plays, dict):
        plays = plays.get("plays", [])

    records = []

    for p in plays:
        if not p.get("scoringPlay"):
            continue

        try:
            records.append({
                "time": pd.to_datetime(
                    p["wallclock"], utc=True
                ),
                "sequence": int(p["sequenceNumber"]),
                "home": int(p["homeScore"]),
                "away": int(p["awayScore"]),
                "period": int(p["period"]["number"])
            })
        except (KeyError, TypeError, ValueError):
            continue

    if not records:
        continue

    ev = pd.DataFrame(records)

    ev = ev.sort_values("sequence")
    ev = ev.drop_duplicates("sequence")

    if ev["time"].max() - ev["time"].min() > \
            pd.Timedelta(hours=5):
        abnormal_games += 1
        continue

    ev["dh"] = ev["home"].diff().fillna(ev["home"])
    ev["da"] = ev["away"].diff().fillna(ev["away"])

    ev["direction"] = np.select(
        [
            ev["dh"].between(1, 4) & ev["da"].eq(0),
            ev["da"].between(1, 4) & ev["dh"].eq(0)
        ],
        [1, -1],
        default=0
    )

    ev["points"] = ev["dh"] + ev["da"]

    ev["run_id"] = (
        ev["direction"].ne(ev["direction"].shift())
        | ev["direction"].eq(0)
    ).cumsum()

    prices = prices.sort_values("price_ts")

    prices = prices.assign(
        minute=prices["price_ts"].dt.floor("min")
    )

    prices = prices.drop_duplicates(
        "minute", keep="last"
    ).set_index("minute")

    for _, r in ev.groupby("run_id"):

        direction = int(r["direction"].iloc[0])

        if direction == 0:
            continue

        points = r["points"].sum()

        if points < 4:
            continue

        start = r["time"].iloc[0]
        end = r["time"].iloc[-1]

        duration = (end - start).total_seconds()

        if not 0 <= duration <= 1200:
            continue

        pre = start.floor("min") - pd.Timedelta(minutes=1)
        post = end.floor("min") + pd.Timedelta(minutes=5)

        if pre not in prices.index or post not in prices.index:
            continue

        a = prices.loc[pre]
        b = prices.loc[post]

        if pd.isna(a["home_score_margin"]) or \
                pd.isna(b["home_score_margin"]):
            continue

        p0 = float(a["home_price"])
        p1 = float(b["home_price"])

        runs.append({
            "espn_game_id": gid,
            "season": a["season"],
            "quarter": int(r["period"].iloc[-1]),
            "run_points": points,
            "duration_min": duration / 60,
            "score_diff_before": direction * (
                r["home"].iloc[0] - r["away"].iloc[0]
            ) - r["points"].iloc[0],
            "run_team_pre_prob": (
                p0 if direction == 1 else 1 - p0
            ),
            "net_margin_change_5m": direction * (
                b["home_score_margin"]
                - a["home_score_margin"]
            ),
            "reaction_pp": direction * (p1 - p0) * 100,
            "near_extreme": p0 <= 0.01 or p0 >= 0.99,
            "within_quarter": (
                r["period"].nunique() == 1
                and a["period"] == b["period"]
                and a["period"] == r["period"].iloc[0]
            ),
            "before_last_score": (
                b["price_ts"] <= ev["time"].max()
            )
        })

q1 = pd.DataFrame(runs)

print("Missing ESPN files:", missing_files)
print("Abnormal games excluded:", abnormal_games)
print("Valid momentum runs:", len(q1))
print("Games:", q1["espn_game_id"].nunique())

q1.to_csv(
    OUT / "q1_shared_sample.csv",
    index=False
)

baseline = (
    "reaction_pp ~ run_points + duration_min "
    "+ score_diff_before + run_team_pre_prob "
    "+ C(quarter) + C(season)"
)

adjusted = baseline + " + net_margin_change_5m"

samples = {
    "all": q1,
    "before_last_score": q1[q1["before_last_score"]],
    "non_extreme": q1[
        q1["before_last_score"] & ~q1["near_extreme"]
    ],
    "first_three_quarters": q1[q1["quarter"] <= 3],
    "within_quarter": q1[q1["within_quarter"]]
}

q1_results = []

for name, sample in samples.items():

    for model_name, formula in [
        ("baseline", baseline),
        ("adjusted", adjusted)
    ]:

        model = smf.ols(
            formula,
            data=sample,
            missing="raise"
        ).fit(
            cov_type="cluster",
            cov_kwds={
                "groups": sample["espn_game_id"]
            }
        )

        ci = model.conf_int().loc["run_points"]

        q1_results.append({
            "sample": name,
            "model": model_name,
            "n_runs": len(sample),
            "n_games": sample["espn_game_id"].nunique(),
            "run_beta": model.params["run_points"],
            "standard_error": model.bse["run_points"],
            "p_value": model.pvalues["run_points"],
            "ci95_lower": ci.iloc[0],
            "ci95_upper": ci.iloc[1],
            "net_margin_beta": model.params.get(
                "net_margin_change_5m", np.nan
            ),
            "r_squared": model.rsquared
        })

        (OUT / f"q1_{name}_{model_name}.txt").write_text(
            model.summary().as_text()
        )

q1_results = pd.DataFrame(q1_results)

q1_results.to_csv(
    OUT / "q1_regression_comparison.csv",
    index=False
)

print(q1_results.round(6).to_string(index=False))

# ==================================================
# Q3: MINUTE-LEVEL DISTRIBUTED LAG
# ==================================================

print("\n===== Q3: DISTRIBUTED LAG =====")

df = gold.copy()

g = df.groupby("espn_game_id", sort=False)

df["points"] = (
    g["home_score"].diff()
    + g["away_score"].diff()
)

df["actual_gap"] = (
    g["price_ts"].diff().dt.total_seconds()
)

df["absolute_price_change_pp"] = (
    g["home_price"].diff().abs() * 100
)

previous_break = g["is_break"].shift()

previous_period = g["period"].shift()

previous_ts = g["price_ts"].shift()

valid = (
    df["is_break"].eq(False)
    & previous_break.eq(False)
    & df["period"].eq(previous_period)
    & df["period"].between(1, 4)
    & df["actual_gap"].between(45, 75)
    & df["prev_price_ts"].eq(previous_ts)
    & df["points"].ge(0)
    & g["home_score"].diff().ge(0)
    & g["away_score"].diff().ge(0)
    & g["game_seconds_elapsed"].diff().gt(0)
)

df.loc[
    ~valid,
    ["points", "absolute_price_change_pp"]
] = np.nan

for lag in range(6):
    df[f"points_lag_{lag}"] = (
        df.groupby("espn_game_id")["points"]
        .shift(lag)
    )

cols = [
    f"points_lag_{lag}"
    for lag in range(6)
]

q3 = df.dropna(
    subset=["absolute_price_change_pp"] + cols
).copy()

groups = q3["espn_game_id"]

X = q3[cols].astype(float)
y = q3["absolute_price_change_pp"].astype(float)

Xw = X - X.groupby(groups).transform("mean")
yw = y - y.groupby(groups).transform("mean")

model = sm.OLS(yw, Xw).fit(
    cov_type="cluster",
    cov_kwds={
        "groups": groups,
        "use_correction": False
    }
)

ci = model.conf_int()

q3_results = pd.DataFrame({
    "lag": range(6),
    "coefficient": model.params.to_numpy(),
    "standard_error": model.bse.to_numpy(),
    "p_value": model.pvalues.to_numpy(),
    "ci95_lower": ci[0].to_numpy(),
    "ci95_upper": ci[1].to_numpy()
})

q3_results.to_csv(
    OUT / "q3_lag_coefficients.csv",
    index=False
)

(OUT / "q3_regression.txt").write_text(
    model.summary().as_text()
)

summary = pd.DataFrame([{
    "observations": len(q3),
    "games": groups.nunique(),
    "within_r_squared": model.rsquared,
    "mean_absolute_change_pp": y.mean(),
    "mean_points_per_interval": q3["points"].mean()
}])

summary.to_csv(
    OUT / "q3_summary.csv",
    index=False
)

print(q3_results.round(6).to_string(index=False))
print(summary.to_string(index=False))

# ==================================================
# FINAL FIGURES
# ==================================================

fig, ax = plt.subplots(figsize=(8, 5))

main = q1_results[q1_results["sample"] == "all"]

ax.bar(
    main["model"],
    main["run_beta"],
    yerr=1.96 * main["standard_error"],
    capsize=5
)

ax.set_ylabel("Price reaction (pp per run point)")
ax.set_title("Q1: Momentum vs Net Margin Change")
fig.tight_layout()

fig.savefig(
    OUT / "q1_momentum_comparison.png",
    dpi=200
)

plt.close(fig)

fig, ax = plt.subplots(figsize=(8, 5))

ax.errorbar(
    q3_results["lag"],
    q3_results["coefficient"],
    yerr=1.96 * q3_results["standard_error"],
    fmt="o-",
    capsize=5
)

ax.axhline(0, linestyle="--", color="gray")
ax.set_xticks(range(6))
ax.set_xlabel("Scoring lag (minutes)")
ax.set_ylabel("Absolute price change (pp per point)")
ax.set_title("Q3: Shared Lake Distributed Lag Model")

fig.tight_layout()

fig.savefig(
    OUT / "q3_distributed_lag.png",
    dpi=200
)

plt.close(fig)

print("\n===== FINAL ANALYSIS COMPLETED =====")
print("Results saved to:", OUT)
