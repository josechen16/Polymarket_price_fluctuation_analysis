from pathlib import Path
import numpy as np
import pandas as pd
import statsmodels.formula.api as smf

BASE = Path(__file__).resolve().parent.parent
ROOT = BASE / "results/full_season/q1_momentum_clean"
EVENTS = BASE / "data/processed/full_season/event_price/scoring_events.parquet"

df = pd.read_parquet(ROOT / "primary_sample.parquet")
events = pd.read_parquet(EVENTS)

df["espn_game_id"] = df["espn_game_id"].astype(str)
events["espn_game_id"] = events["espn_game_id"].astype(str)

events["event_time"] = pd.to_datetime(
    events["event_time"], utc=True
).dt.as_unit("ns")

df["post_5m_minute"] = pd.to_datetime(
    df["post_5m_minute"], utc=True
).dt.as_unit("ns")

# Identify the pre-run observation timestamp.
# Prefer the actual pre-price timestamp when available.
pre_candidates = [
    "pre_1m_minute",
    "pre_minute",
    "price_before_minute",
    "pre_price_minute",
    "start_minute"
]

pre_col = next(
    (c for c in pre_candidates if c in df.columns),
    None
)

if pre_col is None:
    raise ValueError(
        "Cannot find pre-run price timestamp. "
        "Available columns: " + str(df.columns.tolist())
    )

df["pre_window_time"] = pd.to_datetime(
    df[pre_col], utc=True
).dt.as_unit("ns")

last_score = (
    events.groupby("espn_game_id")["event_time"]
    .max()
    .rename("last_scoring_time")
    .reset_index()
)

df = df.merge(
    last_score,
    on="espn_game_id",
    how="left",
    validate="many_to_one"
)

df["after_last_score"] = (
    df["post_5m_minute"] > df["last_scoring_time"]
)

direction = np.where(
    df["run_team"] == "home", 1, -1
)

df["score_diff_before"] = (
    direction * df["score_diff_after"]
    - df["run_points"]
)

df["run_team_pre_prob"] = np.where(
    df["run_team"] == "home",
    df["price_before"],
    1 - df["price_before"]
)

df["reaction_pp"] = df["reaction_5m"] * 100
df["duration_min"] = df["run_duration_seconds"] / 60
df["quarter"] = df["end_period"].astype(str)
df["season"] = df["season"].astype(str)

# ---------------------------------------------------------
# Net score margin change during the entire price window
# ---------------------------------------------------------

# Identify score-change field in scoring events.
score_candidates = [
    "score_diff",
    "home_minus_away",
    "home_score_diff"
]

score_col = next(
    (c for c in score_candidates if c in events.columns),
    None
)

if score_col is None:
    if {"home_score", "away_score"}.issubset(events.columns):
        events["home_margin"] = (
            pd.to_numeric(events["home_score"])
            - pd.to_numeric(events["away_score"])
        )
    else:
        raise ValueError(
            "Cannot find event score margin. "
            "Available columns: " + str(events.columns.tolist())
        )
else:
    events["home_margin"] = pd.to_numeric(
        events[score_col], errors="coerce"
    )

events = (
    events[
        ["espn_game_id", "event_time", "home_margin"]
    ]
    .dropna()
    .sort_values(["espn_game_id", "event_time"])
)

# Compute latest known margin at each window boundary.
def margin_at_boundary(frame, boundary_col, output_col):
    left = (
        frame[["espn_game_id", boundary_col]]
        .reset_index()
        .rename(columns={
            "index": "_row_id",
            boundary_col: "_boundary"
        })
        .sort_values("_boundary")
    )

    right = events.sort_values("event_time")

    merged = pd.merge_asof(
        left,
        right,
        left_on="_boundary",
        right_on="event_time",
        by="espn_game_id",
        direction="backward"
    )

    return merged.set_index("_row_id")["home_margin"].rename(output_col)

df = df.reset_index(drop=True)

df["margin_before_window"] = margin_at_boundary(
    df, "pre_window_time", "margin_before_window"
)

df["margin_after_window"] = margin_at_boundary(
    df, "post_5m_minute", "margin_after_window"
)

# Before the first scoring event, the margin is 0.
df["margin_before_window"] = (
    df["margin_before_window"].fillna(0)
)

df["net_margin_change_5m"] = direction * (
    df["margin_after_window"]
    - df["margin_before_window"]
)

# ---------------------------------------------------------
# Regression models
# ---------------------------------------------------------

base_formula = (
    "reaction_pp ~ run_points + duration_min "
    "+ score_diff_before + run_team_pre_prob "
    "+ C(quarter) + C(season)"
)

adjusted_formula = (
    "reaction_pp ~ run_points + net_margin_change_5m "
    "+ duration_min + score_diff_before "
    "+ run_team_pre_prob + C(quarter) + C(season)"
)

def fit(name, data, adjusted):
    formula = adjusted_formula if adjusted else base_formula
    model_name = "adjusted" if adjusted else "baseline"

    data = data.replace([np.inf, -np.inf], np.nan)

    required = [
        "reaction_pp", "run_points", "duration_min",
        "score_diff_before", "run_team_pre_prob",
        "quarter", "season", "espn_game_id"
    ]

    if adjusted:
        required.append("net_margin_change_5m")

    data = data.dropna(subset=required).copy()

    model = smf.ols(formula, data=data).fit(
        cov_type="cluster",
        cov_kwds={"groups": data["espn_game_id"]}
    )

    (ROOT / f"final_regression_{name}_{model_name}.txt").write_text(
        model.summary().as_text()
    )

    ci = model.conf_int().loc["run_points"]

    return {
        "sample": name,
        "model": model_name,
        "n_runs": len(data),
        "n_games": data["espn_game_id"].nunique(),
        "beta_pp_per_point": model.params["run_points"],
        "standard_error": model.bse["run_points"],
        "p_value": model.pvalues["run_points"],
        "ci95_lower": ci.iloc[0],
        "ci95_upper": ci.iloc[1],
        "net_margin_beta": (
            model.params.get("net_margin_change_5m", np.nan)
        ),
        "r_squared": model.rsquared
    }

before_last_score = df[~df["after_last_score"]]

samples = {
    "clean_all": df,
    "before_last_score": before_last_score,
    "before_last_score_non_extreme":
        before_last_score[
            ~before_last_score["near_extreme_price"]
        ],
    "first_three_quarters":
        before_last_score[
            before_last_score["end_period"].between(1, 3)
        ],
    "within_quarter":
        before_last_score[
            ~before_last_score["cross_quarter"]
        ]
}

results = pd.DataFrame([
    fit(name, data, adjusted)
    for name, data in samples.items()
    for adjusted in [False, True]
])

results.to_csv(
    ROOT / "final_regression_comparison_adjusted.csv",
    index=False
)

print("=== Q1 BASELINE VS ADJUSTED REGRESSION ===")
print(
    results.to_string(
        index=False,
        float_format=lambda x: f"{x:.6f}"
    )
)

print("\n=== NET MARGIN CHECK ===")
print(df["net_margin_change_5m"].describe())

print("\nSaved to:", ROOT)
