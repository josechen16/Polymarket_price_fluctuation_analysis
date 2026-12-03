"""Q3 follow-up: do different event types move the price differently?

Same sample and model as the Q3 distributed lag in script 26 (one row per in-game
minute, game fixed effects, errors clustered by game), but the points in each minute
are replaced by counts of event types taken from the ESPN play-by-play:
made threes, made twos, made free throws, missed field goals, turnovers and shooting
fouls. The model controls for game-clock seconds played in each minute (lags 0-5) and
for p(1-p) at the start of the minute. A second fit keeps only minutes that start with
the price between 0.2 and 0.8.

Added after the final report was submitted; it reads the same inputs as script 26 and
writes only results/full_season/final_shared_lake/q3_event_type_*.
"""
from pathlib import Path
import json

import numpy as np
import pandas as pd
import statsmodels.api as sm

BASE = Path(__file__).resolve().parent.parent
DATA = BASE / "data/processed/shared_lake"
RAW = BASE / "data/raw/nba/full_season/games"
OUT = BASE / "results/full_season/final_shared_lake"
LAGS = range(6)
TYPES = ["made_3", "made_2", "made_ft", "missed_fg", "turnover", "shooting_foul"]


def classify(play):
    kind = play.get("type", {}).get("text", "")
    scored = bool(play.get("scoringPlay"))
    value = play.get("scoreValue") or 0
    if "Free Throw" in kind:
        return "made_ft" if scored else None
    if scored and value == 3:
        return "made_3"
    if scored and value == 2:
        return "made_2"
    if play.get("shootingPlay") and not scored:
        return "missed_fg"
    if kind == "Shooting Foul":
        return "shooting_foul"
    if "Turnover" in kind or kind == "Traveling":
        return "turnover"
    return None


def load_events(game_ids):
    rows = []
    for gid in game_ids:
        path = RAW / f"{gid}.json"
        if not path.exists():
            continue
        plays = json.loads(path.read_text()).get("plays", [])
        if isinstance(plays, dict):
            plays = plays.get("plays", [])
        for p in plays:
            event = classify(p)
            if event and p.get("wallclock"):
                rows.append((gid, pd.Timestamp(p["wallclock"]), event))
    events = pd.DataFrame(rows, columns=["espn_game_id", "wallclock", "event"])
    events["wallclock"] = pd.to_datetime(events["wallclock"], utc=True)
    return events


for needed, hint in [(DATA / "game_market_map.parquet", "link the shared lake tables (README step 5)"),
                     (DATA / "gold_minute_features.parquet", "link the shared lake tables (README step 5)"),
                     (RAW, "run scripts/12_fetch_full_season_espn.py (README step 5)")]:
    if not needed.exists():
        raise SystemExit(f"{needed.relative_to(BASE)} not found: {hint}")
OUT.mkdir(parents=True, exist_ok=True)

# Same filters as script 26
mapping = pd.read_parquet(DATA / "game_market_map.parquet")
gold = pd.read_parquet(DATA / "gold_minute_features.parquet")
for col in ["price_ts", "event_ts", "prev_price_ts"]:
    gold[col] = pd.to_datetime(gold[col], utc=True)
verified = mapping[mapping["winner_verified"].eq(True)][["espn_game_id", "condition_id"]]
gold = gold.merge(verified, on=["espn_game_id", "condition_id"], how="inner", validate="many_to_one")
gold = gold[gold["home_price"].between(0, 1)].sort_values(["espn_game_id", "price_ts"]).reset_index(drop=True)

df = gold.copy()
g = df.groupby("espn_game_id", sort=False)
df["points"] = g["home_score"].diff() + g["away_score"].diff()
df["actual_gap"] = g["price_ts"].diff().dt.total_seconds()
df["absolute_price_change_pp"] = g["home_price"].diff().abs() * 100
df["window_start"] = g["price_ts"].shift()
df["clock_seconds"] = g["game_seconds_elapsed"].diff()
df["closeness"] = 100 * g["home_price"].shift() * (1 - g["home_price"].shift())
valid = (
    df["is_break"].eq(False)
    & g["is_break"].shift().eq(False)
    & df["period"].eq(g["period"].shift())
    & df["period"].between(1, 4)
    & df["actual_gap"].between(45, 75)
    & df["prev_price_ts"].eq(df["window_start"])
    & df["points"].ge(0)
    & g["home_score"].diff().ge(0)
    & g["away_score"].diff().ge(0)
    & g["game_seconds_elapsed"].diff().gt(0)
)

# Count each event type in (previous price minute, this price minute], the same
# window the lake's as-of join uses for the score.
print("Reading ESPN play-by-play ...")
events = load_events(df["espn_game_id"].unique())
if events.empty:
    raise SystemExit(f"No ESPN play-by-play found in {RAW.relative_to(BASE)}: run scripts/12_fetch_full_season_espn.py")
print(f"Classified events: {len(events):,}")
print(events["event"].value_counts().to_string())

counts = []
game_rows = df.groupby("espn_game_id", sort=False).groups
for gid, ev in events.groupby("espn_game_id", sort=False):
    rows = df.loc[game_rows[gid]]
    edges = rows["price_ts"].to_numpy()
    bin_index = np.searchsorted(edges, ev["wallclock"].to_numpy(), side="left")
    keep = bin_index < len(edges)
    tally = pd.crosstab(rows.index.to_numpy()[bin_index[keep]], ev["event"].to_numpy()[keep])
    counts.append(tally)
counts = pd.concat(counts).fillna(0)
for t in TYPES:
    df[t] = counts.get(t, pd.Series(dtype=float)).reindex(df.index).fillna(0)
df.loc[df["window_start"].isna(), TYPES] = np.nan

# Check: the points implied by the event counts should equal the score change.
implied = 3 * df["made_3"] + 2 * df["made_2"] + df["made_ft"]
agree = (implied == df["points"])[valid]
print(f"\nMinutes where event points equal the score change: {agree.mean():.2%} of {valid.sum():,}")
df["points_agree"] = implied == df["points"]

df.loc[~valid, ["absolute_price_change_pp", "clock_seconds"] + TYPES] = np.nan
df.loc[~df["points_agree"], TYPES] = np.nan

cols = []
for t in TYPES + ["clock_seconds"]:
    for lag in LAGS:
        name = f"{t}_lag_{lag}"
        df[name] = df.groupby("espn_game_id")[t].shift(lag)
        cols.append(name)

event_cols = [c for c in cols if not c.startswith("clock_seconds")]
controls = [c for c in cols if c.startswith("clock_seconds")] + ["closeness"]
q3 = df.dropna(subset=["absolute_price_change_pp"] + cols + ["closeness"]).copy()
groups = q3["espn_game_id"]
y = q3["absolute_price_change_pp"].astype(float)
yw = y - y.groupby(groups).transform("mean")


def fit(columns):
    X = q3[columns].astype(float)
    Xw = X - X.groupby(groups).transform("mean")
    return sm.OLS(yw, Xw).fit(cov_type="cluster", cov_kwds={"groups": groups, "use_correction": False})


unadjusted = fit(event_cols)
model = fit(event_cols + controls)

# Robustness: only minutes that start with the game still open (price 0.2-0.8)
full_q3, full_groups, full_yw = q3, groups, yw
q3 = full_q3[df["home_price"].shift().loc[full_q3.index].between(0.2, 0.8)].copy()
groups = q3["espn_game_id"]
yw = q3["absolute_price_change_pp"] - q3["absolute_price_change_pp"].groupby(groups).transform("mean")
open_games = fit(event_cols + controls)
open_n = len(q3)
q3, groups, yw = full_q3, full_groups, full_yw
print(f"\nLag-0 per event, price 0.2-0.8 only ({open_n:,} minutes):",
      open_games.params[[f"{t}_lag_0" for t in TYPES]].round(4).to_dict())
print("\nControls (with-controls model):")
print(model.params[controls].round(4).to_string())
print("\nLag-0 per event, no controls:", unadjusted.params[[f"{t}_lag_0" for t in TYPES]].round(4).to_dict())
cols = event_cols + controls
ci = model.conf_int()

table = pd.DataFrame({
    "event": [c.rsplit("_lag_", 1)[0] for c in event_cols],
    "lag": [int(c.rsplit("_lag_", 1)[1]) for c in event_cols],
    "coefficient": model.params[event_cols].to_numpy(),
    "standard_error": model.bse[event_cols].to_numpy(),
    "p_value": model.pvalues[event_cols].to_numpy(),
    "ci95_lower": ci.loc[event_cols, 0].to_numpy(),
    "ci95_upper": ci.loc[event_cols, 1].to_numpy(),
    "coefficient_no_controls": unadjusted.params[event_cols].to_numpy(),
    "coefficient_price_0_2_to_0_8": open_games.params[event_cols].to_numpy(),
})

# Total effect over lags 0-5 for each event type, with its clustered standard error.
totals = []
cov = model.cov_params()
for t in TYPES:
    names = [f"{t}_lag_{lag}" for lag in LAGS]
    weights = pd.Series(1.0, index=names)
    est = model.params[names].sum()
    se = float(np.sqrt(weights @ cov.loc[names, names] @ weights))
    lag0 = model.params[f"{t}_lag_0"]
    totals.append({
        "event": t,
        "events_in_sample": int(q3[f"{t}_lag_0"].sum()),
        "lag0": lag0,
        "lag0_se": model.bse[f"{t}_lag_0"],
        "lag1": model.params[f"{t}_lag_1"],
        "total_lags_0_5": est,
        "total_se": se,
        "share_of_total_at_lag0_1": (lag0 + model.params[f"{t}_lag_1"]) / est if est else np.nan,
    })
totals = pd.DataFrame(totals)

# Per-point comparison for scoring plays
per_point = {
    "made_3": totals.set_index("event").loc["made_3", "lag0"] / 3,
    "made_2": totals.set_index("event").loc["made_2", "lag0"] / 2,
    "made_ft": totals.set_index("event").loc["made_ft", "lag0"] / 1,
}

# Wald test: do the three scoring types have the same lag-0 effect per point?
r = np.zeros((2, len(cols)))
r[0, cols.index("made_3_lag_0")] = 1 / 3
r[0, cols.index("made_2_lag_0")] = -1 / 2
r[1, cols.index("made_2_lag_0")] = 1 / 2
r[1, cols.index("made_ft_lag_0")] = -1
wald = model.wald_test(r, scalar=True)

table.to_csv(OUT / "q3_event_type_lags.csv", index=False)
totals.to_csv(OUT / "q3_event_type_totals.csv", index=False)
(OUT / "q3_event_type_regression.txt").write_text(model.summary().as_text())
summary = {
    "observations": int(len(q3)),
    "games": int(groups.nunique()),
    "minutes_points_agree": float(agree.mean()),
    "lag0_per_point": {k: float(v) for k, v in per_point.items()},
    "equal_per_point_wald_F": float(wald.statistic),
    "equal_per_point_wald_p": float(wald.pvalue),
    "price_0_2_to_0_8_minutes": int(open_n),
}
(OUT / "q3_event_type_summary.json").write_text(json.dumps(summary, indent=2))

print(f"\nObservations: {len(q3):,}   Games: {groups.nunique():,}")
print("\nTotals (percentage points of |price change| per event):")
print(totals.round(4).to_string(index=False))
print("\nLag-0 effect per point:", {k: round(float(v), 4) for k, v in per_point.items()})
print(f"Equal per point (Wald): F = {wald.statistic:.2f}, p = {wald.pvalue:.4f}")
print("\nLag coefficients:")
print(table.pivot(index="lag", columns="event", values="coefficient")[TYPES].round(4).to_string())
print("\n===== Q3 EVENT TYPES COMPLETED =====")
