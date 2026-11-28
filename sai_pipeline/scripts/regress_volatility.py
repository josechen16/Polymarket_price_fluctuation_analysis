"""Regression of minute-to-minute price movement on game competitiveness and time, read from a
COMMITTED gold snapshot only.

    python scripts/regress_volatility.py               # latest committed local run
    python scripts/regress_volatility.py --run-id <id>

Outcome: y = |Δ P(home win)| between consecutive minute samples, in percentage points, on the
same clean steps as analyze_volatility.py (50-70 s apart, game state not in a break).
All models are OLS with standard errors clustered by game (minutes within a game are correlated).

  A  y ~ close*late + season
  B  A + u + overtime            u = 4·p(1-p) of the previous price: 1 at 50%, 0 at certainty.
                                 Tests "close games just sit near 50%".
  C  B with the game state at the START of the minute (the previous sample's state). With the
     end-of-minute state, a basket moves the price and changes the margin in the same row, a
     mechanical link; the start-of-minute state is known before the move.
  D  C + game fixed effects (within-game demeaning). Identifies effects only from minutes of the
     same game, so team quality, market depth, and season are absorbed. Clusters = games, which
     nest the fixed effects, so no extra degrees-of-freedom correction is needed.

Descriptive and predictive, not causal: nothing here randomizes the score.
"""
from __future__ import annotations

import argparse
import json
from pathlib import Path

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy as np
import pandas as pd
import statsmodels.formula.api as smf

from analyze_volatility import committed_run, read_table

ROOT = Path(__file__).resolve().parents[1]
OUT = ROOT / "reports/volatility"
CLOSE_MARGIN, LATE_SECONDS = 5, 300
TERMS = ["close", "late", "close:late", "u", "overtime"]


def prepare(df: pd.DataFrame) -> pd.DataFrame:
    df = df.sort_values(["espn_game_id", "price_ts"]).copy()
    g = df.groupby("espn_game_id", sort=False)
    # Start-of-minute state = the state attached to the previous sample of the same game.
    for col in ["abs_margin", "regulation_seconds_remaining", "is_overtime"]:
        df[f"start_{col}"] = g[col].shift(1)
    clean = df[df["gap_seconds"].between(50, 70) & ~df["is_break"] & df["abs_change"].notna()
               & df["start_abs_margin"].notna()].copy()
    clean["y"] = clean["abs_change"] * 100
    p = clean["prev_home_price"].clip(0, 1)
    clean["u"] = 4 * p * (1 - p)
    clean["close"] = clean["is_close"].astype(int)
    clean["late"] = clean["is_late"].astype(int)
    clean["overtime"] = clean["is_overtime"].astype(int)
    clean["start_close"] = (clean["start_abs_margin"] <= CLOSE_MARGIN).astype(int)
    clean["start_overtime"] = clean["start_is_overtime"].astype(bool).astype(int)
    clean["start_late"] = ((clean["start_overtime"] == 1)
                           | (clean["start_regulation_seconds_remaining"] <= LATE_SECONDS)).astype(int)
    return clean


def fit(formula: str, data: pd.DataFrame):
    groups = pd.factorize(data["espn_game_id"])[0]
    return smf.ols(formula, data=data).fit(cov_type="cluster", cov_kwds={"groups": groups})


def within(data: pd.DataFrame, cols: list[str]) -> pd.DataFrame:
    """Subtract each game's mean from every column (absorbs game fixed effects)."""
    demeaned = data[cols] - data.groupby("espn_game_id")[cols].transform("mean")
    demeaned["espn_game_id"] = data["espn_game_id"].values
    return demeaned


def summarize(name: str, label: str, result, rename: dict[str, str]) -> list[dict]:
    rows = []
    ci = result.conf_int()
    for term in TERMS:
        source = {v: k for k, v in rename.items()}.get(term, term)
        if source in result.params:
            rows.append({"model": name, "label": label, "term": term, "coef": result.params[source],
                         "se": result.bse[source], "ci_low": ci.loc[source, 0], "ci_high": ci.loc[source, 1],
                         "p_value": result.pvalues[source]})
    return rows


def combos(result, rename: dict[str, str]) -> dict:
    """Late-game effect inside close games, and close-game effect inside late minutes."""
    r = {v: k for k, v in rename.items()}
    c, l, cl = r.get("close", "close"), r.get("late", "late"), r.get("close:late", "close:late")
    out = {}
    for label, expr in {"late_effect_in_close_games": f"{l} + {cl} = 0",
                        "close_effect_in_late_minutes": f"{c} + {cl} = 0"}.items():
        t = result.t_test(expr)
        low, high = np.asarray(t.conf_int()).ravel()
        out[label] = {"estimate": float(np.asarray(t.effect).ravel()[0]), "ci_low": float(low), "ci_high": float(high)}
    return out


def plot_interaction(table: pd.DataFrame):
    """Forest plot of the close x late coefficient across specifications."""
    part = table[(table["term"] == "close:late") & (table["model"] != "E")].iloc[::-1]
    fig, ax = plt.subplots(figsize=(7.6, 3.0))
    y = np.arange(len(part))
    ax.errorbar(part["coef"], y, xerr=[part["coef"] - part["ci_low"], part["ci_high"] - part["coef"]],
                fmt="o", color="#2b6cb0", ecolor="#2b6cb0", capsize=3)
    ax.set_yticks(y, [f"{m}: {l}" for m, l in zip(part["model"], part["label"])], fontsize=8)
    ax.set_xlim(0, max(part["ci_high"]) * 1.15)
    ax.axvline(0, color="#999", lw=0.6)
    ax.set_xlabel("Close×late coefficient: extra pp of movement per minute (95% CI)")
    ax.set_title("Close×late effect across specifications", loc="left", fontsize=10)
    ax.spines[["top", "right"]].set_visible(False)
    fig.tight_layout()
    fig.savefig(OUT / "regression_interaction.png", dpi=140)
    plt.close(fig)


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--run-id")
    args = parser.parse_args()
    run_id, manifest = committed_run(args.run_id)
    data = prepare(read_table(manifest, "gold_minute_features"))
    data["espn_game_id"] = data["espn_game_id"].astype("category")

    start = {"start_close": "close", "start_late": "late", "start_close:start_late": "close:late",
             "start_overtime": "overtime"}
    models = {
        "A": ("close×late + season", "y ~ close * late + C(season)", data, {}),
        "B": ("+ price uncertainty, overtime", "y ~ close * late + u + overtime + C(season)", data, {}),
        "C": ("start-of-minute state", "y ~ start_close * start_late + u + start_overtime + C(season)", data, start),
    }
    rows, details = [], {}
    for name, (label, formula, frame, rename) in models.items():
        result = fit(formula, frame)
        rows += summarize(name, label, result, rename)
        details[name] = {"label": label, "formula": formula, "n": int(result.nobs), "r2": result.rsquared,
                         "games": int(frame["espn_game_id"].nunique()), **combos(result, rename)}

    # D: game fixed effects on the start-of-minute specification.
    fe = data.assign(cl=data["start_close"] * data["start_late"])
    cols = ["y", "start_close", "start_late", "cl", "u", "start_overtime"]
    demeaned = within(fe, cols)
    result = smf.ols("y ~ 0 + start_close + start_late + cl + u + start_overtime", data=demeaned).fit(
        cov_type="cluster", cov_kwds={"groups": pd.factorize(demeaned["espn_game_id"])[0]})
    rename = {**start, "cl": "close:late"}
    rows += summarize("D", "+ game fixed effects", result, rename)
    details["D"] = {"label": "+ game fixed effects", "formula": "within-game: " + result.model.formula,
                    "n": int(result.nobs), "r2_within": result.rsquared, "games": int(fe["espn_game_id"].nunique()),
                    **combos(result, rename)}

    # E: robustness to heavy tails: D with a binary outcome, "moved >= 5 pp this minute"
    # (linear probability model; coefficients are changes in probability, x100 = percentage points).
    fe["big_move"] = (fe["y"] >= 5).astype(float) * 100
    demeaned = within(fe, ["big_move", "start_close", "start_late", "cl", "u", "start_overtime"])
    result = smf.ols("big_move ~ 0 + start_close + start_late + cl + u + start_overtime", data=demeaned).fit(
        cov_type="cluster", cov_kwds={"groups": pd.factorize(demeaned["espn_game_id"])[0]})
    rows += summarize("E", "D, outcome = P(move >= 5 pp) x100", result, rename)
    details["E"] = {"label": "D with outcome 100·1[|Δp| >= 5 pp]", "n": int(result.nobs),
                    "base_rate_pct": float(fe["big_move"].mean()), "games": int(fe["espn_game_id"].nunique()),
                    **combos(result, rename)}

    # Seasons separately, model C (replication).
    for season, part in data.groupby("season"):
        part = part.copy()
        part["espn_game_id"] = part["espn_game_id"].cat.remove_unused_categories()
        res = fit("y ~ start_close * start_late + u + start_overtime", part)
        rows += summarize(f"C[{season}]", f"start-of-minute state, {season} only", res, start)
        details[f"C[{season}]"] = {"n": int(res.nobs), "games": int(part["espn_game_id"].nunique()), "r2": res.rsquared,
                                   **combos(res, start)}

    table = pd.DataFrame(rows)
    table.round(4).to_csv(OUT / "regression_table.csv", index=False)
    plot_interaction(table)
    (OUT / "regression.json").write_text(json.dumps({"run_id": run_id, "outcome": "|Δ P(home win)| per minute, pp",
        "se": "clustered by game", "models": details}, indent=2, default=float))
    with pd.option_context("display.width", 160, "display.max_rows", 100):
        print(table.round(3).to_string(index=False))
    print(json.dumps(details, indent=1, default=lambda x: round(float(x), 4)))


if __name__ == "__main__":
    main()
