"""Are in-game price moves the right size? A fair win-probability model and a martingale test.

    python scripts/reaction_size.py                    # latest committed local run

Reads gold_minute_features from a committed run only (manifest objects, sizes checked).

1. Fair win-probability model. A logistic model of P(home wins) from the game state alone, given the
   game's strength prior p0 = its first in-game home price (fixed before anything below changes):
       logit P = a + b1*L0 + b2*L0*s + b3*m/sqrt(tau+1) + b4*m + b5*overtime
   L0 = logit(p0); tau = minutes left (regulation, or in the overtime period); s = tau/48; m = home margin.
   Cross-fitted by season: the model used for 2025-26 minutes is fitted on 2024-25 games, and vice versa,
   so no game is scored by a model that saw its outcome.
   Checks: out-of-sample log loss and Brier score of the model vs. the market price, and calibration by decile.

2. Reaction size. On clean one-minute steps (50-70 s apart, no break), regress the market's change
   Δmarket on the model's change Δfair over the same minute (OLS, game-clustered SE). A slope of 1 means
   the market moved as much as the model says it should; below 1, less; above 1, more. Reported for all
   clean minutes, minutes with a score change, and the close × late cells.

3. Martingale test (model-free). If the price is an efficient probability, its future changes cannot be
   predicted from its past ones: E[p(t+k) - p(t) | Δp(t)] = 0. Regress the next k minutes' change
   (k = 1, 3, 5, over consecutive clean steps) on this minute's change. Negative = moves partly reverse
   (over-reaction, or bid-ask bounce); positive = moves continue (under-reaction).

5. Impulse response. Cumulative market change 0-5 minutes after a scoring minute, on the model's change.

4. Gap test. Does fair - market predict the market's next 1 and 5 minutes? If the market under-reacted to
   information the model captures, the gap would close (positive slope, up to 1).

Descriptive: neither test randomizes anything, and a misspecified fair model biases its slope.
Outputs: reports/reaction/reaction.json, reports/reaction/*.png.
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
import statsmodels.api as sm
import statsmodels.formula.api as smf

from analyze_volatility import committed_run, read_table

ROOT = Path(__file__).resolve().parents[1]
OUT = ROOT / "reports/reaction"
CLOSE_MARGIN, LATE_SECONDS = 5, 300
EPS = 1e-3


def logit(p):
    p = np.clip(p, EPS, 1 - EPS)
    return np.log(p / (1 - p))


def features(df: pd.DataFrame) -> pd.DataFrame:
    df = df.sort_values(["espn_game_id", "price_ts"]).copy()
    g = df.groupby("espn_game_id", sort=False)
    df["p0"] = g["home_price"].transform("first")
    df["L0"] = logit(df["p0"])
    ot = df["is_overtime"].astype(bool)
    df["tau"] = np.where(ot, df["clock_seconds_remaining"], df["regulation_seconds_remaining"]).astype(float) / 60
    df["s"] = df["tau"] / 48
    df["m"] = df["home_score_margin"].astype(float)
    df["L0s"] = df["L0"] * df["s"]
    df["m_sqrt"] = df["m"] / np.sqrt(df["tau"] + 1)
    df["ot"] = ot.astype(float)
    df["won"] = df["home_won"].astype(float)
    return df


FORMULA = "won ~ L0 + L0s + m_sqrt + m + ot"


def fit(train: pd.DataFrame):
    return smf.glm(FORMULA, data=train, family=sm.families.Binomial()).fit()


def scores(y, p):
    p = np.clip(p, EPS, 1 - EPS)
    return {"log_loss": round(float(-np.mean(y * np.log(p) + (1 - y) * np.log(1 - p))), 4),
            "brier": round(float(np.mean((p - y) ** 2)), 4)}


def ols(formula, data):
    m = smf.ols(formula, data=data).fit(cov_type="cluster", cov_kwds={"groups": pd.factorize(data["espn_game_id"])[0]})
    return m


def coef(model, name):
    lo, hi = model.conf_int().loc[name]
    return {"coef": round(float(model.params[name]), 3), "ci95": [round(float(lo), 3), round(float(hi), 3)],
            "n": int(model.nobs)}


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--run-id")
    args = parser.parse_args()
    run_id, manifest = committed_run(args.run_id)
    df = features(read_table(manifest, "gold_minute_features"))
    OUT.mkdir(parents=True, exist_ok=True)
    result = {"run_id": run_id, "rows": len(df), "games": int(df["espn_game_id"].nunique()), "formula": FORMULA}

    # 1. Fair model, cross-fitted by season.
    seasons = sorted(df["season"].unique())
    require_two = len(seasons) == 2
    assert require_two, seasons
    df["fair"] = np.nan
    result["models"] = {}
    for test in seasons:
        train = next(s for s in seasons if s != test)
        model = fit(df[df["season"] == train])
        df.loc[df["season"] == test, "fair"] = model.predict(df[df["season"] == test])
        result["models"][f"fit_{train}"] = {k: round(float(v), 4) for k, v in model.params.items()}
    late = df["tau"].le(LATE_SECONDS / 60) | df["ot"].astype(bool)
    result["out_of_sample"] = {
        "all_minutes": {"market": scores(df["won"], df["home_price"]), "model": scores(df["won"], df["fair"]),
                        "prior_only_p0": scores(df["won"], df["p0"])},
        "late_minutes": {"market": scores(df.loc[late, "won"], df.loc[late, "home_price"]),
                         "model": scores(df.loc[late, "won"], df.loc[late, "fair"])}}
    bins = pd.cut(df["home_price"], np.linspace(0, 1, 11), include_lowest=True)
    calib = df.groupby(bins, observed=True).agg(n=("won", "size"), market=("home_price", "mean"), won=("won", "mean"))
    mbins = pd.cut(df["fair"], np.linspace(0, 1, 11), include_lowest=True)
    mcalib = df.groupby(mbins, observed=True).agg(n=("won", "size"), model=("fair", "mean"), won=("won", "mean"))
    result["calibration_market"] = [{"bin": str(i), **{k: round(float(v), 4) for k, v in r.items()}} for i, r in calib.iterrows()]
    result["calibration_model"] = [{"bin": str(i), **{k: round(float(v), 4) for k, v in r.items()}} for i, r in mcalib.iterrows()]

    # 2. Reaction size on clean one-minute steps.
    g = df.groupby("espn_game_id", sort=False)
    df["d_market"] = 100 * (df["home_price"] - g["home_price"].shift(1))
    df["d_fair"] = 100 * (df["fair"] - g["fair"].shift(1))
    df["d_margin"] = df["m"] - g["m"].shift(1)
    df["start_m"] = g["m"].shift(1)
    df["start_tau"] = g["tau"].shift(1)
    df["clean"] = df["gap_seconds"].between(50, 70) & ~df["is_break"].astype(bool) & df["d_market"].notna()
    clean = df[df["clean"]].copy()
    clean["close"] = clean["start_m"].abs() <= CLOSE_MARGIN
    clean["late"] = (clean["start_tau"] <= LATE_SECONDS / 60) | clean["ot"].astype(bool)
    reaction = {"all_clean_minutes": coef(ols("d_market ~ d_fair", clean), "d_fair"),
                "score_change_minutes": coef(ols("d_market ~ d_fair", clean[clean["d_margin"] != 0]), "d_fair"),
                "no_score_change_minutes": coef(ols("d_market ~ d_fair", clean[clean["d_margin"] == 0]), "d_fair")}
    for c in (True, False):
        for l in (True, False):
            cell = clean[(clean["close"] == c) & (clean["late"] == l) & (clean["d_margin"] != 0)]
            reaction[f"score_change_{'close' if c else 'not_close'}_{'late' if l else 'earlier'}"] = coef(
                ols("d_market ~ d_fair", cell), "d_fair")
    for season in seasons:
        cell = clean[(clean["season"] == season) & (clean["d_margin"] != 0)]
        reaction[f"score_change_{season}"] = coef(ols("d_market ~ d_fair", cell), "d_fair")
    result["reaction_slope"] = reaction
    result["clean_minutes"] = len(clean)

    # 3. Martingale test: next k clean minutes' change on this minute's change.
    martingale = {}
    for k in (1, 3, 5):
        fut = g["home_price"].shift(-k)
        ok = pd.Series(True, index=df.index)
        for j in range(1, k + 1):
            ok &= g["clean"].shift(-j).fillna(False).astype(bool)
        df[f"fwd{k}"] = np.where(ok, 100 * (fut - df["home_price"]), np.nan)
        sample = df[df["clean"] & df[f"fwd{k}"].notna()].copy()
        sample["close"] = sample["start_m"].abs() <= CLOSE_MARGIN
        sample["late"] = (sample["start_tau"] <= LATE_SECONDS / 60) | sample["ot"].astype(bool)
        martingale[f"k{k}"] = {"all": coef(ols(f"fwd{k} ~ d_market", sample), "d_market"),
                               "score_change": coef(ols(f"fwd{k} ~ d_market", sample[sample["d_margin"] != 0]), "d_market"),
                               "no_score_change": coef(ols(f"fwd{k} ~ d_market", sample[sample["d_margin"] == 0]), "d_market"),
                               "close_late": coef(ols(f"fwd{k} ~ d_market", sample[sample["close"] & sample["late"]]), "d_market")}
    result["martingale"] = martingale

    # 4. Does the model's disagreement with the market predict the market's next moves? If the market
    #    under-reacted relative to a correct model, the gap (fair - market) would close: slope near 1 over time.
    #    Reverse regression bounds the errors-in-variables attenuation of the slope in section 2.
    gap = {}
    df["gap"] = 100 * (df["fair"] - df["home_price"])
    for k in (1, 5):
        sample = df[df["clean"] & df[f"fwd{k}"].notna()]
        gap[f"k{k}_all"] = coef(ols(f"fwd{k} ~ gap", sample), "gap")
        gap[f"k{k}_score_change"] = coef(ols(f"fwd{k} ~ gap", sample[sample["d_margin"] != 0]), "gap")
    gap["reverse_slope_d_fair_on_d_market_score_change"] = coef(ols("d_fair ~ d_market", clean[clean["d_margin"] != 0]), "d_market")
    gap["corr_d_fair_d_market_score_change"] = round(float(clean.loc[clean["d_margin"] != 0, ["d_fair", "d_market"]].corr().iloc[0, 1]), 3)
    gap["sd_pp_score_change"] = {c: round(float(clean.loc[clean["d_margin"] != 0, c].std()), 2) for c in ("d_fair", "d_market")}
    result["gap_test"] = gap

    # 5. Impulse response: cumulative market change from the start of a scoring minute to k minutes after it,
    #    regressed on that minute's model change. Rising toward 1 = a delayed but full reaction; flat below 1 =
    #    the model overstates the move (or a lasting under-reaction). Also: does the model's change still predict
    #    the next k minutes once the market's own change is controlled (noise reversion vs. delayed reaction)?
    impulse = {}
    start = g["home_price"].shift(1)
    for k in (0, 1, 2, 3, 5):
        ok = df["clean"].copy()
        for j in range(1, k + 1):
            ok &= g["clean"].shift(-j).fillna(False).astype(bool)
        df[f"cum{k}"] = np.where(ok, 100 * (g["home_price"].shift(-k) - start), np.nan)
        sample = df[df[f"cum{k}"].notna() & (df["d_margin"] != 0)]
        impulse[f"k{k}"] = coef(ols(f"cum{k} ~ d_fair", sample), "d_fair")
        if k:
            both = ols(f"fwd{k} ~ d_fair + d_market", sample.dropna(subset=[f"fwd{k}"])) if f"fwd{k}" in df else None
            if both is not None:
                impulse[f"k{k}_next_on_d_fair_given_d_market"] = {"d_fair": coef(both, "d_fair"), "d_market": coef(both, "d_market")}
    result["impulse_response_score_change"] = impulse

    # Figures: calibration, and binned Δmarket vs Δfair on score-change minutes.
    fig, axes = plt.subplots(1, 2, figsize=(11, 4.6))
    ax = axes[0]
    ax.plot([0, 1], [0, 1], color="#999", lw=1, ls="--")
    ax.plot(calib["market"], calib["won"], "o-", label="market price")
    ax.plot(mcalib["model"], mcalib["won"], "s-", label="fair model (cross-fitted)")
    ax.set(xlabel="predicted P(home win)", ylabel="share of home wins", title="Calibration, all in-game minutes")
    ax.legend(frameon=False)
    sc = clean[clean["d_margin"] != 0].copy()
    sc["bin"] = pd.qcut(sc["d_fair"], 20, duplicates="drop")
    binned = sc.groupby("bin", observed=True)[["d_fair", "d_market"]].mean()
    ax = axes[1]
    lim = float(np.nanmax(np.abs(binned.values))) * 1.1
    ax.plot([-lim, lim], [-lim, lim], color="#999", lw=1, ls="--", label="slope 1")
    ax.plot(binned["d_fair"], binned["d_market"], "o", label="20 quantile bins")
    ax.set(xlabel="model change (pp)", ylabel="market change (pp)", title="Minutes with a score change")
    ax.legend(frameon=False)
    fig.tight_layout()
    fig.savefig(OUT / "reaction.png", dpi=150)
    (OUT / "reaction.json").write_text(json.dumps(result, indent=2))
    print(json.dumps({k: result[k] for k in ("gap_test", "impulse_response_score_change")}, indent=1))


if __name__ == "__main__":
    main()
