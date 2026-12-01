"""Close-game and late-game market volatility, read from a COMMITTED gold snapshot only.

    python scripts/analyze_volatility.py               # latest committed local run
    python scripts/analyze_volatility.py --run-id <id>

Question (proposal, "Market Activity and Volatility"): how does game competitiveness relate to
minute-to-minute movement in the market-implied home win probability, especially late in games?

Measure: |Δ home_price| between consecutive sampled prices of the same market, in percentage
points, restricted to "clean" steps: 50-70 s apart (one sampling step) and not during a break
(state age <= 180 s). Uncertainty: 95% intervals from a game-clustered bootstrap (games are
resampled, so correlated minutes within one game are not treated as independent).
This is descriptive. It does not identify causal effects of game state on prices, and the
minute sampling cannot resolve how fast prices react within a minute.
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

ROOT = Path(__file__).resolve().parents[1]
LAKE = ROOT / "data/lake"
OUT = ROOT / "reports/volatility"
MARGINS = ["0-3", "4-7", "8-12", "13-20", "21+"]
RNG = np.random.default_rng(20261115)


def committed_run(run_id: str | None) -> tuple[str, dict]:
    manifests = {p.parent.name: json.loads(p.read_text()) for p in (LAKE / "runs").glob("*/_manifest.json")}
    if not manifests:
        raise SystemExit("no committed runs; run scripts/spark_pipeline.py first")
    # Latest = most recent commit time recorded in the manifest (run-id spelling is not an order).
    run_id = run_id or max(manifests, key=lambda r: manifests[r]["committed_at_utc"])
    manifest = LAKE / "runs" / run_id / "_manifest.json"
    if not manifest.exists():
        raise SystemExit(f"run {run_id} has no committed manifest; refusing to read uncommitted data")
    return run_id, json.loads(manifest.read_text())


def read_table(manifest: dict, table: str) -> pd.DataFrame:
    """Read exactly the objects the manifest lists for `table`; fail if any is missing or resized."""
    parts = []
    for obj in manifest["objects"][table]:
        path = LAKE / obj["key"]
        if not path.exists() or path.stat().st_size != obj["bytes"]:
            raise SystemExit(f"{obj['key']} is missing or differs from the manifest; refusing to read")
        part = pd.read_parquet(path)
        # Restore hive partition columns encoded in the object key (e.g. season=2024-25/game_month=202410).
        for segment in obj["key"].split("/"):
            if "=" in segment:
                key, value = segment.split("=", 1)
                part[key] = value
        parts.append(part)
    return pd.concat(parts, ignore_index=True)


def clustered_ci(df: pd.DataFrame, value: str, reps: int = 1000) -> tuple[float, float, float]:
    """Mean of `value` and a 95% game-clustered bootstrap interval."""
    per_game = df.groupby("espn_game_id")[value].agg(["sum", "count"])
    sums, counts = per_game["sum"].to_numpy(), per_game["count"].to_numpy()
    if len(sums) < 2:
        return float(sums.sum() / max(counts.sum(), 1)), np.nan, np.nan
    draws = RNG.integers(0, len(sums), size=(reps, len(sums)))
    boot = sums[draws].sum(axis=1) / counts[draws].sum(axis=1)
    return float(sums.sum() / counts.sum()), float(np.percentile(boot, 2.5)), float(np.percentile(boot, 97.5))


def summarize(df, by, value="abs_pp"):
    rows = []
    for key, group in df.groupby(by, observed=True):
        mean, lo, hi = clustered_ci(group, value)
        rows.append({**dict(zip(by, key if isinstance(key, tuple) else (key,))), "mean": mean, "ci_low": lo,
                     "ci_high": hi, "median": group[value].median(), "p90": group[value].quantile(0.9),
                     "minutes": len(group), "games": group["espn_game_id"].nunique()})
    return pd.DataFrame(rows)


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--run-id")
    args = parser.parse_args()
    run_id, manifest = committed_run(args.run_id)
    OUT.mkdir(parents=True, exist_ok=True)
    df = read_table(manifest, "gold_minute_features")
    total = len(df)
    df["abs_pp"] = df["abs_change"] * 100
    df["sq_pp"] = df["abs_pp"] ** 2
    clean = df[df["gap_seconds"].between(50, 70) & ~df["is_break"] & df["abs_change"].notna()].copy()
    clean["margin_bucket"] = pd.Categorical(clean["margin_bucket"], MARGINS, ordered=True)
    clean["phase"] = np.where(clean["is_overtime"], "OT", np.where(clean["is_late"], "last 5 min reg.", "earlier"))
    clean["uncertainty"] = pd.cut(clean["prev_home_price"], [0, .1, .25, .75, .9, 1], include_lowest=True,
                                  labels=["<10%", "10-25%", "25-75%", "75-90%", ">90%"])
    clean["minutes_left_bin"] = pd.cut(clean["regulation_seconds_remaining"] / 60, [-0.01, 2, 5, 12, 24, 36, 48],
                                       labels=["0-2", "2-5", "5-12", "12-24", "24-36", "36-48"])

    by_margin_phase = summarize(clean, ["phase", "margin_bucket"])
    by_close_late = summarize(clean, ["is_close", "is_late"])
    by_season = summarize(clean, ["season", "is_close", "is_late"])  # replication check across seasons
    by_uncertainty = summarize(clean, ["uncertainty", "is_close"])
    by_time = summarize(clean[~clean["is_overtime"]], ["minutes_left_bin", "is_close"])
    rv = summarize(clean, ["is_close", "is_late"], value="sq_pp")
    complete = clean[clean["trades_coverage"] == "complete"].copy()
    complete["trades"] = complete["trades"].fillna(0)  # no trade rows in that minute = zero trades
    trades = summarize(complete, ["is_close", "is_late"], value="trades") if len(complete) else pd.DataFrame()

    for name, table in {"by_margin_phase": by_margin_phase, "by_close_late": by_close_late,
                        "by_season_close_late": by_season,
                        "by_uncertainty": by_uncertainty, "by_minutes_left": by_time,
                        "squared_change_by_close_late": rv, "trades_by_close_late_complete_only": trades}.items():
        table.round(4).to_csv(OUT / f"{name}.csv", index=False)

    # ---- figures ---------------------------------------------------------------------------
    plt.rcParams.update({"figure.dpi": 140, "font.size": 9, "axes.spines.top": False, "axes.spines.right": False})
    fig, ax = plt.subplots(figsize=(7, 3.6))
    colors = {"earlier": "#7a8ca3", "last 5 min reg.": "#d9822b", "OT": "#b5403a"}
    width = 0.27
    for i, phase in enumerate(["earlier", "last 5 min reg.", "OT"]):
        part = by_margin_phase[by_margin_phase["phase"] == phase].set_index("margin_bucket").reindex(MARGINS)
        x = np.arange(len(MARGINS)) + (i - 1) * width
        ax.bar(x, part["mean"], width, color=colors[phase], label=phase)
        ax.errorbar(x, part["mean"], yerr=[part["mean"] - part["ci_low"], part["ci_high"] - part["mean"]],
                    fmt="none", ecolor="#333", elinewidth=0.8, capsize=2)
    ax.set_xticks(np.arange(len(MARGINS)), MARGINS)
    ax.set_xlabel("Absolute score margin (points) at the price timestamp")
    ax.set_ylabel("Mean |Δ home win prob.| per minute (pp)")
    ax.set_title("Prices move most in close, late games", loc="left", fontsize=10)
    ax.legend(frameon=False)
    fig.tight_layout()
    fig.savefig(OUT / "volatility_by_margin_phase.png")
    plt.close(fig)

    heat = clean[~clean["is_overtime"]].pivot_table(index="margin_bucket", columns="minutes_left_bin", values="abs_pp",
                                                    aggfunc="mean", observed=False)
    heat = heat[["36-48", "24-36", "12-24", "5-12", "2-5", "0-2"]]
    fig, ax = plt.subplots(figsize=(6.4, 3.2))
    image = ax.imshow(heat.to_numpy(), cmap="OrRd", aspect="auto")
    ax.set_xticks(range(heat.shape[1]), heat.columns)
    ax.set_yticks(range(heat.shape[0]), heat.index)
    for (r, c), value in np.ndenumerate(heat.to_numpy()):
        if not np.isnan(value):
            ax.text(c, r, f"{value:.1f}", ha="center", va="center", fontsize=7,
                    color="white" if value > np.nanmax(heat.to_numpy()) * 0.6 else "#222")
    ax.set_xlabel("Minutes of regulation remaining")
    ax.set_ylabel("|Score margin|")
    ax.set_title("Mean |Δ home win prob.| per minute (pp)", loc="left", fontsize=10)
    fig.colorbar(image, ax=ax, shrink=0.8)
    fig.tight_layout()
    fig.savefig(OUT / "volatility_heatmap.png")
    plt.close(fig)

    # Example trajectory: the reference game and the game with the most lead changes (sign flips).
    late_changes = (df.sort_values("price_ts").groupby("espn_game_id")["home_score_margin"]
                    .apply(lambda m: int((np.sign(m).diff().abs() > 0).sum())))
    example = late_changes.idxmax()
    fig, axes = plt.subplots(2, 1, figsize=(7, 4.4), sharex=False)
    for ax, game in zip(axes, ["401704628", example]):
        g = df[df["espn_game_id"] == game].sort_values("price_ts")
        if g.empty:
            continue
        minutes = (g["price_ts"] - g["price_ts"].iloc[0]).dt.total_seconds() / 60
        ax.plot(minutes, g["home_price"], color="#2b6cb0", lw=1.2, label="market P(home win)")
        ax.set_ylim(0, 1)
        ax.set_ylabel("P(home)")
        twin = ax.twinx()
        twin.step(minutes, g["home_score_margin"], where="post", color="#d9822b", lw=0.9, label="home margin")
        twin.axhline(0, color="#999", lw=0.5)
        twin.set_ylabel("Margin")
        ax.set_title(f"{g['away_team'].iloc[0]} at {g['home_team'].iloc[0]} (ESPN {game})", loc="left", fontsize=9)
    axes[-1].set_xlabel("Minutes since first in-game price")
    fig.tight_layout()
    fig.savefig(OUT / "example_games.png")
    plt.close(fig)

    def pick(table, close, late):
        row = table[(table["is_close"] == close) & (table["is_late"] == late)].iloc[0]
        return {k: (round(float(row[k]), 4) if isinstance(row[k], (float, np.floating)) else int(row[k]))
                for k in ["mean", "ci_low", "ci_high", "median", "minutes", "games"]}

    summary = {"run_id": run_id, "rows_in_snapshot": total, "clean_minute_steps": len(clean),
               "games": int(clean["espn_game_id"].nunique()),
               "games_by_season": clean.groupby("season")["espn_game_id"].nunique().to_dict(),
               "abs_change_pp_by_season": {
                   season: {f"close={c},late={l}": pick(part.drop(columns="season"), c, l)
                            for c in [True, False] for l in [True, False]}
                   for season, part in by_season.groupby("season")},
               "excluded": {"breaks_or_irregular_gaps_or_first_price": total - len(clean)},
               "abs_change_pp": {f"close={c},late={l}": pick(by_close_late, c, l)
                                 for c in [True, False] for l in [True, False]},
               "definitions": manifest.get("definitions"),
               "example_game": example,
               "caveats": ["descriptive associations, not causal effects",
                           "minute sampling: within-minute reaction speed is not observable",
                           "close games sit near 50% where a given swing in win probability is larger; "
                           "see by_uncertainty.csv for the comparison within price bands",
                           "trade counts use only markets labelled complete by the publisher (a selected sample)"]}
    (OUT / "summary.json").write_text(json.dumps(summary, indent=2, default=str))
    print(json.dumps(summary, indent=2, default=str))


if __name__ == "__main__":
    main()
