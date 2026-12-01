"""Draw the system architecture figure for the final report.

    python scripts/draw_architecture.py      # writes reports/figures/architecture.{png,svg,pdf}

Counts are read from the silver build report and the latest committed run's manifest, so the figure
stays in step with the data.
"""
from __future__ import annotations

import json

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.patches import FancyArrowPatch, FancyBboxPatch

from lake import ROOT

OUT = ROOT / "reports/figures"
INK, MUTED = "#1f2933", "#52606d"
TIERS = {  # fill, edge
    "bronze": ("#f6e7d3", "#a5662a"),
    "silver": ("#e7ecf2", "#5f7590"),
    "gold": ("#f7efcc", "#a88a12"),
    "use": ("#e4f0e6", "#4f8a5b"),
    "proc": ("#ffffff", "#3e4c59"),
    "store": ("#eef0f3", "#7b8794"),
}


def latest_manifest() -> dict:
    runs = [json.loads(p.read_text()) for p in (ROOT / "data/lake/runs").glob("*/_manifest.json")]
    return max(runs, key=lambda m: m["committed_at_utc"])


def box(ax, x, y, w, h, tier, title, lines=(), title_size=8.6, dashed=False, round_=0.08):
    fill, edge = TIERS[tier]
    ax.add_patch(FancyBboxPatch((x, y), w, h, boxstyle=f"round,pad=0,rounding_size={round_}", fc=fill, ec=edge,
                                lw=1.1, ls=(0, (4, 2.5)) if dashed else "-", zorder=2))
    top = y + h - 0.16
    ax.text(x + 0.14, top, title, ha="left", va="top", fontsize=title_size, weight="bold", color=INK, zorder=3)
    for i, line in enumerate(lines):
        ax.text(x + 0.14, top - 0.30 - i * 0.235, line, ha="left", va="top", fontsize=7.4, color=MUTED, zorder=3)


def arrow(ax, a, b, color=MUTED, rad=0.0, lw=1.1, style="-|>"):
    ax.add_patch(FancyArrowPatch(a, b, arrowstyle=style, mutation_scale=10, lw=lw, color=color,
                                 connectionstyle=f"arc3,rad={rad}", zorder=4, shrinkA=0, shrinkB=1))


def path(ax, points, color=MUTED, lw=1.1):
    """Right-angled connector: plain segments, arrowhead on the last one."""
    xs, ys = zip(*points[:-1])
    ax.plot(xs, ys, color=color, lw=lw, zorder=4, solid_capstyle="butt")
    arrow(ax, points[-2], points[-1], color=color, lw=lw)


def tag(ax, x, y, w, text):
    ax.text(x + w - 0.12, y + 0.12, text, ha="right", va="bottom", fontsize=7.2, style="italic", color=MUTED, zorder=3)


SHUFFLE = "#c2410c"


def badge(ax, x, y, label, color=SHUFFLE):
    ax.add_patch(plt.Circle((x, y), 0.15, fc=color, ec="white", lw=1.0, zorder=6))
    ax.text(x, y - 0.005, label, ha="center", va="center", fontsize=7.6, weight="bold", color="white", zorder=7)


# Shuffle and broadcast boundaries in the recorded pipeline run (reports/stage_boundaries.json, extracted from its final plans).
BOUNDARIES = [
    ("1", "Price cleaning: groupBy (market, minute) finds conflicting prices, dropDuplicates; hash(condition_id, price_ts) · spark_pipeline.py:95-97"),
    ("2", "Trade minutes: groupBy (game, market, minute) · spark_pipeline.py:113"),
    ("3", "Play intervals: window by (game, event_ts) for tie-breaks, then by game for the next play · joins.py:31-32"),
    ("4", "As-of join: ONE Exchange by game carries plays and prices (union, then sort + window in the same stage) · joins.py:102"),
    ("5", "Minute features: join aligned prices to trade minutes by (game, minute) · spark_pipeline.py:149"),
    ("6", "Gold write: repartition (season, game_month) into one compacted file per partition · spark_pipeline.py:168"),
    ("7", "Validation: count() → SinglePartition; reference exceptAll; distinct seasons; duplicate-play check"),
    ("B", "Broadcast, no shuffle: game-market map, game bounds and final scores are sent to every task"),
]
JOIN_PLANS = ("Join plans in the benchmark (same rows): window 1 shuffle · sort-merge range 2 (one per side) · "
              "time-bucketed 3 + explode · broadcast range 0 shuffles, but the whole play table is broadcast (BroadcastExchange)")


def main():
    build = json.loads((ROOT / "data/lake/silver/_build_report.json").read_text())
    m = latest_manifest()
    c = m["counts"]
    plays = sum(build["plays"].values())
    quarantined_games = sum(build["quarantined"].values())

    fig, ax = plt.subplots(figsize=(13.6, 10.75))
    ax.set_xlim(0, 13.6)
    ax.set_ylim(-3.45, 7.3)
    ax.axis("off")

    # Column headings.
    for x, w, tier, label, sub in [(0.2, 2.9, "bronze", "Bronze", "raw, immutable"),
                                   (3.55, 3.05, "silver", "Silver", "cleaned, typed, validated"),
                                   (7.05, 3.55, "gold", "Gold", "analysis-ready, one immutable run"),
                                   (11.05, 2.35, "use", "Consumers", "read committed runs only")]:
        ax.text(x, 7.08, label, fontsize=11, weight="bold", color=TIERS[tier][1], va="top")
        ax.text(x, 6.80, sub, fontsize=8, color=MUTED, va="top")

    # Bronze.
    box(ax, 0.2, 4.55, 2.9, 1.95, "bronze", "Polymarket NBA dataset",
        ["Hugging Face, Parquet", "markets · events", "prices  82.9 M rows", "trades  10.05 M rows",
         "SHA-256 verified download"])
    box(ax, 0.2, 2.35, 2.9, 1.75, "bronze", "ESPN API",
        ["daily scoreboards", f"{build['espn_final_games']:,} final games", "per-game summaries (play-by-play)",
         "gzip JSON, cached, resumable"])

    # Silver: Python side (ESPN + mapping) and Spark side (market data).
    box(ax, 3.55, 5.0, 3.05, 1.5, "silver", "market_prices · trade_minutes",
        [f"{c['clean_minute_prices'] / 1e6:.2f} M minute prices (home-oriented)",
         f"{c['trade_minutes'] / 1e6:.2f} M market-minute trade rows", f"{c['quarantined_prices']} bad prices quarantined"])
    box(ax, 3.55, 1.35, 3.05, 1.5, "silver", "espn_games · espn_plays",
        [f"{build['espn_final_games']:,} games, {plays / 1e6:.2f} M plays", "game clock, score, margin per play",
         "partitioned by season"])
    box(ax, 3.55, 3.25, 3.05, 1.3, "silver", "game_market_map",
        [f"{build['mapped_games']:,} games, every match winner-verified",
         f"{quarantined_games} games quarantined with a reason"])
    tag(ax, 3.55, 5.0, 3.05, "Spark")
    tag(ax, 3.55, 3.25, 3.05, "Python · build_silver.py")
    tag(ax, 3.55, 1.35, 3.05, "Python · build_silver.py")

    # Gold run box.
    box(ax, 7.05, 1.35, 3.55, 5.15, "gold", "runs/<run_id>/   (spark_pipeline.py)", dashed=True, title_size=8.2)
    box(ax, 7.3, 4.95, 3.05, 0.95, "proc", "Point-in-time join",
        ["latest play at or before each price", "window carry-forward (default)"], title_size=8.2)
    box(ax, 7.3, 3.55, 3.05, 1.05, "gold", "aligned_prices · minute_features",
        [f"{c['aligned_rows']:,} in-game rows each", "partitioned by season / game_month"], title_size=8.2)
    box(ax, 7.3, 2.72, 3.05, 0.48, "proc", "Read back + validate row counts", title_size=8.2)
    box(ax, 7.3, 1.6, 3.05, 0.8, "proc", "_manifest.json  written LAST",
        ["object list · counts · checks · overwrite off"], title_size=8.2)

    # Consumers.
    box(ax, 11.05, 4.75, 2.35, 1.15, "use", "Q2 volatility",
        ["analyze_volatility.py", "regress_volatility.py"], title_size=8.2)
    box(ax, 11.05, 3.3, 2.35, 1.15, "use", "Q1 / Q3 events",
        ["momentum, reaction", "speed (I Chuan)"], title_size=8.2)
    box(ax, 11.05, 1.85, 2.35, 1.15, "use", "Join benchmark",
        ["4 plans, 1×–8× scale", "benchmark_joins.py"], title_size=8.2)

    # Storage band.
    box(ax, 0.2, 0.08, 10.4, 0.72, "store", "Storage: one Hadoop FileSystem code path",
        ["local disk  file://…/data/lake      or      MinIO  s3a://nba-lake  (Docker, single node)"], title_size=8.2)
    ax.text(10.75, 0.44, "identical tables on both\n(bidirectional exceptAll)", fontsize=7.2, color=MUTED, va="center")

    # Flows.
    arrow(ax, (3.1, 5.75), (3.55, 5.75))                   # Polymarket prices/trades -> Spark silver
    arrow(ax, (3.1, 4.75), (3.55, 4.1))                    # Polymarket markets -> mapping
    arrow(ax, (3.1, 3.9), (3.55, 3.7))                     # ESPN schedule -> mapping
    arrow(ax, (3.1, 2.7), (3.55, 2.3))                     # ESPN summaries -> plays
    arrow(ax, (5.07, 4.55), (5.07, 5.0))                   # mapping picks the market per game
    ax.text(4.98, 4.78, "one verified\nmarket per game", fontsize=6.8, color=MUTED, va="center", ha="right")
    arrow(ax, (6.6, 5.5), (7.3, 5.5))                      # prices -> join
    path(ax, [(6.6, 2.1), (6.85, 2.1), (6.85, 5.2), (7.3, 5.2)])   # plays -> join
    arrow(ax, (8.82, 4.95), (8.82, 4.6))                   # join -> gold tables
    arrow(ax, (8.82, 3.55), (8.82, 3.2))                   # gold -> validate
    arrow(ax, (8.82, 2.72), (8.82, 2.4))                   # validate -> manifest
    green = TIERS["use"][1]                                 # manifest -> consumers (shared trunk)
    ax.plot([10.35, 10.82, 10.82], [2.0, 2.0, 5.32], color=green, lw=1.1, zorder=4)
    for y in (5.32, 3.87, 2.42):
        arrow(ax, (10.82, y), (11.05, y), color=green)
    ax.text(10.9, 1.62, "readers open only\nmanifest-listed objects", fontsize=7, color=TIERS["use"][1], va="top")

    # Shuffle / stage boundaries: markers on the flow, legend below.
    badge(ax, 5.42, 5.2, "1"); badge(ax, 5.74, 5.2, "2")       # Spark silver: price cleaning, trade minutes
    badge(ax, 6.85, 3.0, "3")                                  # plays -> intervals on the way into the join
    badge(ax, 10.15, 5.72, "4")                                # the join
    badge(ax, 9.12, 4.78, "5")                                # minute features
    badge(ax, 9.12, 3.38, "6")                                 # gold write
    badge(ax, 9.12, 2.56, "7")                                # validation
    badge(ax, 5.32, 4.78, "B", color=TIERS["silver"][1])       # broadcast of the map
    ax.text(0.2, -0.12, "Shuffle (stage) boundaries in the recorded pipeline run, from its final physical plans "
            "(stage_boundaries.json). Each numbered shuffle is an Exchange that ends one stage and starts the next.",
            fontsize=8.2, weight="bold", color=INK, va="top")
    for i, (label, text) in enumerate(BOUNDARIES):
        x, y = 0.35, -0.55 - i * 0.31
        badge(ax, x, y, label, color=SHUFFLE if label != "B" else TIERS["silver"][1])
        ax.text(x + 0.25, y, text, fontsize=7.2, color=INK, va="center")
    ax.text(0.2, -3.0, JOIN_PLANS, fontsize=7.4, color=MUTED, va="top", style="italic")
    ax.text(0.2, -3.25, "Q1, Q2 and Q3 statistics run in pandas/statsmodels on the gold tables; their Spark work is shuffles 1–7 "
            "(5 feeds Q2's minute features; 4 feeds the aligned prices used by Q1 and Q3).", fontsize=7.4, color=MUTED, va="top", style="italic")

    OUT.mkdir(parents=True, exist_ok=True)
    for ext in ("png", "svg", "pdf"):
        fig.savefig(OUT / f"architecture.{ext}", dpi=200 if ext == "png" else None, bbox_inches="tight")
    plt.close(fig)
    print("wrote", OUT / "architecture.png", "| run", m["run_id"])


if __name__ == "__main__":
    main()
