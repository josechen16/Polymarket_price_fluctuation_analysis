"""Data funnel for the final report: how many games, markets, price rows and trades survive each step.

    python scripts/data_funnel.py      # writes reports/data_funnel.md and reports/data_funnel.csv

Bronze counts come from the raw Polymarket files, silver counts from the reviewed mapping and the
ESPN tables, gold counts from the latest committed run (reading only the objects its manifest lists).
"""
from __future__ import annotations

import json
from pathlib import Path

import duckdb
import pandas as pd

ROOT = Path(__file__).resolve().parents[1]
RAW = ROOT / "data/raw/polymarket/data"
SILVER = ROOT / "data/lake/silver"
SEASONS = ["2024-25", "2025-26"]


def latest_run() -> tuple[Path, dict]:
    manifests = [(json.loads(p.read_text()), p.parent) for p in (ROOT / "data/lake/runs").glob("*/_manifest.json")]
    manifest, path = max(manifests, key=lambda mp: mp[0]["committed_at_utc"])
    return path, manifest


def gold(con, manifest: dict, table: str) -> str:
    files = [str(ROOT / "data/lake" / o["key"]) for o in manifest["objects"][table]]
    con.execute(f"create or replace view {table} as select * from read_parquet({files!r}, hive_partitioning=true)")
    return table


def by_season(con, sql: str) -> dict:
    """Run a query returning (season, n) and return {season: n} for the two seasons."""
    out = {s: 0 for s in SEASONS}
    for season, n in con.execute(sql).fetchall():
        if season in out:
            out[season] = int(n)
    return out


def main():
    con = duckdb.connect()
    run_dir, manifest = latest_run()
    for t in ["gold_minute_features", "silver_market_prices", "silver_trade_minutes", "quarantine"]:
        gold(con, manifest, t)
    con.execute(f"create view map as select * from '{SILVER}/game_market_map.parquet'")
    con.execute(f"create view games as select * from '{SILVER}/espn_games.parquet'")
    con.execute(f"create view plays as select * from read_parquet('{SILVER}/espn_plays/*/*.parquet', hive_partitioning=true)")
    con.execute(f"create view markets as select * from '{RAW}/markets.parquet'")
    quarantine_games = pd.read_csv(ROOT / "data/lake/quarantine/game_mapping.csv", dtype=str)

    rows = []

    def add(group, step, values, note=""):
        values = {s: values.get(s) for s in SEASONS}
        total = sum(v for v in values.values() if v is not None) if all(v is not None for v in values.values()) else None
        rows.append({"group": group, "step": step, **values, "total": total, "note": note})

    # Games.
    add("Games", "ESPN final games (regular season, play-in, playoffs)",
        by_season(con, "select season, count(*) from games group by 1"))
    for reason, label, note in [
            ("no_market_within_window", "  − no moneyline market within 90 min of tip-off", "includes All-Star exhibition games"),
            ("ambiguous_markets", "  − two plausible markets, neither ≥10× the other's volume", ""),
            ("summary_not_downloaded", "  − ESPN play-by-play unavailable (HTTP 404)", "2025-26 playoffs"),
            ("play_clock_inconsistent", "  − ESPN play clock unrepairable", "second half drifts 2.4–3.4 h late; no constant offset")]:
        part = quarantine_games[quarantine_games["reason"] == reason]
        add("Games", label, {s: -int((part["season"] == s).sum()) for s in SEASONS}, note)
    add("Games", "**Mapped to one market, winner verified**",
        by_season(con, "select season, count(*) from map where winner_verified group by 1"))
    # Mapped games with no price inside their recorded play window. Diagnose rather than assume the reason.
    con.execute("""create view missing as
        select m.season, m.espn_game_id,
               epoch(min(p.wallclock_utc)) - epoch(any_value(g.scheduled_utc)) as first_play_after_tip_s
        from map m join games g using (espn_game_id) join plays p using (espn_game_id)
        where m.espn_game_id not in (select distinct espn_game_id from gold_minute_features)
        group by 1, 2""")
    late = by_season(con, "select season, -count(*) from missing where first_play_after_tip_s between 20*3600 and 28*3600 group by 1")
    other = by_season(con, "select season, -count(*) from missing where not first_play_after_tip_s between 20*3600 and 28*3600 group by 1")
    if any(late.values()):
        add("Games", "  − ESPN play clock a day late: no prices inside the recorded play window", late,
            "ESPN data error; correct it in build_silver.py")
    if any(other.values()):
        add("Games", "  − no prices inside the play window (other reason)", other)
    add("Games", "  of which ESPN play clock corrected by −24 h",
        by_season(con, "select m.season, count(*) from map m join games g using (espn_game_id) where g.play_clock_shift_hours = -24 group by 1"),
        "ESPN stamped these Oct 28–30 2025 games a day late; prices show they ran on schedule")
    add("Games", "  of which part of the play clock repaired",
        by_season(con, "select m.season, count(*) from map m join games g using (espn_game_id) where g.play_clock_shift_hours = 0 "
                       "and (g.plays_clock_shifted > 0 or g.plays_clock_dst_shifted > 0 or g.plays_clock_cleared > 0) group by 1"),
        "blocks a day late (Oct 28–30 2025), an hour late (Mar 8 2026, daylight-saving day), or single plays 0.5–6 h off")
    add("Games", "With in-game prices in the gold table",
        by_season(con, "select season, count(distinct espn_game_id) from gold_minute_features group by 1"))
    add("Games", "With ≥1 clean one-minute step (analysis sample)",
        by_season(con, """select season, count(distinct espn_game_id) from gold_minute_features
                          where gap_seconds between 50 and 70 and not is_break and abs_change is not null group by 1"""))
    add("Games", "With complete trade coverage (trade analyses)",
        by_season(con, "select season, count(*) from map where trades_coverage = 'complete' group by 1"),
        "publisher caps trades for busy markets")

    # Markets.
    add("Markets", "All Polymarket NBA markets in the dataset (every type)",
        by_season(con, "select season, count(*) from markets group by 1"), "props, spreads, totals, futures, …")
    add("Markets", "Labelled game moneylines",
        by_season(con, "select season, count(*) from markets where market_type in ('moneyline', 'moneyline_legacy') group by 1"))
    add("Markets", "**Selected: one market per mapped game**",
        by_season(con, "select market_season, count(*) from map group by 1"))
    add("Markets", "  of which relabelled from 'totals' (team-name outcomes)",
        by_season(con, "select market_season, count(*) from map where market_type_basis = 'relabelled_from_totals' group by 1"),
        "2024-25 Thunder markets")
    add("Markets", "  of which chosen over a duplicate by ≥10× volume",
        by_season(con, "select market_season, count(*) from map where resolution like 'dominant%' group by 1"))

    # Price rows.
    files = {s: RAW / f"prices/prices-{s}.parquet" for s in SEASONS}
    add("Price rows", "All price rows (all markets, minute + hourly)",
        {s: con.execute(f"select count(*) from '{f}'").fetchone()[0] for s, f in files.items()})
    add("Price rows", "Minute rows of the selected markets",
        {s: con.execute(f"select count(*) from '{f}' p join map using (condition_id) where p.fidelity = 'minute'").fetchone()[0]
         for s, f in files.items()})
    add("Price rows", "  − quarantined (price outside [0, 1])",
        by_season(con, "select m.season, -count(*) from quarantine q join map m using (espn_game_id) group by 1"))
    add("Price rows", "**Clean minute prices (silver)**",
        by_season(con, "select season, count(*) from silver_market_prices group by 1"))
    add("Price rows", "In-game: between the game's first and last play (gold)",
        by_season(con, "select season, count(*) from gold_minute_features group by 1"))
    add("Price rows", "**Clean one-minute steps (50–70 s apart, no break)**",
        by_season(con, """select season, count(*) from gold_minute_features
                          where gap_seconds between 50 and 70 and not is_break and abs_change is not null group by 1"""),
        "the volatility sample")

    # Trades and plays.
    tfiles = {s: RAW / f"trades/trades-{s}.parquet" for s in SEASONS}
    add("Trades", "All trades",
        {s: con.execute(f"select count(*) from '{f}'").fetchone()[0] for s, f in tfiles.items()})
    add("Trades", "Trades in the selected markets",
        {s: con.execute(f"select count(*) from '{f}' t join map using (condition_id)").fetchone()[0] for s, f in tfiles.items()})
    add("Trades", "Market-minute trade rows (silver)",
        by_season(con, "select m.season, count(*) from silver_trade_minutes t join map m using (espn_game_id) group by 1"))
    add("Plays", "ESPN plays (silver)", by_season(con, "select season, count(*) from plays group by 1"))
    add("Plays", "Plays in mapped games (state intervals for the join)",
        by_season(con, "select p.season, count(*) from plays p join map m using (espn_game_id) group by 1"))

    table = pd.DataFrame(rows)
    table.to_csv(ROOT / "reports/data_funnel.csv", index=False)
    fmt = lambda v: "" if v is None or pd.isna(v) else (f"−{abs(int(v)):,}" if v < 0 else f"{int(v):,}")
    lines = [f"# Data funnel", "",
             f"Counts at each step, by season. Gold counts are from committed run `{manifest['run_id']}`; "
             "the script is `scripts/data_funnel.py`. Price and trade rows cover the two season files only; the full "
             "dataset (82.9 M prices, 10.05 M trades) also has 2023–24, 2026–27 and undated files.", ""]
    for group, part in table.groupby("group", sort=False):
        lines += [f"**{group}**", "", "| Step | 2024–25 | 2025–26 | Total | Note |", "|---|---:|---:|---:|---|"]
        lines += [f"| {r.step} | {fmt(r['2024-25'])} | {fmt(r['2025-26'])} | {fmt(r.total)} | {r.note} |" for _, r in part.iterrows()]
        lines.append("")
    (ROOT / "reports/data_funnel.md").write_text("\n".join(lines))
    print("\n".join(lines))


if __name__ == "__main__":
    main()
