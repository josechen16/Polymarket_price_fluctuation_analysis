"""Normalize cached ESPN responses and resolve each game to one Polymarket moneyline market.

    python scripts/build_silver.py

Inputs (bronze):  data/raw/espn/{scoreboard,summaries}/*.json.gz, Polymarket markets.parquet
Outputs (silver): data/lake/silver/espn_games.parquet
                  data/lake/silver/espn_plays/season=<label>/part-0.parquet
                  data/lake/silver/game_market_map.parquet
                  data/lake/quarantine/game_mapping.csv   (games we refuse to map, with reasons)

The resolver never matches on title text or calendar date alone. A game maps to a market only
when the market's two outcomes are exactly the two ESPN team nicknames (after a small reviewed
alias table) AND the market's scheduled start is within --max-start-delta-minutes of ESPN's
scheduled start AND exactly one market satisfies both. The market's recorded winner must agree
with ESPN's final score; disagreements are quarantined rather than silently dropped.

ESPN play clocks (wallclock) are repaired in three steps, see repair_play_clock():
  1. any play stamped 20-28 h after the scheduled tip-off is moved back 24 h (whole games and partial blocks);
  1b. on 2026-03-08 (daylight-saving start), plays stamped one hour late are moved back 1 h;
  2. a play more than 30 min away from its neighbours in game-time order loses its wallclock (null), so it
     cannot place a score at the wrong time; its score still reaches the timeline through the next play;
  3. a game whose last remaining play is still more than 4.5 h after tip-off is quarantined
     (play_clock_inconsistent): its clock cannot be repaired.
espn_games records play_clock_shift_hours (-24 when every play moved), plays_clock_shifted and
plays_clock_dst_shifted, plays_clock_cleared; _build_report.json lists the games.
"""
from __future__ import annotations

import argparse
import csv
from datetime import datetime, timedelta, timezone
import gzip
import json
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

ROOT = Path(__file__).resolve().parents[1]
ESPN = ROOT / "data/raw/espn"
MARKETS = ROOT / "data/raw/polymarket/data/markets.parquet"
SILVER = ROOT / "data/lake/silver"
QUARANTINE = ROOT / "data/lake/quarantine"
# Reviewed spellings seen in Polymarket moneyline outcomes that differ from ESPN nicknames.
OUTCOME_ALIASES = {"Twolves": "Timberwolves", "PHO": "Suns"}
DOMINANCE = 10  # duplicate listings: required volume ratio between the kept market and the runner-up
# ESPN occasionally stamps a whole game's plays exactly one day late (seen on Oct 28-30 2025; the
# Polymarket prices move and resolve during the scheduled window). A first play 20-28 h after the
# scheduled tip-off is that error, not a real delay, so the game's play clock is shifted back 24 h.
DAY_SHIFT_WINDOW_HOURS = (20, 28)
# Found November 28: the same error also hits blocks of plays inside otherwise on-time games (10 games on
# Oct 28-30 2025), and single plays or substitution groups carry clocks 1-6 h off (8 games). Neighbours are
# taken in game-time order, not sequence order: ESPN appends late corrections with high sequence numbers but
# correct clocks, and those must not be flagged.
OUTLIER_MINUTES = 30
NEIGHBOURS = 5          # on each side
MAX_LAST_PLAY_HOURS = 4.5   # latest on-time game in the data ends 3.76 h after tip-off (double overtime)
# On the US daylight-saving start day of 2026 (March 8), ESPN stamped every play that happened before
# 00:00 UTC March 9 one hour late: the five games tipping that day start 1.0-1.2 h after tip-off instead of
# ~0.2 h, and the three still running at 00:00 UTC jump back 59 min at that moment, in game order. No other
# daylight-saving day in either season shows this (checked Nov 3 2024, Mar 9 2025, Nov 2 2025).
DST_LATE_WINDOW = (datetime(2026, 3, 8, 7, tzinfo=timezone.utc), datetime(2026, 3, 9, tzinfo=timezone.utc))


def game_order(rows: list[dict]) -> list[dict]:
    return sorted(rows, key=lambda r: (r["game_seconds_elapsed"] is None, r["game_seconds_elapsed"] or 0,
                                       r["sequence_number"]))


def repair_play_clock(game: dict, rows: list[dict]) -> dict:
    """Apply the play-clock repairs in place; return what was done."""
    timed = [r for r in rows if r["wallclock_utc"] is not None]
    shifted = 0
    for r in timed:
        late_hours = (r["wallclock_utc"] - game["scheduled_utc"]).total_seconds() / 3600
        if DAY_SHIFT_WINDOW_HOURS[0] <= late_hours <= DAY_SHIFT_WINDOW_HOURS[1]:
            r["wallclock_utc"] -= timedelta(hours=24)
            shifted += 1
    dst_shifted = 0
    if DST_LATE_WINDOW[0] <= game["scheduled_utc"] < DST_LATE_WINDOW[1]:
        ordered = game_order(timed)
        jump = next((i for i in range(1, len(ordered)) if (ordered[i]["wallclock_utc"] - ordered[i - 1]
                     ["wallclock_utc"]).total_seconds() < -50 * 60), None)
        late = ordered[:jump] if jump is not None else \
            [r for r in ordered if r["wallclock_utc"] - timedelta(hours=1) < DST_LATE_WINDOW[1]]
        for r in late:
            r["wallclock_utc"] -= timedelta(hours=1)
        dst_shifted = len(late)
    ordered = game_order(timed)
    stamps = [r["wallclock_utc"].timestamp() for r in ordered]
    cleared = []
    for i, r in enumerate(ordered):
        around = sorted(stamps[max(0, i - NEIGHBOURS):i] + stamps[i + 1:i + 1 + NEIGHBOURS])
        if not around:
            continue
        n = len(around)
        median = around[n // 2] if n % 2 else (around[n // 2 - 1] + around[n // 2]) / 2
        if abs(stamps[i] - median) > OUTLIER_MINUTES * 60:
            cleared.append(r)
    for r in cleared:     # decided on the original stamps, applied afterwards
        r["wallclock_utc"] = None
    remaining = [r["wallclock_utc"] for r in timed if r["wallclock_utc"] is not None]
    last_hours = (max(remaining) - game["scheduled_utc"]).total_seconds() / 3600 if remaining else None
    return {"shifted": shifted, "all_shifted": shifted == len(timed), "dst_shifted": dst_shifted,
            "cleared": len(cleared),
            "last_play_after_tip_hours": None if last_hours is None else round(last_hours, 3)}


def load(path: Path) -> dict:
    return json.loads(gzip.decompress(path.read_bytes()))


def utc(text: str) -> datetime:
    """Parse ESPN ('2024-10-23T02:00Z') and Polymarket ('2024-10-23 02:00:00+00') times."""
    text = text.strip().replace(" ", "T")
    if text.endswith("Z"):
        text = text[:-1] + "+00:00"
    if text.endswith("+00"):
        text += ":00"
    parsed = datetime.fromisoformat(text)
    return parsed.astimezone(timezone.utc) if parsed.tzinfo else parsed.replace(tzinfo=timezone.utc)


def season_label(espn_year: int) -> str:
    return f"{espn_year - 1}-{str(espn_year)[-2:]}"


def clock_seconds(display: str) -> float | None:
    """'11:32' -> 692.0, '45.3' -> 45.3 (ESPN shows tenths in the final minute)."""
    try:
        if ":" in display:
            minutes, seconds = display.split(":")
            return int(minutes) * 60 + float(seconds)
        return float(display)
    except (ValueError, AttributeError):
        return None


def game_rows():
    games = {}
    for path in sorted((ESPN / "scoreboard").glob("*.json.gz")):
        for event in load(path).get("events", []):
            competition = event["competitions"][0]
            if event.get("season", {}).get("type") not in {2, 3, 5}:
                continue
            if competition["status"]["type"]["name"] != "STATUS_FINAL":
                continue
            teams = {c["homeAway"]: c for c in competition["competitors"]}
            home, away = teams["home"], teams["away"]
            games[event["id"]] = {
                "espn_game_id": event["id"], "season": season_label(event["season"]["year"]),
                "season_type": event["season"]["type"], "game_date": path.name[:8],
                "scheduled_utc": utc(event["date"]),
                "home_team": home["team"]["displayName"], "away_team": away["team"]["displayName"],
                "home_nickname": home["team"]["name"], "away_nickname": away["team"]["name"],
                "home_abbrev": home["team"]["abbreviation"], "away_abbrev": away["team"]["abbreviation"],
                "home_final": int(home["score"]), "away_final": int(away["score"]),
                "periods": competition["status"].get("period")}
    return games


def play_rows(game: dict, summary: dict):
    rows = []
    for play in summary.get("plays", []):
        period = play["period"]["number"]
        remaining = clock_seconds(play["clock"]["displayValue"])
        period_length = 720 if period <= 4 else 300
        elapsed_before = 4 * 720 + (period - 5) * 300 if period > 4 else (period - 1) * 720
        rows.append({
            "espn_game_id": game["espn_game_id"], "season": game["season"], "game_date": game["game_date"],
            "play_id": play["id"], "sequence_number": int(play["sequenceNumber"]),
            "wallclock_utc": utc(play["wallclock"]) if play.get("wallclock") else None,
            "period": period, "clock_remaining": play["clock"]["displayValue"],
            "clock_seconds_remaining": remaining,
            "game_seconds_elapsed": None if remaining is None else elapsed_before + period_length - remaining,
            "home_score": int(play["homeScore"]), "away_score": int(play["awayScore"]),
            "home_score_margin": int(play["homeScore"]) - int(play["awayScore"]),
            "event_type": play.get("type", {}).get("text"), "team_id": play.get("team", {}).get("id"),
            "scoring_play": bool(play.get("scoringPlay")), "score_value": int(play.get("scoreValue") or 0),
            "description": play.get("text")})
    return rows


def resolve(games: dict, max_delta_minutes: float):
    table = pq.read_table(MARKETS, columns=["condition_id", "event_id", "question", "market_type", "outcomes",
                                            "token_ids", "winner", "game_start_time", "season", "trades_coverage",
                                            "volume"]).to_pylist()
    candidates = {}
    for market in table:
        if not market["game_start_time"] or len(market["outcomes"]) != 2:
            continue
        names = frozenset(OUTCOME_ALIASES.get(o.strip(), o.strip()) for o in market["outcomes"])
        # The publisher labels every Oklahoma City *Thunder* moneyline as "totals" (the team name
        # contains "under"). A real totals market has Over/Under outcomes, so a "totals" market
        # whose outcomes are two team nicknames is a mislabelled moneyline.
        if market["market_type"] == "moneyline":
            basis = "moneyline"
        elif market["market_type"] == "totals" and not names & {"Over", "Under"}:
            basis = "relabelled_from_totals"
        else:
            continue
        candidates.setdefault(names, []).append({**market, "start": utc(market["game_start_time"]), "basis": basis})

    mapped, rejected = [], []
    for game in games.values():
        pair = frozenset({game["home_nickname"], game["away_nickname"]})
        near = [m for m in candidates.get(pair, [])
                if abs((m["start"] - game["scheduled_utc"]).total_seconds()) <= max_delta_minutes * 60]
        resolution = "unique"
        if len(near) > 1:
            # Duplicate listings of one game: keep the dominant market only when its volume is at
            # least DOMINANCE x every other candidate's; otherwise the choice is not obvious.
            near.sort(key=lambda m: m["volume"] or 0, reverse=True)
            if (near[0]["volume"] or 0) >= DOMINANCE * max(near[1]["volume"] or 0, 1):
                near, resolution = near[:1], f"dominant_volume_of_{len(near)}"
        if len(near) != 1:
            rejected.append({**game, "reason": "no_market_within_window" if not near else "ambiguous_markets",
                             "candidates": ";".join(m["condition_id"] for m in near)})
            continue
        market = near[0]
        first = OUTCOME_ALIASES.get(market["outcomes"][0].strip(), market["outcomes"][0].strip())
        espn_winner = game["home_nickname"] if game["home_final"] > game["away_final"] else game["away_nickname"]
        market_winner = OUTCOME_ALIASES.get((market["winner"] or "").strip(), (market["winner"] or "").strip())
        if market_winner and market_winner != espn_winner:
            rejected.append({**game, "reason": "winner_disagrees", "candidates": market["condition_id"]})
            continue
        mapped.append({
            "espn_game_id": game["espn_game_id"], "season": game["season"], "game_date": game["game_date"],
            "condition_id": market["condition_id"], "polymarket_event_id": market["event_id"],
            "market_question": market["question"], "market_season": market["season"],
            "first_outcome": first, "first_token_id": market["token_ids"][0],
            "first_outcome_is_home": first == game["home_nickname"],
            "start_delta_minutes": (market["start"] - game["scheduled_utc"]).total_seconds() / 60,
            "winner_verified": bool(market_winner), "trades_coverage": market["trades_coverage"],
            "market_volume": market["volume"], "market_type_basis": market["basis"], "resolution": resolution})
    return mapped, rejected


def write(rows, path: Path, schema: pa.Schema | None = None):
    path.parent.mkdir(parents=True, exist_ok=True)
    pq.write_table(pa.Table.from_pylist(rows, schema=schema), path, compression="zstd")


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--max-start-delta-minutes", type=float, default=90)
    args = parser.parse_args()

    games = game_rows()
    plays_by_season, missing_summary, no_wallclock, day_shifted, repaired, clock_broken = {}, [], [], [], [], []
    for game in games.values():
        game["play_clock_shift_hours"] = 0  # set to -24 below when ESPN's play clock is a day late
        game["plays_clock_shifted"] = 0
        game["plays_clock_cleared"] = 0
        game["plays_clock_dst_shifted"] = 0
    for game_id, game in games.items():
        path = ESPN / "summaries" / f"{game_id}.json.gz"
        if not path.exists():
            missing_summary.append(game_id)
            continue
        rows = play_rows(game, load(path))
        if not rows or all(r["wallclock_utc"] is None for r in rows):
            no_wallclock.append(game_id)
            continue
        first_play = min(r["wallclock_utc"] for r in rows if r["wallclock_utc"] is not None)
        late_hours = (first_play - game["scheduled_utc"]).total_seconds() / 3600
        fix = repair_play_clock(game, rows)
        game["plays_clock_shifted"], game["plays_clock_cleared"] = fix["shifted"], fix["cleared"]
        if fix["shifted"] and fix["all_shifted"]:
            game["play_clock_shift_hours"] = -24
            day_shifted.append({"espn_game_id": game_id, "first_play_after_tip_hours_raw": round(late_hours, 3)})
        game["plays_clock_dst_shifted"] = fix["dst_shifted"]
        if not (fix["shifted"] and fix["all_shifted"]) and (fix["shifted"] or fix["dst_shifted"] or fix["cleared"]):
            repaired.append({"espn_game_id": game_id, **{k: fix[k] for k in ("shifted", "dst_shifted", "cleared")}})
        if fix["last_play_after_tip_hours"] is None or fix["last_play_after_tip_hours"] > MAX_LAST_PLAY_HOURS:
            clock_broken.append({"espn_game_id": game_id, **fix})
            continue
        plays_by_season.setdefault(game["season"], []).extend(rows)
    broken = {b["espn_game_id"] for b in clock_broken}
    usable = {g: games[g] for g in games if g not in set(missing_summary) | set(no_wallclock) | broken}
    mapped, rejected = resolve(usable, args.max_start_delta_minutes)
    rejected += [{**games[g], "reason": "summary_not_downloaded", "candidates": ""} for g in missing_summary]
    rejected += [{**games[g], "reason": "no_wallclock_timestamps", "candidates": ""} for g in no_wallclock]
    rejected += [{**games[g], "reason": "play_clock_inconsistent", "candidates": ""} for g in sorted(broken)]

    write(list(games.values()), SILVER / "espn_games.parquet")
    for season, rows in plays_by_season.items():
        # The season lives in the hive directory name only; repeating it in the file makes Spark
        # warn about a duplicate column.
        write([{k: v for k, v in r.items() if k != "season"} for r in rows],
              SILVER / "espn_plays" / f"season={season}" / "part-0.parquet")
    write(mapped, SILVER / "game_market_map.parquet")
    QUARANTINE.mkdir(parents=True, exist_ok=True)
    with (QUARANTINE / "game_mapping.csv").open("w", newline="") as stream:
        fields = ["espn_game_id", "season", "game_date", "home_team", "away_team", "scheduled_utc", "reason", "candidates"]
        writer = csv.DictWriter(stream, fieldnames=fields, extrasaction="ignore")
        writer.writeheader()
        writer.writerows(sorted(rejected, key=lambda r: r["espn_game_id"]))

    reasons = {}
    for row in rejected:
        reasons[row["reason"]] = reasons.get(row["reason"], 0) + 1
    report = {"generated_utc": datetime.now(timezone.utc).isoformat(), "espn_final_games": len(games),
              "plays": {s: len(r) for s, r in plays_by_season.items()}, "mapped_games": len(mapped),
              "first_outcome_is_home": sum(m["first_outcome_is_home"] for m in mapped),
              "winner_verified": sum(m["winner_verified"] for m in mapped),
              "max_abs_start_delta_minutes": max((abs(m["start_delta_minutes"]) for m in mapped), default=None),
              "start_delta_nonzero": sum(m["start_delta_minutes"] != 0 for m in mapped),
              "relabelled_from_totals": sum(m["market_type_basis"] == "relabelled_from_totals" for m in mapped),
              "resolved_duplicates": sum(m["resolution"] != "unique" for m in mapped),
              "quarantined": reasons,
              "play_clock_shifted_minus_24h": day_shifted,
              "play_clock_partly_repaired": repaired,
              "play_clock_inconsistent_quarantined": clock_broken}
    (SILVER / "_build_report.json").write_text(json.dumps(report, indent=2))
    print(json.dumps(report, indent=2))


if __name__ == "__main__":
    main()
