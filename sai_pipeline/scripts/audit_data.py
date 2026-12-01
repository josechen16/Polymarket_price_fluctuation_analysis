"""Profile downloaded data and create a reproducible one-game integration sample.

Run after download_data.py: python scripts/audit_data.py
The sample is retrospective, with game state as of each sampled market timestamp.
It is not a causal event study or a reaction-speed estimate.
"""
from pathlib import Path
from datetime import datetime, timezone
import csv
import json
import duckdb

ROOT = Path(__file__).resolve().parents[1]
RAW = ROOT / "data/raw"
BASE = RAW / "polymarket/data"
PROCESSED = ROOT / "data/processed"
REPORTS = ROOT / "reports"


def main():
    PROCESSED.mkdir(parents=True, exist_ok=True)
    REPORTS.mkdir(parents=True, exist_ok=True)
    con = duckdb.connect()
    con.execute("SET TimeZone='UTC'")
    con.execute("SET threads=4")
    con.execute("SET memory_limit='1GB'")

    def records(sql, params=None):
        result = con.execute(sql, params or [])
        columns = [c[0] for c in result.description]
        return [dict(zip(columns, row)) for row in result.fetchall()]

    def export(sql, path):
        result = con.execute(sql)
        with path.open("w", newline="") as stream:
            writer = csv.writer(stream)
            writer.writerow([c[0] for c in result.description])
            writer.writerows(result.fetchall())

    con.read_parquet(str(BASE / "markets.parquet")).create_view("markets")
    profile = {"generated_at_utc": datetime.now(timezone.utc).isoformat(), "files": []}
    for path in sorted(BASE.rglob("*.parquet")):
        item = {"path": str(path.relative_to(ROOT)), "bytes": path.stat().st_size}
        item["rows"] = con.execute("SELECT count(*) FROM read_parquet(?)", [str(path)]).fetchall()[0][0]
        if path.parent.name in {"prices", "trades"}:
            item.update(records("""SELECT min(timestamp)::VARCHAR AS first_timestamp_utc,
                max(timestamp)::VARCHAR AS last_timestamp_utc,
                count(*) FILTER (WHERE price IS NULL OR NOT isfinite(price) OR price<0 OR price>1) AS invalid_prices,
                count(*) FILTER (WHERE condition_id IS NULL OR token_id IS NULL OR timestamp IS NULL) AS missing_keys
                FROM read_parquet(?)""", [str(path)])[0])
        profile["files"].append(item)
    profile["market_types"] = records("SELECT market_type,count(*) AS markets FROM markets GROUP BY 1 ORDER BY 2 DESC")
    profile["trade_coverage"] = records("SELECT trades_coverage,count(*) AS markets,sum(volume) AS listed_volume FROM markets GROUP BY 1")
    profile["duplicate_market_keys"] = con.execute("SELECT count(*)-count(DISTINCT condition_id) FROM markets").fetchall()[0][0]
    con.read_parquet(str(BASE / "prices/*.parquet")).create_view("all_prices")
    export("""SELECT p.condition_id,p.token_id,p.fidelity,p.timestamp::TIMESTAMPTZ AS timestamp_utc,
        p.price,m.question,m.market_type,m.season,'invalid_probability_price' AS quarantine_reason
        FROM all_prices p LEFT JOIN markets m USING(condition_id)
        WHERE p.price IS NULL OR NOT isfinite(p.price) OR p.price<0 OR p.price>1""",
        PROCESSED / "quarantined_prices.csv")

    # This one-game mapping has been reviewed against both teams and UTC scheduled tipoff.
    game = json.loads((RAW / "espn_summary_401704628.json").read_text())
    competition = game["header"]["competitions"][0]
    teams = {t["homeAway"]: t["team"]["displayName"] for t in competition["competitors"]}
    matches = records("""SELECT * FROM markets WHERE market_type='moneyline'
        AND lower(question) LIKE '%timberwolves%' AND lower(question) LIKE '%lakers%'
        AND try_cast(game_start_time AS TIMESTAMPTZ)=?::TIMESTAMPTZ""", [competition["date"]])
    assert len(matches) == 1, "Expected exactly one reviewed sample market"
    market = matches[0]
    assert market["outcomes"] == ["Timberwolves", "Lakers"]
    mapping = {"espn_game_id": game["header"]["id"], "condition_id": market["condition_id"],
               "polymarket_event_id": market["event_id"], "scheduled_tipoff_utc": competition["date"],
               "home_team": teams["home"], "away_team": teams["away"],
               "first_outcome": market["outcomes"][0], "first_token_id": market["token_ids"][0],
               "first_outcome_is_home": False, "trades_coverage": market["trades_coverage"],
               "mapping_basis": "Reviewed sample: both teams and identical scheduled UTC tipoff"}
    (PROCESSED / "sample_game_mapping.json").write_text(json.dumps(mapping, indent=2))
    rows = []
    for p in game["plays"]:
        rows.append({"espn_game_id": game["header"]["id"], "play_id": p["id"],
            "sequence_number": int(p["sequenceNumber"]), "wallclock_utc": p.get("wallclock"),
            "period": p["period"]["number"], "clock_remaining": p["clock"]["displayValue"],
            "home_team": teams["home"], "away_team": teams["away"],
            "home_score": p["homeScore"], "away_score": p["awayScore"],
            "home_score_margin": p["homeScore"]-p["awayScore"], "event_type": p["type"]["text"],
            "team_id": p.get("team", {}).get("id"), "scoring_play": p.get("scoringPlay"),
            "score_value": p.get("scoreValue"), "description": p.get("text")})
    rows.sort(key=lambda p: p["sequence_number"])
    assert len({p["play_id"] for p in rows}) == len(rows)
    play_file = PROCESSED / "espn_plays_401704628.csv"
    with play_file.open("w", newline="") as stream:
        writer = csv.DictWriter(stream, fieldnames=list(rows[0]))
        writer.writeheader()
        writer.writerows(rows)
    con.execute("""CREATE TABLE plays AS SELECT * EXCLUDE(wallclock_utc),
        wallclock_utc::TIMESTAMPTZ AS event_ts FROM read_csv_auto(?,all_varchar=false)""", [str(play_file)])
    # Stable tie-break: retain last sequence as state when multiple plays share wallclock.
    con.execute("""CREATE TABLE states AS SELECT * FROM plays WHERE event_ts IS NOT NULL
        QUALIFY row_number() OVER(PARTITION BY event_ts ORDER BY sequence_number DESC)=1""")
    con.execute("""CREATE TABLE sample_prices AS SELECT condition_id,token_id,fidelity,
        timestamp::TIMESTAMPTZ AS price_ts,price FROM read_parquet(?) WHERE condition_id=?""",
        [str(BASE / f"prices/prices-{market['season']}.parquet"), market["condition_id"]])
    assert con.execute("SELECT count(*) FROM sample_prices WHERE token_id<>?", [market["token_ids"][0]]).fetchall()[0][0] == 0
    conflicts = con.execute("""SELECT count(*) FROM (SELECT price_ts FROM sample_prices
        WHERE fidelity='minute' GROUP BY price_ts HAVING count(DISTINCT price)>1)""").fetchall()[0][0]
    assert conflicts == 0, "Conflicting sample prices need explicit handling"
    con.execute("""CREATE TABLE in_game_prices AS SELECT DISTINCT condition_id,token_id,price_ts,price
        FROM sample_prices WHERE fidelity='minute'
        AND price_ts BETWEEN (SELECT min(event_ts) FROM plays) AND (SELECT max(event_ts) FROM plays)""")
    con.execute("""CREATE TABLE aligned AS SELECT p.*,1-p.price AS home_price_proxy,
        s.play_id,s.sequence_number,s.event_ts,s.period,s.clock_remaining,
        s.home_score,s.away_score,s.home_score_margin,s.event_type,
        epoch(p.price_ts)-epoch(s.event_ts) AS seconds_since_last_play
        FROM in_game_prices p ASOF LEFT JOIN states s ON p.price_ts>=s.event_ts""")
    assert con.execute("SELECT count(*) FROM aligned WHERE event_ts>price_ts OR event_ts IS NULL").fetchall()[0][0] == 0
    assert con.execute("SELECT count(*) FROM aligned").fetchall()[0][0] == con.execute("SELECT count(*) FROM in_game_prices").fetchall()[0][0]
    export("SELECT * FROM sample_prices ORDER BY fidelity,price_ts", PROCESSED / "sample_market_prices.csv")
    export("SELECT * FROM aligned ORDER BY price_ts", PROCESSED / "sample_prices_with_game_state.csv")
    profile["sample"] = {"mapping": mapping, "plays": len(rows),
        "plays_with_wallclock": sum(bool(p["wallclock_utc"]) for p in rows),
        "scoring_plays": sum(bool(p["scoring_play"]) for p in rows),
        "price_counts": records("SELECT fidelity,count(*) AS rows FROM sample_prices GROUP BY 1"),
        "alignment": records("""SELECT count(*) AS price_rows,min(price_ts)::VARCHAR AS first_price_utc,
            max(price_ts)::VARCHAR AS last_price_utc,median(seconds_since_last_play) AS median_state_age_seconds,
            max(seconds_since_last_play) AS max_state_age_seconds FROM aligned""")[0],
        "sampling_gaps": records("""WITH gaps AS (SELECT epoch(price_ts)-epoch(lag(price_ts)
            OVER(ORDER BY price_ts)) AS gap_seconds FROM in_game_prices)
            SELECT min(gap_seconds) AS min_seconds,median(gap_seconds) AS median_seconds,
            max(gap_seconds) AS max_seconds FROM gaps""")[0],
        "trades": records("""SELECT count(*) AS rows,min(timestamp)::VARCHAR AS first_timestamp_utc,
            max(timestamp)::VARCHAR AS last_timestamp_utc FROM read_parquet(?) WHERE condition_id=?""",
            [str(BASE / f"trades/trades-{market['season']}.parquet"), market["condition_id"]])[0]}
    (REPORTS / "data_audit.json").write_text(json.dumps(profile, indent=2, default=str))
    print(json.dumps(profile, indent=2, default=str))


if __name__ == "__main__":
    main()
