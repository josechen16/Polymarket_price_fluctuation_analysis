"""List every distinct shuffle and broadcast boundary in a recorded Spark application.

Reads the application's event log (written when SPARK_EVENTLOG_DIR is set, see capture_ui_runs.sh), takes the
final adaptive physical plan of every SQL query, and collects each Exchange / BroadcastExchange node by its
partitioning arguments. Expression ids are stripped so the same boundary seen in several queries (for example
inside a cached sub-plan) counts once. Each boundary is mapped to the code that causes it via SOURCES below.
Writes reports/stage_boundaries.json. These are the stage boundaries an architecture diagram should mark.

    .venv/bin/python scripts/extract_stage_boundaries.py --app local-1795819381859
"""
from __future__ import annotations

import argparse
import collections
import json
import re
import subprocess
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]

# Partitioning key (as printed in the plan) -> (code location, what it does). Checked against the source on Nov 28.
SOURCES = {
    "hashpartitioning(espn_game_id, play_id, 16)": ("spark_pipeline.py:212", "duplicate-play check: groupBy(game, play_id)"),
    "hashpartitioning(market_season, 16)": ("spark_pipeline.py:78, 108", "distinct market seasons (picks which price/trade files to read)"),
    "hashpartitioning(condition_id, price_ts, 16)": ("spark_pipeline.py:95-97", "price cleaning: conflicting-key groupBy, left-semi/anti joins, dropDuplicates"),
    "hashpartitioning(condition_id, price_ts, price, 16)": ("spark_pipeline.py:95", "countDistinct(price) per (market, minute)"),
    "hashpartitioning(espn_game_id, event_ts, 16)": ("joins.py:31", "state intervals: tie-break window over (game, event_ts)"),
    "hashpartitioning(espn_game_id, 16)": ("joins.py:32, 102; spark_pipeline.py:127", "per-game windows: next play, window carry-forward join, previous price"),
    "hashpartitioning(espn_game_id, condition_id, trades_coverage, minute_ts, 16)": ("spark_pipeline.py:113", "trade minutes: groupBy(game, market, minute)"),
    "hashpartitioning(espn_game_id, _minute, 16)": ("spark_pipeline.py:149", "gold features: join aligned prices to trade minutes"),
    "hashpartitioning(season, game_month, 8)": ("spark_pipeline.py:168", "gold write: repartition by (season, game_month) before partitionBy"),
    "SinglePartition": ("count() calls", "global count for validation; one-task final aggregate"),
    "HashedRelationBroadcastMode": ("spark_pipeline.py:80, 110, 122, 150, with_month", "broadcast of small tables (game-market map, game bounds, final scores)"),
}


def source(args: str):
    for key, value in SOURCES.items():
        if args.startswith(key):
            return value
    if args.startswith("hashpartitioning(condition_id, token_id, price_ts"):
        return ("spark_pipeline.py:158", "reference check: exceptAll over every output column (validation only)")
    return (None, None)


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--app", default="local-1795819381859", help="application id (pipeline_after run)")
    parser.add_argument("--events", default="data/spark-events")
    args = parser.parse_args()
    log = next((ROOT / args.events / f"eventlog_v2_{args.app}").glob("events_*"))
    text = subprocess.run(["zstd", "-dc", str(log)], capture_output=True, text=True, check=True).stdout \
        if log.suffix == ".zstd" else log.read_text()

    plans, descriptions = {}, {}
    for line in text.splitlines():
        e = json.loads(line)
        if e["Event"].endswith(("SQLExecutionStart", "SQLAdaptiveExecutionUpdate")):
            plans[e["executionId"]] = e["physicalPlanDescription"]
            descriptions.setdefault(e["executionId"], e.get("description", ""))

    node = re.compile(r"^\(\d+\) (BroadcastExchange|Exchange)\nInput \[\d+\]: \[.*?\]\nArguments: (.*?)$", re.M | re.S)
    seen = collections.defaultdict(set)
    for q, plan in plans.items():
        for m in node.finditer(plan):
            arguments = re.sub(r"#\d+L?", "", re.sub(r", \[plan_id=\d+\]", "", m.group(2)))
            arguments = re.sub(r"HashedRelationBroadcastMode\(.*", "HashedRelationBroadcastMode", arguments)
            seen[(m.group(1), arguments)].add(q)

    writes = sorted(q for q, d in descriptions.items() if d.startswith("parquet"))
    boundaries = []
    for (kind, arguments), queries in sorted(seen.items(), key=lambda kv: min(kv[1])):
        where, what = source(arguments)
        boundaries.append({"kind": kind, "partitioning": arguments.split(", ENSURE_REQUIREMENTS")[0]
                           .split(", REPARTITION_BY_NUM")[0][:200], "code": where, "purpose": what,
                           "in_queries": sorted(queries), "in_output_writes": sorted(set(queries) & set(writes))})
    result = {"app_id": args.app, "sql_queries": len(plans), "output_write_queries": writes,
              "shuffle_boundaries": sum(b["kind"] == "Exchange" for b in boundaries),
              "broadcast_boundaries": sum(b["kind"] == "BroadcastExchange" for b in boundaries),
              "boundaries": boundaries}
    (ROOT / "reports/stage_boundaries.json").write_text(json.dumps(result, indent=2))
    for b in boundaries:
        print(f"{b['kind']:17s} {b['partitioning'][:70]:70s} {b['code'] or '?'}")


if __name__ == "__main__":
    main()
