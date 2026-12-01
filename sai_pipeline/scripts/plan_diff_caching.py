from __future__ import annotations

import json
import subprocess
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
EVENTS = ROOT / "data/spark-events"
OUT = ROOT / "reports/caching_plan_diff.json"


def read_log(app_id: str) -> list[dict]:
    log = next((EVENTS / f"eventlog_v2_{app_id}").glob("events_*"))
    text = subprocess.run(["zstd", "-dc", str(log)], capture_output=True, text=True, check=True).stdout \
        if log.suffix == ".zstd" else log.read_text()
    return [json.loads(line) for line in text.splitlines() if line.strip()]


def summarize(app_id: str) -> dict:
    queries = cached = stages = 0
    input_bytes = shuffle_write = 0
    for e in read_log(app_id):
        kind = e["Event"]
        if kind.endswith("SparkListenerSQLExecutionStart"):
            queries += 1
            tree = e.get("physicalPlanDescription", "").split("\n\n\n")[0]
            cached += "InMemoryTableScan" in tree
        elif kind == "SparkListenerStageCompleted":
            stages += 1
            acc = {a["Name"]: a.get("Value", 0) for a in e["Stage Info"]["Accumulables"]}
            input_bytes += int(acc.get("internal.metrics.input.bytesRead", 0))
            shuffle_write += int(acc.get("internal.metrics.shuffle.write.bytesWritten", 0))
    return {"app_id": app_id, "sql_queries": queries, "queries_reading_cache": cached, "stages": stages,
            "input_gb": round(input_bytes / 1e9, 2), "shuffle_write_gb": round(shuffle_write / 1e9, 2)}


def main():
    index = json.loads((ROOT / "reports/figures/spark_ui/index.json").read_text())
    result = {label: summarize(index[label]["app_id"]) for label in ("pipeline_no_cache", "pipeline_after")}
    OUT.write_text(json.dumps(result, indent=2) + "\n")
    print(json.dumps(result, indent=2))


if __name__ == "__main__":
    main()
