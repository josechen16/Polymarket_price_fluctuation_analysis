"""Shuffle-partition count x adaptive query execution (AQE) for the as-of join. Lectures 10, 13, 14.

    python scripts/bench_shuffle_aqe.py --reps 3

Workload: the 4x trades benchmark input (12.1 M trades x 4.4 M state intervals, from
data/lake/bench_inputs, built by benchmark_joins.py), on local[8], i.e. 8 cores.
Grid: spark.sql.shuffle.partitions in {8 (= cores), 24 (~3x cores, the lecture's rule of thumb),
200 (Spark's default)} x AQE {off, on} x join plan {window (pipeline default), range_smj}.
Automatic broadcast stays disabled, as in the main benchmark.

For every run: wall time of a full write to the noop sink, plus stage metrics from the Spark REST API
(tasks, shuffle bytes, spill, task-duration p50/p95/max of the slowest stage). For the first rep of
each configuration, the plan that actually ran (post-AQE, from the REST SQL endpoint) is saved to
reports/benchmark/aqe/, so we can see what AQE changed: coalesced shuffle partitions, skew splits,
join-strategy switches. Results go to reports/benchmark/shuffle_aqe.json.
"""
from __future__ import annotations

import argparse
import json
import re
import statistics
import time

from benchmark_joins import BENCH, OUT, build, checksum, rest, stage_metrics
from lake import make_spark, require

PARTITIONS = [8, 24, 200]
PLANS = ["window", "range_smj"]


def final_plan(base, app, group):
    """The physical plan of the last SQL execution in this job group, as the SQL tab shows it."""
    jobs = {j["jobId"] for j in rest(f"{base}/api/v1/applications/{app}/jobs") if j.get("jobGroup") == group}
    executions = rest(f"{base}/api/v1/applications/{app}/sql?details=true&planDescription=true&offset=0&length=100000")
    mine = [e for e in executions if jobs & set(e.get("successJobIds", []) + e.get("runningJobIds", []) + e.get("failedJobIds", []))]
    require(mine, f"no SQL execution found for job group {group}")
    return max(mine, key=lambda e: e["id"])["planDescription"]


def plan_facts(plan: str) -> dict:
    """Facts from the formatted plan the REST SQL endpoint returns ("== Final Plan ==" when AQE ran)."""
    final = plan.split("== Initial Plan ==")[0]
    args = re.findall(r"^\((\d+)\) (\w+).*?\nArguments: ([^\n]*)", plan, re.MULTILINE | re.DOTALL)
    final_ids = set(re.findall(r"\((\d+)\)", final))
    reads = [a for i, name, a in args if name == "AQEShuffleRead" and i in final_ids]
    return {"aqe_final_plan": "== Final Plan ==" in plan,
            "exchanges_in_final_plan": len(re.findall(r"\bExchange \(\d+\)", final)),
            "coalesced_shuffle_reads": sum("coalesced" in a for a in reads),
            "skew_split_reads": sum("skew" in a for a in reads),
            "join_operators": sorted(set(re.findall(r"(SortMergeJoin|BroadcastHashJoin|ShuffledHashJoin)", final)))}


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--reps", type=int, default=3)
    parser.add_argument("--scale", type=int, default=4)
    args = parser.parse_args()
    require((BENCH / "trades" / f"x{args.scale}" / "_READY").exists(), "run benchmark_joins.py --workload trades first")
    plan_dir = OUT / "aqe"
    plan_dir.mkdir(parents=True, exist_ok=True)
    spark = make_spark("nba-shuffle-aqe", "local[8]", 24, ui=True,
                       extra={"spark.sql.autoBroadcastJoinThreshold": "-1", "spark.ui.port": "4051"})
    sc = spark.sparkContext
    base, app = sc.uiWebUrl.rstrip("/"), sc.applicationId
    configs = [(p, aqe, plan) for p in PARTITIONS for aqe in (False, True) for plan in PLANS]
    results = {"config": {"workload": "trades", "scale": args.scale, "master": "local[8]", "reps": args.reps,
                          "timed_action": "write.format('noop')", "auto_broadcast": "disabled",
                          "inputs": "data/lake/bench_inputs (built before the Nov 19 play-clock fix)"},
               "correctness": {}, "runs": [], "plans": {}}
    try:
        def configure(p, aqe):
            spark.conf.set("spark.sql.shuffle.partitions", str(p))
            spark.conf.set("spark.sql.adaptive.enabled", str(aqe).lower())

        # Correctness first: every configuration must give the same rows.
        reference = None
        for p, aqe, plan in configs:
            configure(p, aqe)
            got = checksum(build(spark, plan, args.scale, 60, "trades"))
            reference = reference or got
            require(got == reference, f"p={p} aqe={aqe} {plan} differs: {got} vs {reference}")
            results["correctness"][f"p{p}/aqe_{'on' if aqe else 'off'}/{plan}"] = got
        print("all configurations identical:", reference, flush=True)

        for rep in range(args.reps + 1):              # rep 0 warms up and is not reported
            for p, aqe, plan in configs:
                configure(p, aqe)
                name = f"p{p}-aqe_{'on' if aqe else 'off'}-{plan}"
                group = f"{name}-{rep}"
                sc.setJobGroup(group, group)
                t0 = time.perf_counter()
                build(spark, plan, args.scale, 60, "trades").write.format("noop").mode("overwrite").save()
                wall = time.perf_counter() - t0
                sc.setJobGroup("idle", "idle")
                if rep == 0:
                    continue
                metrics = stage_metrics(base, app, group)
                results["runs"].append({"shuffle_partitions": p, "aqe": aqe, "plan": plan, "rep": rep,
                                        "wall_seconds": round(wall, 3), **metrics})
                if rep == 1:
                    text = final_plan(base, app, group)
                    (plan_dir / f"plan_{name}.txt").write_text(text)
                    results["plans"][name] = plan_facts(text)
                print(f"{name:24s} rep{rep} {wall:6.2f}s tasks={metrics['tasks']:5d} "
                      f"shuffle_w={metrics['shuffle_write_bytes']/1e6:7.1f}MB spill={metrics['disk_spill_bytes']/1e6:6.1f}MB "
                      f"p50/max={metrics['slowest_stage_task_ms']['p50_ms']:.0f}/{metrics['slowest_stage_task_ms']['max_ms']:.0f}ms",
                      flush=True)
        summary = {}
        for r in results["runs"]:
            key = f"p{r['shuffle_partitions']}/aqe_{'on' if r['aqe'] else 'off'}/{r['plan']}"
            summary.setdefault(key, []).append(r)
        results["summary"] = {k: {"median_s": statistics.median(x["wall_seconds"] for x in v),
                                  "min_s": min(x["wall_seconds"] for x in v), "max_s": max(x["wall_seconds"] for x in v),
                                  "tasks": statistics.median(x["tasks"] for x in v),
                                  "disk_spill_mb": round(max(x["disk_spill_bytes"] for x in v) / 1e6, 1),
                                  "shuffle_write_mb": round(statistics.median(x["shuffle_write_bytes"] for x in v) / 1e6, 1)}
                              for k, v in summary.items()}
        (OUT / "shuffle_aqe.json").write_text(json.dumps(results, indent=2))
        print(json.dumps({"summary": results["summary"], "plans": results["plans"]}, indent=2))
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
