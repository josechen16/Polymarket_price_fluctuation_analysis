from __future__ import annotations

import argparse
import json
import statistics
import subprocess
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
LAKE = ROOT / "data/lake/coretest/runs"


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--cores", type=int, nargs="+", default=[2, 4, 8, 10])
    parser.add_argument("--reps", type=int, default=3)
    args = parser.parse_args()
    cpu = subprocess.run(["sysctl", "-n", "hw.perflevel0.physicalcpu", "hw.perflevel1.physicalcpu"],
                         capture_output=True, text=True).stdout.split()
    runs = []
    for rep in range(args.reps):
        for n in args.cores:
            run_id = f"core{n:02d}-rep{rep}-{time.strftime('%Y%m%dT%H%M%S')}"
            started = time.perf_counter()
            proc = subprocess.run([sys.executable, str(ROOT / "scripts/spark_pipeline.py"), "--master", f"local[{n}]",
                                   "--lake-subdir", "coretest", "--run-id", run_id],
                                  capture_output=True, text=True, cwd=ROOT)
            wall = time.perf_counter() - started
            if proc.returncode != 0:
                runs.append({"cores": n, "rep": rep, "run_id": run_id, "failed": proc.stderr[-2000:]})
                print(f"local[{n}] rep {rep}: FAILED", flush=True)
                continue
            m = json.loads((LAKE / run_id / "_manifest.json").read_text())
            runs.append({"cores": n, "rep": rep, "run_id": run_id, "process_wall_s": round(wall, 2),
                         "pipeline_s": m["elapsed_seconds"], "steps_s": m["timings_seconds"],
                         "aligned_rows": m["counts"]["aligned_rows"]})
            print(f"local[{n}] rep {rep}: {m['elapsed_seconds']:.1f} s", flush=True)
    ok = [r for r in runs if "failed" not in r]
    summary = {}
    for n in args.cores:
        times = [r["pipeline_s"] for r in ok if r["cores"] == n]
        if times:
            summary[f"local[{n}]"] = {"median_s": statistics.median(times), "min_s": min(times), "max_s": max(times),
                                      "n": len(times)}
    base = summary.get(f"local[{args.cores[0]}]", {}).get("median_s")
    for v in summary.values():
        v["speedup_vs_first"] = round(base / v["median_s"], 2) if base else None
    result = {"performance_cores": cpu[0] if cpu else None, "efficiency_cores": cpu[1] if len(cpu) > 1 else None,
              "shuffle_partitions": 16, "driver_memory": "6g", "summary": summary, "runs": runs,
              "identical_output": len({r["aligned_rows"] for r in ok}) == 1}
    (ROOT / "reports/core_scaling.json").write_text(json.dumps(result, indent=2))
    print(json.dumps(summary, indent=2))


if __name__ == "__main__":
    main()
