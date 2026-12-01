"""Turn reports/benchmark/results_<workload>.json into a figure and markdown tables.

    python scripts/plot_benchmark.py
"""
from __future__ import annotations

import json
from pathlib import Path
import statistics

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.ticker import FuncFormatter, LogLocator, NullFormatter

ROOT = Path(__file__).resolve().parents[1]
BENCH = ROOT / "reports/benchmark"
COLORS = {"range_smj": "#7a8ca3", "range_broadcast": "#b5403a", "bucketed": "#2b6cb0", "window": "#d9822b"}
LABELS = {"range_smj": "range (sort-merge)", "range_broadcast": "range (broadcast)",
          "bucketed": "time-bucketed", "window": "window carry-forward"}


def table(results: dict) -> str:
    runs = results["runs"]
    lines = ["| Scale | Left rows | Variant | Median wall (s) | Min–max (s) | Shuffle write (MB) | Spill (MB) | Slowest stage task p50 / max (ms) |",
             "|---|---:|---|---:|---:|---:|---:|---:|"]
    for scale in sorted({r["scale"] for r in runs}):
        rows = results["inputs"][str(scale)]["prices"]
        for variant in LABELS:
            rs = [r for r in runs if r["scale"] == scale and r["variant"] == variant]
            if not rs:
                continue
            walls = [r["wall_seconds"] for r in rs]
            last = rs[-1]
            lines.append(f"| {scale}× | {rows:,} | {LABELS[variant]} | {statistics.median(walls):.2f} | "
                         f"{min(walls):.2f}–{max(walls):.2f} | {last['shuffle_write_bytes'] / 1e6:,.0f} | "
                         f"{(last['memory_spill_bytes'] + last['disk_spill_bytes']) / 1e6:,.0f} | "
                         f"{last['slowest_stage_task_ms']['p50_ms']:,.0f} / {last['slowest_stage_task_ms']['max_ms']:,.0f} |")
    for f in results.get("failures", []):
        lines.append(f"| {f['scale']}× | {results['inputs'][str(f['scale'])]['prices']:,} | {LABELS[f['variant']]} | "
                     f"{f.get('label', 'failed: out of memory')} | — | — | — | — |")
    return "\n".join(lines)


def main():
    workloads = [w for w in ("prices", "trades") if (BENCH / f"results_{w}.json").exists()]
    fig, axes = plt.subplots(1, len(workloads), figsize=(4.4 * len(workloads), 3.8), squeeze=False)
    out = []
    for ax, workload in zip(axes[0], workloads):
        results = json.loads((BENCH / f"results_{workload}.json").read_text())
        scales = sorted({r["scale"] for r in results["runs"]})
        for variant in LABELS:
            med = [statistics.median([r["wall_seconds"] for r in results["runs"]
                                      if r["scale"] == s and r["variant"] == variant] or [float("nan")]) for s in scales]
            ax.plot(scales, med, marker="o", color=COLORS[variant], label=LABELS[variant], lw=1.6)
            for f in results.get("failures", []):
                if f["variant"] == variant:  # a run that never finished: mark it at the top of the axis
                    ax.plot([f["scale"]], [ax.get_ylim()[1]], marker="X", ms=9, color=COLORS[variant], clip_on=False)
                    ax.annotate(f.get("label", "failed:\nout of memory").replace(" (", "\n("), (f["scale"], ax.get_ylim()[1]), xytext=(-6, -4),
                                textcoords="offset points", ha="right", va="top", fontsize=7, color=COLORS[variant])
        ax.set_xticks(scales, [f"{s}×\n{results['inputs'][str(s)]['prices'] / 1e6:.2f} M rows" for s in scales])
        ax.set_yscale("log")
        ax.yaxis.set_major_locator(LogLocator(subs=(1, 2, 5)))
        ax.yaxis.set_major_formatter(FuncFormatter(lambda v, _: f"{v:g}"))
        ax.yaxis.set_minor_formatter(NullFormatter())
        ax.set_ylabel("Median wall time (s, log scale)")
        ax.set_title(f"As-of join: {workload}", loc="left", fontsize=10)
        ax.spines[["top", "right"]].set_visible(False)
        ax.grid(axis="y", alpha=0.3)
        out.append(f"### Workload: {workload}\n\n{table(results)}\n")
    handles, labels = axes[0][0].get_legend_handles_labels()
    fig.legend(handles, labels, frameon=False, fontsize=8, loc="lower center", ncol=len(labels))
    fig.tight_layout(rect=(0, 0.08, 1, 1))
    fig.savefig(BENCH / "join_scaling.png", dpi=140)
    (BENCH / "tables.md").write_text("\n".join(out))
    print("\n".join(out))


if __name__ == "__main__":
    main()
