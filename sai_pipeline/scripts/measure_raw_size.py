"""How big is the raw data once it is read, not as compressed bytes on disk?

The course floor is raw data >= 10% of the machine's memory. On disk the Polymarket files are compressed Parquet,
so this measures three sizes for every raw Parquet file:
  on_disk       file bytes (what `du` shows)
  uncompressed  Parquet's own total_uncompressed_size over all column chunks (pages decompressed, still encoded)
  arrow         the decoded in-memory size (pyarrow Table.nbytes), read one row group at a time and summed,
                so the full table never has to fit in memory at once
plus one Spark number: 2024-25 prices cached as a DataFrame (Spark's compressed columnar cache), read from the
storage info that the Spark UI's Storage tab shows. Writes reports/raw_size.json.
"""
from __future__ import annotations

import json
import os
import sys
from pathlib import Path

import pyarrow.parquet as pq

sys.path.insert(0, str(Path(__file__).resolve().parent))
from lake import ROOT, local_uri, make_spark  # noqa: E402

RAW = ROOT / "data/raw/polymarket/data"


def measure(path: Path) -> dict:
    f = pq.ParquetFile(path)
    meta = f.metadata
    uncompressed = sum(meta.row_group(g).column(c).total_uncompressed_size
                       for g in range(meta.num_row_groups) for c in range(meta.num_columns))
    arrow = sum(f.read_row_group(g).nbytes for g in range(meta.num_row_groups))
    return {"rows": meta.num_rows, "on_disk": path.stat().st_size, "uncompressed": uncompressed, "arrow": arrow}


def main():
    files = {str(p.relative_to(RAW)): measure(p) for p in sorted(RAW.rglob("*.parquet"))}
    total = {k: sum(v[k] for v in files.values()) for k in ("rows", "on_disk", "uncompressed", "arrow")}
    espn = sum(p.stat().st_size for p in (ROOT / "data/raw/espn").rglob("*") if p.is_file())
    ram = os.sysconf("SC_PAGE_SIZE") * os.sysconf("SC_PHYS_PAGES")

    spark = make_spark("raw-size", master="local[8]")
    prices = spark.read.parquet(local_uri(RAW / "prices/prices-2024-25.parquet")).cache()
    rows = prices.count()
    info = [i for i in spark.sparkContext._jsc.sc().getRDDStorageInfo()]
    cached = {"rows": rows, "mem_bytes": sum(i.memSize() for i in info), "disk_bytes": sum(i.diskSize() for i in info),
              "on_disk": files["prices/prices-2024-25.parquet"]["on_disk"]}
    spark.stop()

    gib = 2 ** 30
    result = {
        "ram_bytes": ram, "polymarket_files": files, "polymarket_total": total, "espn_raw_on_disk": espn,
        "spark_cache_prices_2024_25": cached,
        "share_of_ram": {k: round((total[k] + espn) / ram, 3) for k in ("on_disk", "uncompressed", "arrow")},
        "note": "ESPN raw is gzipped JSON, counted at its on-disk size in every share. Spark cache uses its default "
                "compressed in-memory columnar format.",
    }
    (ROOT / "reports/raw_size.json").write_text(json.dumps(result, indent=2))
    print(f"RAM {ram / gib:.1f} GiB; Polymarket {total['rows']:,} rows")
    for k in ("on_disk", "uncompressed", "arrow"):
        print(f"  {k:13s} {(total[k] + espn) / gib:6.2f} GiB  = {result['share_of_ram'][k]:.0%} of RAM")
    print(f"  Spark cache of 2024-25 prices: {(cached['mem_bytes'] + cached['disk_bytes']) / gib:.2f} GiB "
          f"vs {cached['on_disk'] / gib:.2f} GiB on disk")


if __name__ == "__main__":
    main()
