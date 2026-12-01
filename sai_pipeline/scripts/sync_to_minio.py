from __future__ import annotations

import argparse
import json
import time

from lake import ROOT, Storage, lake_root, make_spark

SOURCES = {
    "bronze/polymarket/data": ROOT / "data/raw/polymarket/data",
    "bronze/espn": ROOT / "data/raw/espn",
    "silver": ROOT / "data/lake/silver",
}


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--skip-espn-raw", action="store_true", help="skip the ~1,300 small ESPN JSON files")
    args = parser.parse_args()
    spark = make_spark("nba-sync", "local[4]", 4, "minio")
    store = Storage(spark, lake_root("minio"))
    started, uploaded, skipped, size = time.perf_counter(), 0, 0, 0
    try:
        for prefix, local in SOURCES.items():
            if args.skip_espn_raw and prefix == "bronze/espn":
                continue
            for path in sorted(p for p in local.rglob("*") if p.is_file() and not p.name.startswith(".")):
                key = f"{prefix}/{path.relative_to(local).as_posix()}"
                target = store._Path(store.uri(key))
                if (prefix.startswith("bronze/") and store.fs.exists(target)
                        and store.fs.getFileStatus(target).getLen() == path.stat().st_size):
                    skipped += 1
                    continue
                store.put_file(path, key)
                uploaded += 1
                size += path.stat().st_size
        print(json.dumps({"uploaded_files": uploaded, "skipped_existing": skipped, "uploaded_bytes": size,
                          "seconds": round(time.perf_counter() - started, 1), "bucket": store.root}, indent=2))
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
