"""Upload the bronze (raw, unmodified) and silver inputs to MinIO through Spark's S3A client.

    docker compose up -d minio minio-init
    python scripts/sync_to_minio.py

Layout in the bucket:
  s3a://nba-lake/bronze/polymarket/data/...   raw Polymarket Parquet (byte-for-byte copies)
  s3a://nba-lake/bronze/espn/...              cached ESPN JSON (gzip)
  s3a://nba-lake/silver/...                   normalized ESPN games/plays + reviewed game mapping
Bronze objects that already exist with the same size are skipped, so the sync is resumable;
silver objects are always re-uploaded because build_silver.py rewrites them.
"""
from __future__ import annotations

import argparse
import json
import time

from lake import ROOT, Storage, lake_root, make_spark

SOURCES = {  # bucket prefix -> local directory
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
                # Bronze files are immutable, so an equal-size object is the same file. Silver is
                # rebuilt in place and is small, so it is always re-uploaded.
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
