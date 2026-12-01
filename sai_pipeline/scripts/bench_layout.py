from __future__ import annotations

import argparse
from collections import defaultdict
from datetime import datetime, timezone
import json
import shutil
import statistics
import time

import pyarrow.parquet as pq
from pyspark.sql import functions as F

from benchmark_joins import rest
from lake import LOCAL_LAKE, ROOT, Storage, lake_root, local_uri, make_spark, require

SPACE = LOCAL_LAKE / "_layout_bench"
LAYOUTS = {"single_file": None, "season": ["season"], "season_month": ["season", "game_month"],
           "season_date": ["season", "game_date"]}
CODECS = ["snappy", "zstd", "lz4", "gzip", "none"]


def sql_execution(base, app, group):
    jobs = {j["jobId"] for j in rest(f"{base}/api/v1/applications/{app}/jobs") if j.get("jobGroup") == group}
    executions = rest(f"{base}/api/v1/applications/{app}/sql?details=true&planDescription=true&offset=0&length=100000")
    mine = [e for e in executions if jobs & set(e.get("successJobIds", []))]
    require(mine, f"no SQL execution for {group}")
    return max(mine, key=lambda e: e["id"])


def scan_metrics(execution) -> dict:
    out = defaultdict(int)
    for node in execution.get("nodes", []):
        if node["nodeName"].startswith("Scan"):
            for m in node.get("metrics", []):
                if m["name"] in {"number of files read", "number of partitions read"}:
                    out[m["name"].replace(" ", "_")] += int(str(m["value"]).replace(",", "").split()[0])
    return dict(out)


def files_and_bytes(path):
    files = [p for p in path.rglob("*.parquet")]
    return len(files), sum(p.stat().st_size for p in files)


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--reps", type=int, default=5)
    parser.add_argument("--parts", nargs="+", default=["layout", "codec", "encoding"], choices=["layout", "codec", "encoding"],
                        help="run a subset; results are merged into an existing reports/layout_benchmark.json")
    args = parser.parse_args()
    require(not SPACE.exists(), f"{SPACE} exists; delete it first")
    spark = make_spark("nba-layout-bench", "local[8]", 16, ui=True,
                       extra={"spark.ui.port": "4052",
                              "spark.sql.sources.partitionColumnTypeInference.enabled": "false"})
    sc = spark.sparkContext
    base, app = sc.uiWebUrl.rstrip("/"), sc.applicationId
    store = Storage(spark, lake_root("local"))
    run_id = store.latest_committed()
    manifest = store.manifest(run_id)
    out = ROOT / "reports/layout_benchmark.json"
    result = json.loads(out.read_text()) if out.exists() and set(args.parts) != {"layout", "codec", "encoding"} else {}
    result.update({"measured_at_utc": datetime.now(timezone.utc).isoformat(), "source_run": run_id, "reps": args.reps,
                   "note": "local SSD, reads served from the OS page cache after warm-up"})

    def read_manifest_table(table):
        keys = [store.uri(o["key"]) for o in manifest["objects"][table]]
        return spark.read.option("basePath", store.uri("runs", run_id, table)).parquet(*keys)

    def timed_query(name, build):
        times, metrics, plan = [], None, None
        for rep in range(args.reps + 1):
            group = f"{name}-{rep}"
            sc.setJobGroup(group, group)
            t0 = time.perf_counter()
            rows = build().collect()
            elapsed = time.perf_counter() - t0
            sc.setJobGroup("idle", "idle")
            if rep:
                times.append(elapsed)
            if rep == 1:
                execution = sql_execution(base, app, group)
                metrics, plan = scan_metrics(execution), execution["planDescription"]
        scan = next((line.strip() for line in plan.splitlines() if "FileScan" in line or "Scan parquet" in line), "")
        return {"median_s": round(statistics.median(times), 4), "min_s": round(min(times), 4), "rows": len(rows),
                **metrics, "partition_filters": "PartitionFilters: [" in plan and "PartitionFilters: []" not in plan,
                "pushed_filters": "PushedFilters: [" in plan and "PushedFilters: []" not in plan, "scan": scan[:400]}

    def column_sizes(path, rows):
        columns = defaultdict(lambda: {"compressed_bytes": 0, "uncompressed_bytes": 0, "encodings": set()})
        for f in path.glob("*.parquet"):
            meta = pq.ParquetFile(f).metadata
            for g in range(meta.num_row_groups):
                for c in range(meta.num_columns):
                    col = meta.row_group(g).column(c)
                    entry = columns[col.path_in_schema]
                    entry["compressed_bytes"] += col.total_compressed_size
                    entry["uncompressed_bytes"] += col.total_uncompressed_size
                    entry["encodings"] |= set(col.encodings)
        return {k: {**v, "encodings": sorted(v["encodings"]), "bytes_per_row": round(v["compressed_bytes"] / rows, 3)}
                for k, v in sorted(columns.items(), key=lambda kv: -kv[1]["compressed_bytes"])}

    def part_layout():
        result["layouts"] = {}
        gold = read_manifest_table("gold_minute_features").cache()
        total = gold.count()
        game = gold.select("espn_game_id").where("season = '2024-25'").orderBy("espn_game_id").first()[0]
        clean = "gap_seconds BETWEEN 50 AND 70 AND NOT is_break AND abs_change IS NOT NULL"
        volatility = lambda d: d.where(clean).groupBy("is_close", "is_late").agg(F.avg("abs_change"), F.count("*"))
        march = "game_month = '202503' AND game_date BETWEEN '20250301' AND '20250331'"
        for layout, cols in LAYOUTS.items():
            path = SPACE / layout
            t0 = time.perf_counter()
            if cols is None:
                gold.coalesce(1).write.parquet(local_uri(path))
            else:
                gold.repartition(*cols).write.partitionBy(*cols).parquet(local_uri(path))
            write_s = time.perf_counter() - t0
            files, size = files_and_bytes(path)
            df = lambda: spark.read.parquet(local_uri(path))
            entry = {"files": files, "bytes": size, "avg_file_kb": round(size / files / 1024, 1), "write_s": round(write_s, 2),
                     "full_scan": timed_query(f"{layout}-full", lambda: volatility(df())),
                     "one_month": timed_query(f"{layout}-month", lambda: volatility(df().where(march))),
                     "one_game": timed_query(f"{layout}-game", lambda: df().where(F.col("espn_game_id") == game))}
            require(entry["full_scan"]["rows"] == 4, f"{layout}: unexpected full-scan result")
            result["layouts"][layout] = entry
            print(layout, entry["files"], "files", {q: entry[q]["median_s"] for q in ("full_scan", "one_month", "one_game")},
                  flush=True)
        result["gold_rows"], result["one_game_id"] = total, game
        gold.unpersist()

    def part_codec():
        result["codecs"] = {}
        prices = read_manifest_table("silver_market_prices").repartition(8).cache()
        n_prices = prices.count()
        for codec, dictionary in [(c, True) for c in CODECS] + [("snappy", False)]:
            name = codec if dictionary else f"{codec}_no_dictionary"
            path = SPACE / "codec" / name
            writes = []
            for _ in range(2):
                shutil.rmtree(path, ignore_errors=True)
                t0 = time.perf_counter()
                (prices.write.option("compression", codec).option("parquet.enable.dictionary", str(dictionary).lower())
                 .parquet(local_uri(path)))
                writes.append(time.perf_counter() - t0)
            files, size = files_and_bytes(path)
            decode_all = lambda: spark.read.parquet(local_uri(path)).select(
                *[F.max(F.col(c)).alias(c) for c in prices.columns], F.count("*").alias("n"))
            scan = timed_query(f"codec-{name}", decode_all)
            result["codecs"][name] = {"bytes": size, "mb": round(size / 1e6, 2), "files": files,
                                      "write_s": round(min(writes), 2), "decode_all_columns": scan}
            print(name, result["codecs"][name]["mb"], "MB", scan["median_s"], "s", flush=True)
        result["silver_prices_rows"] = n_prices
        raw = result["codecs"]["none"]["bytes"]
        for entry in result["codecs"].values():
            entry["ratio_vs_uncompressed"] = round(raw / entry["bytes"], 2)
        result["snappy_columns"] = column_sizes(SPACE / "codec" / "snappy", n_prices)
        prices.unpersist()

    def part_encoding():
        result["encoding"] = {}
        prices = read_manifest_table("silver_market_prices").cache()
        n_prices = prices.count()
        orders = {"random": prices.repartition(8),
                  "sorted": prices.repartitionByRange(8, "condition_id", "price_ts").sortWithinPartitions("condition_id", "price_ts")}
        for order, df in orders.items():
            df = df.cache()
            df.count()
            for version in ("v1", "v2"):
                for codec in ("snappy", "zstd"):
                    name = f"{order}_{version}_{codec}"
                    path = SPACE / "encoding" / name
                    (df.write.option("compression", codec).option("parquet.writer.version",
                                                                   "PARQUET_2_0" if version == "v2" else "PARQUET_1_0")
                     .parquet(local_uri(path)))
                    files, size = files_and_bytes(path)
                    cols = column_sizes(path, n_prices)
                    result["encoding"][name] = {"mb": round(size / 1e6, 2), "files": files,
                                                "price_ts": cols["price_ts"], "condition_id": cols["condition_id"],
                                                "top_columns_mb": {k: round(v["compressed_bytes"] / 1e6, 2)
                                                                   for k, v in list(cols.items())[:6]}}
                    print(name, result["encoding"][name]["mb"], "MB  price_ts", cols["price_ts"]["bytes_per_row"], "B/row",
                          cols["price_ts"]["encodings"], flush=True)
            df.unpersist()
        result["encoding_rows"] = n_prices

    try:
        for part, fn in [("layout", part_layout), ("codec", part_codec), ("encoding", part_encoding)]:
            if part in args.parts:
                fn()
        out.write_text(json.dumps(result, indent=2, default=str))
    finally:
        spark.stop()
        if SPACE.name == "_layout_bench":
            shutil.rmtree(SPACE, ignore_errors=True)

if __name__ == "__main__":
    main()
