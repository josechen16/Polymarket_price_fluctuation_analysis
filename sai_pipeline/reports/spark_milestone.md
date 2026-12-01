# Verified one-game Spark pipeline

Completed November 10, 2026. This is the immediate implementation milestone: a real Apache Spark job reproducing the previously audited one-game join.

## Result

- Runtime: PySpark 4.0.1, Java 17, Python 3.13.5, `local[2]`, UTC session timezone, four configured shuffle partitions.
- Inputs: the original 2024–25 price Parquet file, market metadata, the reviewed game mapping, and normalized ESPN play CSV. The job selects 1,714 observations for the market, of which 1,680 have minute fidelity; 487 normalized plays define the recorded game window.
- Output: **148 in-game price rows**, matching the independent DuckDB reference **exactly across all 15 columns**, including both timestamps, price values, outcome orientation, selected play, scores, and state age.
- Reference comparison: zero missing rows and zero extra or changed rows, using bidirectional Spark `exceptAll`, with no numeric tolerance. This compares duplicate multiplicities as well as values.
- Parquet round trip: exact equality with the reference after reading the written result back into Spark.
- Boundary checks: equal-timestamp sequence ties, exact interval boundaries, absent predecessors, cross-game isolation, retained long gaps, and home-first token orientation all passed.

The full validation run took 14.484 seconds, including startup, self-tests, validation, and output writes, before final source/output hashing and manifest creation. This is one local correctness run, not a representative benchmark, scaling result, or speedup measurement.

## Files

The script is `scripts/spark_one_game.py`. Pinned dependencies are in `requirements-spark.txt`. The verified run is in `data/processed/spark/runs/baseline-verified/`:

| File | Purpose |
|---|---|
| `aligned.csv` | Sorted, readable result with explicitly formatted UTC timestamps |
| `aligned.parquet/` | Spark-produced Parquet result, with microsecond timestamps |
| `validation.json` | Exact comparison results, input counts, configuration, self-test outcomes and timing scope |
| `physical_plan.txt` | Spark logical and physical plans, including broadcast hash join and pushed condition filter |
| `manifest.committed.json` | Run ID, mapping, input hashes, output hashes and row count |

Use the project README for installation and execution commands. The environment has already been installed in the workspace's `work/venv/`. No Docker or MinIO service is needed for this milestone. Spark requires local Python/Java socket communication; the sandboxed attempt could not bind a socket, so the verified run used the authorized execution environment with loopback binding and the Spark UI disabled.

## Join and data handling

The job reads the publisher's nanosecond Parquet timestamps as integer nanoseconds using Spark's documented-in-source compatibility setting. It checks that selected values are divisible by 1,000 before converting with integer division and `timestamp_micros`. This avoids floating-point epoch conversion and fails rather than silently discarding precision.

Quoted CSV fields in these inputs can contain newlines. The reader uses multiline mode, doubled-quote escaping, explicit column types, and fail-fast parsing. The raw files and audited reference are preserved.

For each condition and event timestamp, the highest sequence number defines the state. Spark's `lead` window creates nonoverlapping `[event_ts, next_event_ts)` intervals. Prices are limited to the first-through-last recorded play, inclusive, and joined on condition ID and those intervals. A price exactly at a new event belongs to the new state. No future play can supply state to an earlier price. Breaks remain present with their state age; they are not interpreted as active-play observations automatically.

The reviewed first outcome is Timberwolves. Therefore `home_price_proxy = 1 - price` represents the Lakers proxy; this remains distinct from an independently observed Lakers quote. The script validates the mapping against market type, event ID, scheduled tipoff, outcome order and first token before processing.

All transformations use Spark SQL/DataFrame operations. The script does not run DuckDB, substitute the reference as its result, use a Python UDF, or convert the source price file into another format before reading it. It collects only the tiny demonstration export and small validation summaries on the driver. The reference CSV is used only to check the computed output.

## Publication behavior and scope

Outputs are written into a newly created run directory, verified, and hashed before a committed manifest is exposed by an atomic local filesystem link. Existing run directories are not overwritten. A directory without `manifest.committed.json` is incomplete and must not be consumed as committed output. There is no mutable latest-version pointer.

This is a local filesystem implementation of the planned publication pattern. It is not a claim of multi-object MinIO transactions, crash-durability guarantees, a consumer access-control boundary, replicated consistency, or partition availability. Interrupted-publication and recovery experiments are still pending. The earlier PACELC addendum remains a record of the proposed distributed design.

## Remaining work

1. Collect and validate additional game summaries, replacing the explicitly single-game mapping with a reviewed multi-game resolver.
2. Add MinIO storage and enforce manifest-based reads in the consuming analysis code.
3. Run interrupted-publication and recovery experiments, followed by replicated storage-partition tests if suitable infrastructure is available.
4. Benchmark the baseline and a time-bucketed join on a meaningful multi-game workload, first verifying equivalent outputs.

## Technical references

- [Apache Spark 4.0.1 installation](https://spark.apache.org/docs/4.0.1/api/python/getting_started/install.html).
- [Spark 4.0.1 Parquet documentation](https://spark.apache.org/docs/4.0.1/sql-data-sources-parquet.html).
- [Spark 4.0.1 configuration source](https://github.com/apache/spark/blob/v4.0.1/sql/catalyst/src/main/scala/org/apache/spark/sql/internal/SQLConf.scala), `LEGACY_PARQUET_NANOS_AS_LONG`.
