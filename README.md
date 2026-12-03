# NBA Polymarket Analytics with Apache Spark

Big Data Systems final project, Johns Hopkins University.
I Chuan Chen and Sai Dinesh Devineni.

We join two seasons of Polymarket NBA moneyline prices and trades
(2024-25 and 2025-26) to ESPN play-by-play data in a Spark data lake and ask:

- Q1: does a scoring run move the price beyond what the score change explains?
- Q2: is the price more volatile in close games late in the game?
- Q3: how long does a score's effect on the price last?

## Repository structure

| Path | Contents |
|---|---|
| `sai_pipeline/` | Spark pipeline and data lake, Q2, join benchmark and systems experiments |
| `sai_pipeline/reports/` | Results and evidence written by the scripts in `sai_pipeline/scripts/` |
| `scripts/26_final_shared_lake_analysis.py` | Final Q1 and Q3 analysis on the shared lake |
| `results/full_season/final_shared_lake/` | Final Q1 and Q3 results |
| `scripts/10_…` to `scripts/25_…` | Earlier independent pipeline, kept as a cross-check |
| `results/full_season/q1_momentum_clean/`, `results/full_season/q3_minute_lag/` | Cross-check results from that pipeline |
| `reports/final_report.md` | Q1 and Q3 working notes |

Raw data and the lake are not in Git; the steps below download and rebuild them.

## Requirements

- Python 3.12 and Java 17 or newer (Spark 4.0 needs Java 17+).
- About 10 GB of free disk and 16 GB of RAM for the full pipeline.
- Docker, only for the MinIO and network-partition runs.

## How to run

### 1. Set up (from `sai_pipeline/`)

    cd sai_pipeline
    python3 -m venv .venv
    .venv/bin/pip install -r requirements-spark.txt

### 2. Download the data

    .venv/bin/python scripts/download_data.py
    .venv/bin/python scripts/collect_espn.py --start 2024-10-22 --end 2025-06-23
    .venv/bin/python scripts/collect_espn.py --start 2025-10-21 --end 2026-06-21

`download_data.py` fetches the Polymarket dataset from Hugging Face at the revision
pinned in `data/download_manifest.json` and records SHA-256 checksums. `collect_espn.py` caches ESPN scoreboards
and game summaries under `data/raw/espn/`.

ESPN has since published play-by-play for four games that were missing when we built the lake
(401869402, 401871334, 401871337, 401873343). A fresh download therefore maps 2,629 games instead
of 2,625. To reproduce the report's numbers exactly, delete those four files from
`data/raw/espn/summaries/` before step 3:

    rm data/raw/espn/summaries/{401869402,401871334,401871337,401873343}.json.gz

### 3. Build the lake

    .venv/bin/python scripts/build_silver.py
    .venv/bin/python scripts/test_joins.py
    .venv/bin/python scripts/audit_data.py
    .venv/bin/python scripts/spark_pipeline.py

`build_silver.py` matches games to markets and writes the silver tables, including
`data/lake/silver/game_market_map.parquet`. `test_joins.py` checks that every join
plan gives the same rows. `audit_data.py` checks the raw files with DuckDB and writes a
one-game reference table, `data/processed/sample_prices_with_game_state.csv` (also committed);
`spark_pipeline.py` must reproduce that game exactly or it stops. `spark_pipeline.py` writes the gold tables to
`data/lake/runs/<run_id>/` and commits a manifest last, so a run is either complete or
not visible. It prints the run id. Add `--ui` to keep the Spark UI at http://localhost:4040.

### 4. Q2: volatility (from `sai_pipeline/`)

    .venv/bin/python scripts/analyze_volatility.py
    .venv/bin/python scripts/regress_volatility.py

Both read the latest committed run (or `--run-id <run_id>`) and write to
`sai_pipeline/reports/volatility/`.

### 5. Q1 and Q3 (from the repository root)

Script 26 reads the two shared lake tables from `data/processed/shared_lake/` and the
ESPN play-by-play JSON from `data/raw/nba/full_season/games/`. Link the lake tables
from step 3, fetch the ESPN files, then run it:

    cd ..
    python3 -m venv .venv && .venv/bin/pip install -r sai_pipeline/requirements-spark.txt
    RUN=20261128T223758Z-f8077f
    mkdir -p data/processed/shared_lake
    ln -s "$PWD/sai_pipeline/data/lake/silver/game_market_map.parquet" data/processed/shared_lake/game_market_map.parquet
    ln -s "$PWD/sai_pipeline/data/lake/runs/$RUN/gold_minute_features" data/processed/shared_lake/gold_minute_features.parquet
    .venv/bin/python scripts/12_fetch_full_season_espn.py
    .venv/bin/python scripts/26_final_shared_lake_analysis.py

Set `RUN` to the run id from step 3. Script 12 downloads about 2,600 ESPN games and takes
about 35 minutes. Results go to `results/full_season/final_shared_lake/`.

### 6. Join benchmark (Phase 3, from `sai_pipeline/`)

    .venv/bin/python scripts/benchmark_joins.py --workload trades --scales 1 4 8 --reps 3
    .venv/bin/python scripts/plot_benchmark.py

This times the four join plans (broadcast, sort-merge, time-bucketed, window) on 1×, 4×
and 8× copies of the input and saves each physical plan. The final run's results are
`reports/benchmark/results_final_*.json`, `tables_final.md` and `join_scaling_final.png`;
`scripts/rerun_final.sh` is the exact sequence that produced them.
`reports/benchmark_report.md` explains every run. The full run takes over an hour; for a
quick check (about 5 minutes) that does not overwrite the saved results:

    .venv/bin/python scripts/benchmark_joins.py --workload trades --scales 1 --reps 1 --results-name smoke

### 7. Systems experiments (from `sai_pipeline/`)

| Script | Writes | Measures |
|---|---|---|
| `bench_caching.py` | `reports/caching_benchmark.json` | Pipeline time with and without caching |
| `plan_diff_caching.py` | `reports/caching_plan_diff.json` | Cached against uncached plans, from the event logs |
| `bench_layout.py` | `reports/layout_benchmark.json` | File format, compression and partitioning |
| `bench_shuffle_aqe.py` | `reports/benchmark/shuffle_aqe.json` | Shuffle partitions and AQE |
| `measure_core_scaling.py` | `reports/core_scaling.json` | Pipeline time on 2, 4, 8 and 10 cores |
| `extract_stage_boundaries.py` | `reports/stage_boundaries.json` | Shuffle boundaries of a recorded run |
| `test_publication.py`, `measure_publication.py` | `reports/publication_*.json` | Atomic publication and its latency |
| `test_commit_race.py` | `reports/commit_race.json` | Concurrent writers against the commit |
| `test_partition.py` | `reports/partition_test.json` | Network partition on a two-node MinIO (`docker-compose.distributed.yml`) |
| `stream_replay.py` | `reports/stream_replay.json` | Replaying one week of the lake as a stream with late files |
| `data_funnel.py`, `audit_data.py`, `measure_raw_size.py` | `reports/data_funnel.*`, `reports/data_audit.json`, `reports/raw_size.json` | Row counts and data checks |
| `draw_architecture.py` | `reports/figures/architecture.*` | Architecture diagram |

`reports/systems_experiments.md` gives the results of each one.

`data/spark-events/` holds the Spark event logs of the four runs in
`reports/figures/spark_ui/index.json` (local paths replaced by `<project>`), so
`plan_diff_caching.py` and `extract_stage_boundaries.py` reproduce their reports from a fresh clone.
`review_partner.py` compares the lake with the cross-check results in `results/full_season/`.

### 8. MinIO (optional, from `sai_pipeline/`)

    docker compose up -d minio minio-init
    .venv/bin/python scripts/sync_to_minio.py
    .venv/bin/python scripts/spark_pipeline.py --storage minio
    .venv/bin/python scripts/test_publication.py --storage minio
    .venv/bin/python scripts/compare_storage.py

The same code runs on MinIO through Hadoop's S3A connector. `compare_storage.py`
checks that both runs wrote identical tables (`reports/storage_comparison.json`).

### Optional: skip the rebuild with the committed snapshot

This is optional; steps 1–3 rebuild the same tables. The repository includes a small part of the lake
from the report's run (about 20 MB):

- `sai_pipeline/data/lake/silver/game_market_map.parquet`
- `sai_pipeline/data/lake/runs/20261128T223758Z-f8077f/` (`_manifest.json` and `gold_minute_features`)

With only step 1 done, step 4 (Q2) runs on it in seconds and reproduces `reports/volatility/` exactly.
Step 5 (Q1 and Q3) also runs on it as written, since `RUN` is already this run id, but still needs
script 12 for the ESPN files. The raw data is not included: GitHub refuses files over 100 MB, and
step 2 downloads the pinned version and checks its checksums.

If you later run step 3, `build_silver.py` rewrites `game_market_map.parquet` (Git may show it as
changed) and step 4 reads the newest run; add `--run-id 20261128T223758Z-f8077f` to read the snapshot.

## Live demo

After steps 1 to 3:

    cd sai_pipeline
    sh scripts/demo_live.sh

This runs the pipeline on one season with the Spark UI open at http://localhost:4040.
Press Enter to stop it.

## Committed runs

- Local: `20261128T223758Z-f8077f`
- MinIO: `20261128T223933Z-e53244`, with identical rows

## Evidence

- Q2: [volatility results](sai_pipeline/reports/volatility/), [notes](sai_pipeline/reports/volatility_report.md)
- Q1 and Q3: [results](results/full_season/final_shared_lake/), [analysis script](scripts/26_final_shared_lake_analysis.py)
- Join benchmark: [report](sai_pipeline/reports/benchmark_report.md), [results and plans](sai_pipeline/reports/benchmark/)
- Spark UI screenshots: [figures/spark_ui](sai_pipeline/reports/figures/spark_ui/)
- Architecture: [diagram](sai_pipeline/reports/figures/architecture.png), [stage boundaries](sai_pipeline/reports/stage_boundaries.json)
- Systems experiments: [summary](sai_pipeline/reports/systems_experiments.md)
- Data contract and funnel: [contract](sai_pipeline/reports/data_contract.md), [funnel](sai_pipeline/reports/data_funnel.md)

## Independent pipeline (cross-check)

The earlier pipeline matches games and builds its own event-price data. Its Q1 and Q3 results
(`results/full_season/q1_momentum_clean/`, `results/full_season/q3_minute_lag/`) are compared with
the shared lake in `sai_pipeline/reports/partner_review.md`. It runs from the repository root, after
steps 1–2 (for the raw data) and script 12 from step 5 (for the ESPN files), in about 12 minutes:

    mkdir -p data/raw && ln -s "$PWD/sai_pipeline/data/raw/polymarket" data/raw/polymarket
    for s in 10_make_spark_compatible_prices 11_prepare_full_season_markets 13_match_full_season_games \
             14_resolve_duplicate_markets 15_validate_full_season_prices 16_build_event_price_dataset \
             18_build_clean_momentum 20_q1_final_regression 23_validate_duplicate_market_prices \
             25_q3_minute_distributed_lag; do .venv/bin/python scripts/$s.py || break; done

`10_make_spark_compatible_prices.py` rewrites the price timestamps from nanoseconds to microseconds,
which Spark 4 needs. A rerun gives the same run and observation counts as the committed results
(55,368 Q1 runs, 217,232 Q3 minutes, 2,596 games) and coefficients within about 1%. The gap is 19
games with two markets: script 14 ranks them by price rows and picks the inactive market, while the
committed `matched_games_final.csv` uses the active market, the same one as the shared lake
(see `sai_pipeline/reports/partner_review.md`).

## Data sources

- Polymarket NBA dataset: https://huggingface.co/datasets/epinnock/polymarket-nba
- ESPN public scoreboard and game summary endpoints (schedules and play-by-play)
