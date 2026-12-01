# NBA Game Dynamics and Prediction Market Reactions

> **This folder is Sai's part of the project** (pipeline, Spark/MinIO lake, join benchmark, PACELC tests, Q2 volatility). It lives on the `sai-pipeline` branch, apart from I Chuan's Q1/Q3 work in the rest of the repository. Run every command below from inside `sai_pipeline/`. Data is not included (`scripts/download_data.py` and `scripts/collect_espn.py` fetch it). Report drafts (`final_report_draft.md`, `final_report_outline.md`, `pacelc_section.md`) are deliberately left out, so links to them in this file do not resolve here. Local paths in saved plans and logs are shortened to `<project>`.

Big Data Systems final project (Option B: Application Build), by I Chuan Chen and Sai Dinesh Devineni.

This project joins Polymarket NBA prices and trades (82.9 M prices, 10.05 M trades) with ESPN play-by-play. The result is a validated, versioned lake that shows how in-game events and game state relate to market-implied win probabilities.

**Division of work.** I Chuan is analysing how specific game events move prices. Sai owns the data pipeline, the Spark/MinIO system, join optimization, the PACELC discussion, and the close-game/late-game volatility question. Both of us read the shared table described in [reports/data_contract.md](reports/data_contract.md).

## Status (November 15, 2026)

| Milestone | Status | Evidence |
|---|---|---|
| Polymarket download, checksum-verified | ✅ | `data/download_manifest.json`, `reports/data_audit.json` |
| One-game Spark join, exact match to DuckDB reference | ✅ | `reports/spark_milestone.md` |
| PACELC (professor feedback) | ✅ final section drafted with evidence: crash-injection, double-commit and 8-publisher race tests (atomic conditional commit) plus measured publication latency, on local disk and MinIO; ✅ real network-partition test on a 4-node MinIO cluster | [reports/pacelc_section.md](reports/pacelc_section.md), `reports/publication_tests.json`, `reports/publication_latency.json` |
| **Two full seasons of ESPN play-by-play**: 2024–25 and 2025–26 (2,650 games, 1,266,003 plays) | ✅ | `data/raw/espn/`, `scripts/collect_espn.py` |
| **Reviewed multi-game resolver** (2,625 games mapped, all winner-verified) | ✅ | `data/lake/silver/game_market_map.parquet`, `data/lake/quarantine/game_mapping.csv` |
| **Multi-game Spark pipeline** with bronze/silver/gold layers and manifest-last publication | ✅ local, ✅ MinIO | `scripts/spark_pipeline.py`, `data/lake/runs/*/_manifest.json` |
| **Join benchmark** on both seasons (up to 24.2 M trades): range vs. bucketed vs. window vs. broadcast, outputs proven identical first | ✅ | [reports/benchmark_report.md](reports/benchmark_report.md) |
| **Close-game/late-game volatility analysis** | ✅ descriptive + clustered regressions, replicated in both seasons | [reports/volatility_report.md](reports/volatility_report.md) |
| **Systems experiments** from the lecture review: atomic commit race test, caching before/after (and one-pass quarantine), shuffle partitions × AQE, layout/codec/encoding, shuffle hash join, streaming replay | ✅ | [reports/systems_experiments.md](reports/systems_experiments.md), [reports/course_alignment.md](reports/course_alignment.md) |
| **Network-partition test** on a 4-node distributed MinIO: 1-of-4 cut off and an even 2-and-2 split | ✅ | [reports/pacelc_section.md](reports/pacelc_section.md) §6.4, `reports/partition_test.json` |
| Q1 scoring momentum + Q3 price settling | I Chuan: final versions on the shared gold table in [I Chuan's repo](https://github.com/josechen16/Polymarket_price_fluctuation_analysis) (commit d87c7b3, checked Nov 28); ⏳ rerun on the Nov 28 snapshot | [reports/partner_review.md](reports/partner_review.md), `scripts/review_partner.py` |

## Architecture

![Architecture](reports/figures/architecture.png)

Text version:

```
 bronze (raw, unmodified)              silver (cleaned, typed)                  gold (analysis-ready)
 ───────────────────────               ───────────────────────                  ─────────────────────
 Polymarket parquet  ──┐               market_prices  (4.34 M minute rows)  ─┐
   prices / trades     ├─ Spark ─────▶ trade_minutes  (1.30 M)              ├─▶ aligned_prices   (362,805)
 ESPN JSON (gzip)    ──┤               espn_plays     (1.27 M) ◀── Python   │   minute_features  (362,805)
   2,646 summaries     └─ Python ────▶ espn_games, game_market_map (2,625)  ─┘   quarantine
                                                                             └─▶ _manifest.json  (written last)
 storage: local disk (data/lake) or MinIO (s3a://nba-lake) through the same Hadoop FileSystem code
```

**Point-in-time join.** Each in-game price is paired with the most recent play at or before it in the same game. When plays share a timestamp, the highest sequence number wins. A future play is never used. Prices are kept only between a game's first and last recorded play.

**Publication.** Each run writes to a fresh `runs/<run_id>/` prefix and reads every table back to re-check row counts. Only then does it create `_manifest.json` with one atomic create-if-absent: a conditional `PUT` (`If-None-Match: *`) on MinIO, and a hard link of a complete temp file on local disk. The manifest lists every object, row counts, validation results and definitions. Consumers read only committed runs, and only the objects the manifest lists. There is no mutable "latest" pointer. This protocol makes the PACELC discussion concrete. `scripts/test_publication.py` checks it by injecting a crash, and `scripts/test_commit_race.py` by racing 8 publishers on one run: exactly one wins in 50 of 50 trials on both backends, while the old check-then-write commit let all 8 "succeed" on MinIO and silently kept the last. `scripts/measure_publication.py` times what it costs: the commit is 1.5 ms locally and 7 ms on MinIO, and validation plus commit add 9–36% to writing a table.

## Key results so far

**Data integration (2024–25 and 2025–26 seasons)**
- Full step-by-step counts are in the data funnel, [reports/data_funnel.md](reports/data_funnel.md). 2,625 of 2,650 completed games are mapped to exactly one Polymarket moneyline market: 1,317 for 2024–25 and 1,308 for 2025–26. Every mapping is checked against the market's recorded winner, and none disagreed. The other 25 are quarantined with a reason:
  - 15 games have no market in the time window, including 4 All-Star exhibition games.
  - 5 games have two genuinely traded markets for the same game.
  - 4 2025–26 playoff games have no ESPN summary (HTTP 404).
  - 1 game (401810087) has an ESPN play clock that cannot be repaired.
- **Publisher labelling bug found:** all 50 Oklahoma City Thunder moneylines in 2024–25 are labelled `totals`; the 2025–26 labels are correct. The likely cause is that "Th*under*" matches the "Under" keyword. The resolver accepts a `totals` market only when both outcomes are team names, and it records the relabelling.
- 207 games have duplicate listings: a real market plus a near-empty twin. A duplicate is resolved only when the kept market has at least 10× the volume of every twin.
- **ESPN play-clock error found and corrected:** for 9 games on October 28–30, 2025, ESPN stamps every play exactly one day late, while the Polymarket prices move and resolve during the scheduled game. `build_silver.py` shifts a game's play clock back 24 h when its first play is 20–28 h after tip-off, and flags it (`play_clock_shift_hours`). Without the fix these games silently had no in-game prices.
- **More play-clock errors found on November 28** (while cross-checking I Chuan's Q1 sample). 19 more games had *part* of their play clock wrong:
  - 10 games on the same dates have only a block of plays a day late;
  - on March 8, 2026, the US daylight-saving start, ESPN stamped every play before 00:00 UTC an hour late (5 games);
  - in 5 games, single plays or substitution groups are 0.5–6 h off.

  In the affected games, 69% of gold rows carried a game state over 5 minutes old, against 7% elsewhere. `build_silver.py` now applies a per-play repair (`repair_play_clock`): it shifts the late blocks, clears the timestamps of isolated outliers (the score still arrives with the next play), and quarantines the one game it cannot repair. After the repair every game's plays run in time order, and the stale share in those games is 7.1%. The other 2,606 games are row-for-row unchanged, and the Q2 headline numbers move by at most 0.02 pp.
- 119 out-of-range minute prices are quarantined, and none are clipped. The one-game reference (148 rows × 15 columns) is reproduced exactly inside the two-season run.
- **Trade coverage collapses in 2025–26:** only 201 of 1,308 games have complete trade histories, versus 1,239 of 1,317 in 2024–25. The publisher caps trade history, and 2025–26 markets trade far more.

**Volatility (Sai's analytical question)**, measured as mean |Δ P(home win)| per minute over 310,159 clean minute steps from all 2,625 games (run `20261128T223758Z-f8077f`), with 95% CIs from a game-clustered bootstrap:

| | Late (last 5 min of regulation or OT) | Earlier |
|---|---|---|
| **Close (abs(margin) ≤ 5)** | **6.68 pp** [6.51, 6.84] | 2.27 pp [2.24, 2.30] |
| **Not close** | 0.96 pp [0.90, 1.02] | 1.53 pp [1.49, 1.56] |

Prices move about 3× faster in close, late games than in close games earlier on. **A regression with game-clustered errors confirms it** (`scripts/regress_volatility.py`). The close×late interaction is +4.2 to +5.0 pp per minute in every specification: with price-uncertainty controls, with start-of-minute state, with game fixed effects, in each season separately, and with a heavy-tail-robust binary outcome. Late in non-close games they barely move. **The pattern replicates season by season:** close and late is 6.87 pp in 2024–25 and 6.46 pp in 2025–26. Trading activity in complete-coverage markets follows the same pattern: 8.3 trades/min in close, late games versus 3.0–4.5 otherwise. See [reports/volatility_report.md](reports/volatility_report.md) for the heatmap, the price-level controls and the caveats.

**Are the moves the right size?** ([reports/reaction_report.md](reports/reaction_report.md)) A cross-fitted fair win-probability model is as accurate as the market (log loss 0.439 market, 0.438 model). Prices absorb 53% of a scoring minute's model move in that minute and 75% by the next, then stop drifting, about equally in every close × late cell.

**Join performance** ([reports/benchmark_report.md](reports/benchmark_report.md)). We benchmarked four as-of join plans on both seasons, up to 24.2 M trades × 8.9 M state intervals. Each plan's output was first proven identical to the baseline.
- **Broadcast is the real bottleneck.** Broadcasting the state table, as the one-game prototype did, is **4–18× slower**. At the largest scale (8× trades) it **ran out of memory and never finished**.
- **Rows per game decide the winner** once the join is keyed on game ID. On sparse minute prices (137 per game) the sort-merge range join is fastest, 10–15% ahead of window. On dense trades (865 per game) **window carry-forward is fastest at every scale**, 7–25% ahead of sort-merge. The 60 s time-bucketed join never won: its extra explode and 30–140% more shuffle cancel its smaller candidate sets.
- **Window is the pipeline default** (`--strategy window`). It is the plan that holds up as rows per game grow, and it has no tuning knob. `range` and `bucketed` remain available. The window run's five tables are row-for-row identical to the earlier bucketed run (`reports/strategy_comparison.json`). On the real two-season data the join itself takes about 2 s of a 2-minute run either way; cleaning and writing take most of the time.

**Storage and publication.** The same two-season pipeline runs on local disk (60 s) and on MinIO through S3A (84 s) in the latest pair of runs (November 28: local `20261128T223758Z-f8077f`, MinIO `20261128T223933Z-e53244`), and the two runs' tables are identical row-for-row (`reports/storage_comparison.json`, checked by `scripts/compare_storage.py`).

The failure-injection test kills a run after all data is written but before the manifest. On both backends the incomplete run stays invisible: the latest committed run is unchanged and consumers refuse it. Re-committing an existing run is refused (`reports/publication_tests.json`), and concurrent publishers cannot both commit (`reports/commit_race.json`).

**Systems experiments** ([reports/systems_experiments.md](reports/systems_experiments.md)), following the lecture review in [reports/course_alignment.md](reports/course_alignment.md):
- **Caching** makes the pipeline **2.4× faster**: 111 s against 263 s with every `cache()` disabled. The first action pays to fill the cache, and every later action reads from it. Deriving clean prices and quarantine from one cached pass then cut the run to **64.5 s**, with identical output.
- **Shuffle partitions:** 8 partitions on 8 cores spill 0.3–0.5 GB. 24 (the 2–3× cores rule) removes the spill. 200 without AQE was fastest on this machine. AQE coalesced the 200 into about 15 partitions and made the join slower (8.7 → 13.4 s). It found no skew to split.
- **Layout:** partitioning by game date, as the proposal said, creates 422 files of 69 KB: 47% more bytes and a 6× slower full scan than month partitions. Month partitions let a one-month query open 1 of 18 files.
- **Shuffle hash join** (lecture 12's third algorithm): identical rows, but 3–8× slower than sort-merge with the same shuffle. Hashing a key with ~420 matches per row is the slow part, which also explains most of broadcast's penalty.
- **Streaming replay** (lectures 15–19): one week of real prices replayed as a file stream gives exactly the batch result. After a mid-batch crash, an idempotent sink restarted from the checkpoint is still exact, while an appending sink duplicates 25 windows. A 3-hour watermark keeps more late rows than a 15-minute one, at 4.6× the state.
- **Encodings:** dictionary encoding matters more than the codec (5.6× smaller). Sorting rows by market and time, with Parquet's v2 writer (delta-encoded timestamps) and zstd, shrinks the price table from 69 MB to 7.2 MB.

## How to run

Requirements: Java 17+, Python 3.12, and Docker if you use MinIO.

The local lake lives in `data.nosync/`, and `data` is a link to it. The `.nosync` suffix keeps iCloud Drive from syncing or offloading it: the project sits in an iCloud-synced `~/Documents`, and on November 26 iCloud removed lake files from the disk mid-benchmark, which made Spark reads time out. On a machine without iCloud, a plain `data/` folder works the same.

```bash
python3 -m venv .venv && .venv/bin/pip install -r requirements-spark.txt
```

```bash
.venv/bin/python scripts/download_data.py                                   # Polymarket bronze (1.14 GB, verified)
```

```bash
.venv/bin/python scripts/collect_espn.py --start 2024-10-22 --end 2025-06-23  # ESPN bronze 2024–25 (cached, resumable)
```

```bash
.venv/bin/python scripts/collect_espn.py --start 2025-10-21 --end 2026-06-21  # ESPN bronze 2025–26
```

```bash
.venv/bin/python scripts/build_silver.py                                    # normalize plays + resolve markets
```

```bash
.venv/bin/python scripts/test_joins.py                                      # join edge cases, all strategies
```

```bash
.venv/bin/python scripts/spark_pipeline.py                                  # local lake → committed run
```

```bash
.venv/bin/python scripts/analyze_volatility.py                              # figures + tables in reports/volatility
```

```bash
.venv/bin/python scripts/regress_volatility.py                              # clustered regressions (models A–E)
```

```bash
.venv/bin/python scripts/benchmark_joins.py --workload trades --scales 1 4 8 --reps 3
```

With MinIO:

```bash
docker compose up -d minio minio-init
```

```bash
.venv/bin/python scripts/sync_to_minio.py && .venv/bin/python scripts/spark_pipeline.py --storage minio
```

```bash
.venv/bin/python scripts/test_publication.py --storage minio
```

The MinIO console is at http://127.0.0.1:9001 (development credentials `minioadmin`/`minioadmin`, localhost only).

## Repository map

| Path | Purpose |
|---|---|
| `scripts/collect_espn.py` | Rate-limited, cached, resumable ESPN scoreboard and summary collector |
| `scripts/build_silver.py` | ESPN normalization and the reviewed game↔market resolver, with quarantine |
| `scripts/joins.py` | Three as-of join strategies (range, bucketed, window) sharing one predicate |
| `scripts/lake.py` | Spark session, local/S3A storage abstraction, snapshot commit protocol |
| `scripts/spark_pipeline.py` | Bronze→silver→gold Spark job with validation and manifest-last commit |
| `scripts/benchmark_joins.py` | Correctness-gated benchmark with stage metrics from the Spark REST API |
| `scripts/analyze_volatility.py` | Volatility tables and figures, read via a committed manifest only |
| `scripts/regress_volatility.py` | Game-clustered OLS models A–E, with a coefficient chart |
| `scripts/test_joins.py`, `scripts/test_publication.py` | Edge-case and failure-injection tests |
| `scripts/stream_replay.py` | Structured Streaming replay: batch equality, crash and restart, watermarks (`reports/stream_replay.json`) |
| `scripts/reaction_size.py` | Fair win-probability model, reaction-size and martingale tests (`reports/reaction_report.md`) |
| `scripts/test_partition.py`, `docker-compose.distributed.yml` | Network-partition test on a 4-node MinIO cluster (`reports/partition_test.json`) |
| `scripts/test_commit_race.py` | Races N publishers on one run, old vs. atomic commit (`reports/commit_race.json`) |
| `scripts/bench_caching.py`, `scripts/bench_shuffle_aqe.py`, `scripts/bench_layout.py` | Caching, shuffle-partition × AQE, and layout/codec/encoding experiments (`reports/systems_experiments.md`) |
| `scripts/sync_to_minio.py`, `docker-compose.yml` | MinIO setup and bronze/silver upload |
| `scripts/plot_benchmark.py` | Benchmark chart and tables from the results JSON |
| `scripts/draw_architecture.py` | Architecture figure for the report (`reports/figures/`), counts read from the latest committed run |
| `scripts/measure_publication.py` | Times each step of the snapshot-publication protocol on local disk or MinIO |
| `scripts/data_funnel.py` | Game, market, price, trade and play counts at every pipeline step (`reports/data_funnel.md`) |
| `scripts/review_partner.py` | Cross-checks of the partner's Q1/Q3 samples and game mapping against our lake |
| `scripts/spark_one_game.py`, `scripts/audit_data.py`, `scripts/download_data.py` | Earlier milestone, kept for reproducibility |
| `reports/` | PACELC section (`pacelc_section.md`) and the Nov 10 addendum, final report outline, requirement tracker, benchmark, volatility, data contract |

## Limits on claims

- Prices are sampled about once per minute. We cannot measure within-minute reaction speed, and several plays can fall between two samples.
- Results are descriptive associations, not causal effects. Close games also sit near 50%, where any swing is larger. `by_uncertainty.csv` compares within price bands, and the close-game effect remains, though smaller.
- Trade counts are valid only for markets the publisher labels `complete`: 1,239 of 1,317 games in 2024–25, but only 201 of 1,309 in 2025–26. This is a selected sample; do not compare trade levels across seasons.
- The 4×/8× benchmark scales replicate real games under synthetic IDs. They test scaling, not new data.
- All Spark runs use `local[8]` on a single 10-core, 16 GB laptop. The lake's MinIO is a single node. Partition behaviour was measured on a separate 4-node MinIO test cluster in Docker on the same machine (`docker-compose.distributed.yml`), not on separate hosts.
- The atomic commit relies on conditional writes (`If-None-Match`), which our MinIO release enforces and AWS S3 supports. On a store without them, the commit would fall back to being unsafe under concurrent publishers.
- `runs/crashtest-*` directories are deliberate leftovers of the failure-injection test. They have no manifest, so every consumer ignores them.

## Sources and attribution

- [epinnock/polymarket-nba](https://huggingface.co/datasets/epinnock/polymarket-nba), CC BY 4.0, revision `a093af18…`. The raw Parquet files are unmodified.
- ESPN public site API (`site.api.espn.com`), retrieved November 15, 2026. ESPN content is not covered by the dataset licence.
- Project proposal: `reference/project-proposal.pdf`.
