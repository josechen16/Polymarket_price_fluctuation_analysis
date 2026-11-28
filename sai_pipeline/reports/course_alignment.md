# Course alignment: lecture topics vs. this project

This file maps lecture sets 2–20 of EN.601.412/612 onto the project. It records the evidence we already have, the gaps, and the options ranked by value for effort. It serves two purposes: planning the remaining work, and giving the final report a "course concepts" spine. Written November 19, 2026. **Status, November 20: A–D are done (results in [systems_experiments.md](systems_experiments.md)); E is done (systems_experiments.md §E); G is done in [final_report_outline.md](final_report_outline.md). F is done (§F). The partition test and the reaction-size analysis were added on November 26.**

## 1. What we already cover

| Lecture | Concept | Where the project shows it | Evidence |
|---|---|---|---|
| 2 Design goals | Partial failure, no global clock, distribution transparency | One code path for `file://` and `s3a://`. The ESPN play clock that ran a day late is a real clock-disagreement case: two sources, two clocks. | `scripts/lake.py`, `storage_comparison.json`, `data_funnel.md` |
| 3 Partitioning | Partition so that common queries touch few partitions | Gold is partitioned by `season`/`game_month`, and the join is keyed on game ID | run manifests |
| 4 Object storage, lakehouse | Immutable objects; a metadata layer lists a table's files; readers open only those; time travel | `_manifest.json` lists every object, and readers open only those. Immutable `runs/<run_id>/` means any older run can still be read (time travel). | `publication_tests.json`, `pacelc_section.md` |
| 4 Concurrency | HDFS lease vs. raw S3 last-write-wins vs. Delta's atomic create-if-absent | ✅ Since November 20 the commit is an atomic create-if-absent (conditional PUT / hard link). A race test showed the old check-then-write losing 350 acknowledged commits on MinIO (gap A, done). | `commit_race.json`, `systems_experiments.md` §A |
| 5 CAP / PACELC | Name the system's position and justify it | Publication path classified PC/EC, with measured E/L/C cost, and since November 26 a measured P/C: a real partition on a 4-node MinIO | `pacelc_section.md`, `publication_latency.json` |
| 6 File formats | Parquet, columnar, dictionary/RLE encodings, compression, small files, compaction | Everything is Parquet. Gold files use dictionary + RLE encodings. One file per partition, 18 files per table. | file footers |
| 7–8 MapReduce, RDD | Narrow vs. wide, stages at shuffles, lineage | The window join has exactly one `Exchange [game]`, so one wide dependency | `reports/benchmark/plan_*.txt` |
| 9 DataFrames, Catalyst | Read `explain()`: Exchange, FileScan, join operator | Physical plans saved for all 4 join strategies × 2 workloads | `plan_*.txt` |
| 10–11 Partitioning, shuffle | Shuffle partitions, shuffle bytes, spill | Shuffle read/write and spill collected per run from the REST API. Bucketing moved 30–140% more shuffle data. | `results_*.json`, `benchmark_report.md` |
| 12 Joins | Sort-merge vs. broadcast; broadcasting something too big | Broadcast was 4–18× slower and **ran out of memory** at 8× trades: the lecture's gotcha, measured | `benchmark_report.md` |
| 13 Skew, AQE | Median vs. max task time; AQE on | Worst task ≤ 2.1× its stage median. AQE on. Trades are capped at 3,000 per game, a natural skew source. | `results_*.json` |
| 14 Caching, UI forensics | Cache what is expensive and reused; read the task-duration summary | The pipeline caches the reused inputs and the aligned table. p50/p95/max task times recorded. | `spark_pipeline.py`, `results_*.json` |
| 20 Medallion | Bronze/silver/gold | That is the architecture. A silver-layer bug (the ESPN clock) was fixed without touching bronze, which matches the lecture's exercise 3. | `README.md`, `figures/architecture.png` |

Unit 3 (lectures 15–19: Kafka, Structured Streaming, windows, watermarks, delivery semantics): ✅ since November 26 covered by a streaming replay of one week of real prices (option F, `systems_experiments.md` §F). The project itself is batch, which matches the proposal. The proposal only mentions "the option to incorporate newly completed games".

## 2. Gaps and options, ranked

Effort assumes the current code and data.

### A. Atomic manifest commit, plus a concurrent-publisher test. Lectures 4 and 5. **Highest value.**

- **Problem:** our commit checks that no manifest exists, then writes one. Lecture 4's table names exactly this weakness: raw S3 is "last write wins, silently", and Delta Lake avoids it with an atomic create-if-absent of the log entry. Our PACELC section currently has to admit the gap as a caveat.
- **Verified today:** the local MinIO (RELEASE.2025-04-22) enforces conditional writes. A `PUT` with `If-None-Match: *` returned 200 the first time and `412 Precondition Failed` the second time, and the first object was kept. The probe object was deleted afterwards.
- **Work:** commit the manifest with a conditional PUT on MinIO, and with an exclusive create on local disk. Then run a race test: N concurrent publishers commit the same run ID, and exactly one succeeds. Run the same race against the old check-then-write to show it can let two through.
- **Payoff:** removes the main caveat in section 6, turns the single-publisher assumption into a measured guarantee, and lines up with the Delta Lake reading. **About 2 h.**

### B. Caching before/after. Lecture 14, and promised in the proposal.

- The proposal promised "selective caching, comparing performance before and after". We cache but never measured it.
- **Work:** add a `--no-cache` flag to `spark_pipeline.py`, then compare 3 runs each way, by wall time and stage count. The lecture's point applies directly: the win shows on the second action.
- **About 45 min**, mostly runtime.

### C. Shuffle-partition count × AQE, plus the final adaptive plans. Lectures 10, 13 and 14.

- The benchmark fixed 32 shuffle partitions with AQE on. Its report says "Not checked: whether AQE's skew-join optimization changed any plan."
- **Work:** run the default window join on 4× trades with shuffle partitions ∈ {8, 24 (≈ 3× cores), 200 (Spark default)} × AQE {on, off}. Record wall time, task count, spill and the task-duration quantiles. Save the post-AQE plan from `df.queryExecution` or the REST SQL endpoint.
- **Payoff:** applies the lecture's "2–3× cores" rule and the "is AQE coalescing?" question to our data, and closes a stated gap. **About 1.5 h.**

### D. Layout and codec experiment. Lectures 6 and 10. The proposal said "partitioned by season and game date".

- **Facts:** gold files are about 1 MB each (11–31 MB per table, 18 files), far below the lecture's 128 MB–1 GB rule of thumb. The codec is Snappy. Each file has one row group.
- **Work:** write `gold_minute_features` four ways:
  1. one file
  2. season/month (current)
  3. season/date (about 400 files), as in the proposal
  4. season only

  Compare file count, bytes, full-scan time and one-month query time. Show `PartitionFilters` and `PushedFilters` in `explain()`. Also compare Snappy, Zstd, gzip and uncompressed on `silver_market_prices`.
- **Payoff:** a defensible answer to "why month and not date?" (small files), and a concrete encodings and codec table. **About 1.5 h.**

### E. Shuffle hash join as a fifth plan. Lecture 12. ✅ Done: 3–8× slower than sort-merge.

- **Work:** add a `shuffle_hash` hint variant to the benchmark at 1× and 8× for both workloads. The lecture covers three join algorithms; we benchmarked two, plus window and bucketing.
- **About 1 h**, plus runtime.

### F. Streaming replay of finished games. Lectures 15–19, and lecture 20's Lambda/Kappa. ✅ Done: the stream equals the batch; the exactly-once crash test passes; the watermark trade-off is measured.

- **Idea:** replay one night of games as a stream. The file source would serve as the replayable source (Kafka is optional, but needs another container). Compute per-game one-minute tumbling-window volatility on event time (`price_ts`) with a watermark, and write through `foreachBatch` keyed by batch ID into a manifest-committed run.
- **Tests:**
  1. kill the job mid-stream, restart from the checkpoint, and show the output equals the batch gold result (exactly-once: replayable source + checkpoint + idempotent sink)
  2. show that a too-short watermark drops late rows and a long one grows state
  3. the ESPN day-late clock as a natural late-data case
- **Honest limits:**
  - we have no real arrival timestamps, so lateness would be simulated
  - an as-of join between two streams is not native in Structured Streaming; a windowed aggregation is the realistic scope
- **Payoff:** connects the whole of Unit 3 to the project and answers the lecture-20 "batch and streaming disagree" problem by comparing with the batch result. **About 4–6 h.** Do it only after A–D, and only if the report deadline allows.

### G. Report framing. No new experiments, about 1 h once results are in. ✅ Done in the outline.

- Add a "course concepts" sentence per section, using the table in §1.
- Show one physical plan excerpt (window join: a single `Exchange`) in section 5.
- Use the lecture vocabulary: narrow/wide, stage boundary, M×R shuffle blocks, spill, task-duration shape.

## 3. Suggested order

1. **A**: strengthens the section the professor flagged.
2. **B** and **C**: fulfil the proposal's "before and after" promise, mostly runtime.
3. **D**: answers the proposal's "game date" partitioning claim.
4. **E**, then **F**, if time remains.
5. **G**: alongside the report draft.
