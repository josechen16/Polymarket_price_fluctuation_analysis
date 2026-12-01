# Systems experiments: commit atomicity, caching, shuffle partitions and AQE, file layout, shuffle hash join, streaming replay

These experiments follow up the lecture review in [course_alignment.md](course_alignment.md) (items A–F). They ran on November 19–26, 2026, on the same machine as the join benchmark: Spark 4.0.1 in `local[8]` mode, with local SSD and single-node MinIO. Every experiment checks that its variants produce identical data before timing them. Each writes to a scratch namespace that readers never see, and deletes it afterwards.

| | Lectures | Script | Raw results |
|---|---|---|---|
| A. Atomic manifest commit | 4 object storage, 5 PACELC | `scripts/test_commit_race.py` | `commit_race.json` |
| B. Caching before/after | 14 caching | `scripts/bench_caching.py` | `caching_benchmark.json` |
| C. Shuffle partitions × AQE | 10 partitioning, 11 shuffle, 13 AQE, 14 sizing | `scripts/bench_shuffle_aqe.py` | `benchmark/shuffle_aqe.json`, `benchmark/aqe/plan_*.txt` |
| D. Partition layout, codecs, encodings | 6 file formats, 10 partitioning | `scripts/bench_layout.py` | `layout_benchmark.json` |
| E. Shuffle hash join | 12 joins | `scripts/benchmark_joins.py --variants … range_shj` | `benchmark/results_shj_*.json` |
| F. Streaming replay | 15–20 streaming, watermarks, exactly-once | `scripts/stream_replay.py` | `stream_replay.json` |

## A. The manifest commit is now atomic, and the old one was not

**Question.** Lecture 4 contrasts three ways to coordinate writers:

- an HDFS lease, where the second opener fails
- raw S3, where the last write silently wins
- Delta Lake's atomic create-if-absent of the log entry

Which one was our commit?

**Before.** The commit checked that `_manifest.json` did not exist, then created it with overwrite disabled. Those are two separate steps.

**After.** The commit is one create-if-absent (`Storage.commit` in `scripts/lake.py`):

- **MinIO:** a SigV4-signed `PUT` with `If-None-Match: *`. The server answers `412 Precondition Failed` if the object exists.
- **Local disk:** a complete temporary file is hard-linked to the target, which fails atomically if the target exists.

The commit uses only the Python standard library, so it adds no new dependency.

**Test.** In each trial, 8 threads released by a barrier commit 8 different manifests for one fresh run ID. There were 50 trials per backend.

| 8 racing publishers, 50 trials | Local: old | Local: atomic | MinIO: old | MinIO: atomic |
|---|---:|---:|---:|---:|
| Trials with exactly one commit | 29 | **50** | 0 | **50** |
| Trials where several writers were told "committed" | 21 | 0 | **50** | 0 |
| Most writers told "committed" in one trial | 8 | 1 | 8 | 1 |
| Acknowledged commits silently lost | 40 | 0 | **350** | 0 |
| Torn, unreadable manifests left behind | 11 | 0 | 0 | 0 |

- **MinIO, old commit:** this is lecture 4's raw-S3 case exactly. Every writer passed the existence check, every `PUT` succeeded, and the last one silently overwrote the rest.
- **Local disk, old commit:** the race window is narrower, but when it hit, two writers could interleave bytes in one file, leaving a manifest no reader can parse.
- **Atomic commit:** exactly one winner in every trial on both backends. The losers get an `AlreadyCommitted` error, never a false acknowledgement.

**Regression checks.** The crash-before-commit test and the double-commit refusal still pass on both backends (`publication_tests.json`).

**Commit cost.** The commit became cheaper: 1.5 ms locally and 7.4 ms on MinIO, against 13 ms for the old check-and-write. That is because one request replaces two (`publication_latency.json`).

**Consequence for PACELC.** The publication path no longer depends on a single-publisher convention. Section 6 (`pacelc_section.md`) now reports this as tested.

## B. Caching makes the pipeline 2.4× faster

**Question.** The proposal promised "selective caching, comparing performance before and after".

**Method.** We ran the full two-season pipeline (local disk, window join) 3 times with its `cache()` calls and 3 times with `--no-cache`, alternating, after one discarded warm-up. Row counts were identical in all 6 runs.

| Step (median of 3) | Cached | Not cached | Why it changes |
|---|---:|---:|---|
| **Whole pipeline** | **110.7 s** | **263.3 s** (2.4×) | |
| First count of the clean prices | 23.2 s | 17.1 s | With caching, this first action also *fills* the cache, so it is slower. That is the lecture's point: the payoff comes on the second action. |
| As-of join (count) | 2.0 s | 14.1 s | Without caching, the join recomputes price cleaning from the raw Parquet. |
| Write silver prices | 4.7 s | 19.1 s | recomputes cleaning |
| Write gold aligned | 1.3 s | 26.1 s | recomputes cleaning, window and join |
| Write gold features | 4.3 s | 27.9 s | recomputes all of that, plus the trade aggregation |
| Write quarantine | 32.0 s | 32.2 s | never cached, so the same either way |

**What it shows.** The pipeline runs several actions over the same lineage: counts, validation and five writes. Caching the reused DataFrames turns each later action into a read from memory.

**Follow-up: one pass for clean prices and quarantine (done November 26).** With caching on, the quarantine write was the single largest step, at 32 s. It rescanned and re-filtered the raw price files only to keep 119 bad rows, and the untimed quarantine count did the same again. `clean_prices` now caches the labelled rows (and the small conflict-key table) once, and derives both outputs from them.

| Median of 3 runs | Before (cached) | One pass |
|---|---:|---:|
| **Whole pipeline** | **110.7 s** | **64.5 s** (1.7× faster) |
| First count of the clean prices (fills the cache) | 23.2 s | 18.8 s |
| Write quarantine | 32.0 s | **0.14 s** |
| Other timed steps (join and four writes, sum of medians) | 13.7 s | 16.6 s |

- **Same data.** The new committed run `20261126T143823Z-65ad3b` holds identical rows to `20261120T002345Z-acf3d7` in all five tables under a bidirectional `exceptAll` (`quarantine_onepass_comparison.json`).
- **Where the saving comes from.** The total fell by 46 s, more than the 32 s write. The rest is most likely the untimed quarantine count, which also rescanned the raw files. Two of the three runs used a scratch lake that was deleted afterwards.
- **Against the uncached pipeline,** the pipeline is now 4.1× faster (263 s → 64.5 s).

## C. Shuffle partitions × AQE: more partitions helped, and AQE's coalescing hurt here

**Workload.** The join benchmark's 4× trades input: 12.1 M trades × 4.4 M state intervals. The inputs predate the play-clock fix, which does not matter for a configuration comparison.

**Grid.** On 8 cores: `spark.sql.shuffle.partitions` ∈ {8 = cores, 24 ≈ 3× cores (the lecture's rule of thumb), 200 = Spark's default} × AQE {off, on} × two plans:

- the window join (the pipeline's default)
- the sort-merge range join

That is 3 timed reps per configuration after a warm-up. Automatic broadcast was off, and all 12 configurations produced identical rows.

| Shuffle partitions | AQE | Window: median | Sort-merge: median | Tasks (window) | Disk spill (window / sort-merge) |
|---:|:--:|---:|---:|---:|---:|
| 8 | off | 15.2 s | 20.7 s | 26 | 493 MB / 265 MB |
| 8 | on | 16.4 s | 19.1 s | 26 | 493 MB / 265 MB |
| 24 | off | 15.8 s ¹ | 15.0 s | 42 | 0 / 0 |
| 24 | on | 10.4 s | 14.2 s | 42 | 0 / 0 |
| 200 | off | **8.7 s** | **13.6 s** | 218 | 0 / 0 |
| 200 | on | 13.4 s | 16.7 s | 33 (coalesced) | 0 / 0 |

¹ Two of the three reps had one straggler task, 8.2 s and 13.0 s against a 2.2 s median. The clean rep took 11.0 s. We treat this cell as noisy.

**What the final (post-AQE) plans show** (`reports/benchmark/aqe/`):

- **Coalescing:** AQE changed something only at 200 partitions. There it coalesced each shuffle read ("AQEShuffleRead coalesced"), from 200 partitions to about 15 for the window join and about 13 for sort-merge. At 8 and 24 partitions each partition was already above AQE's target size, so it changed nothing.
- **No skew splits.** This is consistent with the benchmark's finding that the worst task is at most about 2× its stage's median.
- **No join-strategy switch.** Broadcast was disabled, so none was possible.

**What it means.**

- **8 partitions (one per core):** each task is too big and spills 0.3–0.5 GB to disk. This matches the lecture's "too few, too big" diagnosis.
- **24 partitions:** the lecture's 2–3× rule removes the spill.
- **200 partitions without AQE:** fastest for both plans on this machine. There are 218 short tasks, so no task spills and the 8 cores stay evenly busy.
- **AQE coalescing at 200:** it merged the work into about 15 large partitions, under two waves on 8 cores, with 3× longer median tasks. This undid the benefit: window went from 8.7 s to 13.4 s. AQE coalesces toward a target partition size (64 MB by default), and that target suits a cluster where per-task overhead is high. On one machine with cheap tasks, fewer and bigger partitions cost parallelism. We did not test a smaller target size.
- **Shuffle bytes:** bytes written fell as the partition count rose, from 1.8 GB at 8 to 0.87 GB at 200 for window. We did not investigate why.

**For the pipeline.** The join is about 2 s of a 2-minute run, so the pipeline keeps its setting: 16 partitions, AQE on by default. The finding matters at scale, where the join benchmark operates.

## D. File layout and compression

### Partition layout (lecture 10 and the small-files problem from lecture 6)

**Setup.** `gold_minute_features`, 363,773 rows, was written four ways. Three queries were each timed 5 times after a warm-up. The files were in the OS page cache, so the times measure file opening, decoding and planning, not disk.

| Layout | Files | Size | Average file | Full scan | One month (March 2025) | Files read for one month | One game |
|---|---:|---:|---:|---:|---:|---:|---:|
| One file | 1 | 20.1 MB | 19.6 MB | 0.164 s | 0.166 s | 1 (no pruning) | 0.116 s |
| `season` | 2 | 19.8 MB | 9.7 MB | 0.146 s | 0.136 s | 2 (no pruning) | 0.100 s |
| **`season`/`game_month`** (pipeline) | 18 | 20.4 MB | 1.1 MB | **0.129 s** | **0.121 s** | **1** | **0.093 s** |
| `season`/`game_date` (the proposal) | 422 | 29.9 MB | 69 KB | 0.803 s | 0.670 s | 31 | 0.770 s |

The full scan is the volatility query, over clean steps by close × late. The one-game query matches on game ID, which no layout partitions by.

- **Partition pruning works where the layout allows it.**
  - **What the plan shows:** for month or date layouts, the one-month filter appears as `PartitionFilters`, and Spark opens only that month's files: 1 for the pipeline layout, 31 for the date layout.
  - **Other layouts:** the filter only becomes `PushedFilters`, so Spark opens every file and skips row groups by their statistics.
- **The proposal's date partitioning is the small-files problem, measured.**
  - **The cost:** 422 files of 69 KB each take **47% more bytes**. Each file repeats its footer and starts its dictionaries over.
  - **The slowdown:** the full scan is 6× slower and even the one-month query is 5.5× slower, because Spark pays per file to list, open and plan.
  - **Decision:** the pipeline partitions by month instead.
- **At this size, partitioning barely matters otherwise.** One file and 18 files are within 25% of each other. The lecture's 128 MB–1 GB file-size guideline targets tables a thousand times larger. Our whole gold table is 20 MB, so month partitions are about pruning, not file size.
- **No layout helps the one-game query.** Rows are not sorted by game, so every row group's min/max range for the game ID covers the queried game, and nothing is skipped.

### Codecs and encodings (lecture 6)

**Setup.** `silver_market_prices`, 4.34 M rows, written as 8 files.

**Codecs on randomly ordered rows:**

| Variant | Size | vs. uncompressed | Write | Decode every column |
|---|---:|---:|---:|---:|
| snappy (Spark default) | 68.7 MB | 1.06× | 1.33 s | 0.85 s |
| zstd | 58.0 MB | 1.26× | 1.53 s | 0.62 s |
| lz4 | 71.3 MB | 1.03× | 1.38 s | 0.62 s |
| gzip | 58.1 MB | 1.26× | 1.89 s | 0.63 s |
| no compression | 73.1 MB | 1.00× | 1.39 s | 0.59 s |
| snappy, **dictionary encoding off** | **384.4 MB** | 0.19× | 1.93 s | 1.00 s |

**Row order and writer version (same rows):**

| Row order | Parquet writer | snappy | zstd | `price_ts` bytes/row (snappy) | `price_ts` encoding |
|---|---|---:|---:|---:|---|
| random | v1 (Spark default) | 68.7 MB | 58.0 MB | 7.20 | PLAIN |
| random | v2 | 62.4 MB | 57.5 MB | 5.73 | DELTA_BINARY_PACKED |
| sorted by market, time | v1 | 31.0 MB | 18.2 MB | 6.46 | PLAIN |
| sorted by market, time | v2 | **9.0 MB** | **7.2 MB** | 1.39 | DELTA_BINARY_PACKED |

- **Encoding matters far more than the codec.** With dictionary encoding off, the same data is 5.6× larger. Once dictionary and RLE have done their work, a general codec adds little: snappy 6%, zstd 26%.
- **Row order is the biggest lever.** Sorting by (market, time) halves the size under default settings, because it lengthens dictionary and RLE runs. The pipeline's own table is also 31 MB, consistent with its rows coming out of cleaning largely grouped by market; we have not checked its order directly.
- **Delta encoding pays off on sorted timestamps.** `price_ts` is the largest column, and Spark's default v1 writer stores it PLAIN. The v2 writer delta-encodes it, from 6.5 to 1.4 bytes per row once the rows are sorted. Sorted + v2 + zstd is **7.2 MB, 9.6× smaller than the default random-order file and 4.3× smaller than the pipeline's table.**
- **Not adopted, yet.** The v2 writer is not Spark's default. Not every Parquet reader handles its encodings, so switching would need a reader check (Spark, DuckDB and pandas/pyarrow for our consumers). At 31 MB the saving does not matter for this project. It would at the scale the lecture targets.

## E. Shuffle hash join: same shuffle as sort-merge, 3–8× slower

**Question.** Lecture 12 covers three join algorithms: broadcast hash, sort-merge and shuffle hash. The main benchmark tested the first two. Where does the third fall?

**Method.** A fifth variant, `range_shj`, uses the same equi-join on game and the same range predicate as the sort-merge baseline, with the `shuffle_hash` hint on the state intervals. Its plan is `ShuffledHashJoin [espn_game_id], LeftOuter, BuildRight`: both sides are shuffled by game exactly as in sort-merge, but each partition builds a hash table of its intervals instead of sorting both sides. It ran on both workloads at 1×, 4× and 8×, 3 reps after a warm-up, in one session alongside sort-merge and window (`benchmark_joins.py --variants range_smj window range_shj --results-name shj_<workload>`). It passed the same correctness gate: identical rows at every scale, on both workloads.

| Median seconds | prices 1× | prices 4× | prices 8× | trades 1× | trades 4× | trades 8× |
|---|---:|---:|---:|---:|---:|---:|
| range, sort-merge | **1.27** | **5.12** | 10.34 | 3.71 | 12.94 | **32.23** |
| window carry-forward | 1.35 | 5.53 | **7.81** | **2.81** | **11.37** | 48.57 |
| **range, shuffle hash** | 4.45 | 35.52 | 58.92 | 12.47 | 89.81 | 259.23 |
| shuffle hash ÷ sort-merge | 3.5× | 6.9× | 5.7× | 3.4× | 6.9× | 8.0× |
| *range, broadcast (main benchmark session)* | *7.37* | *33.07* | *72.84* | *33.30* | *192.12* | *out of memory* |

Raw data: `reports/benchmark/results_shj_prices.json`, `results_shj_trades.json`; plans in `benchmark/plan_shj_*_range_shj.txt`; log `logs/bench_shj_*.log`.

**What it shows.**

- **The cost is in the join operator, not the shuffle.** Shuffle hash and sort-merge write the same bytes (2,837 MB at 8× trades), and neither spilled. The executor time differs 8× (2,030 s against 250 s at 8× trades). Both evaluate the same range predicate against the same ~420 intervals of each row's game. Our reading, not profiled: a hash relation is built for keys with few matches, and walking ~420 rows chained under one key is far slower than scanning sort-merge's buffered group of the same rows.
- **This explains most of broadcast's penalty.** Broadcast uses the same kind of hash relation, and shuffle hash lands in the same range: close to broadcast on prices, 2–3× faster on trades. So the broadcast plan was slow mainly because it hashes a low-cardinality key, and it *failed* because the whole table had to fit in every executor. Shuffle hash finished at 8× trades (259 s), where broadcast ran out of memory, because each partition hashes only its own games.
- **For this join, sorting beats hashing.** The game key has about 2,600 distinct values against millions of rows, which suits sort-merge. A hash join would suit a key with about one match per row, the case it is designed for.

**The window vs. sort-merge order at 8× is not stable.** This session reproduced the main benchmark's ordering at 1× and 4× on both workloads: sort-merge ahead on sparse prices, window ahead on dense trades. At 8× it reversed on both: window led on prices (7.8 s against 10.3 s), and sort-merge led on trades (32.2 s against 48.6 s; the main session had window 39.3 s against 42.1 s). At 8× the laptop is close to its memory limit, and here each window and sort-merge rep ran next to a 4-minute shuffle-hash rep. So we claim the density effect only at 1× and 4×, and treat the two plans as tied at 8×. A likely further cause, found on November 26: the project folder is iCloud-synced, and iCloud offloads freshly written benchmark inputs during long runs (see `benchmark_report.md`, rerun note).

## F. Streaming replay: the stream equals the batch, and the guarantees are measurable

**Question.** Unit 3 (lectures 15–19) and lecture 20's "batch and streaming disagree" problem. If the volatility features were computed as a stream, would they agree with the batch result? And what do a replayable source, a checkpoint and an idempotent sink each buy?

**Setup** (`scripts/stream_replay.py` → `stream_replay.json`):

- **Input:** one week of real in-game prices (March 1–7, 2025): 7,348 rows from 53 games, sorted by event time (`price_ts`) and cut into 75 files of 100 rows. A file source with `maxFilesPerTrigger=1` replays one file per micro-batch.
- **Query:** per game, 5-minute tumbling event-time windows: row count, minimum and maximum home price, and samples above 0.5. These are exact, so batch and stream can be compared row for row. The output mode is append, with a watermark; a final far-future row advances the watermark so every window closes.
- **Sink:** `foreachBatch`, writing each micro-batch's windows. In the idempotent sink, batch *K* overwrites `batch_id=K`. The naive sink appends.
- **Reference:** the same aggregation as a batch job over the same files: 1,506 windows.

| Variant | Output vs. batch | Max state rows | Dropped by watermark |
|---|---|---:|---:|
| **In-order replay**, watermark 15 min | **identical** (1,506 windows) | 46 | 0 |
| **Crash inside batch 20, idempotent sink**, restarted from the checkpoint | **identical** | 46 | 0 |
| Crash inside batch 20, **appending sink**, restarted | **25 windows written twice** | 46 | 0 |
| 3% of rows delivered 5 files late, **watermark 15 min** | 204 windows differ (late rows missing) | 46 | 206 |
| Same late rows, **watermark 3 h** | 63 windows differ | **211** (4.6×) | 63 |

**What it shows.**

- **Batch and stream agree when nothing is late.** The streaming plan computes exactly the batch result, window for window.
- **Exactly-once output needs all three parts.**
  - **The crash:** the process was killed inside `foreachBatch`, after batch 20's output was written but before Spark recorded the batch as done.
  - **The restart:** Spark replayed batch 20 from the checkpoint with the same input files.
  - **The sink decides the result.** The idempotent sink replaced its own partial output, giving an exact result. The appending sink kept both copies: 25 duplicated windows. The replayable source and the checkpoint guarantee at-least-once delivery to the sink; only an idempotent sink turns that into exactly-once output. Our publication protocol makes the same point on the batch side: an immutable run prefix plus a commit marker.
- **The watermark trades completeness for state.**
  - **Short watermark:** 15 minutes dropped 206 late rows and changed 204 windows.
  - **Long watermark:** 3 hours kept far more of them, but held 4.6× as much state (211 rows against 46).
- **Lateness is measured in event time, not in arrival order.** The 3-hour watermark still dropped 63 rows. In this replay, "5 files late" often meant arriving after an overnight gap (there are 6 in the week). By our reconstruction, 95 of the 220 late rows arrived more than 3 hours late in event time, some nearly a day late. The ESPN clock bug (a whole game's plays a day late) is the same kind of event: no watermark short enough to keep state small would have kept those rows.

**Limits.** There is no Kafka, and the lateness is simulated: the dataset has no real arrival timestamps. The query is a windowed aggregation, not the as-of join, because a stream-to-stream as-of join is not native in Structured Streaming.
