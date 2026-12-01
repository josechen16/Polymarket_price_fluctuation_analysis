# Join optimization benchmark: aligning market data to game state

**Proposal hypothesis.** The proposal predicted that the main bottleneck would be the time-based joins between market observations and play-by-play events. It planned to compare a baseline with optimizations such as time-bucketed joins.

**What we found.** The predicted bottleneck appears only when the state table is broadcast. That plan is 4–18× slower, and at the largest scale it ran out of memory and never finished. Once the join is keyed on game ID, the three shuffle-based plans stay within a factor of 1.7 of each other, and sort-merge and window stay within 25%. Which one wins depends on **rows per game**:

- **Sparse** minute prices (137 per game): the plain sort-merge range join is fastest.
- **Dense** trades (865 per game): window carry-forward is fastest at every scale.

Time-bucketing, the optimization the proposal planned, never paid for itself: it was never fastest on prices, and its one lead on trades (8×, in a repeat run) is 6%, inside that run's noise.

**Setup.** Spark 4.0.1 in `local[8]` on a 10-core, 16 GB laptop.

- **Spark settings:** 32 shuffle partitions, adaptive query execution on, automatic broadcast **disabled**. Broadcast is used only where a variant explicitly asks for it. That models state tables too large for executor memory.
- **Timing:** inputs are read from Parquet on every run. Each run computes every output row and writes it to Spark's `noop` sink. Rep 0 is a warm-up and is discarded.
- **Reps:** range (sort-merge), bucketed and window ran 5 reps each, together in one Spark session per workload. Broadcast ran separately: 3 reps on prices and 1 rep on trades, because one trades rep takes minutes and its gap is far beyond rep-to-rep noise.
- **Metrics:** stage metrics come from the Spark REST API.
- **Files:** raw data is in `reports/benchmark/results_*.json` and physical plans in `reports/benchmark/plan_*.txt`. The script is `scripts/benchmark_joins.py`, and the run log is `logs/bench2_*.log`.

**Correctness gate.** Before any timing, every variant's output is checked against the sort-merge range join.

- **At 1×:** a bidirectional `exceptAll`, which is exact multiset equality.
- **At 4× and 8×:** an order-independent full-row hash sum plus a row count.

Every variant passed at every scale for both workloads, including the 8× broadcast trades run that later failed during timing. The edge cases in `scripts/test_joins.py` also pass for every strategy, with buckets of 1 s, 60 s and 3,600 s. They cover:

- equal-timestamp ties
- exact boundaries
- a microsecond before a boundary
- long breaks
- prices after the last play
- games without plays

## Workloads (both seasons, 2024–25 and 2025–26)

| Workload | Left side | Rows (1×) | Rows per game | Range-join candidate pairs (1×) |
|---|---|---:|---|---:|
| prices | in-game minute price samples | 362,538 | median 137, max 229 | 1.5 × 10⁸ |
| trades | individual in-game trades | 3,023,022 | median 865, **max 3,000** (skewed; 3,000 is the publisher's cap for markets without complete coverage) | 1.3 × 10⁹ |

**Right side.** 1,111,892 state intervals (one per play) from all 2,626 mapped games, a median of 421 per game. The price side covers 2,617 of them.

**Input snapshot.** The benchmark inputs were built before the November 19 play-clock fix. The 9 games whose ESPN play clock was a day late (see `data_funnel.md`) therefore have intervals but no in-game prices here; the current run has 363,773 price rows instead of 362,538. A 0.3% change in rows cannot reverse a ranking whose closest gap is 7%.

**Rerun on corrected inputs (November 26), valid at 1× only.** The benchmark was rerun on inputs rebuilt from the corrected silver tables, with the same settings (`results_postfix_*.json`, `tables_postfix.md`, `logs/bench3_*.log`).

| 1×, median seconds | prices: sort-merge | prices: window | trades: sort-merge | trades: window |
|---|---:|---:|---:|---:|
| Published (pre-fix inputs) | 1.66 | 1.82 | 4.60 | 3.47 |
| Rerun (corrected inputs) | 1.40 | 1.64 | 4.30 | 3.56 |

- **At 1×,** the rankings reproduce: sort-merge is fastest on prices, window on trades, and bucketed and broadcast trail as before.
- **At 4× and 8×,** the rerun is not a valid timing. The project folder sits in iCloud-synced `~/Documents`, and the disk was 94% full. iCloud offloaded freshly written input files *during* the run (macOS flags them `dataless`), so reads included re-downloads: times were 30–60% slower and much noisier than the published run. Two reads timed out outright, failing the broadcast-on-trades step.
- **So the published numbers remain the results of record.** A clean rerun needs the lake outside iCloud.

**Final rerun (November 28), on the final data.** Inputs were rebuilt from the November 28 silver tables (play-clock repairs), with the same settings and reps, and Docker Desktop quit to free memory (`scripts/rerun_final.sh`; `results_final_*.json`, `tables_final.md`, `join_scaling_final.png`, `plan_final_*.txt`, logs `logs/final_*.log`). Every variant passed the correctness gate at every scale. Broadcast on 8× trades was not rerun. The report and slides use these numbers.

| Median seconds | prices 1× | 4× | 8× | trades 1× | 4× | 8× |
|---|---:|---:|---:|---:|---:|---:|
| range, sort-merge | **0.59** | **2.53** | **7.46** | 2.49 | **9.56** | **31.18** |
| range, broadcast | 4.83 | 21.33 | 45.28 | 25.33 | 128.59 | not rerun |
| time-bucketed | 0.87 | 3.61 | 7.93 | 3.05 | 15.24 | 40.70 |
| window carry-forward | 0.74 | 2.86 | 8.68 | **2.31** | 10.38 | 44.35 |

- **Holds:** broadcast is 6–13× slower than sort-merge; time-bucketing is never fastest in this run; sort-merge is fastest on minute prices at every scale.
- **Does not hold:** "window is fastest on trades at every scale". Window leads only at 1× (by 7%); sort-merge is faster at 4× (9%) and 8× (42%). Repetitions vary a lot at 4× and 8× (window 8.05–18.12 s at 4×, 23.4–66.6 s at 8×), and the slow repetitions are the ones with a straggler task (slowest task up to 3.8× its stage median, against about 1.1× normally). The PowerPoint and Keynote launches tried for rendering the slides (about 18:41–18:47) fell inside the trades runs (18:34–18:55) and may have added to that noise. Read sort-merge and window as tied on trades.

**Repeat of the trades plans (November 28, 22:10).** Because the trades runs above overlapped the app launches, the same command was repeated three hours later with no apps started (`scripts/rerun_trades_quiet.sh`; `results_quiet_trades.json`, `plan_quiet_trades_*.txt`, `logs/quiet_trades*.log`). All three plans again gave identical rows at every scale. The machine was not quiet, though: the disk was 95% full and macOS ran its cache purge (`deleted_helper`) and Spotlight (`mds`) throughout, swap grew from 7.9 to 9.4 GB, and every plan ran 30–90% slower than at 18:34. The inputs were not offloaded by iCloud (no `dataless` files). So this run does not replace the table above; it is a test of whether the ranking repeats.

| trades median (s) | 1× | 4× | 8× |
|---|---:|---:|---:|
| range, sort-merge | 3.87 | **17.09** | 34.45 |
| time-bucketed | 3.91 | 17.59 | **32.34** |
| window carry-forward | **3.00** | 19.73 | 34.71 |

- Window's lead at 1× repeats (23% ahead of sort-merge; it led at 1× in all three runs).
- At 4× and 8× the order changes again: all three plans are within 15% at 4× and 7% at 8×, and bucketed has the lowest 8× median. Repetitions range 15–20 s at 4× and 27–52 s at 8×.
- Conclusion: on dense trades the shuffle-based plans are tied beyond 1×; only broadcast stands apart. The pipeline default (window) is kept for its single shuffle and lack of a tuning knob, not for speed.

**Scale-up.** The 4× and 8× scales replicate every real game under synthetic IDs, reaching up to **24.2 M trades × 8.9 M intervals**. This tests scaling; it adds no new information.

**Why trades grew 4×.** Trades grew from 716 k (one season) to 3.0 M because 2025–26 markets trade far more often per game.

## Strategies

| Variant | How it finds "the latest play at or before t" | Plan |
|---|---|---|
| range (sort-merge), the baseline | Equi-join on game ID plus the range predicate `event_ts ≤ t < next_event_ts` | `SortMergeJoin [game]` with a residual condition |
| range (broadcast) | Same predicate, with the state intervals broadcast. This is the original one-game plan. | `BroadcastHashJoin [game]` with a residual condition |
| time-bucketed | Each interval is exploded into every 60 s bucket it overlaps; the join is on (game, bucket) plus the same exact predicate | `Generate explode` → `SortMergeJoin [game, bucket]` |
| window carry-forward | Union the two sides, sort per game, then `last(state, ignorenulls)` | One `Exchange [game]` → `Sort` → `Window` |
| range (shuffle hash), added November 21 | Same predicate; both sides shuffled by game, intervals hashed per partition | `ShuffledHashJoin [game] BuildRight` with a residual condition |

## Results

Median wall time in seconds. [`tables.md`](benchmark/tables.md) has min–max ranges, shuffle bytes and task-time quantiles.

| | prices 1× | prices 4× | prices 8× | trades 1× | trades 4× | trades 8× |
|---|---:|---:|---:|---:|---:|---:|
| range (sort-merge) | **1.66** | **4.29** | **6.39** | 4.60 | 13.18 | 42.08 |
| range (broadcast) | 7.37 | 33.07 | 72.84 | 33.30 | 192.12 | **failed: out of memory** |
| time-bucketed | 2.13 | 6.20 | 8.24 | 4.41 | 17.71 | 44.84 |
| window carry-forward | 1.82 | 4.76 | 7.37 | **3.47** | **10.68** | **39.29** |

![Join scaling](benchmark/join_scaling.png)

| Shuffle write, trades 8× | MB |
|---|---:|
| range (sort-merge) | 2,837 |
| window carry-forward | 3,101 |
| time-bucketed | 4,279 (+51%: each interval is duplicated into every bucket it spans) |
| range (broadcast) | 0, but the 8.9 M-row state table must be held by every executor |

No variant spilled to disk in any completed run.

## What we learned

1. **Broadcasting the state table is the real anti-pattern, and at scale it fails outright.**
   - **How much slower:** 4.4–11× slower on prices and 10–18× on trades, with the gap widening as data grows.
   - **The failure:** at 8× trades the run passed the correctness checksum once. The next execution then spent about 19 minutes failing to allocate memory pages (`TaskMemoryManager: Failed to allocate a page`) until the job died with a `StackOverflowError` (`logs/bench2_trades_range_broadcast.log`).
   - **Why it is slow:** the plan is a genuine `BroadcastHashJoin` on game ID, not a nested loop. Each probe still matches about 420 intervals per game and evaluates the range predicate against each one. Task times are uniform, so the cost is per-comparison CPU, not skew.
   - **Why it fails:** the whole state table must fit in every executor's memory.
   - **Takeaway:** the one-game prototype used this plan because one game is tiny. It does not scale.
2. **Keying the join on game removes the predicted bottleneck.** Each row only meets its own game's intervals.
   - **Work done:** about 420 candidates per row, or 1.3 × 10⁹ comparisons for two seasons of trades.
   - **Result:** 8 cores finish that in a few seconds at 1×.
   - **Spread:** sort-merge and window stay within 25% of each other at every scale. Bucketed is up to 1.7× slower. At 8× trades all three are within 15% and their run-to-run ranges overlap.
3. **The winner depends on rows per game.** This is the main change from the one-season benchmark, where trades had only 490 rows per game and the three plans were near-tied.
   - **The two costs:**
     - range join: grows with rows × intervals per game
     - window plan: one sort of rows + intervals per game
   - **Sparse prices (137 rows against 421 intervals per game):** the range join does about 58 k cheap comparisons per game. The window plan must sort and scan all 558 rows, three-quarters of them intervals. Sort-merge wins by 10–15%.
   - **Dense trades (865 rows per game):** the range join's comparisons grow with the row count, while the window plan's sort grows roughly linearly. Window beats sort-merge by 25% at 1×, 19% at 4× and 7% at 8×. Its slowest-stage tasks take about half as long as sort-merge's (p50 8.3 s against 17.0 s at 8×).
   - **At 8×:** wall times converge as all three move 3–4 GB of shuffle data through one laptop's disk and memory.
4. **Time-bucketing did not pay for itself at either density.**
   - **What it saves:** it cuts candidates from about 420 to 1–2 per row.
   - **What it costs:** an explode, a second join key, and 30–140% more shuffle data than sort-merge.
   - **Result:** it was the slowest shuffle-based plan at every prices scale and at 4× and 8× trades.
   - **Where it might pay:** much denser data, such as tick or order-book feeds with ≥10 updates per second (about 100 k rows per game), where the range join would face about 4 × 10⁷ comparisons per game. We have no such data, so that case is untested.
5. **Skew is real but averages out here.**
   - **The skew:** trades per game range up to 3,000, against a median of 865.
   - **Why it averages out:** about 2,450 games are hashed into 32 partitions. The worst stage's slowest task is at most about 2.1× its median across all completed runs.
   - **When it would matter:** with fewer, larger keys, such as joining per market across seasons or with very few shuffle partitions.
   - **Checked since (November 20):** the final adaptive plans show AQE never split a skewed partition, at 8, 24 or 200 shuffle partitions. It only coalesced partitions, at 200, which made the join slower on this machine. See `systems_experiments.md` §C and `benchmark/aqe/plan_*.txt`.

6. **Shuffle hash join, the third algorithm, is 3–8× slower than sort-merge** (added November 21; `systems_experiments.md` §E, `results_shj_*.json`).
   - **Same shuffle, different operator:** it writes the same bytes as sort-merge and does not spill, yet uses 8× the executor time at 8× trades. Hashing a key with ~420 matches per row is the slow part.
   - **It explains broadcast:** its times are close to broadcast's on prices and 2–3× faster on trades, so most of broadcast's penalty is the hash probe, and its out-of-memory failure is the broadcast itself. Shuffle hash finished at 8× trades in 259 s.
   - **A second session moved the 8× ordering.** It reproduced the 1× and 4× orderings of sort-merge and window on both workloads, but at 8× window led on prices (7.8 s vs. 10.3 s) and sort-merge led on trades (32.2 s vs. 48.6 s). Treat the two as tied at 8×; the density effect in finding 3 is supported at 1× and 4×.

**Change from the one-season run** (2024–25 only; archived in `reports/benchmark/one_season_2024-25/`).

| Workload | One season, 8× (median s) | Two seasons, 8× (median s) |
|---|---|---|
| prices | window 4.0, sort-merge 4.5, bucketed 5.1, broadcast 35.9 | sort-merge 6.4, window 7.4, bucketed 8.2, broadcast 72.8 |
| trades | window 7.8, bucketed 7.8, sort-merge 8.1, broadcast 122.8 | window 39.3, sort-merge 42.1, bucketed 44.8, broadcast failed |

- **Prices:** the ordering flipped. Window led by 10% on one season; sort-merge leads by 15% on two. Rows per game did not change (137 against 136), so this flip is a small difference: a 10–15% gap between these two plans is about the size of rep-to-rep variation on this laptop.
- **Trades:** rows per game rose from 490 to 865 and the total grew fourfold. Window's lead held and the broadcast plan failed.

**Decision.** The production pipeline (`spark_pipeline.py`) defaults to **`--strategy window`**.

- **The cost:** on its own minute-price input, sort-merge is 10–15% faster. That is 0.2 s of a 2-minute run.
- **Why keep window:**
  - it is the only plan that wins as rows per game grow, which is the direction the data is going;
  - it has no tuning parameter;
  - it cannot drop rows at bucket boundaries.
- **The alternatives:** `--strategy range` is the choice for sparse inputs where every second counts. `--strategy bucketed` remains available for tick-level data.
- **End-to-end check:** the switch was verified on both seasons. Window run `20261119T215506Z-42e783` and the earlier bucketed run `20261115T195243Z-e811d6` hold identical rows in all five published tables under a bidirectional `exceptAll` (`reports/strategy_comparison.json`). The 148-row reference game still matches exactly.
- **The join's share of the run:** 2.2 s for window against 2.0 s for bucketed, in 124 s and 120 s total runs. The largest stages are price cleaning (23 s) and the quarantine write (31 s). The strategy choice matters at the 4× and 8× scales, not at today's data size.

## Caveats

- **One machine.** Everything ran in local mode on a single laptop. This shows relative plan costs, not cluster scaling. On a real cluster, network shuffle would penalize the shuffle-heavy bucketed plan further, while broadcast would fail at a size set by executor memory rather than laptop memory.
- **Rep-to-rep variation.** Results are single-session medians of 5 reps; broadcast had 3 reps on prices and 1 on trades. Individual reps vary by up to about 25%, and the 8× trades range is wider (bucketed 27.5–56.1 s), most likely because the laptop is near its memory limit there.
- **Capped trades.** The trades workload includes markets whose trades were truncated at 3,000 by the publisher. That is fine for a join benchmark but not for trade-count analysis; see the data contract.
- **Bucketed fix.** The bucketed variant includes the correctness fix in which the open-ended last interval extends to the game's last price bucket.
- **Cached inputs.** Inputs are cached in `data/lake/bench_inputs/`; delete that folder to rebuild them from the current silver tables. The one-season inputs are in `data/lake/bench_inputs_2024-25/` and can be deleted.
