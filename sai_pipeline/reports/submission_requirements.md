# Submission feedback and evidence tracker

## Confirmed professor feedback

"PACELC discussion missing/unclear/does not match the data scenario"

Source: professor feedback supplied by Sai Dinesh in this chat on November 10, 2026. No further rubric items have been supplied.

## Correction

The original proposal only promised a PACELC discussion. The replacement in `pacelc_revision.md` supplies the discussion itself and ties it to the actual static historical workload. Its PC/EC wording is a scoped design intention for authoritative updates, not a claim that Spark, local files, or the entire application have that classification.

| Required clarification | Added evidence or explanation | Status |
|---|---|---|
| Match the real workload | Retrospective, read-heavy inputs; local prototype; distributed deployment pending | Discussion written |
| Explain P/A/C | Authoritative writes stop or wait if required storage coordination is unavailable; operation-specific read behavior | Discussion written; deployment tests pending |
| Explain E/L/C | Preserve write/metadata guarantees while acknowledging coordination cost; immutable cached reads need not sacrifice consistency | Discussion written; latency measurements pending |
| Define consistency accurately | Separate distributed visibility/order from dataset coherence, freshness, sampling and source completeness | Discussion written |
| State concrete application behavior | Immutable run prefixes, manifest-last publication, explicit version reads, atomic create-if-absent commit (safe for concurrent publishers), failure handling | Local Spark output manifest implemented; MinIO and failure tests pending |
| Support platform claims | Abadi's original paper and upstream MinIO documentation/source | Sources checked |
| Avoid overstating the prototype | Partition behaviour claimed only as measured on the 4-node test cluster (one machine, Docker networks) | Scope stated |

## Project changes to make next

1. Extend the implemented local Spark run/manifest pattern to MinIO and a consumer that reads only committed snapshots. The download manifest remains a separate provenance record.
2. Add interrupted-publication and recovery checks before exposing processed datasets to consumers.
3. If a multi-node storage deployment is available, test an actual connectivity partition and record topology and operation outcomes. Otherwise report that distributed behavior was not experimentally evaluated.
4. Record normal-operation object and Spark latency separately. Join speedups are not PACELC consistency measurements.

The discussion now addresses the supplied feedback. The local Spark milestone is documented in `spark_milestone.md`; its exact-match validation is not a distributed consistency experiment. Distributed publication and failure experiments remain incomplete. The earlier PACELC addendum records the design as it stood before this local implementation.

## Update: November 15, 2026

| Item | Status | Evidence |
|---|---|---|
| Manifest-last publication on MinIO | Implemented. The same Hadoop FileSystem code path is used for local disk and `s3a://nba-lake`. | `scripts/lake.py`, `scripts/spark_pipeline.py --storage minio` |
| Consumers read only committed snapshots, and only the objects the manifest lists | Implemented in the analysis reader. | `read_table()` in `scripts/analyze_volatility.py` |
| Interrupted-publication test (crash after the data write, before the manifest) | Run on local disk and on MinIO. | `reports/publication_tests.json` |
| Double-commit refusal | Run on local disk and on MinIO. | `reports/publication_tests.json` |
| Multi-game workload for latency and performance measurements | 1,317 games for 2024–25. | `reports/benchmark_report.md` |
| Replicated storage partition test | ✅ Run November 26 on a 4-node distributed MinIO (Docker, one machine): see the later row. | `partition_test.json` |

## Update: November 19, 2026

| Item | Status | Evidence |
|---|---|---|
| PACELC discussion rewritten from "planned" to implemented, with evidence | Drafted as section 6 of the final report. The November 10 addendum is kept unchanged as the submitted record. | `reports/pacelc_section.md` |
| Normal-operation latency of publication (E/L/C) | Measured on local disk and MinIO, 5 reps each, on the real gold table (363,773 rows). Atomic commit: 1.5 ms locally and 7 ms on MinIO (the old check-then-write took 13 ms). Validate + list + commit: +0.47 s locally (+36% on the write), +0.23 s on MinIO (+9%). Finding the latest run grows by about 5–11 ms per committed run, the price of having no mutable pointer. | `scripts/measure_publication.py`, `reports/publication_latency.json` |
| Multi-game workload | Now both seasons: 2,625 mapped games, all with in-game prices after the ESPN play-clock repairs (Nov 20 whole-game, Nov 28 per-play), 362,805 aligned rows (run `20261128T223758Z-f8077f`); benchmark up to 24.2 M trades (inputs built before the Nov 20 fix: 2,617 games with prices). Spark UI screenshots, stage boundaries, core-count and raw-size runs, and the join benchmark (`results_final_*`), were rerun on the Nov 28 snapshot (`scripts/rerun_final.sh`) | `reports/benchmark_report.md` |
| Replicated storage partition test | ✅ 4-node MinIO, EC:2. With 1 of 4 cut off, the majority publishes and reads normally and the minority can do neither; 20/20 cross-partition commit races are won by the majority; a publisher cut off before committing never becomes visible. In an even split no side can publish and both can still read. | `scripts/test_partition.py`, `partition_test.json` |

## Course requirements (assignment text supplied November 27, 2026)

- **Final submission:** December 2, 2026, 11:59 PM Baltimore time, on Gradescope. **Presentation:** 12/3, 12/8 or 12/10 in class, on the assigned day; 12 minutes plus questions, with a live run of the pipeline (or a slice) with the Spark UI open. No late presentations.
- **Generative AI (policy of 11/13):** allowed to help with phases 1–3, not to "do" the project; **not allowed for Phase 4 (report) or Phase 5 (presentation)**. The AI-drafted prose files (`final_report_draft.md`, `final_report_outline.md` and the narrative `*_report.md` / `*_section.md` write-ups) cannot be used as report or slide text.

### Option B audit (November 27)

| Requirement | Evidence in the repo | Status |
|---|---|---|
| Dataset not used in class | Polymarket NBA (Hugging Face, rev a093af1) + ESPN play-by-play | ✅ |
| Raw size ≥ 10% of RAM (16 GiB → 1.6 GiB) | `raw_size.json` (`scripts/measure_raw_size.py`): 93.0 M Polymarket rows. On disk 1.17 GiB (7%); Parquet uncompressed 2.06 GiB (13%); decoded in memory (Arrow) 16.8 GiB (105%). Spark's compressed cache of 2024–25 prices is 2.9× its file size | ✅ Above the floor once decompressed; only the compressed files are below it |
| ≥ 3 questions | Q1 momentum, Q2 volatility, Q3 reaction speed (proposal) | ✅ |
| Multi-stage, shuffle-inducing Spark jobs | Pipeline: window join `Exchange` by game, groupBy for trade minutes, dedup; partner `16_build_event_price_dataset.py` (joins, Spark) | ✅ Pipeline. Q1/Q2/Q3 statistics after the gold table run in pandas/statsmodels |
| Designed persistent storage (format, partitioning, compaction) | Parquet lake, immutable run prefixes, manifest-last commit, MinIO; gold partitioned by season × month, one compacted file per partition (`repartition` + `sortWithinPartitions`), 18 files | ✅ The proposal said "season and game date"; the change to month is backed by the layout experiment (date gave 422 small files, `systems_experiments.md` §D) |
| Predicted bottleneck on record | Proposal: time join, plus skew from popular games | ✅ Both tested: broadcast time join is the bottleneck (out of memory at 8× trades); skew absent (typical slowest task 1.1× its stage median; reps up to 3.8× are stragglers on identical data). Sort-merge, bucketed and window tied on trades beyond 1× across three runs, incl. the Nov 28 22:10 repeat (`results_quiet_trades.json`) |
| Phase 2: naive baseline per question with `.explain()`, slowest-stage UI screenshot, timing | Earliest runs (Nov 15) have timings only (UI was disabled). Recreated Nov 27 from event logs: `figures/spark_ui/pipeline_no_cache_*` (before: 169.2 s, 174 stages) and `pipeline_after_*` (32.7 s, 94 stages; Nov 28 capture, Docker quit); stage, stage-list and SQL-plan screenshots plus `index.json` | ✅ Recreated, not the original Nov 15 run: say so. Q1/Q3 (partner commit d87c7b3) run in pandas on the shared gold table, so their Spark step is this pipeline; their old Spark job `16_build_event_price_dataset.py` is no longer used (`partner_review.md`, Nov 28) |
| Phase 3: diagnosis, a course fix, before/after number and plan diff | Broadcast → window join (4–18×, plans), caching 263 → 111 s, one-pass quarantine 110.7 → 64.5 s, shuffle partitions × AQE (plans) | ✅ Numbers. Plan diffs exist for the join and AQE; the caching and one-pass diffs come from the UI capture (SQL pages) |
| Phase 4: insights, ≥ 1 figure per question | Q2: `volatility/`, `reaction/`; Q1: `partner/…/results/full_season/final_shared_lake/q1_momentum_comparison.png`; Q3: `…/final_shared_lake/q3_distributed_lag.png` (partner commit 6be0593, rerun on the Nov 28 files) | ✅ Figures exist; report and slides drafted in `submission/` (Nov 28) |
| Phase 4: architecture diagram with stage boundaries | `figures/architecture.png` shows layers and tables but no shuffle boundaries. The real ones, from the recorded pipeline run's final plans: `stage_boundaries.json` (`scripts/extract_stage_boundaries.py`): 11 distinct shuffle keys + broadcasts, each mapped to its code line | ✅ Dec 1: `draw_architecture.py` marks shuffles 1–7 and broadcasts on the diagram, with a legend and the per-plan shuffle counts of the benchmarked joins |
| Phase 4: decision log (format, partitioning, join, caching, cluster sizing) | Layout/encoding (§D), join benchmark, caching (§B), shuffle partitions (§C), cores: `core_scaling.json` — Nov 28: local[2] 38.8 s, [4] 32.8 s, [8] 33.3 s, [10] 33.1 s (median of 3; no gain past the 4 performance cores; identical output) | ✅ |
| Phase 4: bottleneck story | Proposal → benchmark → plans → fix → numbers; UI: `figures/spark_ui/bench_trades_x4_broadcast_*` (Nov 28: slowest stage 8 tasks, 139 s; app 421 s vs 41 s for window) vs `bench_trades_x4_window_*` | Evidence ✅ |
| Phase 4: scaling question (10×/100×) | Measured to 8×: broadcast out of memory at 8× trades; date partitions → small files; 8 shuffle partitions spill; single-file `coalesce(1)` writes for trade minutes and quarantine | Evidence for mechanisms ✅; no 10×/100× run |
| Phase 5: live demo with the Spark UI | `scripts/demo_live.sh`: one season, UI at http://127.0.0.1:4040, held open until Enter; tested Nov 27 | ✅ Script works; rehearse |

## Team sync, November 27 (meeting notes PDF), status on November 28

| Action item | Owner | Status Nov 28 |
|---|---|---|
| Push code to GitHub | Sai | ✅ branch `sai-pipeline`, folder `sai_pipeline/` in josechen16/Polymarket_price_fluctuation_analysis (Nov 28, not Nov 27); merged into `main` with the Nov 28–Dec 1 updates on Dec 1 |
| Push code to GitHub | I Chuan ("Phil" in the notes) | ✅ commits 91d92de–6be0593 (Nov 27–28); 6be0593 reruns Q1/Q3 on the Nov 28 files and adds their write-up `reports/final_report.md` |
| Email the professor about the exact deliverables | I Chuan | open. Ask about the **Dec 2, 11:59 PM** Gradescope submission (the notes say Dec 3, which is the first presentation day), code as GitHub link vs zip, and what "case file" means |
| Shared Google Doc (report) and Google Slides, links to I Chuan | Sai | open |
| I Chuan adds their pipeline results and findings to the report | I Chuan | open; their Q1/Q3 now read our gold table, so rerun on the Nov 28 files first |
| Send the drafted report to I Chuan | Sai | do **not** send `final_report_draft.md` (AI-drafted; 11/13 policy). Share the team's own Google Doc instead |
| Meet at BLC, Sunday Nov 29 | both | planned |

Corrections to the meeting summary: "model accuracy levels off at 53–75% depending on data size" is not what `reaction_report.md` found. The fair model is as accurate as the market (log loss 0.438 vs 0.439); the market absorbs 53% of a scoring minute's model-implied move in that minute and 75% by the next, plateauing near 78%. "Two separate pipelines": I Chuan's final Q1/Q3 (d87c7b3) read the shared gold table, so the report has one pipeline for Q1–Q3, with their earlier pipeline (scripts 11–16) as an independent cross-check whose numbers reproduced (`partner_review.md`).

Demo concern (run time): `scripts/demo_live.sh` runs one season in about 35 s with the Spark UI open, which fits a 3-minute demo; the Spark UI screenshots in `figures/spark_ui/` are the fallback. Presentation length: the notes say about 11 min + a 3-min demo; the assignment text says 12 minutes plus questions with a live run and the Spark UI open. Confirm in the email.

## Update: December 1, 2026 (clarification of 11/30)

Final submission (Dec 2) = Phase 1, Phase 3 and Phase 4 deliverables + code repo on Gradescope; the Phase 4 report must link the data (or include it if the zip is ≤ 100 MB). Slides are not part of it; they are submitted on the presentation day.

| Phase 4 report change | Evidence |
|---|---|
| Data and code links under the title (Hugging Face revision, ESPN API endpoint, GitHub repo + branch) | `scripts/download_data.py`, `scripts/collect_espn.py`, `data/download_manifest.json` |
| Architecture diagram marks the shuffle/stage boundaries | `reports/figures/architecture.png`, `stage_boundaries.json` |
| Decision log rewritten as one paragraph per decision (format, partitioning/compaction, join, caching, cluster sizing + shuffle partitions, storage/publication) | `systems_experiments.md` §B–E, `core_scaling.json`, Table 7 |
| Bottleneck story: Phase 1 prediction (incl. skew), Phase 2 baseline, plan diffs (broadcast vs window; caching: 0 → 20 of 26 queries read a cached table, file input 15.64 → 2.38 GB, shuffle 2.98 → 0.68 GB), before/after UI figure | `reports/caching_plan_diff.json` (`scripts/plan_diff_caching.py`), `figures/spark_ui/pipeline_before_after_stages.png` |
| Draft notes and highlights removed (ESPN reason, division of work, AI-use note) | Sai to check the wording |

**Phase 3 report (Dec 1):** `submission/phase3_report.docx`, built by `submission/build_phase3.js` from the same evidence files: prediction → method → join finding (plans, UI, plan diff, skew) → recomputation finding (caching + one pass, plan/I-O diff, UI before/after) → shuffle partitions × AQE (final-plan excerpt) → before/after table → what the prediction missed → reproduction commands.
