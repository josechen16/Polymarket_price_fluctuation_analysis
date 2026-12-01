# NBA Polymarket Analytics with Apache Spark

Big Data Systems — Final Project
Johns Hopkins University

## Repository Structure

| Path | Contents |
|---|---|
| scripts/ | Data preparation, independent pipeline and Q1/Q3 analysis |
| results/full_season/final_shared_lake/ | Final Q1 and Q3 results |
| results/full_season/q1_momentum_clean/ | Independent Q1 cross-check |
| results/full_season/q3_minute_lag/ | Independent Q3 cross-check |
| sai_pipeline/ | Shared Spark pipeline, Q2 and systems experiments |
| reports/ | Working analysis notes |

## Data Sources

- Polymarket NBA Dataset:
  https://huggingface.co/datasets/epinnock/polymarket-nba
- ESPN NBA schedules and play-by-play data.

Large datasets are excluded from Git.

See [Pipeline Setup](sai_pipeline/README.md) for data acquisition,
environment setup and pipeline execution.

## Final Analysis

- Q1 and Q3:
  [Analysis script](scripts/26_final_shared_lake_analysis.py)
- Q1 and Q3:
  [Final results](results/full_season/final_shared_lake/)
- Q2:
  [Volatility results](sai_pipeline/reports/volatility/)

Shared lake snapshot: 20261128T223758Z-f8077f

## Phase 3 — Performance Diagnosis and Optimization

- [Join benchmarks](sai_pipeline/reports/benchmark/)
- [Benchmark evidence](sai_pipeline/reports/benchmark_report.md)
- [Spark UI screenshots](sai_pipeline/reports/figures/spark_ui/)
- [Caching benchmark](sai_pipeline/reports/caching_benchmark.json)
- [Caching plan comparison](sai_pipeline/reports/caching_plan_diff.json)
- [One-pass optimization](sai_pipeline/reports/quarantine_onepass_comparison.json)

## Phase 4 — Systems Evidence

- [Architecture diagram](sai_pipeline/reports/figures/architecture.png)
- [Stage boundaries](sai_pipeline/reports/stage_boundaries.json)
- [Systems experiments](sai_pipeline/reports/systems_experiments.md)
- [Storage layout benchmark](sai_pipeline/reports/layout_benchmark.json)
- [Core scaling](sai_pipeline/reports/core_scaling.json)
- [Storage comparison](sai_pipeline/reports/storage_comparison.json)
- [Atomic commit tests](sai_pipeline/reports/commit_race.json)
- [Network partition tests](sai_pipeline/reports/partition_test.json)
- [Submission evidence tracker](sai_pipeline/reports/submission_requirements.md)

## Live Demo

Complete the environment and data setup described in
sai_pipeline/README.md before running:

    cd sai_pipeline
    sh scripts/demo_live.sh

Spark UI: http://localhost:4040

Press Enter after the demonstration to stop the session.

## Reproducibility

The shared Spark pipeline produces the validated gold table.
Final statistical analyses consume this shared dataset.

The earlier independent pipeline is retained for cross-validation.
