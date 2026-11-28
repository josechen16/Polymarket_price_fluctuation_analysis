# NBA Prediction Market Analytics
## Q1 and Q3: Final Research Results

## 1. Dataset and Shared Lake Integration

This study examines how NBA in-game scoring events and scoring
runs are associated with prediction market price dynamics
during the 2024-25 and 2025-26 NBA seasons.

The analysis combines ESPN play-by-play data with Polymarket
historical prices using a shared validated data lake.

### 1.1 Final Dataset

| Dataset | Records |
|---|---:|
| Winner-verified game-market mappings | 2,625 |
| Gold minute-level observations | 362,805 |
| Observations flagged as breaks | 33,895 |
| Q1 valid momentum runs | 51,830 |
| Q1 games | 2,591 |
| Q3 valid regression observations | 48,244 |
| Q3 games | 2,625 |

### 1.2 Market Matching and Data Quality

The original independent pipeline matched 2,575 NBA games.
Two major data-quality issues were identified:

- 44 Thunder games were omitted because their moneyline
  markets were incorrectly categorized as totals.
- Duplicate market selection based on price record counts
  could select inactive markets with nearly constant prices.

The revised independent pipeline expanded game coverage
and replaced 19 potentially incorrect market selections,
increasing coverage to 2,619 games.

For the final analysis, both research pipelines use the shared
game_market_map and gold_minute_features datasets.

The shared mapping contains 2,625 unique games, all marked
as winner-verified.

This discrepancy illustrates why independent analytical
pipelines should consume a common validated data layer.
Differences in filtering and market selection can otherwise
produce inconsistent analytical populations.

### 1.3 Timestamp Correction and Execution Architecture

The shared pipeline maintainer identified erroneous ESPN wall-clock
timestamps in 19 games, including day-late blocks on October 28-30,
2025, an hour offset on March 8, 2026 (daylight saving transition),
and individual plays with multi-hour offsets. These errors caused stale
scores in the gold table. The upstream pipeline was corrected, and
unrepairable game 401810087 was quarantined. The maintainer reported
identical local and MinIO reruns under run ID `20261128T223758Z-f8077f`.

Spark builds the shared gold table upstream. The final Q1/Q3 script
uses pandas and statsmodels for downstream statistical analysis; the
older independent Spark event-price pipeline is retained for comparison.
The corrected shared inputs were used to rerun both analyses. The main
findings remain unchanged.

The shared lake provides consistent market identifiers,
home-team price orientation, score alignment, and break
indicators for downstream research.

## 2. Q1: Momentum and Market Price Reaction

### 2.1 Research Question

How are consecutive scoring runs associated with prediction
market price changes after controlling for the actual change
in score margin?

### 2.2 Methodology

A momentum run is defined as consecutive scoring events by
the same team totaling at least four points without an
intervening opponent scoring event.

Runs exceeding 20 minutes of wall-clock time are excluded.

The price reaction window begins one minute bucket before
the run starts and ends five minute buckets after the run ends.

Price reactions are expressed in percentage points from the
perspective of the team making the scoring run.

The baseline regression includes:

- Run points
- Run duration
- Score margin before the run
- Pre-run market probability
- Quarter fixed effects
- Season fixed effects

The adjusted model additionally controls for the net change
in score margin across the entire price reaction window.

Standard errors are clustered by game.

This adjustment is important because the opposing team may
score during the reaction window. Run size alone therefore
does not fully describe the information reflected in market
prices.

### 2.3 Main Results

The final Q1 sample contains 51,830 momentum runs across
2,591 NBA games.

| Metric | Baseline | Adjusted |
|---|---:|---:|
| Run coefficient | 1.741541 | 0.320397 |
| Standard error | 0.029913 | 0.024203 |
| 95% CI lower | 1.682913 | 0.272961 |
| 95% CI upper | 1.800170 | 0.367834 |
| R-squared | 0.192247 | 0.439181 |
| Observations | 51,830 | 51,830 |

The baseline model estimates a price reaction of approximately
1.742 percentage points per additional run point.

After controlling for net score margin change, the coefficient
decreases to 0.320 percentage points, representing an
approximately 81.6% reduction.

The adjusted model's net margin coefficient is 1.425
percentage points per additional net point.

Model R-squared increases from 0.192 to 0.439.

Both run coefficients are statistically significant at the
0.001 level.

### 2.4 Robustness Analysis

| Sample | Runs | Baseline Beta | Adjusted Beta | Adjusted R2 |
|---|---:|---:|---:|---:|
| All runs | 51,830 | 1.742 | 0.320 | 0.439 |
| Before last score | 51,216 | 1.737 | 0.321 | 0.454 |
| Non-extreme prices | 47,564 | 1.876 | 0.355 | 0.511 |
| First three quarters | 39,866 | 1.636 | 0.311 | 0.608 |
| Within quarter | 43,790 | 1.629 | 0.227 | 0.420 |

The adjusted momentum coefficient remains positive and
statistically significant across all five specifications.

The adjusted estimates range from approximately 0.227 to
0.355 percentage points per additional run point.

![Q1 Regression Comparison](../results/full_season/final_shared_lake/q1_momentum_comparison.png)

### 2.5 Interpretation

Most of the original association between scoring runs and
market price reactions is explained by changes in score margin.

Nevertheless, a smaller positive association remains after
controlling for the net margin change.

The results suggest that the sequence of scoring events may
contain information beyond the aggregate score change.

However, the remaining coefficient should not be interpreted
as a causal momentum effect. Unobserved game conditions,
time remaining, market liquidity, and other factors may
also influence the estimated association.

## 3. Q3: Market Price Stabilization

### 3.1 Research Question

How long does the positive association between scoring
activity and prediction market price volatility persist?

### 3.2 Motivation

The original event-study approach examined scoring events
followed by five minutes without another scoring event.

However, this selection disproportionately included events
near quarter endings and other interruptions in play.

Consequently, the observed decline in price volatility could
partly reflect periods when basketball activity had stopped,
rather than the market absorbing new information.

To address this issue, the final analysis replaces the
isolated-event specification with a minute-level distributed
lag regression.

### 3.3 Methodology

The dependent variable is the absolute change in home-team
market probability between consecutive price observations,
expressed in percentage points.

The explanatory variables are the total points scored by
both teams during the current observation interval and
each of the previous five intervals.

The regression specification is:

    AbsolutePriceChange(g,t)
        = GameFixedEffect(g)
        + beta0 * Points(g,t)
        + beta1 * Points(g,t-1)
        + beta2 * Points(g,t-2)
        + beta3 * Points(g,t-3)
        + beta4 * Points(g,t-4)
        + beta5 * Points(g,t-5)
        + error(g,t)

Game fixed effects are absorbed through within-game demeaning.

Standard errors are clustered by game.

The sample is restricted to observations satisfying the
following conditions:

- Regulation periods only.
- Current and previous observations are not flagged as breaks.
- Consecutive observations belong to the same quarter.
- Price observation gaps are between 45 and 75 seconds.
- Previous price timestamps are consistent with the data.
- Game time advances between observations.
- Score changes are non-negative.
- All six scoring intervals satisfy the validity restrictions.

These restrictions prevent lagged variables from crossing
flagged breaks, quarter boundaries, or invalid data gaps.

### 3.4 Main Results

The final regression contains 48,244 observations across
2,625 NBA games.

| Lag | Coefficient | Standard Error | 95% CI | p-value |
|---|---:|---:|---|---:|
| 0 | 0.133195 | 0.006610 | [0.120239, 0.146151] | <0.001 |
| 1 | 0.083508 | 0.006636 | [0.070501, 0.096515] | <0.001 |
| 2 | -0.018969 | 0.006936 | [-0.032563, -0.005375] | 0.006241 |
| 3 | -0.020022 | 0.006932 | [-0.033609, -0.006434] | 0.003876 |
| 4 | -0.015720 | 0.006921 | [-0.029285, -0.002155] | 0.023123 |
| 5 | -0.017099 | 0.006582 | [-0.030000, -0.004198] | 0.009385 |

Additional model statistics:

- Within R-squared: 0.012166
- Mean absolute price change: 2.356859 percentage points
- Mean points per observation interval: 2.389769

![Q3 Distributed Lag Regression](../results/full_season/final_shared_lake/q3_distributed_lag.png)

### 3.5 Interpretation

The contemporaneous scoring coefficient is positive and
statistically significant.

The coefficient decreases from 0.1332 at lag zero to
0.0835 at lag one, representing an approximately 37.3%
reduction.

From lag two onward, the estimated coefficients become
negative and substantially smaller in magnitude than the
contemporaneous coefficient.

These results indicate that the positive association between
scoring activity and market price volatility is concentrated
in the current and immediately following observation intervals.

The results do not establish that prices fully stabilize
after two minutes, because the later coefficients remain
statistically distinguishable from zero.

Negative coefficients indicate lower conditional absolute
price movement, rather than a reversal in price direction.

The relatively low within R-squared also indicates that
scoring activity alone explains only a small proportion
of within-game price volatility.

## 4. Independent Pipeline Comparison

The independent pipeline provides a useful comparison with
the final shared-lake results.

### 4.1 Q1 Comparison

| Metric | Revised Independent | Shared Lake |
|---|---:|---:|
| Observations | 55,368 | 51,830 |
| Baseline coefficient | 1.678 | 1.742 |
| Adjusted coefficient | 0.223 | 0.320 |
| Baseline R2 | 0.180 | 0.192 |
| Adjusted R2 | 0.416 | 0.439 |

Both pipelines show substantial attenuation of the momentum
coefficient after controlling for net score margin change.

### 4.2 Q3 Comparison

| Lag | Independent Pipeline | Shared Lake |
|---|---:|---:|
| 0 | 0.248064 | 0.133195 |
| 1 | 0.156343 | 0.083508 |
| 2 | -0.024877 | -0.018969 |
| 3 | -0.051070 | -0.020022 |
| 4 | -0.041612 | -0.015720 |
| 5 | -0.027244 | -0.017099 |

Both pipelines produce positive coefficients at lags zero
and one, followed by negative coefficients at lags two
through five.

The coefficient magnitudes may differ because the pipelines
use different market mappings, observation coverage,
and break-filtering restrictions.

This comparison demonstrates qualitative consistency,
rather than exact numerical replication.

### 4.3 Robustness to Upstream Timestamp Corrections

The final shared-lake analysis was repeated after correcting
the ESPN timestamp errors and quarantining one game.

| Metric | Previous Shared Lake | Corrected Shared Lake |
|---|---:|---:|
| Mapped games | 2,626 | 2,625 |
| Gold observations | 363,773 | 362,805 |
| Q1 momentum runs | 51,859 | 51,830 |
| Q1 baseline coefficient | 1.740580 | 1.741541 |
| Q1 adjusted coefficient | 0.324686 | 0.320397 |
| Q1 adjusted R2 | 0.438109 | 0.439181 |
| Q3 observations | 48,103 | 48,244 |
| Q3 lag 0 | 0.133133 | 0.133195 |
| Q3 lag 1 | 0.083593 | 0.083508 |
| Q3 lag 2 | -0.018711 | -0.018969 |
| Q3 lag 3 | -0.020148 | -0.020022 |
| Q3 lag 4 | -0.016019 | -0.015720 |
| Q3 lag 5 | -0.017288 | -0.017099 |

The corrections improve upstream data quality without
materially changing either research conclusion.

The shared pipeline maintainer also independently executed
the Q3 analysis using the corrected gold table and obtained
consistent results.

## 5. Limitations

First, the observational research design does not establish
causal relationships between scoring activity and market
price changes.

Second, Q1 excludes 12 games with missing local ESPN files
and 13 games with abnormal scoring-event time spans.
The remaining nine games do not contribute eligible runs.
The shared pipeline maintainer identified day-late raw ESPN
timestamps among previously excluded games.

The 12 missing files were identified by the maintainer as
play-in games. Q1 is restricted to games with available
local ESPN files and eligible runs; regular-season-only
coverage has not been independently established.

The within-quarter robustness sample covers 2,589 games;
the other Q1 specifications cover 2,591 games.

Third, the Q3 break indicators are inherited from the shared
lake. Although the analysis also requires advancing game
time, partial timeout intervals may remain.

Fourth, the strict requirement for six consecutive valid
intervals substantially reduces the Q3 sample. The resulting
estimates therefore apply to the selected observation
intervals rather than all NBA game minutes.

Fifth, minute-level price observations cannot identify
sub-minute market reaction times. The 45-75 second interval
restriction also means that lag lengths are approximate.

Finally, the analysis does not directly establish market
efficiency or profitable trading opportunities.

## 6. Conclusion

The final analysis provides two main findings.

Q1 shows that changes in score margin explain most of the
original relationship between scoring runs and market price
reactions. A smaller positive momentum-related association
remains after controlling for net margin changes.

Q3 shows that scoring-related increases in absolute market
price movement are concentrated in the current and next
observation intervals. Later lag coefficients are smaller
and negative, rather than statistically equal to zero.

From a data systems perspective, the transition from
independent pipelines to a shared validated lake improves
consistency in market selection, score alignment, price
orientation, and break filtering.

The upstream timestamp correction further demonstrates
the importance of temporal data validation in large-scale
analytical systems.

The shared lake therefore provides a common analytical
foundation for integrating Q1, Q2, and Q3 into the final
Big Data Systems project.

## 7. Reproducibility

Final analysis script:

    scripts/26_final_shared_lake_analysis.py

Shared lake run ID: `20261128T223758Z-f8077f`

Required shared lake inputs:

    data/processed/shared_lake/game_market_map.parquet
    data/processed/shared_lake/gold_minute_features.parquet

Q1 additionally requires ESPN play-by-play JSON files under:

    data/raw/nba/full_season/games/

Execution:

    python3 scripts/26_final_shared_lake_analysis.py

Final analytical outputs:

    results/full_season/final_shared_lake/

The earlier independent pipeline results are retained for
comparison and data-quality evaluation.

## References

- Polymarket NBA Historical Dataset:
  https://huggingface.co/datasets/epinnock/polymarket-nba
- ESPN NBA Play-by-Play Data
- Apache Spark: https://spark.apache.org/
- Apache Parquet: https://parquet.apache.org/
- Statsmodels: https://www.statsmodels.org/
