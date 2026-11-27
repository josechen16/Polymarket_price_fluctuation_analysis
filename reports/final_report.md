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
| Winner-verified game-market mappings | 2,626 |
| Gold minute-level observations | 363,773 |
| Observations flagged as breaks | 35,676 |
| Q1 valid momentum runs | 51,859 |
| Q1 games | 2,591 |
| Q3 valid regression observations | 48,103 |
| Q3 games | 2,625 |

### 1.2 Market Matching and Data Quality

The original independent pipeline matched 2,575 NBA games.
Two major data-quality issues were identified:

- 44 Thunder games were omitted because their moneyline
  markets were incorrectly categorized as totals.
- Duplicate market selection based on price record counts
  could select inactive markets with nearly constant prices.

The revised independent pipeline recovered the missing games
and replaced 19 potentially incorrect market selections,
increasing coverage to 2,619 games.

For the final analysis, both research pipelines use the shared
game_market_map and gold_minute_features datasets.

The shared mapping contains 2,626 unique games, all marked
as winner-verified.

This discrepancy illustrates why independent analytical
pipelines should consume a common validated data layer.
Differences in filtering and market selection can otherwise
produce inconsistent analytical populations.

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

The final Q1 sample contains 51,859 momentum runs across
2,591 NBA games.

| Metric | Baseline | Adjusted |
|---|---:|---:|
| Run coefficient | 1.740580 | 0.324686 |
| Standard error | 0.029906 | 0.024314 |
| 95% CI lower | 1.681965 | 0.277031 |
| 95% CI upper | 1.799195 | 0.372341 |
| R-squared | 0.192123 | 0.438109 |
| Observations | 51,859 | 51,859 |

The baseline model estimates a price reaction of approximately
1.741 percentage points per additional run point.

After controlling for net score margin change, the coefficient
decreases to 0.325 percentage points, representing an
approximately 81.3% reduction.

The adjusted model's net margin coefficient is 1.420
percentage points per additional net point.

Model R-squared increases from 0.192 to 0.438.

Both run coefficients are statistically significant at the
0.001 level.

### 2.4 Robustness Analysis

| Sample | Runs | Baseline Beta | Adjusted Beta | Adjusted R2 |
|---|---:|---:|---:|---:|
| All runs | 51,859 | 1.741 | 0.325 | 0.438 |
| Before last score | 51,244 | 1.736 | 0.325 | 0.453 |
| Non-extreme prices | 47,561 | 1.877 | 0.357 | 0.510 |
| First three quarters | 39,885 | 1.636 | 0.315 | 0.606 |
| Within quarter | 43,832 | 1.628 | 0.228 | 0.419 |

The adjusted momentum coefficient remains positive and
statistically significant across all five specifications.

The adjusted estimates range from approximately 0.228 to
0.357 percentage points per additional run point.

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

The final regression contains 48,103 observations across
2,625 NBA games.

| Lag | Coefficient | Standard Error | 95% CI | p-value |
|---|---:|---:|---|---:|
| 0 | 0.133133 | 0.006615 | [0.120169, 0.146098] | <0.001 |
| 1 | 0.083593 | 0.006646 | [0.070566, 0.096620] | <0.001 |
| 2 | -0.018711 | 0.006944 | [-0.032321, -0.005101] | 0.007048 |
| 3 | -0.020148 | 0.006950 | [-0.033770, -0.006526] | 0.003743 |
| 4 | -0.016019 | 0.006934 | [-0.029611, -0.002428] | 0.020882 |
| 5 | -0.017288 | 0.006592 | [-0.030209, -0.004368] | 0.008729 |

Additional model statistics:

- Within R-squared: 0.012153
- Mean absolute price change: 2.355705 percentage points
- Mean points per observation interval: 2.390204

![Q3 Distributed Lag Regression](../results/full_season/final_shared_lake/q3_distributed_lag.png)

### 3.5 Interpretation

The contemporaneous scoring coefficient is positive and
statistically significant.

The coefficient decreases from 0.1331 at lag zero to
0.0836 at lag one, representing an approximately 37.2%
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
| Observations | 55,368 | 51,859 |
| Baseline coefficient | 1.678 | 1.741 |
| Adjusted coefficient | 0.223 | 0.325 |
| Baseline R2 | 0.180 | 0.192 |
| Adjusted R2 | 0.416 | 0.438 |

Both pipelines show substantial attenuation of the momentum
coefficient after controlling for net score margin change.

### 4.2 Q3 Comparison

| Lag | Independent Pipeline | Shared Lake |
|---|---:|---:|
| 0 | 0.248064 | 0.133133 |
| 1 | 0.156343 | 0.083593 |
| 2 | -0.024877 | -0.018711 |
| 3 | -0.051070 | -0.020148 |
| 4 | -0.041612 | -0.016019 |
| 5 | -0.027244 | -0.017288 |

Both pipelines produce positive coefficients at lags zero
and one, followed by negative coefficients at lags two
through five.

The coefficient magnitudes differ because the pipelines
use different market mappings, observation coverage,
and break-filtering restrictions.

This comparison demonstrates qualitative consistency,
rather than exact numerical replication.

## 5. Limitations

First, the observational research design does not establish
causal relationships between scoring activity and market
price changes.

Second, Q1 excludes 12 games with missing local ESPN files
and 14 games with abnormal scoring-event time spans.
Additional games may not contain eligible momentum runs
with complete price windows.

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

The shared lake therefore provides a common analytical
foundation for integrating Q1, Q2, and Q3 into the final
Big Data Systems project.

## 7. Reproducibility

Final analysis script:

    scripts/26_final_shared_lake_analysis.py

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

