# NBA Prediction Market Analytics: A Scalable Analysis of In-Game Events and Market Price Dynamics

## 1. Introduction

Prediction markets provide a continuously updated estimate of the probability of future outcomes. In professional sports, market prices respond to scoring events, changes in game conditions, and participants' expectations regarding the final result.

This project investigates the relationship between NBA in-game events and Polymarket price movements across the 2024–25 and 2025–26 seasons covered by the dataset.

The project combines large-scale data processing with statistical analysis to address three research questions:

- **Q1:** How does scoring momentum influence prediction market prices after controlling for changes in score differential?
- **Q2:** Market competitiveness, volatility, and trading activity.
- **Q3:** How quickly do prediction market prices respond to scoring events, and how does the response evolve over time?

From a systems perspective, the primary challenge is integrating heterogeneous datasets at scale, including millions of historical market observations, NBA play-by-play records, market metadata, and game schedules.

Apache Spark is used to construct a scalable data processing pipeline, while statistical models are applied to the resulting analytical datasets.

## 2. Dataset Description

### 2.1 Polymarket Dataset

Historical prediction market data were obtained from the publicly available `epinnock/polymarket-nba` dataset on Hugging Face.

The dataset contains market metadata, event information, historical prices, and trading records associated with NBA games.

The price datasets used in the analysis contain:

| Season | Raw Price Records |
|---|---:|
| 2024–25 | 13,105,814 |
| 2025–26 | 69,091,363 |
| Total | 82,197,177 |

The primary attributes include:

- Condition ID
- Token ID
- Timestamp
- Market price
- Price observation fidelity
- Market outcome
- Market metadata

The analysis focuses on game-winner markets, where prices represent market-implied probabilities associated with the two competing teams.

### 2.2 NBA Play-by-Play Dataset

NBA game schedules and play-by-play records were collected through ESPN's API.

Each scoring event contains information about the game, scoring team, game period, game clock, wall-clock timestamp, and updated score.

Wall-clock timestamps allow scoring events to be aligned with prediction market observations using a common UTC time reference.

### 2.3 Integrated Dataset

After market matching, duplicate resolution, and price validation, the integrated dataset contains:

| Dataset Component | Records |
|---|---:|
| Matched NBA games | 2,619 |
| 2024–25 games | 1,313 |
| 2025–26 games | 1,306 |
| Scoring events | 310,808 |
| Price-minute observations | 649,683 |
| Complete five-minute event-price pairs | 306,487 |
| Games with available market prices | 2,619 |

All matched games contain market price observations. The average minute coverage within the four-hour validation window is 238.10 minutes, corresponding to approximately 99.21% coverage.

## 3. System Architecture

The system consists of five major components:

1. Raw data collection and storage
2. Data cleaning and market matching
3. Distributed price processing
4. Temporal event-price integration
5. Statistical analysis and visualization

### 3.1 Data Storage

Historical market prices are stored in Apache Parquet format.

Compared with row-oriented formats such as CSV, Parquet supports column pruning, compression, and efficient analytical queries.

Intermediate datasets are also stored in Parquet, allowing subsequent research tasks to reuse processed data without repeatedly scanning the original historical price datasets.

### 3.2 Apache Spark Processing

The raw price datasets contain more than 82 million observations. Repeatedly loading these datasets into a single in-memory Pandas DataFrame would introduce substantial memory pressure.

Apache Spark is therefore used for the large-scale processing stages, including:

- Filtering historical price observations
- Joining market metadata with price records
- Validating market tokens
- Normalizing market probabilities
- Aggregating observations into minute-level records
- Joining scoring events with historical prices
- Writing reusable analytical datasets

Spark performs these operations through partitioned execution and optimized DataFrame transformations.

The implementation uses local parallel execution, demonstrating how distributed-processing abstractions can support large-scale analytical workloads even within a single-machine environment.

### 3.3 Broadcast Join

The matched game-market mapping is substantially smaller than the historical price dataset.

A broadcast join distributes the smaller mapping table to Spark execution tasks, reducing the need to shuffle the large historical price dataset during market filtering.

This design is particularly appropriate because the final mapping contains only 2,619 matched games, whereas the raw price datasets contain more than 82 million records.

### 3.4 Window Functions and Minute-Level Aggregation

Multiple price observations may exist within the same minute.

Spark window functions are used to select representative observations for each game and minute, prioritizing minute-fidelity records and recent timestamps.

This procedure produces a consistent minute-level representation of market prices and reduces the amount of data required for downstream statistical analysis.

### 3.5 Partitioning Strategy

The price validation and event-price integration stages use 16 and 24 shuffle partitions, respectively.

Partitioning provides parallel execution opportunities while controlling the overhead associated with shuffle operations.

These configurations represent practical implementation choices for the local computing environment rather than experimentally established optimal partition counts.

### 3.6 Hybrid Processing Architecture

The system combines Spark with Pandas and Statsmodels.

Spark handles computationally intensive data preparation, while Pandas and Statsmodels operate on smaller analytical datasets.

This architecture separates large-scale data engineering from statistical modeling and avoids repeatedly processing the complete historical price dataset.

## 4. Data Engineering and Data Quality

### 4.1 Market Matching

NBA games are matched with Polymarket markets using team identities, season information, market metadata, and scheduled game timestamps.

An initial matching procedure identified 2,575 games.

Further inspection revealed that some game-winner markets were incorrectly categorized as totals markets. These markets were identified using their outcome names, allowing 44 previously omitted games to be recovered.

The revised matching procedure increased the dataset to 2,619 games.

### 4.2 Duplicate Market Resolution

Some NBA games were associated with multiple Polymarket markets.

Selecting markets solely according to the number of available price observations was insufficient because inactive markets could contain numerous repeated observations.

The revised market selection procedure considers:

- Number of unique prices
- Historical price range
- Final observed price
- Number of available observations
- Evidence of inactive or constant-price markets

Markets exhibiting meaningful price variation and final prices close to zero or one were preferred when the original selection showed weak evidence of market activity.

Nineteen market selections were replaced using this procedure.

The final mapping contains 2,619 unique games and 2,619 unique market condition IDs.

Final observed prices are used as a proxy for settlement behavior rather than independently verified official settlement outcomes.

### 4.3 Market Probability Normalization

Polymarket price observations may correspond to either the home-team token or the away-team token.

To maintain a consistent interpretation, all prices are converted into home-team implied probabilities.

For home-team token observations:

**P(home win) = P(home token)**

For away-team token observations:

**P(home win) = 1 − P(away token)**

Observations outside the valid probability range are excluded from the analytical price dataset.

Price validation identified 122 invalid price observations and no unknown token observations.

### 4.4 Temporal Event-Price Join

NBA scoring events and market prices are aligned using UTC timestamps.

For each scoring event, the system retrieves representative market prices from the following minute buckets:

- One minute before the event
- One minute after the event
- Two minutes after the event
- Three minutes after the event
- Five minutes after the event

The resulting event-price dataset supports both momentum analysis and market reaction analysis.

Among the 310,808 scoring events, 306,487 contain complete pre-event and five-minute post-event price pairs, representing approximately 98.61% of the extracted scoring events.

## 5. Q1: Scoring Momentum and Market Price Reaction

### 5.1 Research Objective

The first research question investigates whether consecutive scoring runs are associated with changes in prediction market prices.

A secondary objective is to determine whether the observed momentum relationship remains after accounting for actual changes in the score differential during the market reaction window.

### 5.2 Momentum Definition

A scoring run is defined as a sequence of consecutive scoring events by the same team without an intervening scoring event by the opposing team.

The primary analysis focuses on scoring runs of at least four points.

Runs with invalid scoring sequences, excessive durations, or missing required market prices are excluded.

The final analytical sample contains 55,368 valid scoring runs across 2,596 games.

### 5.3 Descriptive Results

| Scoring Run | Number of Runs | Mean Price Reaction (pp) | Median Price Reaction (pp) |
|---|---:|---:|---:|
| 4–6 points | 41,068 | 3.26 | 1.55 |
| 7–9 points | 10,716 | 8.46 | 6.00 |
| 10–14 points | 3,228 | 14.45 | 11.88 |
| 15+ points | 356 | 21.61 | 19.00 |

Larger scoring runs are associated with substantially larger market price movements in favor of the scoring team.

For example, runs of four to six points are associated with an average price increase of 3.26 percentage points, whereas runs of at least 15 points are associated with an average increase of 21.61 percentage points.

However, these descriptive relationships do not distinguish momentum from changes in the underlying score differential.

### 5.4 Baseline Regression

The baseline regression estimates the relationship between scoring-run size and subsequent market price movement.

The explanatory variables include:

- Scoring-run points
- Run duration
- Score differential before the run
- Pre-run market-implied probability
- Game period
- NBA season

Standard errors are clustered at the game level to account for dependence among observations from the same game.

### 5.5 Adjusted Regression

A scoring run directly changes the score differential. Additional scoring events during the price reaction window may also influence market prices.

To account for these factors, the adjusted model introduces the net score margin change between the pre-run and post-run price observation windows.

The adjusted specification is:

Reaction = β₀ + β₁ Run Points + β₂ Duration + β₃ Initial Score Margin + β₄ Initial Probability + β₅ Net Margin Change + Quarter Effects + Season Effects + ε

The coefficient of interest is β₁, which measures the conditional association between scoring-run size and market price movement.

### 5.6 Regression Results

| Metric | Baseline Model | Adjusted Model |
|---|---:|---:|
| Momentum coefficient | 1.6778 | 0.2226 |
| Clustered standard error | 0.0306 | 0.0251 |
| 95% confidence interval | [1.6177, 1.7378] | [0.1734, 0.2719] |
| R² | 0.1802 | 0.4157 |
| Observations | 55,368 | 55,368 |
| Games | 2,596 | 2,596 |

The estimated momentum coefficient decreases from 1.6778 to 0.2226 percentage points per run point after controlling for the net score margin change.

This represents an attenuation of approximately 86.7%.

Meanwhile, the model's explanatory power increases substantially, with R² increasing from 0.1802 to 0.4157.

The adjusted momentum coefficient remains statistically significant at the 0.1% level.

### 5.7 Robustness Analysis

Additional regressions are performed using alternative sample restrictions.

| Sample | Baseline Coefficient | Adjusted Coefficient |
|---|---:|---:|
| All valid runs | 1.6778 | 0.2226 |
| Before final scoring event | 1.7170 | 0.2642 |
| Before final score, non-extreme prices | 1.9231 | 0.3404 |
| First three quarters | 1.6197 | 0.2594 |
| Within-quarter runs | 1.6242 | 0.1922 |

Across all sample specifications, controlling for net score margin change substantially reduces the estimated momentum coefficient.

The remaining coefficients are consistently positive and statistically significant.

### 5.8 Interpretation

The results suggest that a substantial portion of the original momentum relationship reflects changes in the actual game state rather than an independent momentum effect.

Nevertheless, the remaining positive association indicates that scoring sequences may contain additional information associated with market price movements.

Because the analysis is observational and the net score margin change is measured over the reaction window, the adjusted coefficient should not be interpreted as a causal estimate of momentum or trader psychology.

## 6. Q2: Market Competitiveness, Volatility, and Trading Activity

*Reserved for the analysis and results provided by Sai.*

## 7. Q3: Market Reaction and Price Stabilization

### 7.1 Research Objective

The third research question examines how market prices respond to scoring events and how the magnitude of subsequent price movements evolves over time.

The analysis investigates whether the initial market response is followed by progressively smaller price adjustments.

### 7.2 Event Study

For each scoring event, market price changes are measured relative to the pre-event market price.

Price changes are aligned with the scoring team's direction so that positive values represent market movements in favor of the scoring team.

The final event-study sample contains 302,787 valid scoring events across 2,596 games.

An additional sample of 6,889 isolated scoring events is constructed to examine market behavior when no additional scoring event occurs within the following five minutes, subject to additional cleaning restrictions.

### 7.3 Cumulative Market Response

| Observation Horizon | All Events (pp) | Isolated Events (pp) |
|---|---:|---:|
| +1 minute | 1.7579 | 2.7490 |
| +2 minutes | 2.1007 | 3.4461 |
| +3 minutes | 2.1354 | 3.6426 |
| +5 minutes | 2.1919 | 3.9219 |

The results indicate that the largest observed cumulative adjustment occurs near the scoring event, followed by smaller additional changes.

The initial observation window extends from the preceding minute bucket to the first post-event minute bucket. Therefore, these results should not be interpreted as exact one-minute reaction times.

### 7.4 Preliminary Stabilization Test

The preliminary stabilization analysis compares absolute market price movements between the first-to-second-minute and second-to-third-minute post-event intervals.

| Sample | Events | Mean Movement: 1–2 min (pp) | Mean Movement: 2–3 min (pp) | Relative Decline |
|---|---:|---:|---:|---:|
| All events | 302,787 | 2.2747 | 1.9074 | 16.15% |
| Isolated events | 6,889 | 1.3973 | 0.9073 | 35.07% |
| Isolated events, first three quarters | 5,661 | 1.1211 | 0.6322 | 43.61% |

Although these results suggest declining market price movements, isolated scoring events may disproportionately occur near quarter breaks or other interruptions.

Consequently, the preliminary stabilization estimates may overstate the extent of market stabilization during active gameplay.

### 7.5 Within-Quarter Sample Construction

To reduce potential confounding from quarter breaks, the revised analysis restricts event observation windows to the interval between the first and last recorded scoring events of the same quarter.

Only regulation periods and valid scoring events are included.

This procedure produces:

- 209,521 within-quarter scoring events
- 2,596 NBA games
- 838,084 event-interval regression observations

The restriction reduces the influence of quarter breaks, although it does not eliminate all interruptions during gameplay.

### 7.6 Event-Based Lag Regression

The revised regression examines how the relationship between points scored and market price adjustments differs across subsequent observation intervals.

The model incorporates:

- Interval-specific scoring coefficients
- Interval indicators
- Game fixed effects
- Game-clustered standard errors

Game fixed effects are absorbed through within-game demeaning rather than explicitly constructing thousands of game-level dummy variables.

This reduces the dimensionality of the regression design matrix while controlling for time-invariant differences between games.

The specification is an event-based lag regression rather than a conventional minute-level distributed lag model. Multiple event observation windows may overlap.

### 7.7 Regression Results

| Observation Interval | Scoring Coefficient | Standard Error | 95% Confidence Interval |
|---|---:|---:|---:|
| Initial response | 0.5803 | 0.0188 | [0.5435, 0.6172] |
| 1–2 minutes | 0.1846 | 0.0139 | [0.1574, 0.2118] |
| 2–3 minutes | 0.0384 | 0.0126 | [0.0137, 0.0630] |
| 3–5 minutes, per minute | 0.0320 | 0.0087 | [0.0149, 0.0490] |

All four scoring coefficients are statistically significant at the 1% level.

The initial coefficient represents the price change between the pre-event and first post-event minute buckets, rather than a standardized one-minute response.

The subsequent coefficients indicate that the association between scoring events and additional market price changes becomes substantially smaller over time.

### 7.8 Within-Quarter Absolute Price Movement

| Observation Interval | Mean Absolute Movement (pp) |
|---|---:|
| Initial response | 3.4490 |
| 1–2 minutes | 2.3330 |
| 2–3 minutes | 1.9617 |
| 3–5 minutes, per minute | 1.3579 |

Between the comparable one-minute intervals of 1–2 minutes and 2–3 minutes, average absolute price movement decreases by approximately 15.9%.

This provides descriptive evidence of declining price adjustments even after restricting the analysis to within-quarter observation windows.

### 7.9 Interpretation

The findings suggest that prediction market prices incorporate scoring-related information relatively quickly at the available observation frequency.

Subsequent market price adjustments are generally smaller than the initial response.

However, declining price movements alone do not establish market efficiency. The analysis does not directly measure information-processing latency, trading profitability, or the causal effect of individual scoring events.

## 8. Big Data System Design and Scalability

### 8.1 Data Reduction

The processing pipeline reduces 82,197,177 raw historical price observations to 649,683 game-minute observations.

This corresponds to approximately a 126.5-fold reduction in record count through market filtering and temporal aggregation.

The resulting analytical datasets are sufficiently compact for statistical modeling using conventional Python libraries.

This reduction represents a transformation in record count, not a measured storage compression ratio.

### 8.2 Computational Design Decisions

Several design decisions were motivated by the scale of the historical price dataset.

| System Challenge | Implemented Solution |
|---|---|
| Large historical price dataset | Spark DataFrame processing |
| Repeated raw data scans | Reusable Parquet datasets |
| Large-to-small table integration | Broadcast join |
| Multiple observations per minute | Spark window functions |
| Inconsistent market outcomes | Token normalization |
| Event-price timestamp alignment | UTC-based temporal joins |
| Thousands of game fixed effects | Within-game demeaning |
| Correlated game observations | Game-clustered standard errors |

### 8.3 Reproducibility and Modular Design

The pipeline separates market preparation, game matching, price validation, event-price integration, and statistical modeling into individual scripts.

This modular structure allows downstream datasets to be regenerated when upstream matching or cleaning decisions are revised.

Following corrections to market matching and duplicate market selection, the downstream processing pipeline was successfully rerun to regenerate the Q1 and Q3 analytical results.

### 8.4 Performance Evaluation

The current implementation demonstrates successful processing of more than 82 million historical price observations using Spark in a local computing environment.

However, systematic runtime comparisons, partition-count experiments, shuffle-volume measurements, and spill measurements have not been established in the reported results.

Therefore, the project demonstrates practical large-scale data processing capability but does not claim experimentally verified Spark speedup or optimal partition configurations.

## 9. Limitations

Several limitations should be considered when interpreting the results.

First, minute-level price observations limit the temporal precision of market reaction measurements.

Second, market selection uses historical price behavior and final observed prices as settlement proxies. Official settlement outcomes have not been independently verified for every selected market.

Third, scoring-run size and score differential changes are closely related. The adjusted momentum regression estimates conditional associations rather than causal effects.

Fourth, the within-quarter restriction uses the first and last scoring events as approximate quarter boundaries. Timeouts and other interruptions may remain within the analytical sample.

Fifth, the event-based lag regression does not explicitly model every scoring event occurring within overlapping reaction windows. A conventional minute-level distributed lag model could provide a more comprehensive treatment of concurrent scoring information.

Finally, although Spark enables the successful processing of the historical price datasets, further benchmarking would be required to quantify performance improvements and identify optimal execution configurations.

## 10. Conclusion

This project develops a scalable analytical pipeline integrating NBA play-by-play events with historical Polymarket prices.

The system processes more than 82 million historical price observations and constructs an integrated dataset containing 2,619 matched NBA games, 310,808 scoring events, and 649,683 minute-level market observations.

The momentum analysis demonstrates that larger scoring runs are associated with larger market price movements. However, controlling for net score margin changes reduces the estimated momentum coefficient by approximately 86.7%, suggesting that changes in the underlying game state explain much of the original relationship.

The market reaction analysis indicates that scoring-related price adjustments become smaller across subsequent observation intervals. This pattern remains observable after restricting event windows to the same quarter and incorporating game fixed effects and game-clustered standard errors.

From a systems perspective, the project demonstrates the practical integration of Apache Spark, Parquet storage, broadcast joins, window functions, temporal joins, and statistical modeling within a modular analytical pipeline.

The combination of scalable data engineering and statistical analysis provides a foundation for studying information incorporation and price dynamics in sports prediction markets.

*The final group conclusion should additionally incorporate the findings from Q2.*

## References

1. Polymarket NBA Dataset. Hugging Face. https://huggingface.co/datasets/epinnock/polymarket-nba
2. ESPN NBA Game Schedule and Play-by-Play API.
3. Apache Spark Documentation. https://spark.apache.org/docs/latest/
4. Apache Parquet Documentation. https://parquet.apache.org/
5. Statsmodels Documentation. https://www.statsmodels.org/
