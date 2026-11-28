# Close games, late games, and market volatility (2024–25 and 2025–26)

**Question (proposal: Market Activity and Volatility).** How does game competitiveness relate to market price volatility and observable trading activity, particularly in close games and late-game situations?

**Data.** The data is the committed gold snapshot `gold_minute_features`, run `20261128T223758Z-f8077f`. The MinIO run `20261128T223933Z-e53244` holds identical rows. It covers two full seasons: all 2,625 mapped games and 362,805 in-game minute prices. Of those, 310,159 are clean one-minute steps from 2,625 games (1,317 in 2024–25 and 1,308 in 2025–26). This run includes 9 games from October 28–30, 2025, whose ESPN play clock was a day late and is now corrected in `build_silver.py`. Before the fix they had no in-game prices; adding them moved no headline number by more than 0.02 pp. The November 28 snapshot also repairs partial play-clock errors in 19 more games and quarantines one (see `data_funnel.md`); that changed no headline number by more than 0.02 pp either. A step counts as clean when it is 50–70 s after the previous sample and the game state is no older than 180 s, which excludes timeouts, quarter breaks and halftime. The script is `scripts/analyze_volatility.py`, and all tables are in `reports/volatility/`.

**Measure.** The measure is |Δ P(home win)| between consecutive minute samples, in percentage points (pp). Intervals are 95% game-clustered bootstrap intervals with 1,000 resamples: whole games are resampled, so correlated minutes within a game are not treated as independent.

## Main result: it replicates across seasons

| | Close, late | Close, earlier | Not close, late | Not close, earlier |
|---|---|---|---|---|
| **2024–25** | **6.87** [6.62, 7.13] | 2.39 [2.35, 2.43] | 0.98 [0.90, 1.06] | 1.60 [1.54, 1.65] |
| **2025–26** | **6.46** [6.24, 6.69] | 2.14 [2.10, 2.18] | 0.93 [0.85, 1.00] | 1.45 [1.41, 1.50] |
| **Pooled** | **6.68** [6.51, 6.84] · 15,958 min · 1,132 games | 2.27 [2.24, 2.30] | 0.96 [0.90, 1.02] | 1.53 [1.49, 1.56] |

Values are mean |Δ P(home win)| per minute in pp, with 95% game-clustered bootstrap intervals. "Late" means ≤ 5 minutes of regulation left, or overtime. "Close" means abs(margin) ≤ 5.

Competitiveness and game time interact, and the pattern holds in both seasons independently. Late in a close game the market-implied win probability moves about **3× as much per minute** as in a close game earlier on, and about **7× as much** as late in a non-close game. Late in a non-close game the market has effectively resolved, with a median move near zero.

2025–26 is about 5–11% calmer than 2024–25 in every cell. The cause could be deeper markets (2025–26 volumes are several times higher) or a different mix of games. We have not tested either explanation.

![Volatility by margin and phase](volatility/volatility_by_margin_phase.png)

The heatmap shows the gradient for both seasons pooled. In a 0–3 point game the mean move rises from 1.5 pp per minute with 36–48 minutes left to **8.5 pp per minute in the final two minutes**. In a 21+ point game it falls toward zero.

![Heatmap](volatility/volatility_heatmap.png)

## Is this just "prices near 50% move more"?

Partly. A close game usually has a price near 50%, where any swing in win probability is larger. `by_uncertainty.csv` therefore compares close and non-close minutes **within the same price band** (both seasons pooled):

| Price band of previous sample | Close | Not close |
|---|---|---|
| 25–75% | 3.02 pp | 2.78 pp |
| 10–25% | 2.74 pp | 1.97 pp |
| 75–90% | 2.27 pp | 1.82 pp |
| <10% or >90% | 1.98–2.41 pp | 0.53–0.58 pp |

Within every band, close-game minutes move more. The gap is small in the 25–75% band and large in the extreme bands, where a close score with a lopsided price usually means a late game with a strong favourite. Price level explains part of the effect, but not all of it. The regression below controls for price level and game together.

## Regression: does the close×late effect survive controls?

`scripts/regress_volatility.py` fits OLS models of y = |Δ P(home win)| per minute (pp). The sample is the same 310,159 clean steps from 2,625 games, and standard errors are clustered by game. Results are in `volatility/regression_table.csv` and `volatility/regression.json`.

| Model | What it adds | close | late | **close × late** | u (price uncertainty) | overtime |
|---|---|---:|---:|---:|---:|---:|
| A | close × late + season | +0.74 | −0.57 | **+4.98** [4.79, 5.17] | — | — |
| B | + u = 4·p(1−p) of the previous price, + overtime | −0.39 | +0.67 | **+4.23** [4.06, 4.39] | +3.28 | +0.95 |
| C | B with the game state at the *start* of the minute | −0.22 | +0.50 | **+4.41** [4.25, 4.58] | +3.10 | +0.98 |
| D | C + game fixed effects (within-game comparison) | −0.22 | +0.38 | **+4.35** [4.18, 4.51] | +2.75 | +0.94 |
| C, 2024–25 only | replication | −0.18 | +0.52 | **+4.51** [4.26, 4.75] | +3.22 | +1.12 |
| C, 2025–26 only | replication | −0.26 | +0.48 | **+4.30** [4.09, 4.51] | +2.98 | +0.85 |

Units are pp per minute; 95% CIs are in brackets. Every coefficient shown has p < 0.003. R² is 0.13 for A, 0.21 for B and C, and 0.13 within-game for D.

![Interaction across specifications](volatility/regression_interaction.png)

**What the models say**

1. **The effect is an interaction, not two separate effects.** Once price uncertainty is controlled (B–D), a close score alone slightly *reduces* movement (−0.2 to −0.4 pp), and late minutes alone add only +0.4 to +0.7 pp. Close and late together add about **+4.4 pp per minute** on top of those. At the same uncertainty (u = 0.75), model C predicts 2.1 pp per minute for an early close minute and 7.1 pp for a late close minute, averaged over seasons. At each group's actual average uncertainty (0.82 early, 0.64 late) it predicts 2.4 and 6.7 pp, matching the raw means.
2. **It is not explained by prices sitting near 50%.** Moving from a near-certain price (u ≈ 0) to 50/50 (u = 1) adds about 3 pp per minute, a large effect of its own. The close×late interaction falls only from 4.98 to 4.23 when u is added.
3. **It is not a mechanical artefact of same-minute scoring.** Using the start-of-minute state (C), which is known before the price move, leaves the interaction at 4.41.
4. **It is not about which games or markets are in the sample.** Game fixed effects (D) compare minutes within the same game, absorbing team quality, market depth, volume and season. The interaction is 4.35.
5. **It is not driven by a few huge jumps.** In model E (D with outcome 100·1[|Δp| ≥ 5 pp]), the base rate of a ≥ 5 pp move is 11.0% per minute. In close games, late minutes raise that probability by **+30.9 points** [late + close×late], and the close×late term alone is +26.2 [25.2, 27.2].
6. **It replicates across seasons**, with 4.51 vs 4.30 and overlapping intervals.

**Interpretation.** This is what a well-functioning market should do. Late in a close game each possession decides more of the outcome, so the true win probability is more sensitive to every basket, and the price must move more. The analysis shows the market's volatility tracks that sensitivity. It does **not** show whether the moves are the right size (over- or under-reaction). That question needs a model of fair win probability, such as one fitted on game state and calibrated against outcomes, and it is a natural joint question with I Chuan's event-response work.

## Trading activity (complete-coverage markets only)

`trades_by_close_late_complete_only.csv` covers 1,440 games whose trade history the publisher labels complete:

| | Late | Earlier |
|---|---|---|
| Close | **8.26 trades/min** [7.86, 8.68] | 4.47 [4.31, 4.61] |
| Not close | 3.00 [2.85, 3.18] | 3.83 [3.71, 3.96] |

Activity follows the same pattern as price movement. **Coverage is very uneven between seasons.** In 2024–25, 1,239 of 1,317 mapped games are complete. In 2025–26 only 201 of 1,308 are, because the publisher caps trade history and 2025–26 markets trade far more (median capped-market volume is 2.4 M USDC). The pooled trade counts are therefore dominated by 2024–25 and by lower-volume 2025–26 games. Treat them as a selected sample, and do not compare trade levels across seasons.

## Example games

![Example games](volatility/example_games.png)

The top panel is the reference game, Timberwolves at Lakers (401704628). The bottom panel is Knicks at Trail Blazers (401705519), the game with the most lead changes. The home price swings between 0.17 and 0.86 in the final minutes of overtime and collapses to 0.005 after the Knicks' go-ahead basket, a 114–113 final.

## Caveats

- These are **descriptive associations**, not causal effects of the score on prices.
- Prices are **minute samples**. Within-minute reaction speed cannot be measured, and several plays can fall between samples.
- Late minutes in close games are rarer: 1,130 games contribute to that cell (577 + 553), versus nearly all games for earlier minutes.
- The thresholds (≤5 points for close, ≤5 minutes for late) were fixed before looking at the results. `by_margin_phase.csv` and `by_minutes_left.csv` show the finer gradient, so the conclusion does not depend on one cutoff.

## Next steps

1. ~~Fit a regression with price-uncertainty and game controls.~~ Done: the interaction is about +4.4 pp per minute in every specification.
2. ~~Add the 2025–26 season.~~ Done: the pattern replicates.
3. Coordinate with I Chuan so that event windows, such as scoring runs, use the same clean-step rules.
4. ~~Over- or under-reaction: compare price moves with a fitted fair win-probability model.~~ Done in [reaction_report.md](reaction_report.md). The larger late, close-game moves are the right size relative to a calibrated model; the same-minute slope is the same (about 0.53) in every close × late cell. Prices absorb about 75% of a scoring minute's model move by one minute later, then stop drifting.
