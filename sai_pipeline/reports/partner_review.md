# Cross-check of Q1 (momentum) and Q3 (price settling)

I Chuan's full-season results are in [Polymarket_price_fluctuation_analysis](https://github.com/josechen16/Polymarket_price_fluctuation_analysis) at commit `e8aa4c9` (November 17). They have their own pipeline (scripts 11–22). I rebuilt the key samples from our lake to check the numbers independently. The script is `scripts/review_partner.py`, and the tables it writes are in `reports/partner_review/`.

**Bottom line.** I Chuan's numbers reproduce almost exactly from our independent pipeline. The Q1 coefficient is 1.67 in both, and the Q3 decline is 43.9% in ours against 43.5% in theirs. That means the code does what it says. The problem is the interpretation of each headline, which needs one more control:

- **Q3:** the "settling" is mostly prices freezing during breaks.
- **Q1:** the "momentum" is mostly the value of a point of score margin.

There is also a small fix to the game-to-market matching.

## 1. Game-to-market matching

| | Games |
|---|---:|
| Ours / theirs | 2,626 / 2,575 |
| Same market, same home direction | 2,545 (direction agrees in all 2,545) |
| **Missing from theirs, Thunder 2024–25** | **44** |
| Missing from theirs, other | 12 |
| Different market chosen | 25 |
| Only in theirs (we quarantined: ambiguous double markets) | 5 |

- **Thunder games are missing.** In 2024–25 the Thunder moneylines are labelled `totals` in the dataset, and script 11 keeps only `market_type == "moneyline"`. The Thunder won the 2025 title, so the missing games include playoff and Finals games. We accept a "totals" market only when both outcomes are team names, and check the result against the market's winner.
- **Duplicates are ranked by row count, not volume.** In 25 games with two markets, script 14 picks the market with the most price rows. The dataset samples every market about once a minute whether or not it trades, so a dead market can have as many rows as the live one. In 13 of the 25, their market has six or fewer distinct prices, often fixed at 0.50, with $0 volume. Ours have $47 k–$1.2 M of volume and move to a final settlement. List: `partner_review/mapping_market_differences.csv`.
- **Effect:** small, at about 3% of games, but the Thunder gap is a selection on the best team. **Fix:** use `data/lake/silver/game_market_map.parquet` (2,626 games, every one checked against the recorded winner).

## 2. Q3: what the "43% decline" measures

The headline uses scoring events in quarters 1–3 with no other score for the next 5–60 minutes. Absolute movement falls from 1.12 to 0.63 pp between minutes 1–2 and 2–3 after the event.

That filter selects on the future. In basketball, five minutes without a basket almost always means play has stopped. I split the same sample by what follows each event:

| Sample (rebuilt on our data) | Events | Move, min 1–2 | Move, min 2–3 | Decline |
|---|---:|---:|---:|---:|
| All scoring events | 295,437 | 2.31 | 1.93 | 16% |
| Isolated, Q1–Q3 (their headline) | 5,766 | 1.13 | 0.63 | 44% |
| … next score is in a later period (a quarter's last basket) | 3,626 | 1.08 | 0.57 | 47% |
| … same period, timeout within 3 min | 1,872 | 1.20 | 0.69 | 42% |
| … no period end or timeout follows | 268 | 1.33 | 1.06 | 21% |

**63%** of the headline events are a quarter's last basket, and **95%** are followed by a quarter break or a timeout. The price stops moving because the game has stopped, not necessarily because the market has finished absorbing the basket. The few events with no break show a 21% decline, about the same as all events (16%).

**Suggested redesign.** Stop selecting on future scoring. Regress each clean in-play minute's absolute price change (`abs_change`, `is_break = False` in `gold_minute_features`) on the points scored in that minute and in each of the previous 1–5 minutes, with game fixed effects and game-clustered SEs. The lag at which the coefficients fall to zero answers "within how many minutes has the price finished moving". Using only clean minutes also removes the breaks.

## 3. Q1: momentum or margin?

The model regresses the run team's price change on run points, and the coefficient is 1.70 pp per point. Two things limit what that number means:

1. **The price window is wider than the run.** It runs from the minute before the run starts to five minutes after it ends. In **89%** of runs the other team scores inside that window. The average run is 5.8 points, but the average net margin change over the same window is only 3.35.
2. **A run changes the margin by its own size.** A 10-point run moves the price because the lead changed by 10 points. Testing *momentum* means asking whether a run moves the price more than the same margin change would without a run.

| Model (same controls in all three) | Run points | Net margin change over the window | R² |
|---|---:|---:|---:|
| Original specification | 1.67 [1.61, 1.73] | — | 0.18 |
| Net margin change instead | — | 1.28 [1.25, 1.31] | 0.33 |
| Both | 0.53 [0.48, 0.59] | 1.16 [1.13, 1.19] | 0.33 |

Net margin change explains nearly twice as much variance. Holding it fixed, each run point still carries about **0.5 pp**. That residual is the real momentum question, and it could still be a timing effect: points scored after the run are newer and may not be fully priced by the five-minute mark. Two refinements would separate the explanations:

- end the window before the opponent's next score;
- interact margin change with time remaining or price uncertainty, since a point late in a close game is worth far more than one early (see the volatility report).

## Other notes

- `reports/final_results.md` in their repo is still the 16-game pilot. The full-season results are only in the README and `results/full_season/`. I could not find a "final submission" folder on GitHub, so it may not be pushed yet.
- Q2 appears in both repos. The final report should use the full two-season version in [volatility_report.md](volatility_report.md) and drop the 16-game RQ2.
- For one consistent final pipeline, I Chuan can read `gold_minute_features` and `silver/espn_plays` as described in [data_contract.md](data_contract.md). Its rules are the same as theirs: home-team price direction, minute buckets, and game-clustered errors.

## Re-check of commit d87c7b3 (November 28)

I Chuan's final Q1 and Q3 (`scripts/26_final_shared_lake_analysis.py`) read the `gold_minute_features` and `game_market_map` files we sent (run 20261120T002345Z-acf3d7; its content matches the current run 20261126T143823Z-65ad3b).

| Check | Result |
|---|---|
| Q1 controls for net margin change | Yes. Run-point coefficient 1.74 → 0.32 [0.28, 0.37] pp with net margin change in the model (51,859 runs, 2,591 games). Same direction as our 0.53; the specification differs (verified games only, more controls) |
| Q3 separates breaks | Yes. Minute-level distributed lag on non-break, same-period, 45–75 s steps, game fixed effects: lag 0 = 0.133, lag 1 = 0.084, lags 2–5 ≈ −0.02 pp per point (48,103 minutes, 2,625 games) |
| Q3 reproduces | Yes. Their code on our copy of the gold file gives the same coefficients (differences ≤ 1e-15) |
| Q1 sample: 35 gold games absent | 12 play-in games (season_type 5; not in their ESPN download, probably), 9 games whose whole play clock is 24 h late in raw ESPN (fixed in our silver, not in their raw JSON), 14 games whose scoring plays span more than 5 h (their abnormal-game filter). Excluding them is correct |
| Spark in Q1/Q3 | None in the final path: the statistics run in pandas/statsmodels on the gold table. Their earlier Spark job (`16_build_event_price_dataset.py`) is no longer used. The Spark work behind Q1/Q3 is the shared pipeline, whose plans, UI screenshots and timings are in `figures/spark_ui/` |

**Bug found in our pipeline while checking the 35 games.** 13 games in `silver/espn_plays` have a block of plays whose wallclock is off by about ±24 h (two games: +4 h and +6 h), while the rest of the game is on time. The November 20 fix only shifts games whose *first* play is 20–28 h late. In gold these 13 games have 2,668 rows (0.7%). None fall outside the real game window, but 69% of them carry a game state more than 5 minutes old (7% in other games), because the shifted plays are missing from the real timeline. I Chuan's Q3 barely moves without them (lag 0: 0.1331 → 0.1325; 48,007 minutes, 2,613 games). Their Q1 already excludes all 13. Affected games: 401809978, 401809979, 401809982, 401809983, 401809984, 401809985, 401809986, 401809991, 401809992, 401809993, 401810087, 401810429, 401810430.

**Fixed the same day.** `build_silver.py` now repairs the play clock per play (`repair_play_clock`). Looking at all games, not just these 13, found 19 partly wrong games and one that can't be repaired:
- blocks of plays a day late (10 games, Oct 28–30 2025);
- every play before 00:00 UTC an hour late on March 8, 2026, the US daylight-saving start (5 games);
- isolated plays 0.5–6 h off (5 games, timestamps cleared);
- 401810087, whose second half drifts 2.4–3.4 h with no constant offset, is now quarantined.

New snapshot: local `20261128T223758Z-f8077f`, MinIO `20261128T223933Z-e53244` (identical): 362,805 rows, 2,625 games, stale-state share in the repaired games 7.1% (7.0% elsewhere), the other 2,606 games unchanged row for row. I Chuan's Q3 code on the new files: lag 0 = 0.1332, lag 1 = 0.0835 (48,244 minutes, 2,625 games). New files and a note for I Chuan are in `outbox/`; the Nov 20 files are in `outbox/superseded_20261120/`.
