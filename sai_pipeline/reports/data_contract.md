# Shared data contract: `gold_minute_features`

This is the analysis table for both of us. I Chuan's event-response work and Sai's volatility work read the same rows, so price direction, timestamps and game-state rules stay consistent.

**Where it lives.** It is in `data/lake/runs/<run_id>/gold_minute_features/`, partitioned by `season=` and `game_month=`. In MinIO the same path is under `s3a://nba-lake/runs/<run_id>/`. Read only a run that has a `_manifest.json`. The latest committed run is the one whose manifest has the latest `committed_at_utc`; do not sort folder names, because test runs (`crashtest-*`) sort after real ones. The manifest records row counts, validation results and definitions.

**Grain.** One row is one sampled minute-fidelity Polymarket price for one game's moneyline market. Only prices between the game's first and last recorded ESPN play are included, and both ends are inclusive. The two-season snapshot has **362,805 rows across all 2,625 mapped games**, with 1,317 games in 2024–25 and 1,308 in 2025–26 (run `20261128T223758Z-f8077f`). For 9 games (October 28–30, 2025) ESPN stamped every play a day late; `build_silver.py` shifts those play clocks back 24 h, and `espn_games.play_clock_shift_hours = -24` marks them (see `reports/data_funnel.md`). Since November 28 the same file also repairs partial errors per play (blocks a day or an hour late, isolated plays 0.5–6 h off) and counts them in `plays_clock_shifted`, `plays_clock_dst_shifted` and `plays_clock_cleared`; a play whose clock was cleared has a null `wallclock_utc` and is skipped by the join. Filter on the `season` partition column to use one season.

```python
import glob, json, pandas as pd
manifests = [(json.load(open(m))["committed_at_utc"], m) for m in glob.glob("data/lake/runs/*/_manifest.json")]
run = max(manifests)[1].rsplit("/", 1)[0]
df = pd.read_parquet(f"{run}/gold_minute_features")
# or: from analyze_volatility import committed_run, read_table  (reads only the files the manifest lists)
```

| Column | Meaning |
|---|---|
| `espn_game_id` | ESPN event ID. This is the game key. |
| `condition_id`, `token_id` | Polymarket market and the outcome token whose price was observed. |
| `price_ts` | UTC timestamp of the sampled price, about once per 60 s. |
| `price` | Raw price of the observed token, in [0, 1]. Out-of-range rows are quarantined. |
| **`home_price`** | **Market-implied P(home team wins).** It equals `price` when the observed token is the home team; otherwise it is `1 - price`. Use this column, not `price`. |
| `play_id`, `sequence_number`, `event_ts` | The most recent ESPN play at or before `price_ts`. When plays share a timestamp, the highest sequence number wins. A future play is never used. |
| `period`, `clock_remaining`, `clock_seconds_remaining` | Game clock at that play. Periods above 4 are overtime. |
| `game_seconds_elapsed` | Game-clock seconds elapsed. Regulation is 2,880 s and each overtime adds 300 s. |
| `home_score`, `away_score`, `home_score_margin` | Score after that play. Margin is home minus away. |
| `event_type` | ESPN play type, such as "Jump Shot", "Full Timeout" or "Substitution". |
| `seconds_since_last_play` | Age of the game state when the price was sampled. |
| `prev_price_ts`, `prev_home_price`, `gap_seconds` | Previous sampled price in the same game. |
| `home_price_change`, `abs_change` | Change in `home_price` from the previous sample, as a fraction. Multiply by 100 for percentage points. |
| `abs_margin`, `margin_bucket` | abs(margin) and the buckets 0-3, 4-7, 8-12, 13-20 and 21+. |
| `regulation_seconds_remaining` | max(0, 2880 − elapsed). |
| `is_close` | abs(margin) ≤ 5. |
| `is_late` | Overtime, or ≤ 300 s of regulation remaining. |
| `is_overtime` | period > 4. |
| `is_break` | State age > 180 s, which covers timeouts, quarter breaks and halftime. Exclude these when measuring in-play movement. |
| `trades`, `notional_usdc` | Polymarket trades and USDC notional in the same UTC minute. The value is null when there were no trades. |
| `trades_coverage` | Publisher coverage label for the market: `complete`, `capped` or `none`. **Only `complete` markets support trade counts.** |
| `home_won`, `home_team`, `away_team`, `season_type` | Game result and context. Season types are 2 regular season, 3 playoffs and 5 play-in. **Never use these as predictors.** |

## Rules that keep our results consistent

1. **Direction.** Always use `home_price`. Polymarket usually lists the away team first; for game 401704628 the observed token is the Timberwolves (away).
2. **Sampling.** Prices are minute samples, and several plays can fall between two samples. An event-window analysis should take the last price before the event and compare it with later samples. Keep `gap_seconds` and an intervening-play count. Within-minute reaction speed cannot be observed.
3. **Clean steps.** For movement statistics, use `gap_seconds` between 50 and 70 with `is_break = False`. This keeps 310,159 of the 362,805 rows.
4. **Uncertainty.** Minutes within a game are correlated. Resample or cluster by `espn_game_id`, never by row.
5. **Trades.** Filter to `trades_coverage = 'complete'` and state that this is a selected sample. Only 201 of 1,309 games in 2025–26 have complete trades, versus 1,239 of 1,317 in 2024–25.

## Other tables in the same run

- `silver_market_prices`: all 4.34 M cleaned minute prices for the mapped markets, including pre-game rows. Use it for pre-game drift or windows beyond the play range.
- `silver_trade_minutes`: per-market, per-minute trade aggregates.
- `quarantine`: excluded price rows with a `quarantine_reason`.
- `data/lake/silver/espn_plays/`: every normalized play, with 1,266,003 rows across both seasons (all 2,646 final games with play-by-play, not only mapped ones), partitioned by `season=`. Use it to define scoring runs and lead changes.
- `data/lake/silver/game_market_map.parquet`: the reviewed ESPN-to-Polymarket mapping and its basis.
