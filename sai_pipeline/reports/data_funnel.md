# Data funnel

Counts at each step, by season. Gold counts are from committed run `20261128T223758Z-f8077f`; the script is `scripts/data_funnel.py`. Price and trade rows cover the two season files only; the full dataset (82.9 M prices, 10.05 M trades) also has 2023–24, 2026–27 and undated files.

**Games**

| Step | 2024–25 | 2025–26 | Total | Note |
|---|---:|---:|---:|---|
| ESPN final games (regular season, play-in, playoffs) | 1,324 | 1,326 | 2,650 |  |
|   − no moneyline market within 90 min of tip-off | −5 | −10 | −15 | includes All-Star exhibition games |
|   − two plausible markets, neither ≥10× the other's volume | −2 | −3 | −5 |  |
|   − ESPN play-by-play unavailable (HTTP 404) | 0 | −4 | −4 | 2025-26 playoffs |
|   − ESPN play clock unrepairable | 0 | −1 | −1 | second half drifts 2.4–3.4 h late; no constant offset |
| **Mapped to one market, winner verified** | 1,317 | 1,308 | 2,625 |  |
|   of which ESPN play clock corrected by −24 h | 0 | 9 | 9 | ESPN stamped these Oct 28–30 2025 games a day late; prices show they ran on schedule |
|   of which part of the play clock repaired | 1 | 18 | 19 | blocks a day late (Oct 28–30 2025), an hour late (Mar 8 2026, daylight-saving day), or single plays 0.5–6 h off |
| With in-game prices in the gold table | 1,317 | 1,308 | 2,625 |  |
| With ≥1 clean one-minute step (analysis sample) | 1,317 | 1,308 | 2,625 |  |
| With complete trade coverage (trade analyses) | 1,239 | 201 | 1,440 | publisher caps trades for busy markets |

**Markets**

| Step | 2024–25 | 2025–26 | Total | Note |
|---|---:|---:|---:|---|
| All Polymarket NBA markets in the dataset (every type) | 8,458 | 56,779 | 65,237 | props, spreads, totals, futures, … |
| Labelled game moneylines | 1,628 | 1,419 | 3,047 |  |
| **Selected: one market per mapped game** | 1,317 | 1,308 | 2,625 |  |
|   of which relabelled from 'totals' (team-name outcomes) | 50 | 0 | 50 | 2024-25 Thunder markets |
|   of which chosen over a duplicate by ≥10× volume | 205 | 2 | 207 |  |

**Price rows**

| Step | 2024–25 | 2025–26 | Total | Note |
|---|---:|---:|---:|---|
| All price rows (all markets, minute + hourly) | 13,105,814 | 69,091,363 | 82,197,177 |  |
| Minute rows of the selected markets | 2,148,189 | 2,188,262 | 4,336,451 |  |
|   − quarantined (price outside [0, 1]) | −119 | 0 | −119 |  |
| **Clean minute prices (silver)** | 2,148,070 | 2,188,262 | 4,336,332 |  |
| In-game: between the game's first and last play (gold) | 180,525 | 182,280 | 362,805 |  |
| **Clean one-minute steps (50–70 s apart, no break)** | 162,288 | 147,871 | 310,159 | the volatility sample |

**Trades**

| Step | 2024–25 | 2025–26 | Total | Note |
|---|---:|---:|---:|---|
| All trades | 2,742,965 | 7,244,104 | 9,987,069 |  |
| Trades in the selected markets | 1,822,401 | 3,284,211 | 5,106,612 |  |
| Market-minute trade rows (silver) | 783,475 | 512,758 | 1,296,233 |  |

**Plays**

| Step | 2024–25 | 2025–26 | Total | Note |
|---|---:|---:|---:|---|
| ESPN plays (silver) | 624,997 | 640,500 | 1,265,497 |  |
| Plays in mapped games (state intervals for the join) | 622,770 | 635,623 | 1,258,393 |  |
