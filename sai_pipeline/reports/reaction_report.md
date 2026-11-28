# Are in-game price moves the right size?

*Follow-up to the volatility analysis (`volatility_report.md`), which showed that prices move about 3× as much late in close games but could not say whether the moves are the right size. Script: `scripts/reaction_size.py`. Raw results: `reaction/reaction.json`. Run `20261128T223758Z-f8077f`: 362,805 in-game minutes from 2,625 games, of which 310,159 are clean one-minute steps.*

**Overlap with Q3.** Section 4 below measures how fast prices absorb a scoring minute, which is I Chuan's reaction-speed question. It should be offered to I Chuan as a cross-check on Q3, not used in its place.

## 1. A fair win-probability model

A logistic model of P(home wins) from the game state alone:

> logit P = a + b₁·L₀ + b₂·L₀·(τ/48) + b₃·m/√(τ+1) + b₄·m + b₅·overtime

- **L₀** is the logit of the game's first in-game home price. It is the strength prior, fixed before anything in the game changes.
- **τ** is the minutes left (in regulation, or in the overtime period).
- **m** is the home margin.

The model is **cross-fitted by season**: 2025–26 minutes are scored by a model fitted on 2024–25 games, and vice versa, so no game is scored by a model that saw its outcome. The two fits agree closely; for example, the margin term b₃ is 0.83 and 0.89.

| Out of sample | Log loss | Brier |
|---|---:|---:|
| Market price, all minutes | 0.4386 | 0.1458 |
| **Fair model, all minutes** | **0.4377** | **0.1454** |
| Strength prior alone (first price) | 0.5845 | 0.2006 |
| Market price, late minutes | 0.2338 | 0.0742 |
| Fair model, late minutes | 0.2341 | 0.0744 |

The fair model is as accurate as the market, and both are well calibrated: each decile's average prediction is within 3 points of its share of home wins, 2.1 at worst for the market and 2.5 for the model (left panel of the figure). That makes the model a usable yardstick for the size of a move.

![Calibration and reaction](reaction/reaction.png)

## 2. Same-minute reaction: about half the model's move

On clean one-minute steps, the market's change regressed on the model's change over the same minute (OLS, game-clustered 95% CIs):

| Minutes | Slope | 95% CI | n |
|---|---:|---|---:|
| With a score change | **0.53** | [0.52, 0.54] | 160,843 |
| close, late | 0.52 | [0.50, 0.54] | 6,921 |
| close, earlier | 0.53 | [0.52, 0.54] | 60,273 |
| not close, late | 0.47 | [0.43, 0.51] | 11,740 |
| not close, earlier | 0.54 | [0.53, 0.55] | 81,909 |
| 2024–25 / 2025–26 | 0.57 / 0.48 | | |

The slope is about the same in every close × late cell. So the volatility result holds as a matter of scale: late close games move more because the model says they should, not because the market over-reacts there.

A slope of 0.53 alone does not mean the market under-reacts. A noisy yardstick also flattens a slope, and the reverse regression (model change on market change) gives 0.90, so the true relation could lie anywhere from 0.53 to 1/0.90. Sections 3 and 4 settle this without relying on the model's noise.

## 3. Martingale test (model-free)

If the price is an efficient probability, its future changes cannot be predicted from its past ones. We regress the next k minutes' change on this minute's change:

| | k = 1 | k = 5 |
|---|---:|---:|
| All clean minutes | −0.01 [−0.02, 0.00] | −0.00 [−0.02, 0.02] |
| **Minutes with a score change** | **+0.04** [0.03, 0.06] | **+0.06** [0.04, 0.08] |
| **Minutes without one** | **−0.15** [−0.18, −0.13] | **−0.18** [−0.22, −0.14] |
| Close, late | −0.03 [−0.05, −0.01] | −0.05 [−0.10, −0.00] |

Overall, the price is close to a martingale. The two kinds of minute differ, though:

- **After a scoring minute,** about 5% more of the move follows. That is a small under-reaction.
- **After a minute with no score,** 15–18% of the move reverses. Those moves are partly noise.

## 4. Impulse response: the price catches up within a minute, then stops

This section measures the cumulative market change from the start of a scoring minute to k minutes after it, regressed on that minute's model change:

| Minutes after the scoring minute | 0 | 1 | 2 | 3 | 5 |
|---|---:|---:|---:|---:|---:|
| Share of the model's move in the price | 0.53 | **0.75** | 0.75 | 0.76 | 0.78 |

- **The reaction is delayed, not just small.** About 22 points of the move arrive one minute late. After that the price barely drifts.
  - **Causes we cannot separate:** stream and broadcast delay for traders, and the once-a-minute sampling. A basket in the last seconds of a minute shows up in the next sample.
- **The plateau at about 0.78 is ambiguous.** Either the simple model overstates how much a basket matters, or a fifth of the move is never priced in. Section 3 favours the first: there is little further drift after minute 1.
- **Model and noise, separated.** Given the market's own change in the scoring minute, the next minute's change loads **+0.38** on the model's change and **−0.30** on the market's change. The part of the move the model predicts continues; the rest of the market's move partly reverses.

## What this adds to the report

- **Q2 (volatility):** the 3× larger moves late in close games are the right size relative to a calibrated model; the same-minute slope is the same in every cell.
- **The market is close to efficient at minute resolution.** It is about as accurate as a score-and-time model. It absorbs scoring news mostly within one minute, and its non-scoring moves partly reverse.
- **For I Chuan's Q3:** a basket's price effect is roughly complete one minute after the minute it happened in. This is a cross-check for the distributed-lag model, using the same clean-step rules.

## Caveats

- **Minute sampling.** The "one-minute delay" mixes real latency with sampling; within-minute speed is invisible.
- **A simple model.** The fair model is deliberately simple: no possession, fouls, timeouts or player information. A better model could change the plateau value, not the delay.
- **The prior.** The strength prior is the first in-game price, so the model inherits the market's pre-game view by design. It tests in-game updating only.
- **Descriptive.** Nothing here is causal, and several specifications were compared.
