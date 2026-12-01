"""Independent checks of I Chuan's Q1 (momentum) and Q3 (price settling) results, rebuilt on our
lake so they can be compared with the partner's numbers.

    git clone https://github.com/josechen16/Polymarket_price_fluctuation_analysis partner/Polymarket_price_fluctuation_analysis
    .venv/bin/python scripts/review_partner.py

1. Mapping: the partner's ESPN->market map vs ours (coverage, market choice, home direction).
2. Q3: rebuild the "isolated scoring event" sample and split it by what follows the event.
3. Q1: re-fit the run regression with the net margin change over the same price window.
Writes reports/partner_review/*.csv.
"""
from __future__ import annotations

import sys
from pathlib import Path

import duckdb
import numpy as np
import pandas as pd
import statsmodels.formula.api as smf

sys.path.insert(0, str(Path(__file__).resolve().parent))
from analyze_volatility import committed_run, read_table  # noqa: E402

ROOT = Path(__file__).resolve().parents[1]
PARTNER = ROOT / "partner/Polymarket_price_fluctuation_analysis/results/full_season"
OUT = ROOT / "reports/partner_review"


def plays() -> pd.DataFrame:
    p = pd.read_parquet(ROOT / "data/lake/silver/espn_plays")
    p["espn_game_id"] = p["espn_game_id"].astype(str)
    return p.sort_values(["espn_game_id", "sequence_number"])


def check_mapping():
    ours = pd.read_parquet(ROOT / "data/lake/silver/game_market_map.parquet")
    ours["espn_game_id"] = ours["espn_game_id"].astype(str)
    theirs = pd.read_csv(PARTNER / "price_validation_by_game.csv", dtype=str)
    m = ours.merge(theirs, on="espn_game_id", how="outer", suffixes=("_ours", "_theirs"), indicator=True)
    both = m[m["_merge"] == "both"]
    same = both[both["condition_id_ours"] == both["condition_id_theirs"]]
    agrees = ((same["home_token_id"] == same["first_token_id"]) == same["first_outcome_is_home"].astype(bool)).sum()
    missing = m[m["_merge"] == "left_only"]
    diff = both[both["condition_id_ours"] != both["condition_id_theirs"]].copy()
    ids = list(diff["condition_id_ours"]) + list(diff["condition_id_theirs"])
    stats = duckdb.sql(
        "select condition_id, count(distinct price) k, min(price) lo, max(price) hi from read_parquet('"
        + str(ROOT / "data/raw/polymarket/data/prices/prices-2024-25.parquet")
        + "') where condition_id in (" + ",".join(f"'{i}'" for i in ids) + ") group by 1").df().set_index("condition_id")
    markets = pd.read_parquet(ROOT / "data/raw/polymarket/data/markets.parquet",
                              columns=["condition_id", "volume"]).drop_duplicates("condition_id").set_index("condition_id")
    for side in ["ours", "theirs"]:
        key = diff[f"condition_id_{side}"]
        diff[f"{side}_volume_usd"] = key.map(markets["volume"]).round(0)
        diff[f"{side}_distinct_prices"] = key.map(stats["k"])
        diff[f"{side}_price_range"] = key.map(stats["lo"]).round(3).astype(str) + "-" + key.map(stats["hi"]).round(3).astype(str)
    cols = ["espn_game_id", "market_question"] + [c for c in diff if c.startswith(("ours_", "theirs_"))]
    diff[cols].to_csv(OUT / "mapping_market_differences.csv", index=False)
    missing[["espn_game_id", "market_season", "market_question", "market_type_basis", "resolution"]].to_csv(
        OUT / "mapping_missing_in_partner.csv", index=False)
    summary = {"ours": len(ours), "theirs": len(theirs), "both": len(both), "same_market": len(same),
               "same_market_home_direction_agrees": int(agrees), "different_market": len(diff),
               "only_ours": len(missing), "only_ours_thunder_relabelled": int((missing["market_type_basis"] == "relabelled_from_totals").sum()),
               "only_theirs": int((m["_merge"] == "right_only").sum()),
               "different_market_theirs_flat": int((diff["theirs_distinct_prices"] <= 6).sum())}
    print("mapping:", summary)
    return summary


def check_q3(p: pd.DataFrame):
    _, manifest = committed_run(None)
    g = read_table(manifest, "gold_minute_features")[["espn_game_id", "price_ts", "home_price"]]
    g["espn_game_id"] = g["espn_game_id"].astype(str)
    g["m"] = g["price_ts"].dt.floor("min")
    price = g.sort_values("price_ts").groupby(["espn_game_id", "m"]).last()["home_price"]   # partner's bucket rule: last price in the minute
    timeouts = p[p["event_type"].str.contains("Timeout", case=False, na=False)][["espn_game_id", "wallclock_utc"]]
    s = p[p["scoring_play"]].copy()
    grp = s.groupby("espn_game_id")
    s["dh"] = s["home_score"] - grp["home_score"].shift(fill_value=0)
    s["da"] = s["away_score"] - grp["away_score"].shift(fill_value=0)
    s = s[(s["dh"].between(1, 4) & (s["da"] == 0)) | (s["da"].between(1, 4) & (s["dh"] == 0))].copy()
    grp = s.groupby("espn_game_id")
    s["next_t"], s["next_period"] = grp["wallclock_utc"].shift(-1), grp["period"].shift(-1)
    s["gap"] = (s["next_t"] - s["wallclock_utc"]).dt.total_seconds()
    s["m"] = s["wallclock_utc"].dt.floor("min")
    for k in [-1, 1, 2, 3]:
        s[f"p{k}"] = price.reindex(pd.MultiIndex.from_arrays([s["espn_game_id"], s["m"] + pd.Timedelta(minutes=k)])).values
    s = s.dropna(subset=["p-1", "p1", "p2", "p3"])
    s["move_1_2"], s["move_2_3"] = (s["p2"] - s["p1"]).abs() * 100, (s["p3"] - s["p2"]).abs() * 100
    iso = s[s["gap"].between(301, 3600)].copy()               # partner's definition: next score 5-60 min later
    iso["next_in_new_period"] = iso["next_period"] != iso["period"]
    t = timeouts.merge(iso[["espn_game_id", "play_id", "wallclock_utc"]], on="espn_game_id", suffixes=("_t", ""))
    t = t[(t["wallclock_utc_t"] > t["wallclock_utc"]) & (t["wallclock_utc_t"] <= t["wallclock_utc"] + pd.Timedelta(minutes=3))]
    iso["timeout_within_3m"] = iso["play_id"].isin(t["play_id"])
    q13 = iso[iso["period"].between(1, 3)]

    def row(name, d):
        return {"sample": name, "events": len(d), "games": d["espn_game_id"].nunique(),
                "move_1_2m_pp": d["move_1_2"].mean(), "move_2_3m_pp": d["move_2_3"].mean(),
                "decline_pct": 100 * (1 - d["move_2_3"].mean() / d["move_1_2"].mean())}
    table = pd.DataFrame([
        row("all scoring events", s), row("isolated (partner definition)", iso), row("isolated, Q1-Q3 (partner headline)", q13),
        row("  of which: next score is in a later period", q13[q13["next_in_new_period"]]),
        row("  of which: same period, timeout within 3 min", q13[~q13["next_in_new_period"] & q13["timeout_within_3m"]]),
        row("  of which: no period end or timeout follows", q13[~q13["next_in_new_period"] & ~q13["timeout_within_3m"]])])
    table.round(3).to_csv(OUT / "q3_isolated_breakdown.csv", index=False)
    print(table.round(3).to_string(index=False))
    print("share of Q1-Q3 isolated events followed by a period end:", round(q13["next_in_new_period"].mean(), 3))
    print("share followed by a period end or a timeout:", round((q13["next_in_new_period"] | q13["timeout_within_3m"]).mean(), 3))


def check_q1(p: pd.DataFrame):
    r = pd.read_csv(PARTNER / "q1_momentum_clean/primary_sample.csv", dtype={"espn_game_id": str})
    for c in ["pre_minute", "post_5m_minute"]:
        r[c] = pd.to_datetime(r[c], utc=True)
    q = p.dropna(subset=["wallclock_utc"]).sort_values(["wallclock_utc", "sequence_number"])
    r = r[r["espn_game_id"].isin(set(q["espn_game_id"]))].copy()
    r["rid"] = np.arange(len(r))

    def margin_at(t, name):   # score at the end of the price's minute bucket
        a = r[["rid", "espn_game_id"]].assign(t=t).sort_values("t")
        b = q[["espn_game_id", "wallclock_utc", "home_score_margin"]].rename(columns={"wallclock_utc": "t"})
        return pd.merge_asof(a, b, on="t", by="espn_game_id").set_index("rid")["home_score_margin"].rename(name)
    r = r.join(margin_at(r["pre_minute"] + pd.Timedelta(minutes=1), "m_pre"), on="rid")
    r = r.join(margin_at(r["post_5m_minute"] + pd.Timedelta(minutes=1), "m_post"), on="rid")
    sign = np.where(r["run_team"] == "home", 1, -1)
    r["net_margin_change"] = sign * (r["m_post"] - r["m_pre"])
    r["reaction_pp"] = r["reaction_5m"] * 100
    r["duration_min"] = r["run_duration_seconds"] / 60
    r["score_diff_before"] = sign * r["score_diff_after"] - r["run_points"]
    r["run_team_pre_prob"] = np.where(r["run_team"] == "home", r["price_before"], 1 - r["price_before"])
    r["quarter"] = r["end_period"].astype(str)
    r = r.dropna(subset=["net_margin_change"])
    base = "duration_min + score_diff_before + run_team_pre_prob + C(quarter) + C(season)"
    rows = []
    for name, f in {"partner specification": f"reaction_pp ~ run_points + {base}",
                    "net margin change instead": f"reaction_pp ~ net_margin_change + {base}",
                    "both": f"reaction_pp ~ run_points + net_margin_change + {base}"}.items():
        m = smf.ols(f, data=r).fit(cov_type="cluster", cov_kwds={"groups": pd.factorize(r["espn_game_id"])[0]})
        for term in ["run_points", "net_margin_change"]:
            if term in m.params:
                rows.append({"model": name, "term": term, "coef_pp": m.params[term], "ci_low": m.conf_int().loc[term, 0],
                             "ci_high": m.conf_int().loc[term, 1], "r2": m.rsquared, "runs": int(m.nobs)})
    table = pd.DataFrame(rows)
    table.round(3).to_csv(OUT / "q1_net_margin_check.csv", index=False)
    print(table.round(3).to_string(index=False))
    print("runs whose 5-minute price window contains other scoring:", round((r["net_margin_change"] != r["run_points"]).mean(), 3),
          "| mean run points", round(r["run_points"].mean(), 2), "vs mean net margin change", round(r["net_margin_change"].mean(), 2))


if __name__ == "__main__":
    OUT.mkdir(parents=True, exist_ok=True)
    p = plays()
    check_mapping()
    check_q3(p)
    check_q1(p)
