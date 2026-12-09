"""STOCK_CHARACTER_OOS_V1 — does a stock's behaviour type, assigned on 2021-05 … 2023-12, predict how it behaves after its big rallies in
2024-01 … 2026-12? User 2026-12-09 (STOCK_CHARACTER_V1 → "shevamowmot … yvela likvidur aqciaze" → "ki, daiwye").
PRE-REGISTERED in this docstring and committed before the 2024+ outcomes were computed.

Universe: the 500 tickers with the highest median daily dollar volume in calendar 2023 (point-in-time, app Studio 1D bars), ≥ 400 bars
in 2021-05 … 2023-12 and ≥ 5 big rallies there. Features and type rules = research_out/stock_character_v1 (measure / score), scored
WITHIN these 500 on the EARLY window. Outcomes = the same features on the LATE window (rallies starting 2024-01-01+, ≥ 3 late rallies).

Hypotheses / bar (decided now):
  PRIMARY  H1  late collapse share (first pullback ≥ 70 % of the rally): early 🎢 HYPE − early 🏗 TREND ≥ +10 pp, bootstrap (over stocks,
               5000, seed 20261124) 95 % CI above 0.
  H2  the same for early HIGH class (HYPE + SQUEEZE) − LOW class (TREND + QUIET).
  H3  behaviour beyond volatility: partial Spearman (early → late, controlling for early ATR %) of collapse share ≥ 0.15, CI above 0.
  H4  squeeze persists: late max rally volume, early 💥 SQUEEZE − rest, ratio of medians ≥ 1.5, CI above 1.
  DESCRIPTIVE  per-type late medians, early → late type transition (late types scored within the 500 on late features), within early
               ATR-% terciles (HYPE vs SQUEEZE in the top tercile, TREND vs QUIET in the bottom).
Reading: H1 + H3 pass → the type is worth a display; H1 passes but H3 fails → it is volatility (ATR %) under another name.
usage (repo root): nice -n 10 backend/.venv/bin/python research_out/stock_character_oos_v1/run.py
"""
import importlib.util
import json
import os
import sys
import time

import numpy as np
import pandas as pd

H_ = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H_); ROOT = os.path.dirname(RO)
_sp = importlib.util.spec_from_file_location("sc1", f"{RO}/stock_character_v1/run.py")
SC = importlib.util.module_from_spec(_sp); _sp.loader.exec_module(SC)
from ai_journal.spike_zones import _load  # noqa: E402  (SC put backend on the path)

t0 = time.time(); log = lambda *a: print(f"[{time.time() - t0:5.0f}s]", *a, flush=True)
EARLY = ("2021-05-01", "2023-12-31"); LATE = ("2024-01-01", "2026-12-31")
rng = np.random.default_rng(20261124)


def boot_diff(a, b, fn=np.nanmean, nb=5000):
    a = np.asarray(a, float); b = np.asarray(b, float); a = a[np.isfinite(a)]; b = b[np.isfinite(b)]
    if len(a) < 5 or len(b) < 5:
        return None
    d = np.array([fn(rng.choice(a, len(a))) - fn(rng.choice(b, len(b))) for _ in range(nb)])
    return {"diff": round(float(fn(a) - fn(b)), 2), "ci95": [round(float(np.percentile(d, 2.5)), 2), round(float(np.percentile(d, 97.5)), 2)],
            "n": [int(len(a)), int(len(b))]}


def boot_ratio(a, b, nb=5000):
    a = np.asarray(a, float); b = np.asarray(b, float); a = a[np.isfinite(a)]; b = b[np.isfinite(b)]
    if len(a) < 5 or len(b) < 5:
        return None
    r = np.array([np.median(rng.choice(a, len(a))) / np.median(rng.choice(b, len(b))) for _ in range(nb)])
    return {"ratio": round(float(np.median(a) / np.median(b)), 2), "ci95": [round(float(np.percentile(r, 2.5)), 2), round(float(np.percentile(r, 97.5)), 2)],
            "n": [int(len(a)), int(len(b))]}


def partial_spearman(x, y, z, nb=5000):
    df = pd.DataFrame({"x": x, "y": y, "z": z}).dropna()
    rx, ry, rz = (df[k].rank().to_numpy() for k in ("x", "y", "z"))

    def pc(ix):
        X, Y, Z = rx[ix], ry[ix], rz[ix]
        ex = X - np.polyval(np.polyfit(Z, X, 1), Z); ey = Y - np.polyval(np.polyfit(Z, Y, 1), Z)
        return float(np.corrcoef(ex, ey)[0, 1])
    full = pc(np.arange(len(df)))
    bs = [pc(rng.integers(0, len(df), len(df))) for _ in range(nb // 5)]
    return {"partial_rho": round(full, 3), "ci95": [round(float(np.percentile(bs, 2.5)), 3), round(float(np.percentile(bs, 97.5)), 3)],
            "plain_rho": round(float(pd.Series(rx).corr(pd.Series(ry))), 3), "n": int(len(df))}


def main():
    G = _load("1d", None, 2500)
    G["d"] = G["date"].astype(str).str[:10]
    y23 = G[(G.d >= "2023-01-01") & (G.d <= "2023-12-31")]
    dv = (y23.close * y23.volume).groupby(y23.ticker).median()
    nearly = G[(G.d >= EARLY[0]) & (G.d <= EARLY[1])].groupby("ticker").size()
    cand = dv[dv.index.isin(nearly[nearly >= 400].index)].sort_values(ascending=False).head(500).index
    log("universe", len(cand), "(top-500 2023 median $ volume, ≥ 400 early bars)")
    E, L = {}, {}
    for tk, g in G[G.ticker.isin(cand)].groupby("ticker"):
        g = g.reset_index(drop=True)
        E[tk] = SC.measure(g, lo=EARLY[0], hi=EARLY[1]); L[tk] = SC.measure(g, lo=LATE[0], hi=LATE[1])
    num = lambda D: pd.DataFrame(D).T.apply(lambda c: pd.to_numeric(c, errors="coerce") if c.name != "first" else c)
    FE, FL = num(E), num(L)
    FE = FE[FE.big_rallies >= 5]; FL = FL[FL.big_rallies >= 3]
    SE = SC.score(FE); SL = SC.score(FL)
    both = FE.index.intersection(FL.index)
    log("typed early", len(FE), "| with ≥ 3 late rallies", len(FL), "| both", len(both), "| early type counts", SE["type"].value_counts().to_dict())
    T = SE["type"].reindex(both); Lb = FL.loc[both]
    hi_cls = T.str.contains("HYPE|SQUEEZE")
    R = {"universe": int(len(cand)), "typed_early": int(len(FE)), "both": int(len(both)), "early_type_counts": SE["type"].value_counts().to_dict()}
    R["H1_collapse_HYPE_minus_TREND"] = boot_diff(Lb.collapse_share[T == "🎢 HYPE"], Lb.collapse_share[T == "🏗 TREND"])
    R["H2_collapse_HIGH_minus_LOW"] = boot_diff(Lb.collapse_share[hi_cls], Lb.collapse_share[~hi_cls])
    R["H3_collapse_persistence_beyond_ATR"] = partial_spearman(FE.collapse_share.reindex(both), Lb.collapse_share, FE.atr_pct.reindex(both))
    R["H4_rally_vol_max_SQUEEZE_over_rest"] = boot_ratio(Lb.rally_vol_max[T == "💥 SQUEEZE"], Lb.rally_vol_max[T != "💥 SQUEEZE"])
    R["verdict"] = {
        "H1": bool(R["H1_collapse_HYPE_minus_TREND"] and R["H1_collapse_HYPE_minus_TREND"]["diff"] >= 10 and R["H1_collapse_HYPE_minus_TREND"]["ci95"][0] > 0),
        "H2": bool(R["H2_collapse_HIGH_minus_LOW"] and R["H2_collapse_HIGH_minus_LOW"]["diff"] >= 10 and R["H2_collapse_HIGH_minus_LOW"]["ci95"][0] > 0),
        "H3": bool(R["H3_collapse_persistence_beyond_ATR"]["partial_rho"] >= 0.15 and R["H3_collapse_persistence_beyond_ATR"]["ci95"][0] > 0),
        "H4": bool(R["H4_rally_vol_max_SQUEEZE_over_rest"] and R["H4_rally_vol_max_SQUEEZE_over_rest"]["ratio"] >= 1.5 and R["H4_rally_vol_max_SQUEEZE_over_rest"]["ci95"][0] > 1)}
    log("H1", R["H1_collapse_HYPE_minus_TREND"], "| H2", R["H2_collapse_HIGH_minus_LOW"])
    log("H3", R["H3_collapse_persistence_beyond_ATR"], "| H4", R["H4_rally_vol_max_SQUEEZE_over_rest"])
    log("VERDICT", R["verdict"])
    # descriptive
    feats = ["atr_pct", "pullback_med", "collapse_share", "shallow_share", "fast50_share", "rally_vol_max", "blowoff_share", "ll_held_share", "spikes_yr"]
    R["late_medians_by_early_type"] = Lb[feats].groupby(T).median().round(1).to_dict(orient="index")
    log("late medians by EARLY type:\n" + Lb[feats].groupby(T).median().round(1).to_string())
    R["persistence_plain_and_partial"] = {f: partial_spearman(FE[f].reindex(both), Lb[f], FE.atr_pct.reindex(both)) for f in feats if f != "atr_pct"}
    R["persistence_plain_and_partial"]["atr_pct"] = {"plain_rho": round(float(FE.atr_pct.reindex(both).rank().corr(Lb.atr_pct.rank())), 3)}
    log("persistence early → late (plain ρ · partial ρ beyond ATR %):", {f: (v.get("plain_rho"), v.get("partial_rho")) for f, v in R["persistence_plain_and_partial"].items()})
    tl = SL["type"].reindex(both)
    tm = pd.crosstab(T, tl); R["transition"] = tm.to_dict()
    R["same_type_%"] = round(float((T == tl).mean()) * 100, 1)
    sup = lambda s: s.str.contains("HYPE|SQUEEZE")
    R["same_class_%"] = round(float((sup(T) == sup(tl)).mean()) * 100, 1)
    log("transition early (rows) → late (cols):\n" + tm.to_string(), "\nsame type", R["same_type_%"], "% · same class", R["same_class_%"], "%")
    at3 = pd.qcut(FE.atr_pct.reindex(both), 3, labels=["low", "mid", "high"])
    R["within_atr_tercile"] = {
        "high: HYPE − SQUEEZE collapse": boot_diff(Lb.collapse_share[(at3 == "high") & (T == "🎢 HYPE")], Lb.collapse_share[(at3 == "high") & (T == "💥 SQUEEZE")]),
        "high: SQUEEZE / HYPE rally_vol_max": boot_ratio(Lb.rally_vol_max[(at3 == "high") & (T == "💥 SQUEEZE")], Lb.rally_vol_max[(at3 == "high") & (T == "🎢 HYPE")]),
        "low: TREND − QUIET shallow": boot_diff(Lb.shallow_share[(at3 == "low") & (T == "🏗 TREND")], Lb.shallow_share[(at3 == "low") & (T == "🏦 QUIET")]),
        "mid: TREND − others collapse": boot_diff(Lb.collapse_share[(at3 == "mid") & (T == "🏗 TREND")], Lb.collapse_share[(at3 == "mid") & (T != "🏗 TREND")])}
    log("within early ATR-% terciles:", R["within_atr_tercile"])
    out = FE[feats].add_prefix("E_").join(FL[feats].add_prefix("L_"), how="inner").join(SE["type"].rename("type_early")).join(SL["type"].rename("type_late"))
    out.to_csv(f"{H_}/per_ticker.csv")
    json.dump(R, open(f"{H_}/RESULT.json", "w"), indent=1, ensure_ascii=False, default=str)
    log("done")


if __name__ == "__main__":
    main()
