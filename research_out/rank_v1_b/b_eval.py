"""RANK_V1 B — OLD vs CLEAN head-to-head (RANK_V1_B_SPEC.md + AMENDMENT_1 + AMENDMENT_2).

Usage:  python b_eval.py census   → readiness only, no outcome column is read
        python b_eval.py run      → the one-shot comparison

Operational definitions fixed HERE, committed before `run` is executed (the spec names the five
conditions but not their numbers):

  cohort      sig_date > 2026-08-04 and ≤ D, where D = the last sig_date that has fully matured.
              A date has matured when the market has had 60 bars after it: the maximum bars_priced
              over that date's fires is ≥ 60, and every later date up to D has matured too. Inside
              matured dates a fire is usable iff mtm_exit_bar ≤ 60 or bars_priced ≥ 60 (072ff0b).
              Unusable fires (data gaps, delistings) are dropped for both artifacts and counted.
  unit        one row per (ticker, sig_date); prediction = MAX over its fires of rank_v1.expected_edge
              (cell → p1 → fam → g); outcome = mtm_60 of that ticker-day; edge = outcome − same-day
              median; only days with ≥ 20 ticker-days; rank = same-day percentile (method="max").
  bootstrap   by date, 5000 resamples, seed 20261119, 90 % two-sided intervals.

Decision: CLEAN becomes a replacement CANDIDATE only if ALL five hold, else OLD stays:
  C1 ordering not worse  paired mean daily Spearman diff (CLEAN−OLD) ≥ 0  AND paired Q5−Q1 diff ≥ 0
  C2 head favours CLEAN  paired top-decile diff > 0 with 90 % lower bound > 0, AND paired top-5 diff > 0
  C3 liquidity strata    top-decile diff > 0 in ≥ 3 of 4 dollar-volume quartiles
  C4 not outlier days    top-decile diff still > 0 after dropping the 2 days with the largest |diff|
  C5 realized improves   CLEAN top-decile mean raw mtm_60 > OLD top-decile mean raw mtm_60
"""
from __future__ import annotations
import json, sys, hashlib
import numpy as np
import pandas as pd

ROOT = "/Users/sachoki/Desktop/sachoki-desktop"
sys.path.insert(0, ROOT + "/backend")
from rank_v1 import expected_edge  # noqa: E402

OPP = ROOT + "/research_out/rank_v1_b/data/opportunities_B.parquet"
ART = {"OLD": (ROOT + "/data/rank_v1_model.json", "332a0dd77b127895a3640981513b78cc"),
       "CLEAN": (ROOT + "/data/rank_v1_model_CLEAN.json", "4c248a0bc2cd631bdf50eb3e462cd3d6")}
CUT, MIN_DAY, NB, SEED = "2026-08-04", 20, 5000, 20261119
OB = "🧱OB"


def load_models():
    out = {}
    for k, (p, h) in ART.items():
        sha = hashlib.sha256(open(p, "rb").read()).hexdigest()
        assert sha.startswith(h), f"{k} artifact drifted: {sha}"
        out[k] = json.load(open(p))
    return out


def cohort(with_outcome: bool):
    cols = ["ticker", "setup", "family", "sig_date", "sig_rsi_14", "sig_conso", "sig_rs_intact",
            "sig_close", "sig_volume", "bars_priced", "mtm_exit_bar"] + (["mtm_60"] if with_outcome else [])
    O = pd.read_parquet(OPP, columns=cols)
    O = O[O.sig_date.astype(str).str[:10] > CUT].copy()
    O["sig_date"] = O.sig_date.astype(str).str[:10]
    mx = O.groupby("sig_date").bars_priced.max().sort_index()
    mat = (mx >= 60)
    # D = last date of the leading run of matured dates
    D = None
    for d, ok in mat.items():
        if not ok:
            break
        D = d
    usable = (O.mtm_exit_bar <= 60) | (O.bars_priced >= 60)
    return O, D, usable, mx


def fallback_depth(m, fam, rsi, conso, rs, close):
    from rank_v1 import _band, RSI_BANDS, PX_BANDS
    A = m["A"]; rb, pb = _band(rsi, RSI_BANDS), _band(close, PX_BANDS)
    if f"{fam}|{rb}|{bool(conso)}|{bool(rs)}|{pb}" in A["cell"]:
        return "cell"
    if f"{fam}|{rb}" in A["p1"]:
        return "p1"
    return "fam" if fam in A["fam"] else "g"


def census():
    load_models()
    O, D, usable, mx = cohort(False)
    print(f"cohort sig_date > {CUT}: {len(O):,} fires · {O.sig_date.nunique()} sessions "
          f"({O.sig_date.min()}..{O.sig_date.max()})")
    print(f"fully matured through D = {D}")
    W = O[O.sig_date <= D]
    u = usable[W.index]
    td = W[u].groupby(["ticker", "sig_date"]).size()
    print(f"in window: {len(W):,} fires · usable {u.sum():,} ({u.mean()*100:.2f} %) · "
          f"unusable {(~u).sum():,} · ticker-days {len(td):,} · tickers {W[u].ticker.nunique():,} · "
          f"sessions {W.sig_date.nunique()}")
    per = td.groupby(level=1).size()
    print(f"ticker-days per session: min {per.min()} · median {per.median():.0f} · days ≥ {MIN_DAY}: "
          f"{(per >= MIN_DAY).sum()}/{len(per)}")
    print("maturity by session (max bars_priced):")
    print(mx.to_string())


def build(models, O):
    rows = []
    for k, m in models.items():
        e = np.array([expected_edge(m, f, r, c, s, p) for f, r, c, s, p in
                      zip(O.family, O.sig_rsi_14, O.sig_conso, O.sig_rs_intact, O.sig_close)], float)
        dep = [fallback_depth(m, f, r, c, s, p) for f, r, c, s, p in
               zip(O.family, O.sig_rsi_14, O.sig_conso, O.sig_rs_intact, O.sig_close)]
        rows.append(pd.DataFrame({"art": k, "ticker": O.ticker.values, "date": O.sig_date.values,
                                  "pred": e, "dep": dep, "family": O.family.values}))
    P = pd.concat(rows)
    # max over fires per ticker-day (keep the depth of the winning fire)
    P = P.sort_values("pred", ascending=False).drop_duplicates(["art", "ticker", "date"])
    Y = O.groupby(["ticker", "sig_date"]).agg(y=("mtm_60", "first"),
                                              dv=("sig_close", "first"), vol=("sig_volume", "first"))
    Y["dv"] = Y.dv * Y.vol
    Y = Y.reset_index().rename(columns={"sig_date": "date"})
    P = P.merge(Y[["ticker", "date", "y", "dv"]], on=["ticker", "date"], how="inner")
    n = P[P.art == "OLD"].groupby("date").size()
    P = P[P.date.isin(n[n >= MIN_DAY].index)].copy()
    P["edge"] = P.y - P.groupby(["art", "date"]).y.transform("median")
    P["pct"] = P.groupby(["art", "date"]).pred.rank(method="max", pct=True)
    P["q"] = np.ceil(P.pct * 5).clip(1, 5).astype(int)
    P["top10"] = P.pct > 0.9
    P["r"] = P.groupby(["art", "date"]).pred.rank(method="first", ascending=False)
    return P


def daily(P):
    """Per (art, date) stats."""
    def f(g):
        q = g.groupby("q").edge.mean()
        return pd.Series({
            "spear": g.pred.rank().corr(g.y.rank()),
            "q5q1": q.get(5, np.nan) - q.get(1, np.nan),
            "top10": g.loc[g.top10, "edge"].mean() - g.edge.mean(),
            "top10_raw": g.loc[g.top10, "y"].mean(),
            "top1": g.loc[g.r <= 1, "edge"].mean() - g.edge.mean(),
            "top3": g.loc[g.r <= 3, "edge"].mean() - g.edge.mean(),
            "top5": g.loc[g.r <= 5, "edge"].mean() - g.edge.mean(),
        })
    return P.groupby(["art", "date"]).apply(f)


def boot(x, rng):
    x = np.asarray(x, float); x = x[np.isfinite(x)]
    if len(x) < 2:
        return (np.nan, np.nan)
    b = rng.choice(x, (NB, len(x)), replace=True).mean(1)
    return tuple(np.percentile(b, [5, 95]))


def report(P, tag, rng, decide):
    Dd = daily(P)
    out = {"tag": tag, "ticker_days": int((P.art == "OLD").sum()), "days": int(P.date.nunique()),
           "tickers": int(P.ticker.nunique())}
    print(f"\n{'='*90}\n{tag}: {out['ticker_days']:,} ticker-days · {out['days']} days · {out['tickers']:,} tickers")
    for k in ("OLD", "CLEAN"):
        d = Dd.loc[k]; g = P[P.art == k]
        qm = g.groupby("q").edge.agg(["size", "mean", "median"])
        steps = int((np.diff(qm["mean"].values) > 0).sum())
        dep = g.dep.value_counts(normalize=True).round(3).to_dict()
        conc = g[g.top10].ticker.value_counts().head(10).sum() / max(g.top10.sum(), 1)
        a = {m: (float(d[m].mean()), *map(float, boot(d[m], rng))) for m in
             ("spear", "q5q1", "top10", "top1", "top3", "top5")}
        a["spear_pos_days"] = f"{int((d.spear > 0).sum())}/{len(d)}"
        a["rising_steps"] = f"{steps}/4"; a["fallback"] = dep; a["top10_conc_top10tickers"] = round(conc, 3)
        a["quintiles"] = {int(i): [int(r["size"]), round(float(r["mean"]), 3), round(float(r["median"]), 3)]
                          for i, r in qm.iterrows()}
        out[k] = a
        print(f"\n{k}: quintile mean/median edge " +
              " · ".join(f"Q{i} {r['mean']:+.2f}/{r['median']:+.2f}" for i, r in qm.iterrows()) +
              f" · rising {steps}/4")
        for m in ("spear", "q5q1", "top10", "top1", "top3", "top5"):
            v = a[m]; print(f"   {m:6s} {v[0]:+.4f}  90% CI [{v[1]:+.4f}, {v[2]:+.4f}]")
        print(f"   Spearman>0 days {a['spear_pos_days']} · fallback {dep} · top-decile conc (10 tickers) {conc:.2f}")
    diff = (Dd.loc["CLEAN"] - Dd.loc["OLD"])
    pr = {m: (float(diff[m].mean()), *map(float, boot(diff[m], rng)),
              f"{int((diff[m] > 0).sum())}/{int(diff[m].notna().sum())}")
          for m in ("spear", "q5q1", "top10", "top10_raw", "top1", "top3", "top5")}
    out["paired"] = pr
    print("\nPAIRED CLEAN − OLD (by date): mean · 90% CI · days CLEAN>OLD")
    for m, v in pr.items():
        print(f"   {m:9s} {v[0]:+.4f}  [{v[1]:+.4f}, {v[2]:+.4f}]  {v[3]}")
    # liquidity strata: quartiles of dollar volume over the cohort's ticker-days
    base = P[P.art == "OLD"][["ticker", "date", "dv"]]
    qs = pd.qcut(base.dv.rank(method="first"), 4, labels=["Q1 low", "Q2", "Q3", "Q4 high"])
    lq = dict(zip(zip(base.ticker, base.date), qs))
    P = P.assign(lq=[lq[(t, d)] for t, d in zip(P.ticker, P.date)])
    strata = {}
    for s in ["Q1 low", "Q2", "Q3", "Q4 high"]:
        sub = P[P.lq == s]
        t = {}
        for k in ("OLD", "CLEAN"):
            g = sub[sub.art == k]
            t[k] = (g.loc[g.top10, "edge"].mean() - g.edge.mean())
        strata[s] = {"OLD": round(float(t["OLD"]), 3), "CLEAN": round(float(t["CLEAN"]), 3),
                     "diff": round(float(t["CLEAN"] - t["OLD"]), 3)}
    out["liquidity_top10"] = strata
    print("liquidity strata (top-decile edge vs pool): " +
          " · ".join(f"{s}: OLD {v['OLD']:+.2f} CLEAN {v['CLEAN']:+.2f}" for s, v in strata.items()))
    d10 = diff["top10"].dropna()
    drop2 = d10.drop(d10.abs().sort_values(ascending=False).index[:2]).mean()
    out["top10_diff_drop2"] = float(drop2)
    print(f"top-decile diff without the 2 largest-|diff| days: {drop2:+.4f}")
    if decide:
        C = {"C1": bool(pr["spear"][0] >= 0 and pr["q5q1"][0] >= 0),
             "C2": bool(pr["top10"][0] > 0 and pr["top10"][1] > 0 and pr["top5"][0] > 0),
             "C3": bool(sum(v["diff"] > 0 for v in strata.values()) >= 3),
             "C4": bool(drop2 > 0),
             "C5": bool(pr["top10_raw"][0] > 0)}
        out["conditions"] = C
        out["verdict"] = "CLEAN = replacement candidate" if all(C.values()) else \
            ("OLD clearly better" if (pr["top10"][2] < 0 and pr["spear"][0] < 0) else "OLD stays (tie / indeterminate)")
        print(f"\nCONDITIONS {C}\nVERDICT: {out['verdict']}")
    return out


def run():
    models = load_models()
    O, D, usable, _ = cohort(True)
    O = O[(O.sig_date <= D) & usable & np.isfinite(O.mtm_60)].copy()
    rng = np.random.default_rng(SEED)
    res = {"D": D, "primary": report(build(models, O), "PRIMARY (current production candidate set)", rng, True)}
    fam_chg = O.family.str.contains(OB, regex=False) | (O.family == "H1-bottom")
    res["sens_registry"] = report(build(models, O[~fam_chg]), "SENSITIVITY A2: −H1-bottom −🧱OB families", rng, True)
    res["sens_ppr"] = report(build(models, O[~O.family.str.startswith("ppr×NS")]), "SENSITIVITY A1: −ppr×NS", rng, True)
    json.dump(res, open(ROOT + "/research_out/rank_v1_b/RESULT.json", "w"), indent=1, ensure_ascii=False, default=str)


if __name__ == "__main__":
    {"census": census, "run": run}[sys.argv[1]]()
