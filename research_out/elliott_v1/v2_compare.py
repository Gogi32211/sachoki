"""EW v1 vs v2 (descriptive, lake 2004-21, close >= 3, $vol >= 1M): stability, labels, rule consistency, information over distance."""
import sys, time, json, os
import numpy as np, pandas as pd, pyarrow.parquet as pq, multiprocessing as mp
from collections import Counter
sys.path.insert(0, "/Users/sachoki/Desktop/sachoki-desktop/backend")
import elliott as E, elliott_v2 as V

VARIANTS = [("v1", 2.0), ("v1", 3.0), ("v2", 2.0), ("v2", 3.0), ("auto", 0.0)]
EXPECT = {("imp", 2): 1, ("imp", 3): 1, ("imp", 4): 1, ("imp", 5): 1, ("imp", 7): -1, ("imp", 8): -1, ("corr", 2): 1, ("corr", 3): 1}
VAR = None


def recs_for(h, l, c):
    eng, k = VAR
    if eng == "v1":
        recs, piv, _ = E.run(h, l, c, k=k, T={})
        _, dirn, ei, ep, npv = E.zigzag(h, l, c, k)
        an = []
        for t in range(len(c)):                           # anchors for the restart metric
            st = E.state_at(piv, int(npv[t]), int(dirn[t]), int(ei[t]), float(ep[t])) if dirn[t] != 0 and npv[t] > 0 else None
            an.append((st["anchor"], st["s"]) if st else None)
            if recs[t] is not None and st is not None:
                recs[t]["n"] = st["n"]; recs[t]["m"] = "imp"
        return recs, an, k
    if eng == "v2":
        recs, piv, _ = V.run_v2(h, l, c, k=k, T={})
        return recs, None, k
    return V.run_auto(h, l, c), None, None


def scan(args):
    h, l, c, keep = args
    recs, an, k = recs_for(h, l, c)
    a = E.atr14(h, l, c)
    out = {"bars": 0, "ph_chg": 0, "abc_ev": 0, "an_chg": 0, "labs": Counter(), "fail": Counter(), "rows": []}
    prev_ph, prev_an = None, None
    for t in range(len(c)):
        if not keep[t]:
            prev_ph = prev_an = None
            continue
        r = recs[t]
        out["bars"] += 1
        if r and r.get("abc"):
            out["abc_ev"] += 1
        if not r or "w" not in r:
            prev_ph = None
            continue
        ph = (r["d"], r["w"], r.get("k"))
        if prev_ph is not None and ph != prev_ph:
            out["ph_chg"] += 1
        prev_ph = ph
        if an is not None:
            if prev_an is not None and an[t] != prev_an:
                out["an_chg"] += 1
            prev_an = an[t]
    # pivot labels = the running-leg record on the last bar before each pivot's confirmation (zigzag of the variant's K;
    # for auto the K the bar's record carries)
    kz = k if k else 2.0
    piv, dirn, ei, ep, npv = E.zigzag(h, l, c, kz)
    for j, (pi, ci, pr, kd) in enumerate(piv):
        b = ci - 1
        if b < 0 or not keep[b] or int(ei[b]) != pi or recs[b] is None or "w" not in recs[b]:
            continue
        r = recs[b]
        key = (r.get("m", "imp"), r.get("n"))
        out["labs"][(r.get("m", "imp"), r["w"])] += 1
        if j >= 2 and key in EXPECT:
            s = 1 if r["d"] == "↑" else -1
            higher = s * pr > s * piv[j - 2][2]
            ok = higher == (EXPECT[key] == 1)
            out["fail"][("all",)] += 1
            if not ok:
                out["fail"][("bad",)] += 1
    return out


def run_variant(var, jobs):
    global VAR
    VAR = var
    with mp.get_context("fork").Pool(5) as pool:
        res = pool.map(scan, jobs, chunksize=40)
    tot = {"bars": 0, "ph_chg": 0, "abc_ev": 0, "an_chg": 0, "labs": Counter(), "fail": Counter()}
    for r in res:
        for k_ in ("bars", "ph_chg", "abc_ev", "an_chg"):
            tot[k_] += r[k_]
        tot["labs"].update(r["labs"]); tot["fail"].update(r["fail"])
    nl = sum(tot["labs"].values())
    abc = sum(v for (m_, w), v in tot["labs"].items() if w in ("A", "B", "C"))
    corr = sum(v for (m_, w), v in tot["labs"].items() if m_ == "corr")
    return {"variant": f"{var[0]}{'' if not var[1] else f' {var[1]:g}×'}", "phase_chg_per_100": round(100 * tot["ph_chg"] / tot["bars"], 2),
            "anchor_chg_per_100": round(100 * tot["an_chg"] / tot["bars"], 2) if var[0] == "v1" else None,
            "abc_events_per_1000_bars": round(1000 * tot["abc_ev"] / tot["bars"], 2), "pivot_labels": nl,
            "share_ABC_pct": round(100 * abc / max(nl, 1), 1), "share_corrective_mode_pct": round(100 * corr / max(nl, 1), 1),
            "rule_fail_pct": round(100 * tot["fail"][("bad",)] / max(tot["fail"][("all",)], 1), 1),
            "labels": {f"{m_}:{w}": v for (m_, w), v in sorted(tot["labs"].items(), key=lambda z: -z[1])[:16]}}


if __name__ == "__main__":
    t0 = time.time()
    T = pq.read_table("/Volumes/QUANT_RESEARCH/source_data/analytics_lake/bars_1d.parquet", columns=["ticker", "d", "high", "low", "close", "volume"], read_dictionary=["ticker"]).to_pandas()
    tk = T.ticker.cat.codes.to_numpy(); st = np.r_[0, np.flatnonzero(tk[1:] != tk[:-1]) + 1]; en = np.r_[st[1:], len(T)]
    h, l, c = T.high.to_numpy(float), T.low.to_numpy(float), T.close.to_numpy(float)
    dd = pd.to_datetime(T.d)
    keep = ((dd >= "2004-01-02") & (dd <= "2021-12-31") & (c >= 3) & (c * T.volume.to_numpy(float) >= 1e6)).to_numpy()
    rng = np.random.default_rng(7)
    series = [(s, e) for s, e in zip(st, en) if keep[s:e].any() and e - s >= 60]
    pick = rng.choice(len(series), min(4000, len(series)), replace=False)      # 4,000 random series (speed); same sample for all
    jobs = [(h[s:e], l[s:e], c[s:e], keep[s:e]) for s, e in (series[i] for i in sorted(pick))]
    out = []
    only = sys.argv[1] if len(sys.argv) > 1 else None          # e.g. "auto" (2026-12-12 rerun after the ⌛ auto change)
    for var in [v for v in VARIANTS if not only or v[0] == only]:
        r = run_variant(var, jobs)
        out.append(r)
        print(json.dumps({k_: v for k_, v in r.items() if k_ != "labels"}, ensure_ascii=False), f"({time.time() - t0:.0f}s)", flush=True)
        print("   labels", r["labels"], flush=True)
    json.dump(out, open(os.path.join(os.path.dirname(os.path.abspath(__file__)), f"v2_compare{'_' + only if only else ''}.json"), "w"), indent=1, ensure_ascii=False)
