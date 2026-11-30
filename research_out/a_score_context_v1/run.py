"""A_SCORE_CONTEXT_V1 (descriptive, 2026-11-30, user "ki"): three questions around 🎚 A.
H1 confluence on high A (dec10): interaction of X inside dec10 vs X everywhere else (CONF≥10, SEQ⤴, ENS fires, EDGE, 🎬 2-4, 4H rev, 1H rev, BUY≥60).
H2 A-spike: dec10 ∧ A_t − max(A_t−1, A_t−2) ≥ 10. (a) entry open t+1 [spike w/o the t+1 condition — no lookahead]; (b) entry close t+1 when A_t+1 < A_t
    (known at t+1 close ≈ 15:45 proxy), exit close t+21. Compared with gradual dec10 (rise < 5).
H3 breakout (close > prior 20 & 55-day max close, volume ≥ 1.5 × avg20): A−B/C divergence (decile A − mean decile B,C) top vs bottom tercile, and the
    sign pattern A ≥ 0 ∧ B < 0 ∧ C < 0; same split off breakouts as control; MAE60 reported.
Outcome: h20 market-excess M (same-day mean of eligible bars), Book60 M descriptive, ATR-matched A2. 2022-26 decides the description; 2004-21 in-sample.
Pre-registered 'adds': effect ≥ +0.19, block bound > 0 (α 0.05 one-sided, daily series), ≥ 4/5 years > 0, ATR-matched keeps ≥ half. ~20 cells, multiplicity flagged."""
import os, sys, json
import numpy as np, pandas as pd
from numba import njit
ROOT = "/Users/sachoki/Desktop/sachoki-desktop"; H = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, f"{ROOT}/backend"); sys.path.insert(0, f"{ROOT}/research_out/protocol_v2")
from analytics import paths
from analytics.engine import Store
from book2 import block_bound
st = Store.get(); N = st.N; tid = np.asarray(st.tid); day = np.asarray(st.day).astype(np.int64); nd = len(st.days)
z = np.load(f"{ROOT}/research_out/row_score3/data_scores_freeze_v3.npz"); el = z["el"]
SC = {k: np.full(N, np.nan) for k in "ABC"}
for k in "ABC": SC[k][el] = z[k].astype(float)
O = pd.read_parquet(paths.OUTCOMES, columns=["d", "R_h20", "R_book60", "A_h20", "A_book60", "MAE60", "eligible"]); assert len(O) == N
elig = O.eligible.to_numpy(bool); dstr = O.d.astype(str).to_numpy(); yr = np.array([int(x[:4]) for x in st.days])[day]
Bx = pd.read_parquet(paths.BARS, columns=["open", "close", "volume", "avg_vol_20d"]); o = Bx.open.to_numpy(float); c = Bx.close.to_numpy(float)
vol = Bx.volume.to_numpy(float); av = Bx.avg_vol_20d.to_numpy(float); del Bx
def mkt(r):
    ok = elig & np.isfinite(r); n = np.bincount(day[ok], minlength=nd); s = np.bincount(day[ok], r[ok], minlength=nd)
    return r - np.divide(s, n, out=np.full(nd, np.nan), where=n > 0)[day]
Mh = mkt(O.R_h20.to_numpy(float)); M60 = mkt(O.R_book60.to_numpy(float)); A2 = O.A_h20.to_numpy(float); MAE = O.MAE60.to_numpy(float)
@njit(cache=False)
def fwd_close(c, tid, a, b):
    out = np.full(len(c), np.nan)
    for i in range(len(c) - b):
        if tid[i + b] == tid[i] and c[i + a] > 0: out[i] = (c[i + b] / c[i + a] - 1) * 100
    return out
Mb = mkt(fwd_close(c, tid, 1, 21))                                   # entry close t+1, exit close t+21
@njit(cache=False)
def breakout(c, vol, av, tid):
    out = np.zeros(len(c), np.bool_)
    for i in range(55, len(c)):
        if tid[i - 55] != tid[i]: continue
        m20 = -1e300; m55 = -1e300
        for q in range(i - 55, i):
            if c[q] > m55: m55 = c[q]
            if q >= i - 20 and c[q] > m20: m20 = c[q]
        out[i] = c[i] > m20 and c[i] > m55 and av[i] > 0 and vol[i] >= 1.5 * av[i]
    return out
BO = breakout(c, vol, av, tid)
# same-day deciles (scored rows), jitter seed 20261124
rng = np.random.default_rng(20261124); DEC = {}
for k in "ABC":
    v = SC[k][el] + rng.random(len(el)) * 1e-3; q = pd.Series(v).groupby(day[el]).rank(pct=True).to_numpy()
    DEC[k] = np.zeros(N, np.int8); DEC[k][el] = np.minimum((q * 10).astype(int), 9) + 1
S = np.zeros(N, bool); S[el] = True
def prev(a, k):
    out = np.full(N, np.nan); out[k:] = a[:-k]; bad = np.ones(N, bool); bad[k:] = tid[k:] != tid[:-k]; out[bad] = np.nan; return out
def nxt(a, k):
    out = np.full(N, np.nan); out[:-k] = a[k:]; bad = np.ones(N, bool); bad[:-k] = tid[:-k] != tid[k:]; out[bad] = np.nan; return out
A = SC["A"]; rise = A - np.fmax(prev(A, 1), prev(A, 2)); A1 = nxt(A, 1)
def atom(names):
    m = np.zeros(N, bool)
    for n in names:
        if n in st.idx: m[st.atom_rows(n)] = True
        else: print("missing atom", n)
    return m
X = {"CONF≥10": atom(["CONF:conf≥10"]), "SEQ⤴": atom(["v4:x_seqctx_up"]), "ENS fires": atom(["v4:x_seqens_fires"]),
     "EDGE any": atom(["v4:x_edges_any"]), "🎬 2-4": atom([n for n in st.idx if n.startswith("T|🎬 მოქმედება|🎬") and "✗" not in n]),
     "4H rev": atom(["v4:x_h4_rev_today"]), "1H rev": atom(["v4:x_h1_rev_today"]), "BUY≥60": atom(["T|BUY|buy60-79", "T|BUY|buy≥80"])}
PER = {"2022-26": yr >= 2022, "2004-21": yr <= 2021}
def daily(x, m):
    s = pd.Series(x[m]).groupby(day[m]).mean(); return s
def diff_stats(x, m1, m0, base_ok):
    """daily (mean x | m1) − (mean x | m0) on days with both; returns mean, block bound, years>0, n."""
    a = daily(x, m1 & base_ok); b = daily(x, m0 & base_ok); j = a.index.intersection(b.index)
    if len(j) < 30: return None
    dd = (a[j] - b[j]); yy = pd.Series(dd.values, index=yr[np.searchsorted(day, j)] if False else np.array([int(st.days[i][:4]) for i in j])).groupby(level=0).mean()
    return {"delta": round(float(dd.mean()), 3), "bb": round(block_bound(dd.to_numpy(), np.asarray(j), 0.05, +1), 3), "days": int(len(j)),
            "yrs_pos": f"{int((yy > 0).sum())}/{len(yy)}", "years": {int(k): round(float(v), 2) for k, v in yy.items()},
            "n1": int((m1 & base_ok).sum()), "n0": int((m0 & base_ok).sum())}
res = {}
for per, pm in PER.items():
    R = {}; top = S & pm & (DEC["A"] == 10); rest = S & pm & (DEC["A"] <= 9)
    okh = np.isfinite(Mh); ok60 = np.isfinite(M60); okA2 = np.isfinite(A2)
    # H1
    h1 = {}
    for nm, xm in X.items():
        ins = diff_stats(Mh, top & xm, top & ~xm, okh); out = diff_stats(Mh, rest & xm, rest & ~xm, okh)
        ins2 = diff_stats(A2, top & xm, top & ~xm, okA2); out2 = diff_stats(A2, rest & xm, rest & ~xm, okA2)
        i60 = diff_stats(M60, top & xm, top & ~xm, ok60)
        rec = {"inside_dec10": ins, "outside": out and {k: out[k] for k in ("delta", "bb", "n1")}, "share_of_dec10": round(float((top & xm).sum() / max(top.sum(), 1)), 3),
               "book60_inside": i60 and i60["delta"], "A2_inside": ins2 and ins2["delta"], "A2_outside": out2 and out2["delta"]}
        if ins and out:
            # interaction daily series
            a1 = daily(Mh, top & xm & okh) - daily(Mh, top & ~xm & okh); a0 = daily(Mh, rest & xm & okh) - daily(Mh, rest & ~xm & okh)
            j = a1.dropna().index.intersection(a0.dropna().index); it = a1[j] - a0[j]
            yy = pd.Series(it.values, index=[int(st.days[i][:4]) for i in j]).groupby(level=0).mean()
            rec["interaction"] = {"delta": round(float(it.mean()), 3), "bb": round(block_bound(it.to_numpy(), np.asarray(j), 0.05, +1), 3), "yrs_pos": f"{int((yy > 0).sum())}/{len(yy)}"}
            rec["interaction_A2"] = round(float(ins2["delta"] - out2["delta"]), 3) if ins2 and out2 else None
        h1[nm] = rec
    R["H1"] = h1
    # H2
    spike = top & (rise >= 10); grad = top & (rise < 5)
    spike_b = spike & (A1 < A)
    R["H2"] = {"n_spike": int(spike.sum()), "n_gradual": int(grad.sum()), "share_spike_with_drop_next": round(float(spike_b.sum() / max(spike.sum(), 1)), 3),
               "spike_vs_gradual_h20_M": diff_stats(Mh, spike, grad, okh), "spike_vs_gradual_A2": (lambda r: r and r["delta"])(diff_stats(A2, spike, grad, okA2)),
               "spike_vs_gradual_book60": (lambda r: r and r["delta"])(diff_stats(M60, spike, grad, ok60)),
               "M_spike_a_open": round(float(np.nanmean(Mh[spike])), 3), "M_gradual_a_open": round(float(np.nanmean(Mh[grad])), 3),
               "M_spikeDrop_b_close": round(float(np.nanmean(Mb[spike_b])), 3), "M_spikeDrop_a_open": round(float(np.nanmean(Mh[spike_b])), 3),
               "M_dec10_b_close": round(float(np.nanmean(Mb[top])), 3), "M_dec10_a_open": round(float(np.nanmean(Mh[top])), 3)}
    okb = np.isfinite(Mb) & okh; e = spike_b & okb; dd_ = pd.Series((Mb - Mh)[e]).groupby(day[e]).mean()
    yy = pd.Series(dd_.values, index=[int(st.days[i][:4]) for i in dd_.index]).groupby(level=0).mean()
    R["H2"]["b_minus_a_on_spikeDrop"] = {"delta": round(float(dd_.mean()), 3), "bb": round(block_bound(dd_.to_numpy(), dd_.index.to_numpy(), 0.05, +1), 3),
                                          "days": int(len(dd_)), "yrs_pos": f"{int((yy > 0).sum())}/{len(yy)}", "years": {int(k): round(float(v), 2) for k, v in yy.items()}}
    # H3
    div = DEC["A"].astype(float) - (DEC["B"].astype(float) + DEC["C"].astype(float)) / 2
    pat = S & (A >= 0) & (SC["B"] < 0) & (SC["C"] < 0)
    h3 = {}
    for zone, zm in (("breakout", BO), ("not_breakout", ~BO)):
        base = S & pm & zm
        hi = base & (div >= 2); lo = base & (div <= -2)
        h3[zone] = {"n": int(base.sum()), "div_hi_vs_lo_h20_M": diff_stats(Mh, hi, lo, okh), "div_hi_vs_lo_A2": (lambda r: r and r["delta"])(diff_stats(A2, hi, lo, okA2)),
                    "div_hi_vs_lo_book60": (lambda r: r and r["delta"])(diff_stats(M60, hi, lo, ok60)),
                    "pattern_vs_rest_h20_M": diff_stats(Mh, base & pat, base & ~pat, okh), "pattern_share": round(float((base & pat).sum() / max(base.sum(), 1)), 3),
                    "pattern_vs_rest_A2": (lambda r: r and r["delta"])(diff_stats(A2, base & pat, base & ~pat, okA2)),
                    "M_all": round(float(np.nanmean(Mh[base])), 3), "MAE_med_hi_lo_pat_all": [round(float(np.nanmedian(MAE[m])), 2) for m in (hi, lo, base & pat, base)],
                    "M_by_Adec": {int(k): round(float(np.nanmean(Mh[base & (DEC["A"] == k)])), 3) for k in range(1, 11)}}
    R["H3"] = h3
    res[per] = R
    print("\n=====", per, flush=True); print(json.dumps(R, ensure_ascii=False, default=str)[:12000], flush=True)
json.dump(res, open(f"{H}/RESULT.json", "w"), indent=1, ensure_ascii=False, default=str); print("wrote RESULT.json")
