"""K = 2 vs 3 ATR: count completeness, stability and information (descriptive, lake 2004-21, close >= 3, $vol >= 1M)."""
import sys, time, numpy as np, pandas as pd, pyarrow.parquet as pq, multiprocessing as mp
from collections import Counter
sys.path.insert(0, "/Users/sachoki/Desktop/sachoki-desktop/backend")
import elliott as E

K = None

def scan(args):
    h, l, c, keep = args
    a = E.atr14(h, l, c)
    piv, dirn, ei, ep, npv = E.zigzag(h, l, c, K)
    labs = Counter(); rows = []; anchors = 0; prev_anchor = None; ph_changes = 0; prev_ph = None; abc = 0; nb = 0
    prev_rec = None
    for t in range(len(c)):
        if not keep[t]:
            prev_anchor = None; prev_ph = None; prev_rec = None
            continue
        nb += 1
        j = int(npv[t]); d = int(dirn[t])
        st = E.state_at(piv, j, d, int(ei[t]), float(ep[t])) if d != 0 and j > 0 else None
        if st is None:
            prev_rec = None
            continue
        anc = (st["anchor"], st["s"])
        if prev_anchor is not None and anc != prev_anchor:
            anchors += 1
        prev_anchor = anc
        ph = (st["s"], st["n"])
        if prev_ph is not None and ph != prev_ph:
            ph_changes += 1
        prev_ph = ph
        if prev_rec is not None and prev_rec[1] == 4 and prev_rec[2] is not None:
            s_, n_, inv = prev_rec
            if (s_ == 1 and l[t] <= inv) or (s_ == -1 and h[t] >= inv):
                abc += 1
        prev_rec = (st["s"], st["n"], st["inv"])
        if j >= len(piv) or j < 2 or st["dec"]:
            continue
        ref = piv[j - 2][2]; ext = float(ep[t])
        dist = ((ref - ext) if d == 1 else (ext - ref)) / a[t]
        higher = st["s"] * piv[j][2] > st["s"] * ref
        rows.append((st["s"], st["n"], d == 1, min(dist, 9.99), higher))
    # pivot labels = the wave of its own running leg (last bar before its confirmation)
    for k, (pi, ci, pr, kd) in enumerate(piv):
        b = ci - 1
        if b < 0 or not keep[b] or int(ei[b]) != pi:
            continue
        sc = E.state_at(piv, int(npv[b]), int(dirn[b]), int(ei[b]), float(ep[b]))
        labs[E.WAVE[sc["n"]] if sc else "—"] += 1
    return labs, rows, anchors, ph_changes, abc, nb, sum(1 for p in piv if keep[p[0]])

def run_k(k, jobs):
    global K
    K = k
    with mp.get_context("fork").Pool(5) as pool:
        res = pool.map(scan, jobs, chunksize=50)
    labs = Counter(); rows = []; anchors = ph = abc = nb = npv = 0
    for L, R, A, P, B, N, NP in res:
        labs.update(L); rows += R; anchors += A; ph += P; abc += B; nb += N; npv += NP
    return labs, pd.DataFrame(rows, columns=["s", "n", "rising", "dist", "higher"]), anchors, ph, abc, nb, npv

if __name__ == "__main__":
    t0 = time.time()
    T = pq.read_table("/Volumes/QUANT_RESEARCH/source_data/analytics_lake/bars_1d.parquet", columns=["ticker", "d", "high", "low", "close", "volume"], read_dictionary=["ticker"]).to_pandas()
    tk = T.ticker.cat.codes.to_numpy(); st = np.r_[0, np.flatnonzero(tk[1:] != tk[:-1]) + 1]; en = np.r_[st[1:], len(T)]
    h, l, c = T.high.to_numpy(float), T.low.to_numpy(float), T.close.to_numpy(float)
    dd = pd.to_datetime(T.d)
    keep = ((dd >= "2004-01-02") & (dd <= "2021-12-31") & (c >= 3) & (c * T.volume.to_numpy(float) >= 1e6)).to_numpy()
    jobs = [(h[s:e], l[s:e], c[s:e], keep[s:e]) for s, e in zip(st, en) if keep[s:e].any() and e - s >= 60]
    out = {}
    for k in (2.0, 3.0):
        labs, R, anchors, ph, abc, nb, npv = run_k(k, jobs)
        tot = sum(v for x, v in labs.items() if x != "—")
        share = {x: round(100 * labs[x] / tot, 1) for x in ["1", "2", "3", "4", "5", "A", "B", "C"]}
        # information over distance: Δ vs distance-matched base (all legs, same direction of leg)
        R["db"] = pd.cut(R.dist, [0, 0.5, 1, 2, 3, 5, 10], right=False)
        dmax = 0.0; cells = []
        for rising in (True, False):
            S = R[R.rising == rising]
            base = S.groupby("db", observed=True).higher.mean() if False else None
        # use real-price outcome: HH for rising legs, HL for falling legs
        R["real_hi"] = np.where(R.s == 1, R.higher, ~R.higher.astype(bool))
        for rising in (True, False):
            S = R[R.rising == rising]
            base = S.groupby("db", observed=True).real_hi.mean()
            for (s_, n_), g in S.groupby(["s", "n"]):
                if len(g) < 3000:
                    continue
                exp = g.db.map(base).astype(float).mean(); dlt = g.real_hi.mean() - exp
                dmax = max(dmax, abs(dlt)); cells.append((("↑" if s_ == 1 else "↓") + E.WAVE[n_], round(100 * g.real_hi.mean(), 1), round(100 * dlt, 1), len(g)))
        out[k] = dict(bars=nb, pivots=npv, bars_per_leg=round(nb / max(npv, 1), 1), share=share,
                      impulse_done_per_1000_legs=round(1000 * labs["5"] / tot, 1), c_per_1000=round(1000 * labs["C"] / tot, 1),
                      reanchor_per_100_bars=round(100 * anchors / nb, 2), phase_change_per_100_bars=round(100 * ph / nb, 2),
                      abc_per_1000_bars=round(1000 * abc / nb, 2), abc_per_100_legs=round(100 * abc / max(npv, 1), 2),
                      max_abs_delta_pp=round(100 * dmax, 1), cells=sorted(cells))
        print(k, {x: v for x, v in out[k].items() if x != "cells"}, f"({time.time() - t0:.0f}s)", flush=True)
        print("   cells (phase, P(HH|rising / HL|falling) %, Δ vs distance-matched pp, n):", out[k]["cells"], flush=True)
