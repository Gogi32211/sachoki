"""Descriptive: does the EW phase add anything over the plain zigzag + distance to the reference (ATR units)?"""
import sys, time, numpy as np, pandas as pd, pyarrow.parquet as pq, multiprocessing as mp
sys.path.insert(0, "/Users/sachoki/Desktop/sachoki-desktop/backend")
import elliott as E

def scan(args):
    h, l, c, keep = args
    a = E.atr14(h, l, c)
    piv, dirn, ei, ep, npv = E.zigzag(h, l, c)
    out = []
    for t in np.flatnonzero(keep):
        j = int(npv[t]); d = int(dirn[t])
        if j >= len(piv) or j < 2 or d == 0:
            continue
        ref = piv[j - 2][2]; ext = float(ep[t])
        rising = d == 1
        dec = (ext > ref) if rising else (ext < ref)
        if dec:
            continue
        dist = (ref - ext) / a[t] if rising else (ext - ref) / a[t]        # ATRs still to go to the reference (>0)
        higher_real = piv[j][2] > ref                                     # real-price HH / HL
        st = E.state_at(piv, j, d, int(ei[t]), float(ep[t]))
        ph = f"{'↑' if st['s'] == 1 else '↓'}{E.WAVE[st['n']]}" if st else "none"
        out.append((rising, min(dist, 9.99), higher_real, ph))
    return out

if __name__ == "__main__":
    t0 = time.time()
    T = pq.read_table("/Volumes/QUANT_RESEARCH/source_data/analytics_lake/bars_1d.parquet", columns=["ticker", "d", "high", "low", "close", "volume"], read_dictionary=["ticker"]).to_pandas()
    tk = T.ticker.cat.codes.to_numpy(); st = np.r_[0, np.flatnonzero(tk[1:] != tk[:-1]) + 1]; en = np.r_[st[1:], len(T)]
    h, l, c = T.high.to_numpy(float), T.low.to_numpy(float), T.close.to_numpy(float)
    dd = pd.to_datetime(T.d)
    keep = ((dd >= "2004-01-02") & (dd <= "2021-12-31") & (c >= 3) & (c * T.volume.to_numpy(float) >= 1e6)).to_numpy()
    jobs = [(h[s:e], l[s:e], c[s:e], keep[s:e]) for s, e in zip(st, en) if keep[s:e].any() and e - s >= 60]
    with mp.get_context("fork").Pool(5) as pool:
        res = pool.map(scan, jobs, chunksize=50)
    R = pd.DataFrame([x for r in res for x in r], columns=["rising", "dist", "higher", "ph"])
    print(f"{len(R):,} undecided bars ({time.time()-t0:.0f}s)")
    R["db"] = pd.cut(R.dist, [0, 0.5, 1, 2, 3, 5, 10], right=False)
    for rising, name, ev in ((False, "falling legs → P(HL)", "HL"), (True, "rising legs → P(HH)", "HH")):
        S = R[R.rising == rising]
        base = S.groupby("db", observed=True).higher.mean()
        print(f"\n{name}: all {S.higher.mean():.3f} (n {len(S):,}); by ATRs to the reference:", {str(k): round(v, 3) for k, v in base.items()})
        rows = []
        for ph, g in S.groupby("ph"):
            if len(g) < 5000:
                continue
            exp = g.db.map(base).astype(float).mean()            # distance-matched expectation from ALL legs
            rows.append((ph, len(g), round(g.higher.mean(), 3), round(exp, 3), round(g.higher.mean() - exp, 3), round(g.dist.median(), 2)))
        print(pd.DataFrame(rows, columns=["phase", "n", f"P({ev})", "dist-matched", "Δ", "median ATRs"]).sort_values("phase").to_string(index=False))
