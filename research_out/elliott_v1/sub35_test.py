"""SUB35 — does a 1D leg's 1H subdivision (3 vs 5 waves) carry information? (descriptive, user 2026-12-12 "ki, daiwye 1-dan")

For every 1D zigzag leg A→B (2×ATR and 3×ATR, daily bars built from the SAME 1H bars → one price basis):
  n  = waves inside the leg on 1H: a zigzag on the 1H path from A's hour to B's hour with reversal θ = r·|B−A| (r = 0.15, 0.236);
       n is odd (starts and ends in the leg's direction); known on B's confirmation day.
Outcomes (later 1D pivots C, D):  full = C goes beyond A (the leg fully retraced) · cont = D goes beyond B (the move continued).
Elliott's claim: corrective legs (n = 3) get fully retraced more and continue less than motive legs (n = 5).
Matched contrast n3 − n5 inside cells: leg size in daily ATR × duration × direction × with-trend (B beyond the previous same-kind pivot).
Pre-stated STOP: |Δ| < 3 pp on BOTH outcomes → the subdivision carries no information beyond size/duration (labels only).
usage: python sub35_test.py 2022   (bars_from_1m 2022-26)   |   python sub35_test.py hist (hist_1h 2004-21)
"""
import os, sys, time, json
import numpy as np, pandas as pd, multiprocessing as mp
sys.path.insert(0, "/Users/sachoki/Desktop/sachoki-desktop/backend")
import elliott as E

H1 = "/Volumes/QUANT_RESEARCH/source_data/massive/bars_from_1m/1h"
HIST = "/Volumes/QUANT_RESEARCH/source_data/hist_1d/intraday/hist_1h.duckdb"
RS = (0.15, 0.236)
KS = (2.0, 3.0)


def subcount(hh, ll, d, theta):
    n, dirn = 1, d
    ext = hh[0] if d == 1 else ll[0]
    for i in range(1, len(hh)):
        if dirn == 1:
            if hh[i] > ext:
                ext = hh[i]
            elif ext - ll[i] >= theta:
                n += 1; dirn = -1; ext = ll[i]
        else:
            if ll[i] < ext:
                ext = ll[i]
            elif hh[i] - ext >= theta:
                n += 1; dirn = 1; ext = hh[i]
    return n


def legs_of(sym, day, hi, lo, cl, vol):
    """day (str per 1H bar), hi/lo/cl/vol arrays in time order → leg records."""
    if len(cl) < 400:
        return []
    jump = np.abs(np.diff(np.log(np.maximum(cl, 1e-9))))
    if (jump > 0.35).any():                                   # corporate-action seam inside the store → skip the symbol
        return []
    brk = np.r_[True, np.array(day[1:]) != np.array(day[:-1])]
    st = np.flatnonzero(brk); en = np.r_[st[1:], len(cl)]
    dh = np.maximum.reduceat(hi, st); dl = np.minimum.reduceat(lo, st); dc = cl[en - 1]
    dv = np.add.reduceat(cl * vol, st)
    ih = np.array([s + int(np.argmax(hi[s:e])) for s, e in zip(st, en)])     # 1H index of the day's high
    il = np.array([s + int(np.argmin(lo[s:e])) for s, e in zip(st, en)])
    a = E.atr14(dh, dl, dc)
    dd = [day[s] for s in st]
    out = []
    for K in KS:
        piv, *_ = E.zigzag(dh, dl, dc, K)
        for k in range(1, len(piv) - 2):
            A, B, C, D = piv[k - 1], piv[k], piv[k + 1], piv[k + 2]
            d = B[3]                                          # +1 = up leg ending at a high
            if dc[B[0]] < 5 or dv[B[0]] < 5e6:
                continue
            ia = il[A[0]] if d == 1 else ih[A[0]]
            ib = ih[B[0]] if d == 1 else il[B[0]]
            if ib - ia < 2:
                continue
            leg = abs(B[2] - A[2])
            full = (C[2] < A[2]) if d == 1 else (C[2] > A[2])
            cont = (D[2] > B[2]) if d == 1 else (D[2] < B[2])
            withtr = None
            if k >= 2:
                P = piv[k - 2]                                # previous same-kind pivot
                withtr = (B[2] > P[2]) if d == 1 else (B[2] < P[2])
            rec = [sym, K, dd[B[0]], d, leg / a[B[0]], B[0] - A[0], withtr, bool(full), bool(cont), abs(B[2] - C[2]) / leg]
            for r in RS:
                rec.append(subcount(hi[ia:ib + 1], lo[ia:ib + 1], d, r * leg))
            out.append(rec)
    return out


def one_parquet(f):
    try:
        x = pd.read_parquet(os.path.join(H1, f), columns=["day", "b", "high", "low", "close", "volume"]).sort_values(["day", "b"])
        x = x[x.high.notna() & x.low.notna() & x.close.notna()]
        return legs_of(f[:-8], x.day.astype(str).tolist(), x.high.to_numpy(float), x.low.to_numpy(float), x.close.to_numpy(float),
                       x.volume.fillna(0).to_numpy(float))
    except Exception:
        return []


_HB = None


def one_hist(tk):
    g = _HB.get(tk)
    if g is None:
        return []
    return legs_of(tk, g[0], g[1], g[2], g[3], g[4])


def load_hist_batch(tickers):
    import duckdb
    c = duckdb.connect()
    c.execute(f"ATTACH '{HIST}' AS h (READ_ONLY)")
    q = ("SELECT ticker, strftime(timezone('America/New_York', date::TIMESTAMPTZ), '%Y-%m-%d') AS day, high, low, close, volume "
         "FROM h.bars WHERE ticker IN (SELECT unnest(?)) AND date >= TIMESTAMP '2003-09-01' ORDER BY ticker, date")
    df = c.execute(q, [list(tickers)]).df()
    out = {}
    for tk, g in df.groupby("ticker", sort=False):
        g = g[g.high.notna() & g.low.notna() & g.close.notna()]
        out[tk] = (g.day.tolist(), g.high.to_numpy(float), g.low.to_numpy(float), g.close.to_numpy(float), g.volume.fillna(0).to_numpy(float))
    return out


def analyse(R: pd.DataFrame, tag: str) -> dict:
    res = {"tag": tag, "legs": int(len(R))}
    R = R[R.withtr.notna()].copy()
    R["sz"] = pd.cut(R.size_atr, [0, 3, 4, 6, 9, 1e9], right=False, labels=False)
    R["du"] = pd.cut(R.dur, [0, 4, 8, 15, 1e9], right=False, labels=False)
    R["cell"] = R.sz.astype(str) + R.du.astype(str) + R.d.astype(str) + R.withtr.astype(str)
    R["month"] = R.day.str[:7]
    rng = np.random.default_rng(20261212)
    for K in KS:
        for r in RS:
            col = f"n{r}"
            S = R[R.K == K]
            nb = S[col].clip(upper=9)
            dist = {int(v): round(float((nb == v).mean()), 3) for v in sorted(nb.unique())}
            outc = {}
            for o in ("full", "cont"):
                by = S.groupby(nb)[o].agg(["mean", "size"])
                outc[o] = {int(i): [round(float(m) * 100, 1), int(s)] for i, (m, s) in by.iterrows()}
            # matched n3 − n5
            T = S[S[col].isin([3, 5])]
            g = T.groupby(["cell", col]).agg(full=("full", "mean"), cont=("cont", "mean"), n=("full", "size")).unstack(col)
            g = g.dropna()
            w = (g[("n", 3)] * g[("n", 5)]) / (g[("n", 3)] + g[("n", 5)])
            dl = {o: float(((g[(o, 3)] - g[(o, 5)]) * w).sum() / w.sum()) * 100 for o in ("full", "cont")}
            # month-cluster bootstrap of the matched contrast (resample months with replacement via count weights)
            T = T.assign(key=T.cell + "|" + T[col].astype(str))
            Mf = T.pivot_table(index="month", columns="key", values="full", aggfunc="sum", fill_value=0)
            Mc = T.pivot_table(index="month", columns="key", values="cont", aggfunc="sum", fill_value=0)
            Mn = T.pivot_table(index="month", columns="key", values="full", aggfunc="size", fill_value=0)
            keys = list(Mn.columns); cells = sorted({k_.rsplit("|", 1)[0] for k_ in keys})
            i3 = [keys.index(c_ + "|3") if c_ + "|3" in keys else -1 for c_ in cells]
            i5 = [keys.index(c_ + "|5") if c_ + "|5" in keys else -1 for c_ in cells]
            ok_ = [a_ >= 0 and b_ >= 0 for a_, b_ in zip(i3, i5)]
            i3 = np.array([a_ for a_, o_ in zip(i3, ok_) if o_]); i5 = np.array([b_ for b_, o_ in zip(i5, ok_) if o_])
            boot = {"full": [], "cont": []}
            nm = len(Mn)
            for _ in range(300):
                wts = rng.multinomial(nm, np.ones(nm) / nm).astype(float)
                tn = wts @ Mn.to_numpy(float)
                n3, n5 = tn[i3], tn[i5]
                good = (n3 > 0) & (n5 > 0)
                ww = np.where(good, n3 * n5 / np.maximum(n3 + n5, 1), 0)
                for o, M_ in (("full", Mf), ("cont", Mc)):
                    ts = wts @ M_.to_numpy(float)
                    p3 = np.where(good, ts[i3] / np.maximum(n3, 1), 0); p5 = np.where(good, ts[i5] / np.maximum(n5, 1), 0)
                    boot[o].append(float(((p3 - p5) * ww).sum() / ww.sum()) * 100)
            ci = {o: [round(float(np.percentile(boot[o], 2.5)), 1), round(float(np.percentile(boot[o], 97.5)), 1)] for o in boot}
            yrs = {}
            for y, Y in T.groupby(T.day.str[:4]):
                gy = Y.groupby(["cell", col]).agg(full=("full", "mean"), n=("full", "size")).unstack(col).dropna()
                if len(gy):
                    wy = (gy[("n", 3)] * gy[("n", 5)]) / (gy[("n", 3)] + gy[("n", 5)])
                    yrs[y] = round(float(((gy[("full", 3)] - gy[("full", 5)]) * wy).sum() / wy.sum()) * 100, 1)
            stop = abs(dl["full"]) < 3 and abs(dl["cont"]) < 3
            key = f"K{K:g}_r{r}"
            res[key] = {"n_dist": dist, "by_n": outc, "delta_n3_minus_n5_pp": {o: round(v, 1) for o, v in dl.items()}, "ci95": ci,
                        "full_delta_by_year": yrs, "STOP": bool(stop), "legs_n3": int((S[col] == 3).sum()), "legs_n5": int((S[col] == 5).sum())}
            print(tag, key, "dist", dist, "| Δ(n3−n5) full", round(dl["full"], 1), ci["full"], "cont", round(dl["cont"], 1), ci["cont"],
                  "| STOP" if stop else "| PASS", flush=True)
            print("    by n: full", outc["full"], "\n          cont", outc["cont"], "\n    full Δ by year", yrs, flush=True)
    return res


if __name__ == "__main__":
    t0 = time.time()
    mode = sys.argv[1] if len(sys.argv) > 1 else "2022"
    cols = ["sym", "K", "day", "d", "size_atr", "dur", "withtr", "full", "cont", "retr"] + [f"n{r}" for r in RS]
    if mode == "2022":
        files = sorted(f for f in os.listdir(H1) if f.endswith(".parquet"))
        with mp.get_context("fork").Pool(5) as pool:
            res = pool.map(one_parquet, files, chunksize=20)
        R = pd.DataFrame([x for r in res for x in r], columns=cols)
        R = R[R.day >= "2022-02-01"]
    else:
        import duckdb
        c = duckdb.connect(); c.execute(f"ATTACH '{HIST}' AS h (READ_ONLY)")
        tks = [t for (t,) in c.execute("SELECT DISTINCT ticker FROM h.bars").fetchall()]
        c.close()
        rows = []
        for i in range(0, len(tks), 400):
            _HB = load_hist_batch(tks[i:i + 400])
            with mp.get_context("fork").Pool(5) as pool:
                res = pool.map(one_hist, list(_HB), chunksize=10)
            rows += [x for r in res for x in r]
            print(f"  hist batch {i // 400 + 1}/{(len(tks) + 399) // 400}: legs so far {len(rows):,} ({time.time() - t0:.0f}s)", flush=True)
            _HB = None
        R = pd.DataFrame(rows, columns=cols)
        R = R[(R.day >= "2004-01-02") & (R.day <= "2021-12-31")]
    print(f"legs {len(R):,} from {R.sym.nunique():,} symbols ({time.time() - t0:.0f}s)", flush=True)
    out = analyse(R, mode)
    out["secs"] = round(time.time() - t0)
    json.dump(out, open(os.path.join(os.path.dirname(os.path.abspath(__file__)), f"sub35_{mode}.json"), "w"), indent=1, default=str)
