"""Post-result audit (descriptive, changes no verdict). near_seen looks both ways: a stock that ENTERS the top 1500 within the next 20 bars is usually one
that rose, so 'strict' throws out future winners from the arm only. Here: past-only condition, and the same condition on arm AND controls."""
import os, sys
H = os.path.dirname(os.path.abspath(__file__)); src = open(f"{H}/test.py").read().split('OUT = {"seal"')[0].replace("__file__", "F_"); F_ = f"{H}/test.py"; exec(src)
S = pd.read_parquet(f"{H}/data/seen.parquet"); D = B.d.astype(str); b = B.sym.astype(str).str.split("~").str[0]
u = pd.Index(b.unique()); dd = pd.Index(D.unique()); si, sj = u.get_indexer(S.b), dd.get_indexer(S.d); k = (si >= 0) & (sj >= 0)
seen = np.isin(u.get_indexer(b).astype(np.int64) * 10000 + dd.get_indexer(D), si[k].astype(np.int64) * 10000 + sj[k]); i = np.arange(n, dtype=float); g = pd.Series(np.where(seen, i, np.nan)).groupby(tkall, sort=False)
past = (i - g.ffill().to_numpy())[r]; fut = (g.bfill().to_numpy() - i)[r]; past = np.where(np.isfinite(past), past, 9999); fut = np.where(np.isfinite(fut), fut, 9999); log("seen distance")
def p(nm, m, v=None, u_=None):
    x, y = (M if v is None else v), (X if u_ is None else u_); a, c_ = s(m, x), s(m, y); print(f"{nm:62s} n {a['n']:6d} H1 {a['mean']:+.2f} {a['CI95_day']} | H2 {c_['mean']:+.2f} {c_['CI95_day']}", flush=True)
p("sealed arm", arm); p("not seen in the PAST 20 bars (causal)", arm & (past > 20)); p("not seen in the past 250 bars (causal)", arm & (past > 250)); p("seen in the past 20 bars", arm & (past <= 20))
f = fut <= 20; print("enters the top 1500 within the next 20 bars: arm %.1f %%, uptrend control %.1f %%, universe %.1f %% | mean R universe enters %+.2f, not %+.2f" % (100 * f[arm].mean(), 100 * f[ctl].mean(), 100 * f.mean(), R[f].mean(), R[~f].mean()))
q = (past > 20) & (fut > 20); p("both ways, SAME condition on the controls", arm & q, minus(R, dc, q), minus(R, cell, ctl & q, 5)); q = past > 20; p("past only, same condition on the controls", arm & q, minus(R, dc, q), minus(R, cell, ctl & q, 5))
R1 = 100 * (c[xb] / c[r + 1] - 1); p("bought at the next CLOSE instead of the open", arm, minus(R1, dc, fin), minus(R1, cell, ctl, 5))
cnt = np.bincount(dc[arm], minlength=len(days)); big = cnt[dc] >= np.sort(cnt)[-50]; p("50 busiest dip days removed (%d events)" % (arm & big).sum(), arm & ~big)
dm = pd.Series(M[arm]).groupby(dc[arm]).mean(); dx = pd.Series(X[arm]).groupby(dc[arm]).mean(); print("each DAY counted once: H1 %+.2f H2 %+.2f, days %d" % (dm.mean(), dx.mean(), len(dm)))
rk_ = F.q.to_numpy(); [p(f"volatility quintile {z + 1}", arm & (rk_ == z)) for z in range(5)]
