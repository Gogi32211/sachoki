"""POST-HOC descriptive (user 2026-12-19): any T/Z letter pattern ending at t (e.g. TZTZZT, TZTZTZZT) on contiguous rows of one chain,
liquid-500, Book exit from the next open. Per window: win %, raw mean/median, x = R2 − same day × band × ATR-cell mean of other T bars.
Split by close(t) vs close of the pattern's first bar. Exact code sequences ranked by win rate with a binomial chance count. Not a test.
usage: backend/.venv/bin/python research_out/tzzt_reclaim_v1/posthoc_pattern.py TZTZZT [TZTZTZZT ...]"""
import sys, os
H = os.path.dirname(os.path.abspath(__file__)); sys.path.insert(0, H)
import numpy as np, pandas as pd
from scipy.stats import binom
from tzzt_frame import build
X = build(); bk, n, D, TZ, tk, idx, U = X["bk"], X["n"], X["D"], X["TZ"], X["tk"], X["idx"], X["U"]
isT, isZ = X["isT"], X["isZ"]; R2 = bk.R2; fin = np.isfinite(R2)
days_u, di = np.unique(D, return_inverse=True); di = di.astype(np.int64)
aq = np.full(n, -1, np.int64); el = np.flatnonzero(bk.ok); aq[el] = bk.aq(el)
key = di * 100 + bk.band.astype(np.int64) * 10 + aq
win = lambda d: np.where(d <= "2012-12-31", "04-12", np.where(d <= "2021-12-31", "13-21", "22-26"))
pd.set_option("display.width", 250); pd.set_option("display.max_rows", 200)
for pat in sys.argv[1:]:
    k = len(pat); m = U & fin & isT
    for j, ch in enumerate(reversed(pat)):
        if j == 0: continue
        sh = np.zeros(n, bool); src = isT if ch == "T" else isZ
        sh[j:] = src[:-j] & (tk[j:] == tk[:-j]); m &= sh
    ctrl = U & fin & isT & ~m
    cm = pd.Series(R2[ctrl]).groupby(key[ctrl]).mean()
    ev = np.flatnonzero(m); x = R2[ev] - pd.Series(key[ev]).map(cm).to_numpy(float)
    E = pd.DataFrame({"d": D[ev], "tk": tk[ev], "r": R2[ev], "x": x, "rec": bk.c[ev] > bk.c[ev - (k - 1)],
                      "seq": [" ".join(TZ[i - j] for j in range(k - 1, -1, -1)) for i in ev]})
    E["w"] = win(E.d.to_numpy()); E["up"] = E.r > 0
    E.to_parquet(f"{H}/data/posthoc_{pat}_events.parquet", index=False)
    print(f"\n######## {pat}: {len(E)} events, {E.d.nunique()} days, {E.tk.nunique()} tickers")
    def summ(G):
        return G.groupby("w").agg(n=("r", "size"), days=("d", "nunique"), win=("up", "mean"), mean=("r", "mean"), med=("r", "median"), x=("x", "mean")).assign(win=lambda t: t.win * 100).round(2)
    print("ALL\n", summ(E).to_string()); print("close(t) > close(first T)\n", summ(E[E.rec]).to_string()); print("close(t) <= close(first T)\n", summ(E[~E.rec]).to_string())
    print("base other T win %", (pd.DataFrame({"w": win(D[ctrl]), "up": R2[ctrl] > 0}).groupby("w").up.mean() * 100).round(1).to_dict())
    for sub, S in (("ALL", E), ("NO-RECLAIM close(t)<=close(first)", E[~E.rec])):
        g = S.groupby("seq").agg(n=("up", "size"), days=("d", "nunique"), win=("up", "mean"), mean=("r", "mean"), x=("x", "mean"))
        for wk in ("04-12", "13-21", "22-26"):
            s = S[S.w == wk].groupby("seq").up.agg(["size", "sum"]); g[wk] = s["sum"].astype(int).astype(str).reindex(g.index).fillna("0") + "/" + s["size"].astype(int).astype(str).reindex(g.index).fillna("0")
        g["win"] *= 100; p = float(S.up.mean())
        print(f"\n-- {sub}: {len(g)} exact sequences (n>=10: {(g.n >= 10).sum()}), pooled win {p*100:.1f} %")
        for lo, hi, thr in ((10, 29, 75), (30, 99, 68), (100, 10 ** 9, 60)):
            t = g[(g.n >= lo) & (g.n <= hi)]
            if not len(t): continue
            exp = sum(1 - binom.cdf(np.ceil(thr / 100 * nn) - 1, nn, p) for nn in t.n)
            print(f"   n {lo}-{hi}: {len(t)} seqs; win>={thr}%: observed {(t.win >= thr).sum()}, chance {exp:.1f}")
            print(t.sort_values("win", ascending=False).head(8).round(1).to_string())
