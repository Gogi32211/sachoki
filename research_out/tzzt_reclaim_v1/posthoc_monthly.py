"""POST-HOC descriptive (user 2026-12-19: 'exla igive 1M taimfreimze naxe'). Monthly T/Z codes from research_out/tz_arrows_tf/data/
tf_codes_1m.parquet (calendar months from the lake's daily bars per chain, signal_engine codes, stamped on the month's last trading day).
Event = that daily Book21 row (sym, d); entry next daily open, Book exit (60-bar horizon ≈ 3 months). Pattern months must be consecutive
calendar months of one chain. Control = other monthly-T events in the same day × band × ATR cell, liquid-500. Not a test.
usage: backend/.venv/bin/python research_out/tzzt_reclaim_v1/posthoc_monthly.py TZZT TZTZZT TZTZTZZT"""
import sys, os
H = os.path.dirname(os.path.abspath(__file__)); sys.path.insert(0, H)
import numpy as np, pandas as pd
from tzzt_frame import build, RO
X = build(); bk, n, D, tk, U = X["bk"], X["n"], X["D"], X["tk"], X["U"]
R2 = bk.R2; fin = np.isfinite(R2)
M = pd.read_parquet(f"{RO}/tz_arrows_tf/data/tf_codes_1m.parquet", columns=["tid", "key", "d", "ticker", "close", "code"]).sort_values(["tid", "key"]).reset_index(drop=True)
ri = bk.rows_of("sym", M.ticker.astype(str).to_numpy(), M.d.astype(str).to_numpy())
r2 = bk.rows_of("ticker", M.ticker.astype(str).to_numpy(), M.d.astype(str).to_numpy()); ri = np.where(ri >= 0, ri, r2)   # fallback: chain id
print("monthly bars", len(M), "joined to Book21", f"{(ri >= 0).mean() * 100:.1f} %", "by year", pd.Series(ri >= 0).groupby(M.d.str[:4].to_numpy()).mean().round(2).to_dict())
tid = M.tid.to_numpy(); key = M.key.to_numpy(); adj = np.r_[False, (tid[1:] == tid[:-1]) & (key[1:] == key[:-1] + 1)]
tz = np.array(M.code.astype(str).tolist(), dtype=str); isT = np.char.startswith(tz, "T"); isZ = np.char.startswith(tz, "Z"); wc = M.close.to_numpy(float)
i = np.where(ri >= 0, ri, 0); ok = (ri >= 0) & U[i] & fin[i]
days_u, di = np.unique(D, return_inverse=True); aq = np.full(n, -1, np.int64); el = np.flatnonzero(bk.ok); aq[el] = bk.aq(el)
cell = di.astype(np.int64) * 100 + bk.band.astype(np.int64) * 10 + aq
win = lambda d: np.where(d <= "2012-12-31", "04-12", np.where(d <= "2021-12-31", "13-21", "22-26"))
pd.set_option("display.width", 250); pd.set_option("display.max_rows", 200); N = len(M)
for pat in sys.argv[1:]:
    k = len(pat); m = ok & isT
    for j, ch in enumerate(reversed(pat)):
        if j == 0: continue
        sh = np.zeros(N, bool); src = isT if ch == "T" else isZ; sh[j:] = src[:-j]; m &= sh
    for j in range(k - 1):
        sh = np.zeros(N, bool); sh[j:] = adj[: N - j]; m &= sh
    ctrl = ok & isT & ~m
    cm = pd.Series(R2[i[ctrl]]).groupby(cell[i[ctrl]]).mean()
    ev = np.flatnonzero(m); r_ = i[ev]; x = R2[r_] - pd.Series(cell[r_]).map(cm).to_numpy(float)
    E = pd.DataFrame({"d": D[r_], "tk": tk[r_], "r": R2[r_], "x": x, "rec": wc[ev] > wc[ev - (k - 1)],
                      "seq": [" ".join(tz[e - j] for j in range(k - 1, -1, -1)) for e in ev]})
    E["w"] = win(E.d.to_numpy()); E["up"] = E.r > 0; E["core"] = E.seq.str.split().str[-3:].str.join(" ")
    E.to_parquet(f"{H}/data/posthoc_1M_{pat}_events.parquet", index=False)
    rng = np.random.default_rng(20261124)
    for wk in ("04-12", "13-21", "22-26", "ALL"):
        G = E if wk == "ALL" else E[E.w == wk]; mm = G.groupby(G.d.str[:7]).x.mean().dropna().to_numpy()
        bs = [rng.choice(mm, len(mm)).mean() for _ in range(4000)]
        print(f"  month-clustered x {wk}: month-mean {mm.mean():+.2f}  95% CI [{np.percentile(bs, 2.5):+.2f}, {np.percentile(bs, 97.5):+.2f}]  months {len(mm)}  months>0 {(mm > 0).mean() * 100:.0f} %")
    base = pd.DataFrame({"w": win(D[i[ctrl]]), "up": R2[i[ctrl]] > 0}).groupby("w").up.mean()
    S = lambda G: G.groupby("w").agg(n=("r", "size"), months=("d", "nunique"), tickers=("tk", "nunique"), win=("up", "mean"), mean=("r", "mean"), med=("r", "median"), x=("x", "mean")).assign(win=lambda t: t.win * 100).round(2)
    print(f"\n######## 1M {pat}: {len(E)} events · base other monthly-T win % {(base * 100).round(1).to_dict()}")
    print("ALL\n", S(E).to_string()); print("close > close(first T)\n", S(E[E.rec]).to_string()); print("close <= close(first T)\n", S(E[~E.rec]).to_string())
    for lvl, nmin in (("core", 20), ("seq", 10)):
        g = E.groupby([lvl, "w"]).agg(n=("up", "size"), win=("up", "mean"), x=("x", "mean")).unstack("w")
        if ("n", "13-21") not in g: continue
        g = g[(g[("n", "04-12")] >= nmin) & (g[("n", "13-21")] >= nmin)]
        if len(g) < 3:
            print(f"  {lvl}: only {len(g)} groups with n>={nmin} in both windows"); continue
        a = g[("win", "04-12")] - base["04-12"]; b = g[("win", "13-21")] - base["13-21"]; h = g[("win", "22-26")] - base["22-26"]; both = (a > 0) & (b > 0)
        print(f"  {lvl}: {len(g)} groups (n>={nmin} each) · sign agree {((a > 0) == (b > 0)).mean():.2f} · rank corr {a.rank().corr(b.rank()):.2f} · both+ {both.sum()} → 22-26 above base {(h[both] > 0).mean():.2f}")
        t = pd.DataFrame({"n": g["n"].sum(axis=1).astype(int), "n_22-26": g[("n", "22-26")].fillna(0).astype(int),
                          "win_04-12": g[("win", "04-12")] * 100, "win_13-21": g[("win", "13-21")] * 100, "win_22-26": g[("win", "22-26")] * 100,
                          "x_04-12": g[("x", "04-12")], "x_13-21": g[("x", "13-21")], "x_22-26": g[("x", "22-26")]}).round(1)
        t["min_old"] = t[["win_04-12", "win_13-21"]].min(axis=1)
        print(t.sort_values("min_old", ascending=False).head(8).to_string()); print(t.sort_values("min_old").head(3).to_string())
