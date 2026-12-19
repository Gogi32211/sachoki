"""POST-HOC descriptive (user 2026-12-19: 'exla igive 1W taimfreimze naxe'). Weekly TZ codes from the stitched weekly store
(stitched_1w.duckdb, production code paths; date = the Sunday before the week). A weekly pattern ending in week w is known at the
close of w's last trading day → event = that daily Book21 row of the same chain; entry next daily open, Book exit (as the daily study).
Control = other weekly-T events (same daily-row cell day × band × ATR quintile, liquid-500). Not a test.
usage: backend/.venv/bin/python research_out/tzzt_reclaim_v1/posthoc_weekly.py TZZT TZTZZT TZTZTZZT"""
import sys, os
H = os.path.dirname(os.path.abspath(__file__)); sys.path.insert(0, H)
import numpy as np, pandas as pd, duckdb
from tzzt_frame import build
X = build(); bk, n, D, tk, U = X["bk"], X["n"], X["D"], X["tk"], X["U"]
R2 = bk.R2; fin = np.isfinite(R2)
W = duckdb.connect("/Volumes/QUANT_RESEARCH/source_data/hist_1d/weekly/stitched_1w.duckdb", read_only=True).execute(
    "SELECT ticker, date, close, coalesce(nullif(t_sig,''), nullif(z_sig,''), '') tz FROM bars ORDER BY ticker, date").fetchdf()
W["end"] = (pd.to_datetime(W.date) + pd.Timedelta(days=6)).dt.strftime("%Y-%m-%d"); W["start"] = (pd.to_datetime(W.date) + pd.Timedelta(days=1)).dt.strftime("%Y-%m-%d")
# daily row = last frame row of the chain with start <= D <= end
F = pd.DataFrame({"ticker": tk, "d": D, "i": np.arange(n)})
W["end_t"] = pd.to_datetime(W.end); F["d_t"] = pd.to_datetime(F.d)
W = W.sort_values(["end_t"]); F = F.sort_values(["d_t"])
M = pd.merge_asof(W, F, left_on="end_t", right_on="d_t", by="ticker", direction="backward")
M = M[M.d.notna() & (M.d >= M.start)].sort_values(["ticker", "date"]).reset_index(drop=True)
print("weekly bars", len(W), "mapped to a daily row", len(M), f"({len(M)/len(W)*100:.1f} %)", "weeks", M.date.min(), "..", M.date.max())
M["i"] = M.i.astype(np.int64); i = M.i.to_numpy(); ok = U[i] & fin[i]
tz = M.tz.to_numpy().astype(str); wt = M.ticker.to_numpy(); isT = np.char.startswith(tz, "T"); isZ = np.char.startswith(tz, "Z")
days_u, di = np.unique(D, return_inverse=True); aq = np.full(n, -1, np.int64); el = np.flatnonzero(bk.ok); aq[el] = bk.aq(el)
key = di.astype(np.int64) * 100 + bk.band.astype(np.int64) * 10 + aq
win = lambda d: np.where(d <= "2012-12-31", "04-12", np.where(d <= "2021-12-31", "13-21", "22-26"))
pd.set_option("display.width", 250); pd.set_option("display.max_rows", 200)
wc = M.close.to_numpy(float); N = len(M)
for pat in sys.argv[1:]:
    k = len(pat); m = ok & isT
    for j, ch in enumerate(reversed(pat)):
        if j == 0: continue
        sh = np.zeros(N, bool); src = isT if ch == "T" else isZ; sh[j:] = src[:-j] & (wt[j:] == wt[:-j]); m &= sh
    ctrl = ok & isT & ~m
    cm = pd.Series(R2[i[ctrl]]).groupby(key[i[ctrl]]).mean()
    ev = np.flatnonzero(m); ri = i[ev]
    x = R2[ri] - pd.Series(key[ri]).map(cm).to_numpy(float)
    E = pd.DataFrame({"d": D[ri], "tk": tk[ri], "r": R2[ri], "x": x, "rec": wc[ev] > wc[ev - (k - 1)],
                      "seq": [" ".join(tz[e - j] for j in range(k - 1, -1, -1)) for e in ev]})
    E["w"] = win(E.d.to_numpy()); E["up"] = E.r > 0; E["core"] = E.seq.str.split().str[-3:].str.join(" ")
    E.to_parquet(f"{H}/data/posthoc_1W_{pat}_events.parquet", index=False)
    base = pd.DataFrame({"w": win(D[i[ctrl]]), "up": R2[i[ctrl]] > 0}).groupby("w").up.mean()
    S = lambda G: G.groupby("w").agg(n=("r", "size"), days=("d", "nunique"), tickers=("tk", "nunique"), win=("up", "mean"), mean=("r", "mean"), med=("r", "median"), x=("x", "mean")).assign(win=lambda t: t.win * 100).round(2)
    print(f"\n######## 1W {pat}: {len(E)} events · base other weekly-T win % {(base * 100).round(1).to_dict()}")
    print("ALL\n", S(E).to_string()); print("close > close(first T)\n", S(E[E.rec]).to_string()); print("close <= close(first T)\n", S(E[~E.rec]).to_string())
    for lvl, nmin in (("core", 25), ("seq", 15)):
        g = E.groupby([lvl, "w"]).agg(n=("up", "size"), win=("up", "mean"), x=("x", "mean")).unstack("w")
        g = g[(g[("n", "04-12")] >= nmin) & (g[("n", "13-21")] >= nmin)]
        if len(g) < 3:
            print(f"  {lvl}: only {len(g)} groups with n>={nmin} in both windows"); continue
        a = g[("win", "04-12")] - base["04-12"]; b = g[("win", "13-21")] - base["13-21"]; h = g[("win", "22-26")] - base["22-26"]
        both = (a > 0) & (b > 0)
        print(f"  {lvl}: {len(g)} groups (n>={nmin} each window) · sign agree {((a > 0) == (b > 0)).mean():.2f} · rank corr {a.rank().corr(b.rank()):.2f} · both+ {both.sum()} → 22-26 above base {(h[both] > 0).mean():.2f}")
        t = pd.DataFrame({"n": g["n"].sum(axis=1).astype(int), "n_22-26": g[("n", "22-26")].fillna(0).astype(int),
                          "win_04-12": g[("win", "04-12")] * 100, "win_13-21": g[("win", "13-21")] * 100, "win_22-26": g[("win", "22-26")] * 100,
                          "x_04-12": g[("x", "04-12")], "x_13-21": g[("x", "13-21")], "x_22-26": g[("x", "22-26")]}).round(1)
        t["min_old"] = t[["win_04-12", "win_13-21"]].min(axis=1)
        print(t.sort_values("min_old", ascending=False).head(10).to_string()); print(t.sort_values("min_old").head(4).to_string())
    gw = E.groupby("seq").agg(n=("up", "size"), win=("up", "mean"), mean=("r", "mean")).query("n >= 10")
    gw["win"] *= 100
    print(f"  top exact seqs by win% (n>=10, {len(gw)} seqs)\n", gw.sort_values("win", ascending=False).head(12).round(1).to_string())
