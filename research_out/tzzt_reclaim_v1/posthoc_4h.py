"""POST-HOC descriptive (user 2026-12-19: 'exla igive 4H taimfreimze naxe'). 4H T/Z codes (regular session, 2 bins/day) on the
point-in-time liquid-500 from research_out/tz_arrows_intra/data/events_4h.parquet (codes = signal_engine, 99.99 % = stored t_sig/z_sig).
Outcome is 4H-native: r20 = close[i+20] / open[i+1] − 1 (20 4H bars ≈ 10 sessions); win = r20 > 0; x = EX − mean EX of other T bars
in the same day × bin (EX = r20 − same day × bin universe mean). Pattern bars must be consecutive 4H bars of one chain.
No close-reclaim split (the event table carries no price). Not a test.
usage: backend/.venv/bin/python research_out/tzzt_reclaim_v1/posthoc_4h.py TZZT TZTZZT TZTZTZZT
       TF=1h … (1H: 7 bins/day, events_1h.parquet, r20 = 20 1H bars ≈ 3 sessions)"""
import sys, os
H = os.path.dirname(os.path.abspath(__file__)); ROOT = os.path.dirname(os.path.dirname(H)); sys.path.insert(0, f"{ROOT}/backend")
import numpy as np, pandas as pd
TF = os.environ.get("TF", "4h"); LASTBIN = {"4h": 1, "1h": 6, "15m": 25}[TF]
from analytics.engine import Store
st = Store.get(); tid = np.asarray(st.tid).astype(np.int64); dstr = np.asarray([str(x)[:10] for x in st.days])
E = pd.read_parquet(f"{ROOT}/research_out/tz_arrows_intra/data/events_{TF}.parquet", columns=["prev_row", "day", "bin", "code", "r20", "EX"])
E["code"] = E.code.astype("category"); E = E.sort_values(["prev_row", "bin"]).reset_index(drop=True)
pr = E.prev_row.to_numpy(np.int64); b = E.bin.to_numpy(np.int64); ch = tid[pr]
adj = np.zeros(len(E), bool)   # bar k directly follows bar k−1
adj[1:] = (ch[1:] == ch[:-1]) & (((pr[1:] == pr[:-1]) & (b[1:] == b[:-1] + 1)) | ((pr[1:] == pr[:-1] + 1) & (b[1:] == 0) & (b[:-1] == LASTBIN)))
code = E.code.to_numpy().astype(str); isT = np.char.startswith(code, "T"); isZ = np.char.startswith(code, "Z")
D = dstr[E.day.to_numpy()]; fin = np.isfinite(E.r20.to_numpy()) & np.isfinite(E.EX.to_numpy())
key = E.day.to_numpy(np.int64) * 10 + b; r = E.r20.to_numpy(float); ex = E.EX.to_numpy(float)
win = lambda d: np.where(d <= "2012-12-31", "04-12", np.where(d <= "2021-12-31", "13-21", "22-26"))
print(TF, "bars", len(E), "adjacent to previous", round(adj.mean() * 100, 1), "%", min(D), "..", max(D))
pd.set_option("display.width", 250); pd.set_option("display.max_rows", 200)
for pat in sys.argv[1:]:
    k = len(pat); m = isT & fin; run = np.ones(len(E), bool)
    for j, chh in enumerate(reversed(pat)):
        if j == 0: continue
        src = isT if chh == "T" else isZ; sh = np.zeros(len(E), bool); sh[j:] = src[:-j]; m &= sh
    for j in range(k - 1):            # bars e−j and e−j−1 adjacent for j = 0 … k−2
        sh = np.zeros(len(E), bool); sh[j:] = adj[: len(E) - j]; run &= sh
    m &= run
    ctrl = isT & fin & ~m
    cm = pd.Series(ex[ctrl]).groupby(key[ctrl]).mean()
    ev = np.flatnonzero(m); x = ex[ev] - pd.Series(key[ev]).map(cm).to_numpy(float)
    T = pd.DataFrame({"d": D[ev], "tk": ch[ev], "r": r[ev], "x": x, "seq": [" ".join(code[e - j] for j in range(k - 1, -1, -1)) for e in ev]})
    T["w"] = win(T.d.to_numpy()); T["up"] = T.r > 0; T["core"] = T.seq.str.split().str[-3:].str.join(" ")
    base = pd.DataFrame({"w": win(D[ctrl]), "up": r[ctrl] > 0}).groupby("w").up.mean()
    print(f"\n######## {TF} {pat}: {len(T)} events · base other T win % {(base * 100).round(1).to_dict()}")
    print(T.groupby("w").agg(n=("r", "size"), days=("d", "nunique"), tickers=("tk", "nunique"), win=("up", "mean"), mean=("r", "mean"), med=("r", "median"), x=("x", "mean")).assign(win=lambda t: t.win * 100).round(2).to_string())
    for lvl, nmin in (("core", 100), ("seq", 40)):
        g = T.groupby([lvl, "w"]).agg(n=("up", "size"), win=("up", "mean"), x=("x", "mean")).unstack("w")
        g = g[(g[("n", "04-12")] >= nmin) & (g[("n", "13-21")] >= nmin)]
        if len(g) < 3:
            print(f"  {lvl}: only {len(g)} groups"); continue
        a = g[("win", "04-12")] - base["04-12"]; bb = g[("win", "13-21")] - base["13-21"]; h = g[("win", "22-26")] - base["22-26"]
        both = (a > 0) & (bb > 0)
        print(f"  {lvl}: {len(g)} groups (n>={nmin} each) · sign agree {((a > 0) == (bb > 0)).mean():.2f} · rank corr {a.rank().corr(bb.rank()):.2f} · both+ {both.sum()} → 22-26 above base {(h[both] > 0).mean():.2f}")
        t = pd.DataFrame({"n": g["n"].sum(axis=1).astype(int), "n_22-26": g[("n", "22-26")].fillna(0).astype(int),
                          "win_04-12": g[("win", "04-12")] * 100, "win_13-21": g[("win", "13-21")] * 100, "win_22-26": g[("win", "22-26")] * 100,
                          "x_04-12": g[("x", "04-12")], "x_13-21": g[("x", "13-21")], "x_22-26": g[("x", "22-26")]}).round(2)
        t["min_old"] = t[["win_04-12", "win_13-21"]].min(axis=1)
        print(t.sort_values("min_old", ascending=False).head(8).to_string()); print(t.sort_values("min_old").head(3).to_string())
