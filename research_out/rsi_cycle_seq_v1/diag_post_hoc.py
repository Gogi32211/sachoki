import sys, runpy, io, contextlib, numpy as np, pandas as pd
sys.argv = ["run.py", "ebcece1c33b9d0a9"]
with contextlib.redirect_stdout(io.StringIO()):
    G = runpy.run_path("/Users/sachoki/Desktop/sachoki-desktop/research_out/rsi_cycle_seq_v1/run.py")
PTS, rsi, Bk, R = G["PTS"], G["rsi"], G["Bk"], G["R"]
import json
for nm in ("W1", "W3"):
    df = PTS[nm].copy(); i = df.i.to_numpy()
    df["r0"] = rsi[i]
    hh = pd.Series(Bk.h).groupby(Bk.tk).transform(lambda s: s.shift(1).rolling(40, min_periods=10).max()).to_numpy()
    df["dist"] = (hh[i] / Bk.c[i] - 1) / Bk.atrp[i]          # ATRs below the 40-bar high
    top = R["points"][nm]["top_set"]; keys = {(r["fam"], r["k"]) for r in top}
    KK = G["keys_for"](i); KK = KK[[ (f, k) in keys for f, k in zip(KK.fam, KK.k)]]
    df["top"] = False; df.loc[df.index[np.unique(KK.pos.to_numpy())], "top"] = True
    V = df[df.w == 1]
    print(nm, "VERIFY top n", int(V.top.sum()), "RSI at point: top", round(V.r0[V.top].median(), 1), "rest", round(V.r0[~V.top].median(), 1),
          "| dist to 40b high (ATR): top", round(V.dist[V.top].median(), 2), "rest", round(V.dist[~V.top].median(), 2))
    V = V.assign(rb=pd.qcut(V.r0, 5, labels=False, duplicates="drop"), db=pd.qcut(V.dist, 5, labels=False, duplicates="drop"))
    for col in ("rb", "db"):
        num = den = 0.0; rows = []
        for b, g in V.groupby(col):
            t, o = g[g.top], g[~g.top]
            if len(t) >= 5 and len(o) >= 5:
                rows.append((int(b), len(t), round(t.y.mean() - o.y.mean(), 1))); num += len(t) * (t.y.mean() - o.y.mean()); den += len(t)
        raw = V.y[V.top].mean() - V.y[~V.top].mean()
        print(f"   y lift raw {raw:+.1f} → within {('RSI-at-point' if col=='rb' else 'distance-to-high')} quintiles {num/den:+.1f}  per bin {rows}")
    print("   Book.adj top vs rest (VERIFY):", round(V.b_adj[V.top].mean(), 2), round(V.b_adj[~V.top].mean(), 2))
