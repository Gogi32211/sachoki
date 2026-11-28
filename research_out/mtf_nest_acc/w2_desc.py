"""MTF_W2_DESC — descriptive (not sealed). User 2026-11-28: AMD 04-02 had 🕯 W2 ↑↓▲ on BOTH 1W and 2W (with 1W T1 / 2W T2G).
Does that pattern mean anything on 2004-26? Definitions fixed before outcomes: app backend/wick2.compute on 1W / 2W bars (same
aggregation as build_codes.py; flag stamped on bar 2 = the week's last trading day); codes from codes_W.parquet.
Arms: 1W ↑↓▲ (any / strict), 2W ↑↓▲, BOTH (1W and 2W ↑↓▲ the same day), BOTH ∧ 1W T ∧ 2W T (the AMD case), mirror 1W ↓↑▼.
Outcomes / universe as desc.py (liquid-500, M20 vs same-day L500, Book60 A2, BIG +40 % in 63 d)."""
import os, sys, json, time
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H); ROOT = os.path.dirname(RO)
sys.path.insert(0, f"{RO}/protocol_v2"); sys.path.insert(0, f"{RO}/hist_1d_v1"); sys.path.insert(0, f"{ROOT}/backend")
import numpy as np, pandas as pd
import logging; logging.disable(logging.WARNING)
from book2 import Book21
import wick2
t0 = time.time(); log = lambda *a: print(f"[{time.time()-t0:5.0f}s]", *a, flush=True)
bk = Book21(first="2004-01-02", last="2026-10-28"); n = bk.n; D = bk.D; tk = bk.tk; Bf = bk.B
o, h, l, c = (x.astype(float) for x in (bk.o, bk.h, bk.l, bk.c))
ent = o[np.minimum(np.arange(n) + 1, n - 1)]
def hz(k):
    i = np.arange(n); j = i + k; g = j < bk.ends_of; x = np.full(n, np.nan); x[g] = (c[j[g]] / ent[g] - 1) * 100; return x
H20, H60 = hz(20), hz(60)
mh = pd.Series(h)[::-1].groupby(tk[::-1]).rolling(63, min_periods=63).max().reset_index(level=0, drop=True).sort_index().to_numpy()
mh = np.r_[mh[1:], np.nan]; mh[np.r_[tk[1:] != tk[:-1], True]] = np.nan
BIG = np.where(np.isfinite(mh), (mh / ent - 1 >= 0.40).astype(float), np.nan)
dv = c * Bf.avg_vol_20d.to_numpy(float)
L500 = bk.ok & (pd.Series(dv).where(bk.ok).groupby(D).rank(ascending=False, method="first").to_numpy() <= 500)
def dm(y):
    k = L500 & np.isfinite(y); s = pd.Series(y[k]).groupby(D[k]).mean(); return y - s.reindex(D).to_numpy()
M20, M60, BIGx = dm(H20), dm(H60), dm(BIG)
chains = set(pd.read_parquet(f"{H}/codes_W.parquet", columns=["chain"]).chain.unique())
keep = pd.Series(tk).isin(chains).to_numpy()
dayN = D.astype("datetime64[D]").astype(np.int64); wk = (dayN + 3) // 7
flags = {}
for tf, key in (("1W", wk), ("2W", wk // 2)):
    idx = np.flatnonzero(keep)
    nb = np.r_[True, (tk[idx][1:] != tk[idx][:-1]) | (key[idx][1:] != key[idx][:-1])]; g = np.cumsum(nb) - 1
    G = pd.DataFrame({"g": g, "tk": tk[idx], "o": o[idx], "h": h[idx], "l": l[idx], "c": c[idx], "row": idx})
    Wb = G.groupby("g").agg(tk=("tk", "first"), o=("o", "first"), h=("h", "max"), l=("l", "min"), c=("c", "last"), row=("row", "last"))
    out = np.empty(len(Wb), object)
    for _, ix in Wb.groupby("tk").indices.items():
        r = wick2.compute(Wb.o.to_numpy()[ix], Wb.h.to_numpy()[ix], Wb.l.to_numpy()[ix], Wb.c.to_numpy()[ix])
        out[ix] = r
    Wb["w"] = out
    Wb["pat"] = [(x["wk2"] + x["wk2_pos"]) if x else "" for x in out]
    Wb["strict"] = [bool(x["wk2_strict"]) if x else False for x in out]
    flags[tf] = Wb[["tk", "row", "pat", "strict"]]
    log(tf, "bars", len(Wb), "↑↓▲", int((Wb.pat == "↑↓▲").sum()))
W1 = flags["1W"].copy(); W2 = flags["2W"]
W1 = W1.merge(W2[["row", "pat"]].rename(columns={"pat": "pat2"}), on="row", how="left"); W1["pat2"] = W1.pat2.fillna("")
CW = pd.read_parquet(f"{H}/codes_W.parquet"); CW["T"] = CW.t_sig.fillna("") != ""
CW["row"] = bk.rows_of("ticker", CW.chain.to_numpy(), CW["last"].to_numpy())
t1 = set(CW.row[(CW.tf == "1W") & CW["T"]]); t2 = set(CW.row[(CW.tf == "2W") & CW["T"]])
W1["T1w"] = W1.row.isin(t1); W1["T2w"] = W1.row.isin(t2)
R = W1.row.to_numpy(); yr = D.astype("U4").astype(int)
def stats(rows):
    rows = rows[L500[rows] & np.isfinite(M20[rows])]; out = {"n": int(len(rows))}
    for w, (a, b) in {"04-21": (2004, 2021), "22-26": (2022, 2026)}.items():
        r = rows[(yr[rows] >= a) & (yr[rows] <= b)]
        if len(r) < 30: out[w] = None; continue
        d = pd.Series(M20[r]).groupby(D[r]).mean(); yy = pd.Series(M20[r]).groupby(yr[r]).mean()
        rng = np.random.default_rng(20261124); bs = [rng.choice(d.values, len(d)).mean() for _ in range(500)]
        out[w] = {"n": int(len(r)), "days": int(len(d)), "tk": int(len(np.unique(tk[r]))), "M20": round(float(M20[r].mean()), 2),
                  "M20_dm": round(float(d.mean()), 2), "ci": [round(float(np.percentile(bs, 2.5)), 2), round(float(np.percentile(bs, 97.5)), 2)],
                  "M60": round(float(np.nanmean(M60[r])), 2), "A2": round(float(np.nanmean(bk.A2[r])), 2),
                  "BIG%": round(float(np.nanmean(BIG[r]) * 100), 1), "yrs+": f"{int((yy > 0).sum())}/{len(yy)}"}
    return out
p1, p2 = W1.pat.to_numpy(), W1.pat2.to_numpy()
arms = {"all weeks": np.ones(len(W1), bool), "1W ↑↓▲": p1 == "↑↓▲", "1W ↑↓▲ strict": (p1 == "↑↓▲") & W1.strict.to_numpy(),
        "2W ↑↓▲": p2 == "↑↓▲", "BOTH ↑↓▲": (p1 == "↑↓▲") & (p2 == "↑↓▲"),
        "BOTH ∧ 1W T ∧ 2W T (AMD)": (p1 == "↑↓▲") & (p2 == "↑↓▲") & W1.T1w.to_numpy() & W1.T2w.to_numpy(),
        "1W T ∧ 2W T (no W2)": W1.T1w.to_numpy() & W1.T2w.to_numpy() & (p1 == "") & (p2 == ""),
        "mirror 1W ↓↑▼": p1 == "↓↑▼"}
res = {k: stats(R[m]) for k, m in arms.items()}
amd = W1[(W1.tk == "AMD") & (D[W1.row.to_numpy()] == "2026-04-02")]
res["AMD_2026-04-02"] = amd[["pat", "pat2", "strict", "T1w", "T2w"]].astype(str).values.tolist()
json.dump(res, open(f"{H}/W2_RESULT.json", "w"), indent=1, ensure_ascii=False)
for k, s in res.items():
    if k.startswith("AMD"): print(k, s); continue
    for w in ("04-21", "22-26"):
        x = s.get(w)
        if x: print(f"{k:26s} {w} n={x['n']:7d} d={x['days']:4d} tk={x['tk']:5d} | M20 {x['M20']:+.2f} dm {x['M20_dm']:+.2f} {x['ci']} | M60 {x['M60']:+.2f} A2 {x['A2']:+.2f} | BIG {x['BIG%']:4.1f}% | yrs {x['yrs+']}")
log("end")
# ── magnitude audit of BOTH (added after the first print) ──
m = arms["BOTH ↑↓▲"]; r = R[m]; r = r[L500[r] & np.isfinite(M20[r])]
for w, (a, b) in {"04-21": (2004, 2021), "22-26": (2022, 2026)}.items():
    q = r[(yr[r] >= a) & (yr[r] <= b)]; x = M20[q]
    s = pd.Series(x, index=tk[q]); top = s.groupby(level=0).sum().sort_values(ascending=False)
    drop = ~np.isin(tk[q], top.index[:10])
    pb = np.where(c[q] < 21, "<21", np.where(c[q] < 89, "21-89", ">=89"))
    print(w, "median M20", round(float(np.median(x)), 2), "win", round(float((x > 0).mean() * 100), 1), "top-10 tickers removed", round(float(x[drop].mean()), 2),
          "| bands", {k: (round(float(x[pb == k].mean()), 2), int((pb == k).sum())) for k in ("<21", "21-89", ">=89")},
          "| biggest day share", round(float(pd.Series(x).groupby(D[q]).size().max() / len(q)), 2))
