"""MTF_MONTH_SQUEEZE_DESC — descriptive (not sealed). User 2026-11-28: 'before a big move the 1M candle (or the last two) is small /
compressed and volume rises; catch the breakout with 1W / 2W'. Definitions fixed before outcomes:
  month range rng = high/low − 1 ; rr = rng / median(rng of the prior 12 months) ; vr = volume / mean(prior 12 months)
  SQ1 = rr(m) < 0.8 ; SQ2 = rr(m) < 0.8 and rr(m−1) < 0.8 ; VOL+ = vr(m) > 1.0 ; WIDE (control) = rr(m) >= 1.0
  trigger W1 = the FIRST weekly close > high(m) inside months m+1..m+2 (stamp = that week's last day, entry next open)
  trigger W2 = same on 2-week bars (anchor = even ISO-week pairs) ; trigger M1 = month m+1 close > high(m) (stamp month end)
Outcomes from the stamp: h20 / h60 (close/next open − 1) minus same-day liquid-500 mean (M), Book60 A2, BIG = max high next 63 bars
/ entry ≥ +40 % (minus the same-day liquid-500 BIG rate = BIGx). Liquid-500 at the stamp. 2004-21 main, 2022-26 shown."""
import os, sys, json, time
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H)
sys.path.insert(0, f"{RO}/protocol_v2"); sys.path.insert(0, f"{RO}/hist_1d_v1")
import numpy as np, pandas as pd
import logging; logging.disable(logging.WARNING)
from book2 import Book21
t0 = time.time(); log = lambda *a: print(f"[{time.time()-t0:5.0f}s]", *a, flush=True)
bk = Book21(first="2004-01-02", last="2026-10-28"); n = bk.n; D = bk.D; tk = bk.tk; Bf = bk.B
o, h, l, c = (x.astype(float) for x in (bk.o, bk.h, bk.l, bk.c)); v = Bf.volume.to_numpy(float)
ent = o[np.minimum(np.arange(n) + 1, n - 1)]
def hz(k):
    i = np.arange(n); j = i + k; g = j < bk.ends_of; x = np.full(n, np.nan); x[g] = (c[j[g]] / ent[g] - 1) * 100; return x
H20, H60 = hz(20), hz(60)
# max high over the next 63 bars inside the series
hs = pd.Series(h); mh = hs[::-1].groupby(tk[::-1]).rolling(63, min_periods=63).max().reset_index(level=0, drop=True).sort_index().to_numpy()
mh = np.r_[mh[1:], np.nan]; mh[np.r_[tk[1:] != tk[:-1], True]] = np.nan          # window t+1..t+63
BIG = np.where(np.isfinite(mh), (mh / ent - 1 >= 0.40).astype(float), np.nan)
dv = c * Bf.avg_vol_20d.to_numpy(float)
L500 = bk.ok & (pd.Series(dv).where(bk.ok).groupby(D).rank(ascending=False, method="first").to_numpy() <= 500)
def dm(y):
    k = L500 & np.isfinite(y); s = pd.Series(y[k]).groupby(D[k]).mean(); return y - s.reindex(D).to_numpy()
M20, M60, BIGx = dm(H20), dm(H60), dm(BIG)
log("outcomes ready")
dt = pd.to_datetime(D); ym = (dt.year * 12 + dt.month - 1).to_numpy()
def bars(key):
    nb = np.r_[True, (tk[1:] != tk[:-1]) | (key[1:] != key[:-1])]; g = np.cumsum(nb) - 1
    G = pd.DataFrame({"g": g, "tk": tk, "k": key, "h": h, "l": l, "c": c, "v": v, "row": np.arange(n)})
    return G.groupby("g").agg(tk=("tk", "first"), k=("k", "first"), h=("h", "max"), l=("l", "min"), c=("c", "last"), v=("v", "sum"), row=("row", "last"), nd=("row", "size"))
Mo = bars(ym); gb = Mo.groupby("tk")
Mo["rng"] = Mo.h / Mo.l - 1
Mo["rr"] = Mo.rng / gb.rng.transform(lambda s: s.shift(1).rolling(12, min_periods=12).median())
Mo["vr"] = Mo.v / gb.v.transform(lambda s: s.shift(1).rolling(12, min_periods=12).mean())
Mo["rr_prev"] = gb.rr.shift(1); Mo = Mo[Mo.nd >= 15]
Mo["SQ1"] = Mo.rr < 0.8; Mo["SQ2"] = (Mo.rr < 0.8) & (Mo.rr_prev < 0.8); Mo["VOLp"] = Mo.vr > 1.0; Mo["WIDE"] = Mo.rr >= 1.0
log("months", len(Mo))
dayN = D.astype("datetime64[D]").astype(np.int64); wk = (dayN + 3) // 7
def trig(key, name):
    Wb = bars(key); Wb["ym"] = ym[Wb.row.to_numpy()]
    out = []
    for lag in (1, 2):
        t = Wb[["tk", "ym", "c", "row"]].copy(); t["m"] = t.ym - lag
        t = t.merge(Mo[["tk", "k", "h"]].rename(columns={"k": "m", "h": "hm"}), on=["tk", "m"], how="inner")
        out.append(t[t.c > t.hm])
    T = pd.concat(out).sort_values("row").groupby(["tk", "m"], as_index=False).first()
    log(name, "triggers", len(T)); return T
TW1 = trig(wk, "W1"); TW2 = trig(wk // 2, "W2")
# monthly trigger: month m+1 close > high(m)
Mn = Mo[["tk", "k", "c", "row"]].copy(); Mn["m"] = Mn.k - 1
TM1 = Mn.merge(Mo[["tk", "k", "h"]].rename(columns={"k": "m", "h": "hm"}), on=["tk", "m"])
TM1 = TM1[TM1.c > TM1.hm]
yr = D.astype("U4").astype(int)
def stats(rows):
    rows = rows[L500[rows] & np.isfinite(M20[rows])]
    if len(rows) < 30: return {"n": int(len(rows))}
    out = {"n": int(len(rows)), "days": int(len(np.unique(D[rows]))), "tk": int(len(np.unique(tk[rows])))}
    for w, (a, b) in {"04-21": (2004, 2021), "22-26": (2022, 2026)}.items():
        r = rows[(yr[rows] >= a) & (yr[rows] <= b)]
        if len(r) < 30: out[w] = None; continue
        d = pd.Series(M20[r]).groupby(D[r]).mean()
        yy = pd.Series(M20[r]).groupby(yr[r]).mean()
        out[w] = {"n": int(len(r)), "M20": round(float(M20[r].mean()), 2), "M20_dm": round(float(d.mean()), 2),
                  "M60": round(float(np.nanmean(M60[r])), 2), "A2": round(float(np.nanmean(bk.A2[r])), 2),
                  "BIG%": round(float(np.nanmean(BIG[r]) * 100), 1), "BIGx": round(float(np.nanmean(BIGx[r]) * 100), 1),
                  "raw20_med": round(float(np.nanmedian(H20[r])), 2), "yrs+": f"{int((yy > 0).sum())}/{len(yy)}"}
    return out
res = {}
for tname, T in (("W1", TW1), ("W2", TW2), ("M1", TM1)):
    X = T.merge(Mo[["tk", "k", "SQ1", "SQ2", "VOLp", "WIDE"]].rename(columns={"k": "m"}), on=["tk", "m"])
    for cname, msk in (("ALL", np.ones(len(X), bool)), ("WIDE (control)", X.WIDE), ("SQ1", X.SQ1), ("SQ2", X.SQ2),
                       ("SQ1∧VOL+", X.SQ1 & X.VOLp), ("SQ2∧VOL+", X.SQ2 & X.VOLp), ("SQ1∧¬VOL+", X.SQ1 & ~X.VOLp)):
        res[f"{tname} | {cname}"] = stats(X.row.to_numpy()[np.asarray(msk, bool)])
    log(tname, "measured")
# backward view: month-end rows, BIG from month close
ME = Mo.row.to_numpy(); keep = L500[ME] & np.isfinite(BIG[ME]) & (yr[ME] <= 2021)
bb = BIG[ME][keep] == 1
back = {}
for f in ("SQ1", "SQ2", "VOLp"):
    x = Mo[f].to_numpy()[keep]
    back[f] = {"share_before_BIG": round(float(x[bb].mean() * 100), 1), "share_before_noBIG": round(float(x[~bb].mean() * 100), 1),
               "P(BIG|flag)": round(float(bb[x].mean() * 100), 1), "P(BIG|not)": round(float(bb[~x].mean() * 100), 1)}
res["backward_monthend_L500_04-21"] = back
# AMD triggers
amd = set(np.flatnonzero(Bf.sym.to_numpy() == "AMD"))
X = TW1.merge(Mo[["tk", "k", "rr", "vr", "SQ1", "SQ2"]].rename(columns={"k": "m"}), on=["tk", "m"])
A = X[X.row.isin(amd) & (X.SQ1)].copy(); A["date"] = D[A.row]; A["M60"] = M60[A.row].round(1); A["H60"] = H60[A.row].round(1); A["BIG"] = BIG[A.row]
res["AMD_W1_SQ1"] = A[["date", "rr", "vr", "SQ2", "H60", "M60", "BIG"]].round(2).astype(str).values.tolist()
json.dump(res, open(f"{H}/RESULT.json", "w"), indent=1, ensure_ascii=False)
for k, s in res.items():
    if k.startswith(("backward", "AMD")): print("\n", k); [print("  ", r) for r in (s.items() if isinstance(s, dict) else s)]; continue
    print(f"{k:22s} n={s.get('n')} days={s.get('days')} tk={s.get('tk')} | 04-21 {s.get('04-21')} | 22-26 {s.get('22-26')}")
log("end")
