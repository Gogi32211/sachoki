"""GAINERS_PRE_V1 — DESCRIPTIVE (no verdict). User 2026-12-11 (Ultra screenshot of the 12-10 top gainers: CNEY +600 %, YSXT +530 %,
OLOX, TOPP, JUNS …): "did we have signals a few days / the day before the breakout, or what do they have in common → a new signal".
For every lake atom (Superchart marks, Edge fires, rows; 8.3 k) on bar t−1 (known before the move):
  today    12-10 gainers (close / prev close ≥ +20 %) vs all other names on 12-10, price-band weighted (prev close <$1 · 1-5 · 5-20 · ≥20)
  history  every +20 % day 2022-01-03 … 2026-12-09 (UP) and every −20 % day (DN) vs all valid rows on those days, band weighted
           lift = observed / expected · precision = P(+20 % next day | atom) — the number that matters for a signal
An atom that lifts UP and DN alike forecasts VOLATILITY, not direction (the 2026-07 CHARGED / pre-breakout law).
usage (repo root): nice -n 10 backend/.venv/bin/python research_out/gainers_pre_v1/scan.py"""
import json, os, sys, time
import numpy as np, pandas as pd
H = os.path.dirname(os.path.abspath(__file__)); L = "/Volumes/QUANT_RESEARCH/source_data/analytics_lake"; A = f"{L}/atoms"
t0 = time.time(); log = lambda *a: print(f"[{time.time()-t0:5.0f}s]", *a, flush=True)
meta = json.load(open(f"{A}/atoms.json")); days = json.load(open(f"{A}/days.json"))
tid = np.load(f"{A}/tid.npy"); day = np.load(f"{A}/day.npy")
indptr = np.load(f"{A}/indptr.npy"); rows = np.load(f"{A}/rows.npy", mmap_mode="r"); nrows = np.array(meta["nrows"], np.int64)
B = pd.read_parquet(f"{L}/bars_1d.parquet", columns=["ticker", "d", "close", "volume"])
N = len(B); assert N == len(tid) == len(day)
rng = np.random.default_rng(20261211); chk = rng.integers(0, N, 2000)
assert all(days[day[r]] == B.d.iat[r] for r in chk), "atom rows do not align with bars_1d"
c = B.close.to_numpy(float); v = B.volume.to_numpy(float)
same = np.r_[False, tid[1:] == tid[:-1]]
pc = np.where(same, np.r_[np.nan, c[:-1]], np.nan)
ret = c / pc - 1
ok = same & (pc >= 0.05) & np.isfinite(ret) & (v > 0)
band = np.digitize(pc, [1, 5, 20])                                   # 0 <$1 · 1 $1-5 · 2 $5-20 · 3 ≥$20
BN = ["<$1", "$1-5", "$5-20", "≥$20"]
dI = days.index("2026-12-10"); lo = days.index("2022-01-03")
T = np.flatnonzero((day == dI) & ok)
G = T[ret[T] >= 0.20]; Tb = T[ret[T] < 0.20]
Hh = np.flatnonzero((day >= lo) & (day < dI) & ok & np.r_[False, same[1:]])       # t−1 exists
U = Hh[ret[Hh] >= 0.20]; D = Hh[ret[Hh] <= -0.20]
log(f"today gainers {len(G)} of {len(T)} · history rows {len(Hh):,} · UP {len(U):,} ({len(U)/len(Hh)*100:.2f} %) · DN {len(D):,}")
tk = B.ticker.to_numpy()
today = pd.DataFrame({"ticker": tk[G], "prev_close": pc[G], "close": c[G], "ret_pct": ret[G] * 100, "dollar_vol_M": c[G] * v[G] / 1e6, "band": [BN[b] for b in band[G]]}).sort_values("ret_pct", ascending=False)
log("today by band", today.band.value_counts().to_dict())

def bandcounts(idx):
    return np.bincount(band[idx], minlength=4).astype(float)
nG, nTb, nU, nD, nH = (bandcounts(x) for x in (G, Tb, U, D, Hh))
prev = lambda idx: idx - 1                                            # same ticker guaranteed by `same`
win5 = [G - k for k in range(1, 6)]
win5_ok = [same[G - k + 1] & (tid[G - k] == tid[G]) for k in range(1, 6)]
hit = np.zeros(N, bool); out = []
names = meta["names"]
for j, nm in enumerate(names):
    if nm.startswith(("P:", "C:")) or nrows[j] == 0:
        continue
    R = np.asarray(rows[indptr[j]:indptr[j] + nrows[j]], dtype=np.int64)
    hit[R] = True
    g1 = hit[prev(G)]; g5 = np.zeros(len(G), bool)
    for w, okw in zip(win5, win5_ok):
        g5 |= hit[w] & okw
    tb1 = hit[prev(Tb)]; u1 = hit[prev(U)]; d1 = hit[prev(D)]; h1 = hit[prev(Hh)]
    hit[R] = False
    rate_tb = np.bincount(band[Tb][tb1], minlength=4) / np.maximum(nTb, 1)
    rate_h = np.bincount(band[Hh][h1], minlength=4) / np.maximum(nH, 1)
    eG = float((nG * rate_tb).sum()); eU = float((nU * rate_h).sum()); eD = float((nD * rate_h).sum())
    oU = int(u1.sum()); oH = int(h1.sum())
    out.append({"atom": nm, "fam": meta["family"][j], "today_g1": int(g1.sum()), "today_g5": int(g5.sum()), "today_exp1": eG,
                "today_lift1": g1.sum() / eG if eG > 0 else np.nan,
                "hist_fires": oH, "hist_up": oU, "hist_up_lift": oU / eU if eU > 0 else np.nan,
                "hist_dn": int(d1.sum()), "hist_dn_lift": d1.sum() / eD if eD > 0 else np.nan,
                "precision_up_pct": oU / oH * 100 if oH else np.nan, "g1_list": " ".join(tk[G][g1]) if g1.sum() <= 12 else ""})
    if len(out) % 1000 == 0:
        log("atoms", len(out))
R_ = pd.DataFrame(out)
base_up = len(U) / len(Hh) * 100
R_.to_parquet(f"{H}/lift.parquet"); today.to_csv(f"{H}/today_gainers.csv", index=False)
log(f"base P(+20 % next day) {base_up:.2f} %")
pd.set_option("display.width", 250); pd.set_option("display.max_colwidth", 60)
print("\n== today's gainers"); print(today.round(2).to_string(index=False))
f = R_[(R_.today_g1 >= 5)].sort_values("today_lift1", ascending=False)
print("\n== atoms on t−1 for ≥ 5 of today's gainers, by today's lift (with the 2022-26 history beside it)")
print(f.head(30)[["atom", "today_g1", "today_exp1", "today_lift1", "hist_fires", "hist_up_lift", "hist_dn_lift", "precision_up_pct"]].round(2).to_string(index=False))
h = R_[(R_.hist_up >= 300)].copy(); h["dir_ratio"] = h.hist_up_lift / h.hist_dn_lift
print(f"\n== history 2022-26: top atoms by UP lift (≥ 300 UP events) · base P(+20 %) {base_up:.2f} %")
print(h.sort_values("hist_up_lift", ascending=False).head(30)[["atom", "hist_fires", "hist_up", "hist_up_lift", "hist_dn_lift", "dir_ratio", "precision_up_pct", "today_g1"]].round(2).to_string(index=False))
print("\n== history: most DIRECTIONAL (UP lift ≥ 1.5 and UP/DN ratio highest)")
print(h[h.hist_up_lift >= 1.5].sort_values("dir_ratio", ascending=False).head(20)[["atom", "hist_fires", "hist_up", "hist_up_lift", "hist_dn_lift", "dir_ratio", "precision_up_pct", "today_g1"]].round(2).to_string(index=False))
log("done")
