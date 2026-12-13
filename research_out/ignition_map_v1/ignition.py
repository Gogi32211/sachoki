"""IGNITION_MAP_V1 (2026-12-13, user-approved "ki, daiwye") — DESCRIPTIVE map, no verdict, REAL TIME (no hindsight anchor).
Follows BIG_MOVE_ANATOMY_V1: the 2 weeks before a big move separate weakly (1.2-1.7x) and the "quiet" state made a confirmed-low trade
WORSE; the first 3 days of the move separated 3-5x. So: anchor on a low, wait 3 days, read those 3 days, trade with a stop.

Event (known at the close of D = t+3): close(t) is the lowest close of the last 11 bars (t−10 … t) and close(t+1 … t+3) ≥ close(t);
Book21 ok at t and D; ≥ 10 bars between events of one chain; seam / bad-print windows (t−60 … t+24) dropped.
Trade: entry = open(t+4); stop = lowest low of t … t+3; exit at the first open ≤ stop (gap) or low ≤ stop (at the stop), else close(t+23)
(20 bars). R = (exit − entry) / (entry − stop); events with open(t+4) ≤ stop are dropped (counted). Also: Book exit from D (Book21 R2/M2 at
D = entry at the next open, trail, 60 bars) and big20 = max high in the 20 bars ≥ entry × 1.25 and ≥ entry + 6 × ATR(D).
"Adjusted" = minus the mean of the same ATR quintile × era (volatility and era removed). ret_dm = trade % minus the same-day mean of all
events (relative to other confirmed lows that day).
Ignition features use bars t+1 … t+3 only (+ a few context features at t); lake Superchart marks: any in t+1 … t+3.
usage (repo root): taskpolicy -t2 -l2 nice -n 10 backend/.venv/bin/python research_out/ignition_map_v1/ignition.py"""
import os, sys, json, time
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H); ROOT = os.path.dirname(RO)
sys.path.insert(0, f"{RO}/protocol_v2"); sys.path.insert(0, f"{ROOT}/backend")
import numpy as np, pandas as pd  # noqa: E401
import logging; logging.disable(logging.WARNING)  # noqa: E401,E702
from book2 import Book21  # noqa: E402

t0_ = time.time(); log = lambda *a: print(f"[{time.time() - t0_:5.0f}s]", *a, flush=True)
LA = "/Volumes/QUANT_RESEARCH/source_data/analytics_lake/atoms"
ERAS = ("2004-12", "2013-21", "2022-26")
os.makedirs(f"{H}/data", exist_ok=True)

bk = Book21(first="2004-01-02", last="2026-10-28"); B = bk.B; n = bk.n
M2 = bk.market_excess(); R2 = bk.R2
o, h, l, c = bk.o, bk.h, bk.l, bk.c
atr = B.atr_14.to_numpy(float); vol = B.volume.to_numpy(float); av20 = B.avg_vol_20d.to_numpy(float); rsi = bk.rsi
tk = bk.tk; D = bk.D; ends = bk.ends_of; starts_of = np.repeat(bk.starts, np.diff(np.r_[bk.starts, n])); idx = np.arange(n)
dcode, days = pd.factorize(pd.Series(D), sort=True); days = pd.Series(days).astype(str); year = days.str[:4].astype(int).to_numpy()[dcode]
roll = lambda x, w, fn: getattr(pd.Series(x).rolling(w, min_periods=w), fn)().to_numpy()
log("frame", n)

S = pd.read_csv(f"{RO}/stitched_seam_audit/seams.csv")
bad = np.zeros(n, bool); bad[S.row[S.cls.isin(["SPLIT_RECORDED", "STITCH", "BASIS_PROBABLE"])].to_numpy()] = True
bad[S.bad_row[(S.cls == "BADPRINT") & (S.bad_row >= 0)].to_numpy()] = True
cb = np.r_[0, np.cumsum(bad)]
badw = (cb[np.minimum(idx + 25, ends)] - cb[np.maximum(idx - 60, starts_of)]) > 0

with np.errstate(invalid="ignore"):
    low11 = c <= roll(c, 11, "min")                                        # lowest close of t−10 … t
    fmin3 = np.r_[pd.Series(c[::-1]).rolling(3, min_periods=3).min().to_numpy()[::-1][1:], np.nan]   # min close t+1 … t+3
    held3 = fmin3 >= c
Dn = np.minimum(idx + 3, n - 1)
cand = low11 & held3 & bk.ok & bk.ok[Dn] & (idx + 24 < ends) & (idx - 260 >= starts_of) & ~badw
ci = np.flatnonzero(cand)
keep, lt, li = [], None, -10 ** 9
for i in ci:
    if tk[i] != lt or i - li >= 10:
        keep.append(i); lt, li = tk[i], i
T = np.array(keep); Dd = T + 3
log("events", len(T))

# ---------- trade ----------
e = o[T + 4]; stop = np.minimum.reduce([l[T + k] for k in range(4)])
okE = e > stop
W = T[:, None] + 4 + np.arange(20)[None, :]
hit_o = (o[W] <= stop[:, None]); hit_o[:, 0] = False
hit_l = l[W] <= stop[:, None]
hit = hit_o | hit_l
first = np.where(hit.any(1), hit.argmax(1), -1)
rows_ = np.arange(len(T))
exitp = np.where(first < 0, c[T + 23], np.where(hit_o[rows_, np.maximum(first, 0)], o[W[rows_, np.maximum(first, 0)]], stop))
risk = e - stop
R = np.where(okE, (exitp - e) / np.where(risk > 0, risk, np.nan), np.nan)
ret = np.where(okE, (exitp / e - 1) * 100, np.nan)
mfe20 = h[W].max(1)
big20 = (mfe20 >= e * 1.25) & (mfe20 - e >= 6 * atr[Dd])
M2d = np.where(bk.ok[Dd], M2[Dd], np.nan); R2d = np.where(bk.ok[Dd], R2[Dd], np.nan)
log("entry ≤ stop dropped", int((~okE).sum()), "stopped %", round(100 * float((first >= 0)[okE].mean()), 1))

# ---------- features (known at the close of D) ----------
I3 = T[:, None] + np.arange(1, 4)[None, :]
avb = av20[T - 1]
dret3 = (c[I3] / c[I3 - 1] - 1) * 100
F = pd.DataFrame({
    "ign_ret3_%": (c[T + 3] / c[T] - 1) * 100, "ign_ret3_atr": (c[T + 3] - c[T]) / atr[T],
    "ign_up_days": (dret3 > 0).sum(1), "ign_best_day_%": dret3.max(1),
    "ign_vol3_x": vol[I3].mean(1) / avb, "ign_vol_t3_x": vol[T + 3] / avb, "ign_volmax3_x": vol[I3].max(1) / avb,
    "ign_vol_sustain": vol[T + 3] / np.maximum(vol[I3].max(1), 1e-9),          # 1 = day 3 is the loudest, low = fading
    "ign_vol_vs_low_day": vol[I3].mean(1) / np.maximum(vol[T], 1e-9),
    "ign_clv3": np.where(h[I3] > l[I3], (c[I3] - l[I3]) / np.maximum(h[I3] - l[I3], 1e-12), 0.5).mean(1),
    "ign_clv_t3": np.where(h[T + 3] > l[T + 3], (c[T + 3] - l[T + 3]) / np.maximum(h[T + 3] - l[T + 3], 1e-12), 0.5),
    "ign_range3_atr": ((h[I3] - l[I3]) / atr[T][:, None]).mean(1),
    "ign_gap_up_n": (o[I3] > h[I3 - 1]).sum(1), "ign_max_gap_%": ((o[I3] / c[I3 - 1] - 1) * 100).max(1),
    "ign_close_vs_10d_high": (c[T + 3] / roll(h, 10, "max")[T] - 1) * 100,     # reclaimed the pre-low 10-day high?
    "ign_rsi_t3": rsi[T + 3], "ign_rsi_chg": rsi[T + 3] - rsi[T],
    "risk_%": risk / e * 100, "risk_atr": risk / atr[Dd],
    # context at t (for interaction)
    "ctx_low_len_ge60": (c[T] <= roll(c, 61, "min")[T]).astype(int), "ctx_off_52w_high_%": (c[T] / roll(h, 250, "max")[T] - 1) * 100,
    "ctx_atr_chg20": atr[T] / atr[T - 20], "ctx_atr_%": bk.atrp[T] * 100, "ctx_price": c[T],
})
era = np.select([year[T] <= 2012, year[T] <= 2021], ["2004-12", "2013-21"], "2022-26")
atrq = np.searchsorted(bk.qs, bk.atrp[T])
grp = pd.Series(atrq.astype(str)) + "|" + era


def adj(x):
    x = pd.Series(x); return (x - x.groupby(grp).transform("mean")).to_numpy()


day = dcode[Dd]
ret_dm = ret - pd.Series(ret).groupby(day).transform("mean").to_numpy()
ret_dm[pd.Series(ret).groupby(day).transform("count").to_numpy() < 5] = np.nan
Y = pd.DataFrame({"R": R, "ret_%": ret, "ret_dm": ret_dm, "M2_book": M2d, "R2_book": R2d, "big20": big20.astype(float)})
YA = pd.DataFrame({"R_adj": adj(R), "ret_dm_adj": adj(ret_dm), "M2_adj": adj(M2d), "big20_adj": adj(big20.astype(float))})
v_ = okE & np.isfinite(R)
OUT = {"n_events": int(len(T)), "n_traded": int(v_.sum()), "tickers": int(len(np.unique(tk[T]))),
       "events_by_era": {k_: int((era == k_).sum()) for k_ in ERAS},
       "all": {"R_mean": round(float(np.nanmean(R[v_])), 3), "win_%": round(100 * float((ret[v_] > 0).mean()), 1),
               "ret_mean_%": round(float(np.nanmean(ret[v_])), 2), "ret_median_%": round(float(np.nanmedian(ret[v_])), 2),
               "stopped_%": round(100 * float((first[v_] >= 0).mean()), 1), "risk_median_%": round(float(np.nanmedian(F["risk_%"][v_])), 2),
               "M2_book_mean": round(float(np.nanmean(M2d[v_])), 3), "R2_book_mean": round(float(np.nanmean(R2d[v_])), 3),
               "big20_%": round(100 * float(big20[v_].mean()), 2)},
       "by_era": {k_: {"R_mean": round(float(np.nanmean(R[v_ & (era == k_)])), 3), "ret_mean_%": round(float(np.nanmean(ret[v_ & (era == k_)])), 2),
                       "win_%": round(100 * float((ret[v_ & (era == k_)] > 0).mean()), 1), "M2_book_mean": round(float(np.nanmean(M2d[v_ & (era == k_)])), 3),
                       "big20_%": round(100 * float(big20[v_ & (era == k_)].mean()), 2)} for k_ in ERAS}}
log("base", OUT["all"])

# continuous features → deciles (adjusted outcomes), per era for the top-vs-bottom contrast
rows = []
for f in F.columns:
    x = F[f].to_numpy(float); m = v_ & np.isfinite(x)
    if f in ("ign_up_days", "ign_gap_up_n", "ctx_low_len_ge60"):
        cuts = np.unique(x[m])[:-1] + 0.5
    else:
        cuts = np.unique(np.nanquantile(x[m], np.linspace(0.1, 0.9, 9)))
    q = np.searchsorted(cuts, x)
    dec = []
    for k_ in range(len(cuts) + 1):
        mm = m & (q == k_)
        if mm.sum() < 300:
            continue
        dec.append({"q": int(k_), "n": int(mm.sum()), "x_med": round(float(np.median(x[mm])), 3),
                    "R": round(float(np.nanmean(R[mm])), 3), "R_adj": round(float(np.nanmean(YA.R_adj[mm])), 3),
                    "win_%": round(100 * float((ret[mm] > 0).mean()), 1), "ret_dm_adj": round(float(np.nanmean(YA.ret_dm_adj[mm])), 2),
                    "M2_adj": round(float(np.nanmean(YA.M2_adj[mm])), 2), "big20_%": round(100 * float(big20[mm].mean()), 2)})
    top, bot = (q == len(cuts)) & m, (q == 0) & m
    r = {"feature": f, "deciles": dec}
    for k_ in ERAS:
        me = era == k_
        r[f"top_minus_bottom_R_adj_{k_}"] = round(float(np.nanmean(YA.R_adj[top & me]) - np.nanmean(YA.R_adj[bot & me])), 3)
        r[f"top_minus_bottom_M2_adj_{k_}"] = round(float(np.nanmean(YA.M2_adj[top & me]) - np.nanmean(YA.M2_adj[bot & me])), 2)
    rows.append(r)
json.dump(rows, open(f"{H}/features_map.json", "w"), indent=1, ensure_ascii=False, default=float)
log("feature map done")

# lake marks in t+1 … t+3 (with vs without, adjusted, per era)
import pyarrow.parquet as pq
from analytics import paths
LT = pq.read_table(paths.BARS, columns=["ticker", "d"]).to_pandas()
ltk = LT.ticker.astype("category"); code = ltk.cat.codes.to_numpy(); cats = ltk.cat.categories
st_ = np.r_[0, np.flatnonzero(code[1:] != code[:-1]) + 1]; en_ = np.r_[st_[1:], len(code)]
rngmap = {cats[code[a]]: (int(a), int(b_)) for a, b_ in zip(st_, en_)}; ld = LT.d.astype(str).to_numpy(); NL = len(LT); del LT
def lrow(t_, d_):
    if t_ not in rngmap: return -1
    a, b_ = rngmap[t_]; i = a + int(np.searchsorted(ld[a:b_], d_))
    return i if i < b_ and ld[i] == d_ else -1
LK = np.array([lrow(t_, d_) for t_, d_ in zip(tk[T], D[T].astype(str))])
LE = np.array([rngmap[t_][1] if t_ in rngmap else -1 for t_ in tk[T]])
lok = (LK >= 0) & (LK + 3 < LE)
lk = np.where(lok, LK, 0)
log("lake match", round(float(lok.mean()), 4))
meta = json.load(open(f"{LA}/atoms.json")); names = meta["names"]; fam = meta["family"]; cov = meta["coverage"]
keepm = [i for i, nm in enumerate(names) if nm not in meta["dense"] and cov.get(nm, {}).get("hist") and not str(fam[i]).startswith("〰 FURIE")]
indptr = np.load(f"{LA}/indptr.npy"); nrows = np.array(meta["nrows"], np.int64); rows_all = np.load(f"{LA}/rows.npy", mmap_mode="r")
base_m = v_ & lok
mk_rows = []
for j in keepm:
    a0 = indptr[j]; ar = np.asarray(rows_all[a0:a0 + nrows[j]])
    if not len(ar):
        continue
    bm_ = np.zeros(NL + 1, bool); bm_[ar] = True; cs = np.r_[0, np.cumsum(bm_[:NL], dtype=np.int32)]
    x = ((cs[lk + 4] - cs[lk + 1]) > 0) & base_m
    sh = x[base_m].mean()
    if not (0.01 <= sh <= 0.6) or x.sum() < 500:
        continue
    r = {"mark": names[j], "family": str(fam[j]), "share_%": round(100 * float(sh), 2), "n": int(x.sum()),
         "R_with": round(float(np.nanmean(R[x])), 3), "R_without": round(float(np.nanmean(R[base_m & ~x])), 3),
         "dR_adj": round(float(np.nanmean(YA.R_adj[x]) - np.nanmean(YA.R_adj[base_m & ~x])), 3),
         "dM2_adj": round(float(np.nanmean(YA.M2_adj[x]) - np.nanmean(YA.M2_adj[base_m & ~x])), 2),
         "win_with_%": round(100 * float((ret[x] > 0).mean()), 1), "big20_with_%": round(100 * float(big20[x].mean()), 2)}
    for k_ in ERAS:
        me = era == k_
        r[f"dR_adj_{k_}"] = round(float(np.nanmean(YA.R_adj[x & me]) - np.nanmean(YA.R_adj[base_m & ~x & me])), 3) if (x & me).sum() >= 150 else None
        r[f"dM2_adj_{k_}"] = round(float(np.nanmean(YA.M2_adj[x & me]) - np.nanmean(YA.M2_adj[base_m & ~x & me])), 2) if (x & me).sum() >= 150 else None
    mk_rows.append(r)
MK = pd.DataFrame(mk_rows)
ec = [f"dR_adj_{k_}" for k_ in ERAS]
MK["stable_R"] = MK[ec].apply(lambda s: all(v is not None and np.isfinite(v) for v in s) and (all(v > 0.03 for v in s) or all(v < -0.03 for v in s)), axis=1)
MK.to_csv(f"{H}/marks_map.csv", index=False)
OUT["marks_tested"] = int(len(MK)); OUT["marks_stable_R_up"] = int((MK.stable_R & (MK.dR_adj > 0)).sum()); OUT["marks_stable_R_down"] = int((MK.stable_R & (MK.dR_adj < 0)).sum())
log("marks", len(MK))

pd.DataFrame({"row_t": T, "ticker": tk[T], "d": D[T].astype(str), "era": era, "atrq": atrq}).join(F).join(Y).to_parquet(f"{H}/data/events.parquet")
json.dump(OUT, open(f"{H}/RESULT.json", "w"), indent=1, ensure_ascii=False, default=float)
print(json.dumps(OUT, indent=1, ensure_ascii=False, default=float))
log("done")
