"""BIG_MOVE_ANATOMY_V1 (2026-12-13, user-approved plan "ki, daiwye") — DESCRIPTIVE map, no verdict.
What happens in the 1-2 weeks BEFORE a big up-move, compared with look-alike moments that did NOT explode.

Big-move day t: max(high t+1 … t+20) ≥ close(t) × 1.25 AND ≥ close(t) + 6 × ATR14(t) (full 20 bars ahead, Book21 ok row).
Event: a run of consecutive big-move days → t0 = the lowest close of the run; ≥ 40 bars between events of one chain.
Look-alikes (controls, v2 after the first pass): Book21 ok rows that are NOT big-move days, not within ±20 bars of an event of the same chain, whose next 5
closes are not below close(t) (the same "it held" property t0 has — a hindsight property shared by both groups), in the SAME stratum
= calendar month × price band × ATR quintile × quintile of depth below the 20-day high × LOW LENGTH (how many bars the close is the
lowest of: 0/1/5/10/20/60 — added after pass 1 showed the turn-zone leak); 10 per event (seeded).
Windows touching a seam / bad print from research_out/stitched_seam_audit/seams.csv (t−60 … t+21) are excluded from both groups.
Features: known at the close of t0 (the 10 bars t0−9 … t0) + lake Superchart marks (any in t0−9…t0, on t0, and the ignition
t0+1…t0+3 shown separately — that part is NOT knowable at t0). Lift = share before big moves / share in look-alikes (control weight
1/n per event); precision = P(big | feature) by Bayes with the pool prior. Eras 2004-12 / 2013-21 / 2022-26 reported side by side.
usage (repo root): taskpolicy -t2 -l2 nice -n 10 backend/.venv/bin/python research_out/big_move_anatomy_v1/anatomy.py"""
import os, sys, json, time
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H); ROOT = os.path.dirname(RO)
sys.path.insert(0, f"{RO}/protocol_v2"); sys.path.insert(0, f"{ROOT}/backend")
import numpy as np, pandas as pd  # noqa: E401
import logging; logging.disable(logging.WARNING)  # noqa: E401,E702
from book2 import Book21  # noqa: E402

t0_ = time.time(); log = lambda *a: print(f"[{time.time() - t0_:5.0f}s]", *a, flush=True)
SEED = 20261213; K = 10; GAIN, NATR, HZ, GAP = 0.25, 6.0, 20, 40
LA = "/Volumes/QUANT_RESEARCH/source_data/analytics_lake/atoms"
ERAS = {"2004-12": ("2004", "2012"), "2013-21": ("2013", "2021"), "2022-26": ("2022", "2026")}
os.makedirs(f"{H}/data", exist_ok=True)

bk = Book21(first="2004-01-02", last="2026-10-28"); B = bk.B; n = bk.n
o, h, l, c = bk.o, bk.h, bk.l, bk.c
atr = B.atr_14.to_numpy(float); vol = B.volume.to_numpy(float); av20 = B.avg_vol_20d.to_numpy(float); rsi = bk.rsi
D = bk.D; tk = bk.tk; ends = bk.ends_of; starts_of = np.repeat(bk.starts, np.diff(np.r_[bk.starts, n])); idx = np.arange(n)
dcode, days = pd.factorize(pd.Series(D), sort=True); days = pd.Series(days).astype(str)
mcode = pd.factorize(days.str[:7])[0][dcode]; year = days.str[:4].astype(int).to_numpy()[dcode]
log("frame", n, "ok", int(bk.ok.sum()))

# forward / backward rolling extremes (global arrays; validity enforced by the history / horizon masks below)
def fwd_roll(x, w, fn):
    s = pd.Series(x[::-1]); r = getattr(s.rolling(w, min_periods=w), fn)().to_numpy()[::-1]   # r[t] = fn(x[t … t+w−1])
    return np.r_[r[1:], np.nan]                                                                # → fn(x[t+1 … t+w])
fmax20 = fwd_roll(h, HZ, "max"); fmin5 = fwd_roll(c, 5, "min")
roll = lambda x, w, fn: getattr(pd.Series(x).rolling(w, min_periods=w), fn)().to_numpy()
hmax20, hmax60, hmax250 = roll(h, 20, "max"), roll(h, 60, "max"), roll(h, 250, "max"); lmin60 = roll(l, 60, "min")
hist_ok = idx - 70 >= starts_of
ahead20 = idx + HZ < ends; ahead5 = idx + 5 < ends

# seam / bad-print guard from the audit
S = pd.read_csv(f"{RO}/stitched_seam_audit/seams.csv")
bad = np.zeros(n, bool)
bad[S.row[S.cls.isin(["SPLIT_RECORDED", "STITCH", "BASIS_PROBABLE"])].to_numpy()] = True
bad[S.bad_row[(S.cls == "BADPRINT") & (S.bad_row >= 0)].to_numpy()] = True
cb = np.r_[0, np.cumsum(bad)]
badw = (cb[np.minimum(idx + 22, ends)] - cb[np.maximum(idx - 60, starts_of)]) > 0
log("seam/bad bars", int(bad.sum()))

with np.errstate(invalid="ignore", divide="ignore"):
    big = bk.ok & ahead20 & hist_ok & ~badw & (fmax20 >= c * (1 + GAIN)) & (fmax20 - c >= NATR * atr)
log("big-move days", int(big.sum()), "share of ok %", round(100 * big.sum() / bk.ok.sum(), 2))

# events: runs → lowest close; ≥ GAP bars apart within a chain
bi = np.flatnonzero(big)
brk = np.r_[True, (np.diff(bi) != 1) | (tk[bi[1:]] != tk[bi[:-1]])]
run_id = np.cumsum(brk) - 1
cl = pd.DataFrame({"r": run_id, "i": bi, "c": c[bi]})
t0s = cl.loc[cl.groupby("r").c.idxmin(), "i"].to_numpy()
t0s.sort()
keep, last_tk, last_i = [], None, -10 ** 9
for i in t0s:
    if tk[i] != last_tk or i - last_i >= GAP:
        keep.append(i); last_tk, last_i = tk[i], i
ev = np.array(keep)
log("events", len(ev), "tickers", len(np.unique(tk[ev])))

# controls
near = np.zeros(n + 1, np.int32)
np.add.at(near, np.maximum(ev - 20, starts_of[ev]), 1); np.add.at(near, np.minimum(ev + 21, ends[ev]), -1)
near = np.cumsum(near)[:n] > 0
with np.errstate(invalid="ignore"):
    held = ahead5 & (fmin5 >= c)
    dd20 = c / hmax20 - 1
pool = bk.ok & ahead20 & hist_ok & ~badw & ~big & ~near & held
ddcut = np.nanquantile(dd20[bk.ok & hist_ok], [0.2, 0.4, 0.6, 0.8])
atrq = np.searchsorted(bk.qs, bk.atrp); ddq = np.searchsorted(ddcut, dd20)
# low length (known at the close of t): 0 = above the previous close · 1 = lowest of the last 1 · 2 = of 5 · 3 = of 10 · 4 = of 20 · 5 = of 60.
# ADDED after the first pass: t0 is the lowest close of its run, so without this the look-alikes were "less of a low" and every
# down-streak / weak-close feature looked predictive (events 11-bar lows 64 % vs look-alikes 35 %) — the turn-zone leak.
prevmin = lambda w: np.r_[np.nan, roll(c, w, "min")[:-1]]
with np.errstate(invalid="ignore"):
    llb = sum((c <= prevmin(w_)).astype(np.int8) for w_ in (1, 5, 10, 20, 60))
key = (((mcode.astype(np.int64) * 3 + bk.band) * 5 + atrq) * 5 + ddq) * 6 + llb
pi = np.flatnonzero(pool); order = np.argsort(key[pi], kind="stable"); pk = key[pi][order]; prow = pi[order]
rng = np.random.default_rng(SEED)
ctl, ctl_ev = [], []
for e in ev:
    a, b_ = np.searchsorted(pk, key[e]), np.searchsorted(pk, key[e], side="right")
    if b_ <= a:
        continue
    pick = prow[a:b_] if b_ - a <= K else prow[a + rng.choice(b_ - a, K, replace=False)]
    ctl.extend(pick); ctl_ev.extend([e] * len(pick))
ctl = np.array(ctl); ctl_ev = np.array(ctl_ev)
w_ctl = 1.0 / pd.Series(ctl_ev).map(pd.Series(ctl_ev).value_counts()).to_numpy()
p0 = len(ev) / (len(ev) + pool.sum())
ev_held = float(held[ev].mean())
log("controls", len(ctl), "events with controls", len(np.unique(ctl_ev)), "pool", int(pool.sum()), "prior p0", round(p0, 5), "events 'held'", round(ev_held, 3))

# ---------- features at the anchor (known at its close) ----------
A = np.r_[ev, ctl]; isE = np.r_[np.ones(len(ev), bool), np.zeros(len(ctl), bool)]
wgt = np.r_[np.ones(len(ev)), w_ctl]
era = np.select([year[A] <= 2012, year[A] <= 2021], ["2004-12", "2013-21"], "2022-26")
W10 = A[:, None] + np.arange(-9, 1)[None, :]
ret = lambda k: (c[A] / c[A - k] - 1) * 100
dret = (c[W10] / c[W10 - 1] - 1) * 100
F = pd.DataFrame({
    "ret5_%": ret(5), "ret10_%": ret(10), "ret20_%": ret(20), "ret60_%": ret(60),
    "ret10_atr": (c[A] - c[A - 10]) / atr[A],
    "week1_ret_%": (c[A - 5] / c[A - 10] - 1) * 100, "week2_ret_%": (c[A] / c[A - 5] - 1) * 100,
    "dd20_%": (c[A] / hmax20[A] - 1) * 100, "dd60_%": (c[A] / hmax60[A] - 1) * 100, "off_52w_high_%": (c[A] / hmax250[A] - 1) * 100,
    "up_from_60d_low_%": (c[A] / lmin60[A] - 1) * 100,
    "range5_vs_20": ((h[W10[:, 5:]] - l[W10[:, 5:]]) / c[W10[:, 5:]]).mean(1) /
                    np.array([((h[a - 24:a - 4] - l[a - 24:a - 4]) / c[a - 24:a - 4]).mean() for a in A]),
    "atr_chg20": atr[A] / atr[A - 20], "atr_%": bk.atrp[A] * 100, "price": c[A],
    "vol5_x": vol[W10[:, 5:]].mean(1) / av20[A - 10], "vol10_x": vol[W10].mean(1) / av20[A - 10],
    "vol_t0_x": vol[A] / av20[A - 10], "volmax10_x": vol[W10].max(1) / av20[A - 10],
    "vol_week2_vs_week1": vol[W10[:, 5:]].mean(1) / np.maximum(vol[W10[:, :5]].mean(1), 1e-9),
    "upvol_share10": (vol[W10] * (dret > 0)).sum(1) / np.maximum(vol[W10].sum(1), 1e-9),
    "clv_t0": np.where(h[A] > l[A], (c[A] - l[A]) / np.maximum(h[A] - l[A], 1e-12), 0.5),
    "clv5": np.where(h[W10[:, 5:]] > l[W10[:, 5:]], (c[W10[:, 5:]] - l[W10[:, 5:]]) / np.maximum(h[W10[:, 5:]] - l[W10[:, 5:]], 1e-12), 0.5).mean(1),
    "red_days10": (dret < 0).sum(1), "worst_day10_%": dret.min(1), "best_day10_%": dret.max(1),
    "gap_down10": (o[W10] < l[W10 - 1]).sum(1), "gap_up10": (o[W10] > h[W10 - 1]).sum(1),
    "rsi_t0": rsi[A], "rsi_min10": rsi[W10].min(1), "rsi_chg10": rsi[A] - rsi[A - 10],
})
ds = np.zeros(len(A), int)                                   # consecutive down closes ending at t0
for k in range(10):
    m = (ds == k) & (c[A - k] < c[A - k - 1]); ds[m] += 1
F["down_streak"] = ds
F["low_len_bin"] = llb[A]
# ignition (t0+1 … t0+3) — descriptive only, not knowable at t0
IGN = pd.DataFrame({"ign_ret1_%": (c[A + 1] / c[A] - 1) * 100, "ign_ret3_%": (c[A + 3] / c[A] - 1) * 100,
                    "ign_vol1_x": vol[A + 1] / av20[A - 10], "ign_gap1_%": (o[A + 1] / c[A] - 1) * 100})
# earnings
ET = pd.read_parquet(f"{RO}/earn_stage0_v1/data/earn_timing.parquet", columns=["ticker_asof_event", "reaction_session", "timing_class"]).dropna(subset=["reaction_session"])
ET = ET[ET.timing_class.isin(["HIGH", "MEDIUM"])]
er = bk.rows_of("sym", ET.ticker_asof_event.to_numpy(), ET.reaction_session.astype(str).str[:10].to_numpy()); er = np.unique(er[er >= 0])
earn = np.zeros(n, bool); earn[er] = True; ce = np.r_[0, np.cumsum(earn)]
F["earn_pre10"] = (ce[A + 1] - ce[A - 9]) > 0
IGN["earn_ign3"] = (ce[A + 4] - ce[A + 1]) > 0
log("features built", F.shape)

# lake: dense context at t0 + sparse marks (pre window / t0 / ignition)
import pyarrow.parquet as pq
from analytics import paths
LT = pq.read_table(paths.BARS, columns=["ticker", "d"]).to_pandas()
ltk = LT.ticker.astype("category"); code = ltk.cat.codes.to_numpy(); cats = ltk.cat.categories
st_ = np.r_[0, np.flatnonzero(code[1:] != code[:-1]) + 1]; en_ = np.r_[st_[1:], len(code)]
rngmap = {cats[code[a]]: (int(a), int(b_)) for a, b_ in zip(st_, en_)}; ld = LT.d.astype(str).to_numpy(); NL = len(LT); del LT
def lrow(t, d):
    if t not in rngmap: return -1
    a, b_ = rngmap[t]; i = a + int(np.searchsorted(ld[a:b_], d))
    return i if i < b_ and ld[i] == d else -1
LK = np.array([lrow(t, d) for t, d in zip(tk[A], D[A].astype(str))])
lst = np.array([rngmap[t][0] if t in rngmap else -1 for t in tk[A]])
lake_ok = (LK >= 0) & (LK - 9 >= lst) & (LK + 3 < np.array([rngmap[t][1] if t in rngmap else -1 for t in tk[A]]))
log("lake match", round(float(lake_ok.mean()), 4))
for nm in ["C:rs", "C:spy", "P:e20", "P:e50", "P:e200", "P:rsi", "P:pos20", "P:volr", "P:atrchg"]:
    arr = np.load(f"{LA}/dense/{nm}.npy", mmap_mode="r"); v = np.full(len(A), np.nan)
    v[lake_ok] = np.asarray(arr[LK[lake_ok]]).astype(float); v[v < 0] = np.nan; F[nm] = v

meta = json.load(open(f"{LA}/atoms.json")); names = meta["names"]; fam = meta["family"]; cov = meta["coverage"]
keepm = [i for i, nm in enumerate(names) if nm not in meta["dense"] and cov.get(nm, {}).get("hist") and not str(fam[i]).startswith("〰 FURIE")]
indptr = np.load(f"{LA}/indptr.npy"); nrows = np.array(meta["nrows"], np.int64); rows_all = np.load(f"{LA}/rows.npy", mmap_mode="r")
lk = np.where(lake_ok, LK, 0)


def share(x, m):
    return float(np.average(x[m], weights=wgt[m])) if m.any() else np.nan


def lift_row(x, base_mask=None):
    """x: bool per anchor. → shares, lift, z, precision, per-era lifts."""
    bm = lake_ok if base_mask is None else base_mask
    e, cc = bm & isE, bm & ~isE
    se, sc = share(x.astype(float), e), share(x.astype(float), cc)
    ne, nc = e.sum(), len(np.unique(ctl_ev)) if False else cc.sum()
    pooled = (se * ne + sc * nc) / (ne + nc)
    z = (se - sc) / np.sqrt(max(pooled * (1 - pooled) * (1 / ne + 1 / max(nc, 1)), 1e-12))
    prec = se * p0 / (se * p0 + sc * (1 - p0)) if se + sc > 0 else np.nan
    r = {"share_big_%": round(100 * se, 2), "share_lookalike_%": round(100 * sc, 2), "lift": round(se / sc, 3) if sc > 0 else None,
         "z": round(float(z), 1), "P_big_%": round(100 * prec, 3)}
    for nm_, _ in ERAS.items():
        m = era == nm_
        a_, b2 = share(x.astype(float), e & m), share(x.astype(float), cc & m)
        r[f"lift_{nm_}"] = round(a_ / b2, 3) if b2 and b2 > 0 else None
    return r


MK, rows_mk = {}, []
for j in keepm:
    a0 = indptr[j]; ar = np.asarray(rows_all[a0:a0 + nrows[j]])
    if not len(ar):
        continue
    bm_ = np.zeros(NL + 1, bool); bm_[ar] = True; cs = np.r_[0, np.cumsum(bm_[:NL], dtype=np.int32)]
    pre = (cs[lk + 1] - cs[lk - 9]) > 0; on = bm_[lk]; ign = (cs[lk + 4] - cs[lk + 1]) > 0
    pre &= lake_ok; on &= lake_ok; ign &= lake_ok
    for wnm, x in (("pre10", pre), ("t0", on), ("ign3", ign)):
        se = share(x.astype(float), isE & lake_ok); sc = share(x.astype(float), ~isE & lake_ok)
        if max(se, sc) < 0.02 or min(se, sc) <= 0:
            continue
        r = {"mark": names[j], "family": str(fam[j]), "window": wnm, **lift_row(x)}
        rows_mk.append(r)
        if wnm == "pre10" and abs(np.log(r["lift"])) >= np.log(1.25):
            MK[names[j]] = pre
log("marks evaluated", len(rows_mk))
LM = pd.DataFrame(rows_mk)
eras_cols = [f"lift_{e}" for e in ERAS]
LM["stable"] = LM[eras_cols].apply(lambda r: all(v is not None and np.isfinite(v) for v in r) and (all(v > 1.1 for v in r) or all(v < 1 / 1.1 for v in r)), axis=1)
LM.to_csv(f"{H}/lift_marks.csv", index=False)

# continuous features: deciles cut on look-alikes → share of big moves per decile (and AUC per era)
from sklearn.metrics import roc_auc_score
rows_f = []
for f in list(F.columns) + list(IGN.columns):
    v = (F[f] if f in F else IGN[f]).to_numpy(float)
    m = np.isfinite(v)
    if f in ("earn_pre10", "earn_ign3"):
        rows_f.append({"feature": f, "kind": "binary", **lift_row(v > 0.5)}); continue
    cuts = np.unique(np.nanquantile(v[m & ~isE], np.linspace(0.1, 0.9, 9)))
    dq = np.searchsorted(cuts, v)
    dec = []
    for q in range(len(cuts) + 1):
        mm = m & (dq == q)
        ne_q = (mm & isE).sum(); nc_q = float(wgt[mm & ~isE].sum())
        dec.append(round(ne_q / max(isE.sum(), 1) / max(nc_q / wgt[~isE].sum(), 1e-12), 2))       # share of events ÷ share of look-alikes
    r = {"feature": f, "kind": "ignition" if f in IGN else "pre", "median_big": round(float(np.nanmedian(v[isE])), 3),
         "median_lookalike": round(float(np.nanmedian(v[~isE])), 3), "decile_lift_low_to_high": dec}
    for nm_ in ERAS:
        mm = m & (era == nm_)
        try:
            r[f"AUC_{nm_}"] = round(float(roc_auc_score(isE[mm], v[mm], sample_weight=wgt[mm])), 3)
        except Exception:
            r[f"AUC_{nm_}"] = None
    rows_f.append(r)
LF = pd.DataFrame(rows_f); LF.to_json(f"{H}/lift_features.json", orient="records", force_ascii=False, indent=1)

# average picture −10 … +20 (median per day)
KK = np.arange(-10, 21)
def path(rows):
    R = rows[:, None] + KK[None, :]
    return {"close_vs_t0_%": np.nanmedian((c[R] / c[rows][:, None] - 1) * 100, 0).round(2).tolist(),
            "vol_x": np.nanmedian(vol[R] / av20[rows - 10][:, None], 0).round(3).tolist(),
            "rsi": np.nanmedian(rsi[R], 0).round(1).tolist(),
            "range_atr": np.nanmedian((h[R] - l[R]) / atr[rows][:, None], 0).round(3).tolist()}
PIC = {"k": KK.tolist(), "big": path(ev), "lookalike": path(ctl)}

# event descriptives + examples
gain = (fmax20[ev] / c[ev] - 1) * 100
OUT = {"n_events": int(len(ev)), "n_tickers": int(len(np.unique(tk[ev]))), "n_controls": int(len(ctl)), "pool_rows": int(pool.sum()),
       "prior_P_big_%": round(100 * p0, 3), "events_held_next5_%": round(100 * ev_held, 1),
       "events_by_era": {k_: int(v_) for k_, v_ in pd.Series(era[isE]).value_counts().items()},
       "events_by_band": {k_: int(v_) for k_, v_ in zip(["<$21", "$21-89", "≥$89"], np.bincount(bk.band[ev], minlength=3))},
       "gain_%_median": round(float(np.median(gain)), 1), "gain_%_p90": round(float(np.percentile(gain, 90)), 1),
       "earnings_ignited_%": round(100 * float(IGN.earn_ign3[isE].mean()), 1), "earnings_ignited_lookalike_%": round(100 * float(np.average(IGN.earn_ign3[~isE], weights=wgt[~isE])), 1),
       "picture": PIC}
EX = pd.DataFrame({"ticker": tk[ev], "sym": B.sym.to_numpy()[ev], "d": D[ev].astype(str), "close": c[ev].round(2), "gain_%": gain.round(1),
                   "band": bk.band[ev], "earn_ign": IGN.earn_ign3[isE].to_numpy()})
EX.to_csv(f"{H}/events.csv", index=False)
np.savez_compressed(f"{H}/data/anchors.npz", A=A, isE=isE, wgt=wgt, ctl_ev=ctl_ev)
F.assign(isE=isE, era=era, w=wgt, **{k_: IGN[k_].to_numpy() for k_ in IGN}).to_parquet(f"{H}/data/features.parquet")
pd.DataFrame(MK).assign(isE=isE).to_parquet(f"{H}/data/marks_pre10_strong.parquet")
json.dump(OUT, open(f"{H}/RESULT.json", "w"), indent=1, ensure_ascii=False, default=str)
print(json.dumps({k_: v_ for k_, v_ in OUT.items() if k_ != "picture"}, indent=1, ensure_ascii=False, default=str))
top = LM[(LM.window == "pre10") & LM.stable].sort_values("lift", ascending=False)
print("stable pre10 marks up:", len(top[top.lift > 1]), "down:", len(top[top.lift < 1]))
log("done")
