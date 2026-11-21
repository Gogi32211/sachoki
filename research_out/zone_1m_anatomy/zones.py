"""ZONE_1M_ANATOMY step 1 — detect daily range zones on the Book21 frame and compute the 1m tape of their first 10 sessions.
NO returns are read here. Break direction (UP/DOWN/NONE) is stored; describe.py reads it for 2004-12 only (2013-26 kept clean
for a possible sealed test).
Zone (per series, causal at formation t0):
  box = [min low, max high] of bars t0-19..t0; formed when (hi − lo) / close_t0 <= 3.5 × ATR%_t0 and no zone is active
  window W = sessions t0+1..t0+10, all closes inside the box (else the zone broke early: skipped, next zone may form after)
  tm = t0+10 = measurement day; label = first close above hi + 0.5 ATR_tm (UP) / below lo − 0.5 ATR_tm (DOWN) in t0+11..t0+70, else NONE
  the next zone can form only after the break (or 60 sessions after tm with no break)
1m features over W (regular session; slot norm = same-minute mean over the prior 20 1m sessions):
  upv      share of volume on up minutes (c > o) among up+down minutes
  vwap     mean of (close / VWAP − 1) × 100;   fh / lh = mean first-hour / last-hour return %
  rv       mean day volume / prior-20 1m mean;   rvol1m = mean intraday realised vol (std 1m log ret × sqrt390 ×100)
  bmin/tmin share of W minutes with low <= lo + 15 % box / high >= hi − 15 % box
  bx/tx    volume / slot norm in those minutes;  br30/tr30 = mean 30-min return % after them
  spk      minutes >= 20 × slot norm (>= 1,000 sh, >= $50k)
Daily controls: pos_tm (close position in box at tm), clv (mean (c−l)/(h−l) over W), dupv (share of W volume on up days),
  lows_slope (OLS slope of daily lows over W / box height), atrp_tm, dvol_tm = close × avg_vol_20d.
usage: nice -n 15 backend/.venv/bin/python research_out/zone_1m_anatomy/zones.py [--workers 6]"""
import os, sys, time
import numpy as np, pandas as pd
from multiprocessing import Pool
from numba import njit
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H); sys.path.insert(0, f"{RO}/protocol_v2")
ROOT = "/Volumes/QUANT_RESEARCH/source_data/massive/intraday_1m"
t0_ = time.time(); log = lambda *a: print(f"[{time.time() - t0_:6.0f}s]", *a, flush=True)
L, K, WN, HZ, MG = 20, 3.5, 10, 60, 0.5


@njit(cache=False)
def detect(h, l, c, atrp, starts, ends):
    out_t0 = []; out_lo = []; out_hi = []; out_lab = []; out_bk = []
    for si in range(len(starts)):
        s, e = starts[si], ends[si]; t = s + L - 1
        while t < e - WN - 1:
            lo = l[t - L + 1:t + 1].min(); hi = h[t - L + 1:t + 1].max()
            if not (atrp[t] == atrp[t]) or (hi - lo) / c[t] > K * atrp[t]:
                t += 1; continue
            ok = True
            for j in range(t + 1, t + WN + 1):
                if c[j] > hi or c[j] < lo:
                    ok = False; t = j + 1; break
            if not ok:
                continue
            lab = 0; bk = -1; mg = MG * atrp[t + WN] * c[t + WN]
            for j in range(t + WN + 1, min(t + WN + 1 + HZ, e)):
                if c[j] > hi + mg:
                    lab = 1; bk = j; break
                if c[j] < lo - mg:
                    lab = -1; bk = j; break
            out_t0.append(t); out_lo.append(lo); out_hi.append(hi); out_lab.append(lab); out_bk.append(bk)
            t = bk + 1 if bk > 0 else t + WN + HZ + 1
    return out_t0, out_lo, out_hi, out_lab, out_bk


def mats(sym, years):
    parts = []
    for y in years:
        f = f"{ROOT}/{'A' if y <= 2021 else 'B'}/{sym}/{y}.parquet"
        if os.path.exists(f):
            x = pd.read_parquet(f)
            if len(x):
                parts.append(x)
    if not parts:
        return None
    df = pd.concat(parts, ignore_index=True)
    ts = pd.to_datetime(df.t, unit="ms", utc=True).dt.tz_convert("America/New_York")
    s = (ts.dt.hour * 60 + ts.dt.minute - 570).to_numpy(); k = (s >= 0) & (s < 390)
    df = df[k]; s = s[k]; d = ts[k].dt.strftime("%Y-%m-%d").to_numpy()
    ud, di = np.unique(d, return_inverse=True); nd = len(ud)
    M = {x: np.full((nd, 390), np.nan) for x in ("o", "h", "l", "c", "vw")}
    for x in M:
        M[x][di, s] = df[x].to_numpy(float)
    V = np.zeros((nd, 390)); V[di, s] = df.v.to_numpy(float)
    cs = np.vstack([np.zeros((1, 390)), np.cumsum(V, 0)]); kk = np.arange(nd); npv = np.minimum(kk, 20)
    NORM = (cs[kk] - cs[kk - npv]) / np.maximum(npv, 1)[:, None]; NORM[npv < 10] = np.nan
    Cf = pd.DataFrame(M["c"].T).ffill().to_numpy().T
    return ud, M, V, NORM, Cf


def task(args):
    sym, zs = args
    try:
        yrs = sorted({int(z[1][0][:4]) - 1 for z in zs} | {int(z[1][-1][:4]) for z in zs})
        R = mats(sym, range(min(yrs), max(yrs) + 1))
        if R is None:
            return []
        ud, M, V, NORM, Cf = R; pos = {d: i for i, d in enumerate(ud)}
        dtot = V.sum(1); dnorm = pd.Series(dtot).rolling(20, min_periods=10).mean().shift(1).to_numpy()
        out = []
        for zid, wd, lo, hi in zs:
            ix = np.array([pos[d] for d in wd if d in pos])
            if len(ix) < 8:
                out.append({"zid": zid, "n1m": len(ix)}); continue
            o, h, l, c, vw = (M[x][ix] for x in ("o", "h", "l", "c", "vw")); v = V[ix]; nrm = NORM[ix]; cf = Cf[ix]
            up = c > o; dn = c < o; box = hi - lo
            with np.errstate(all="ignore"):
                upv = (v * up).sum() / max((v * (up | dn)).sum(), 1)
                vwap = np.nansum(np.nan_to_num(vw) * v, 1) / v.sum(1)
                last_c = cf[:, -1]; fo = np.array([r[np.isfinite(r)][0] if np.isfinite(r).any() else np.nan for r in o])
                lr = np.diff(np.log(cf), axis=1)
                bm = np.nan_to_num(l, nan=np.inf) <= lo + 0.15 * box; tmk = np.nan_to_num(h, nan=-np.inf) >= hi - 0.15 * box
                c30 = np.concatenate([cf[:, 30:], np.repeat(cf[:, -1:], 30, 1)], 1); r30 = (c30 / cf - 1) * 100
                sp = (v >= 20 * nrm) & (v >= 1000) & (v * np.nan_to_num(c) >= 5e4)
                out.append({"zid": zid, "n1m": len(ix), "upv": upv * 100, "vwap": np.nanmean((last_c / vwap - 1) * 100),
                            "fh": np.nanmean((cf[:, 59] / fo - 1) * 100), "lh": np.nanmean((last_c / cf[:, 329] - 1) * 100),
                            "rv": np.nanmean(dtot[ix] / dnorm[ix]), "rvol1m": np.nanmean(np.nanstd(lr, 1) * np.sqrt(390) * 100),
                            "bmin": bm.mean() * 100, "tmin": tmk.mean() * 100,
                            "bx": v[bm].sum() / np.nansum(nrm[bm]) if bm.any() else np.nan, "tx": v[tmk].sum() / np.nansum(nrm[tmk]) if tmk.any() else np.nan,
                            "br30": np.nanmean(r30[bm]) if bm.any() else np.nan, "tr30": np.nanmean(r30[tmk]) if tmk.any() else np.nan,
                            "spk": int(sp.sum())})
        return out
    except Exception as e:  # noqa: BLE001
        print("ERR", sym, repr(e)[:200], flush=True); return []


def main():
    from book2 import Book21
    bk = Book21(first="2004-01-02", last="2026-10-28"); n = bk.n; D = bk.D
    starts = np.asarray(bk.starts, np.int64); ends = np.r_[starts[1:], n].astype(np.int64)
    t0s, los, his, labs, bks = detect(bk.h, bk.l, bk.c, bk.atrp, starts, ends)
    t0s = np.array(t0s); tm = t0s + WN
    Z = pd.DataFrame({"zid": np.arange(len(t0s)), "t0": t0s, "tm": tm, "lo": los, "hi": his, "lab": labs, "bk": bks})
    Z = Z[bk.ok[tm]].reset_index(drop=True)
    sym = bk.B["sym"].to_numpy(); c = bk.c; o = bk.o; hh = bk.h; ll = bk.l; vol = bk.B["volume"].to_numpy(float)
    Z["sym"] = sym[Z.tm]; Z["ticker"] = bk.tk[Z.tm]; Z["d_tm"] = D[Z.tm]; Z["d_t0"] = D[Z.t0]
    Z["pos_tm"] = (c[Z.tm] - Z.lo) / (Z.hi - Z.lo); Z["atrp_tm"] = bk.atrp[Z.tm]; Z["dvol_tm"] = c[Z.tm] * bk.B["avg_vol_20d"].to_numpy(float)[Z.tm]
    Z["box_atr"] = (Z.hi - Z.lo) / c[Z.t0] / bk.atrp[Z.t0]; Z["band"] = bk.band[Z.tm]; Z["aq"] = bk.aq(Z.tm.to_numpy())
    W = Z.t0.to_numpy()[:, None] + np.arange(1, WN + 1)[None, :]
    with np.errstate(all="ignore"):
        Z["clv"] = np.nanmean((c[W] - ll[W]) / (hh[W] - ll[W]), 1)
        upd = c[W] > c[W - 1]; Z["dupv"] = (vol[W] * upd).sum(1) / vol[W].sum(1) * 100
        x = np.arange(WN) - (WN - 1) / 2; Z["lows_slope"] = ((ll[W] - ll[W].mean(1, keepdims=True)) * x).sum(1) / (x ** 2).sum() / (Z.hi - Z.lo).to_numpy()
    Z["dur_break"] = np.where(Z.bk > 0, Z.bk - Z.tm, -1)
    log("zones", len(Z), Z.lab.value_counts().to_dict())
    q = np.flatnonzero((Z.sym == "AMD") & (Z.d_t0 >= "2026-01-01")); log("AMD 2026 zones", Z.iloc[q][["d_t0", "d_tm", "lo", "hi", "box_atr"]].round(2).to_dict("records"))
    tasks = {}
    for r in Z.itertuples():
        tasks.setdefault(r.sym, []).append((r.zid, [str(x) for x in D[r.t0 + 1:r.tm + 1]], r.lo, r.hi))
    w = int(sys.argv[sys.argv.index("--workers") + 1]) if "--workers" in sys.argv else 6
    log("1m tasks", len(tasks), "symbols"); feats = []; done = 0
    with Pool(w) as pool:
        for out in pool.imap_unordered(task, list(tasks.items()), chunksize=2):
            feats.extend(out); done += 1
            if done % 500 == 0:
                log(done, "/", len(tasks), "feats", len(feats))
    F = pd.DataFrame(feats); Z = Z.merge(F, on="zid", how="left")
    Z.to_parquet(f"{H}/data/zones.parquet", index=False)
    log("saved", len(Z), "with 1m", int((Z.n1m >= 8).sum()))


if __name__ == "__main__":
    main()
