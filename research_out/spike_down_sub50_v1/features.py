"""SPIKE_DOWN_SUB50_V1 features (frozen at seal) — per symbol-day 1m volume-spike flags, NO outcomes read.
Definition = M1_SPIKE_MAP_V1 scan.py (research_out/m1_spike_map_v1/scan.py), applied to the whole 1m history:
  slot      = minute since 09:30 ET (0..389), regular session only; a missing minute = 0 volume
  slot avg  = mean volume of the SAME slot over the prior 20 sessions of the symbol's 1m history (>= 10 needed)
  spike min = v >= 20 x slot avg (avg > 0), v >= 1,000 sh, v x c >= $50k, liquid day
              AND (split-seam guard, added before any outcome) dollar volume v x c >= 20 x the slot's prior-20 dollar mean
  liquid    = prior-20-session mean 1m dollar volume >= $5M and prior session close >= $2
  covered   = the day has 1m bars, >= 10 prior sessions and is liquid
Output data/spk_days.parquet: sym, d, cov, spk (any spike minute), mx (max share multiplier among spike minutes),
spk_sh (share rule only, the 2022-26 discovery definition, descriptive), n_min (traded minutes).
Stores: A = intraday_1m/A (<= 2021), B = intraday_1m/B (>= 2022).
usage: nice -n 15 backend/.venv/bin/python research_out/spike_down_sub50_v1/features.py [--workers 6]"""
import os, sys, glob, time
import numpy as np, pandas as pd
from multiprocessing import Pool

H = os.path.dirname(os.path.abspath(__file__)); ROOT = "/Volumes/QUANT_RESEARCH/source_data/massive/intraday_1m"
X, MIN_SH, MIN_USD, LIQ_USD, MIN_PX, WIN, NEED = 20.0, 1000, 5e4, 5e6, 2.0, 20, 10
t0 = time.time(); log = lambda *a: print(f"[{time.time() - t0:6.0f}s]", *a, flush=True)


def files(sym):
    fa = [f for f in glob.glob(f"{ROOT}/A/{sym}/*.parquet") if int(os.path.basename(f)[:4]) <= 2021]
    fb = [f for f in glob.glob(f"{ROOT}/B/{sym}/*.parquet") if int(os.path.basename(f)[:4]) >= 2022]
    return sorted(fa) + sorted(fb)


def prior_mean(M):
    nd = len(M); cs = np.vstack([np.zeros((1, M.shape[1])), np.cumsum(M, 0)])
    k = np.arange(nd); n_prev = np.minimum(k, WIN)
    avg = (cs[k] - cs[k - n_prev]) / np.maximum(n_prev, 1)[:, None]; avg[n_prev < NEED] = np.nan
    return avg, n_prev


def one(sym):
    try:
        fs = files(sym)
        parts = [x for x in (pd.read_parquet(f, columns=["t", "v", "c", "vw"]) for f in fs) if len(x)]
        if not parts:
            return None
        df = pd.concat(parts, ignore_index=True)
        ts = pd.to_datetime(df.t, unit="ms", utc=True).dt.tz_convert("America/New_York")
        mins = (ts.dt.hour * 60 + ts.dt.minute - 570).to_numpy()
        k = (mins >= 0) & (mins < 390)
        if k.sum() < 2000:
            return None
        df = df[k]; mins = mins[k]; day = ts[k].dt.strftime("%Y-%m-%d").to_numpy()
        ud, di = np.unique(day, return_inverse=True); nd = len(ud)
        # duplicate minute rows: keep the last (store contract: (t) unique per file; across files no overlap by year)
        V = np.zeros((nd, 390)); C = np.full((nd, 390), np.nan)
        V[di, mins] = df.v.to_numpy(float); C[di, mins] = df.c.to_numpy(float)
        DV = V * np.nan_to_num(C)
        dollar = df.v.to_numpy(float) * df.vw.fillna(df.c).to_numpy(float)
        dv = np.bincount(di, dollar, nd)
        last = np.where(np.isfinite(C), np.arange(390), -1).max(1)
        Cf = pd.DataFrame(C.T).ffill().to_numpy().T; close_d = Cf[np.arange(nd), np.maximum(last, 0)]
        dv_prev = pd.Series(dv).rolling(WIN, min_periods=NEED).mean().shift(1).to_numpy()
        cl_prev = np.r_[np.nan, close_d[:-1]]
        liq = (dv_prev >= LIQ_USD) & (cl_prev >= MIN_PX)
        avg, n_prev = prior_mean(V); avgd, _ = prior_mean(DV)
        with np.errstate(divide="ignore", invalid="ignore"):
            mult = V / avg; multd = DV / avgd
        base = (avg > 0) & (mult >= X) & (V >= MIN_SH) & (DV >= MIN_USD) & liq[:, None] & np.isfinite(C)
        sp = base & (avgd > 0) & (multd >= X)
        mxd = np.where(sp, np.nan_to_num(mult, nan=-1.0, posinf=-1.0), -1.0).max(1)
        return pd.DataFrame({"sym": sym, "d": ud, "cov": (n_prev >= NEED) & liq, "spk": sp.any(1), "spk_sh": base.any(1),
                             "mx": np.where(sp.any(1), mxd, np.nan).astype("float32"), "n_min": (V > 0).sum(1).astype("int16")})
    except Exception as e:  # noqa: BLE001
        print("ERR", sym, repr(e)[:200], flush=True); return None


def main():
    w = int(sys.argv[sys.argv.index("--workers") + 1]) if "--workers" in sys.argv else 6
    syms = sorted(set(os.listdir(f"{ROOT}/A")) | set(os.listdir(f"{ROOT}/B")))
    log("symbols", len(syms)); out = []; n = 0
    with Pool(w) as pool:
        for r in pool.imap_unordered(one, syms, chunksize=4):
            n += 1
            if r is not None:
                out.append(r)
            if n % 500 == 0:
                log(n, "/", len(syms), "rows", sum(len(x) for x in out))
    F = pd.concat(out, ignore_index=True)
    F.to_parquet(f"{H}/data/spk_days.parquet", index=False)
    log("saved", len(F), "rows", F.sym.nunique(), "syms", "cov", int(F["cov"].sum()), "spk", int(F.spk.sum()), "spk_sh", int(F.spk_sh.sum()))


if __name__ == "__main__":
    main()
