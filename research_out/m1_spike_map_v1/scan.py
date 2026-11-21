"""M1_SPIKE_MAP_V1 — DESCRIPTIVE map (no edge claim, not sealed): what happens after a big 1-minute volume spike.
User 2026-11-21: "ra xdeba rodesac 1m-ze moculobis didi spaiki gvaqvs" → both horizons (minutes/hours and days).

Data: Massive 1m B store (2022 → 2026-10), regular session 09:30-15:59 ET only.
  slot        = minute since 09:30 (0..389); missing minute = 0 volume, price forward-filled inside the session
  slot avg    = mean volume of the SAME slot over the prior 20 sessions (≥ 10 needed) — the opening minute is big every day
  spike       = v ≥ 20 × slot avg (slot avg > 0), v ≥ 1,000 sh, v × c ≥ $50k; liquid day = prior-20-session mean $vol ≥ $5M and prior close ≥ $2
  event       = first spike minute with no other spike in the previous 15 minutes of the same session
  intraday    = close of the spike minute → close +5 / +15 / +60 min / session close; ex = raw − mean of ALL liquid ticker-minutes
                of the same (day, slot); cont = ex × direction (+1 green minute, −1 red)
  eaten60     = within 60 min the price trades through the spike candle's far end (green: below its low; red: above its high)
  daily       = spike days joined to the stitched daily frame; entry next open; h1/h5/h20 raw and day-demeaned vs all eligible days
usage: nice -n 15 backend/.venv/bin/python research_out/m1_spike_map_v1/scan.py [--sample N] [--workers W]"""
import os, sys, time, json, glob
import numpy as np, pandas as pd
from multiprocessing import Pool

H = os.path.dirname(os.path.abspath(__file__)); OUT = f"{H}/data"; os.makedirs(OUT, exist_ok=True)
B = "/Volumes/QUANT_RESEARCH/source_data/massive/intraday_1m/B"
DAILY = "/Volumes/QUANT_RESEARCH/source_data/hist_1d/bars_hist_2026_stitched.parquet"
X, MIN_SH, MIN_USD, LIQ_USD, MIN_PX, WIN, NEED, GAPM = 20.0, 1000, 5e4, 5e6, 2.0, 20, 10, 15
HZ = (5, 15, 60)
t0 = time.time(); log = lambda *a: print(f"[{time.time() - t0:6.0f}s]", *a, flush=True)


def days_list():
    import duckdb
    d = duckdb.connect().execute(f"select d from read_parquet('{DAILY}') where d >= '2022-01-03' group by d having count(*) >= 500 order by d").df().d
    return pd.Index(d.astype(str))


def one(args):
    sym, DAYS = args
    fs = sorted(glob.glob(f"{B}/{sym}/*.parquet"))
    if not fs:
        return None
    parts = [x for x in (pd.read_parquet(f) for f in fs) if len(x)]
    if not parts:
        return None
    df = pd.concat(parts, ignore_index=True)
    if df.empty:
        return None
    ts = pd.to_datetime(df.t, unit="ms", utc=True).dt.tz_convert("America/New_York")
    mins = ts.dt.hour * 60 + ts.dt.minute - 570
    keep = (mins >= 0) & (mins < 390)
    df = df[keep.to_numpy()]; ts = ts[keep]; mins = mins[keep].to_numpy()
    if len(df) < 2000:
        return None
    day = ts.dt.strftime("%Y-%m-%d").to_numpy()
    ud, di = np.unique(day, return_inverse=True); nd = len(ud)
    V = np.zeros((nd, 390)); O = np.full((nd, 390), np.nan); Hh = O.copy(); L = O.copy(); C = O.copy()
    V[di, mins] = df.v.to_numpy(); O[di, mins] = df.o.to_numpy(); Hh[di, mins] = df.h.to_numpy(); L[di, mins] = df.l.to_numpy(); C[di, mins] = df.c.to_numpy()
    Cf = pd.DataFrame(C.T).ffill().to_numpy().T                                   # forward fill inside each session
    last_slot = np.where(np.isfinite(C), np.arange(390), -1).max(1)
    dollar = (df.v.to_numpy() * df.vw.fillna(df.c).to_numpy())
    dv = np.bincount(di, dollar, nd)
    close_d = Cf[np.arange(nd), np.maximum(last_slot, 0)]
    # prior-20 day liquidity
    dv_prev = pd.Series(dv).rolling(WIN, min_periods=NEED).mean().shift(1).to_numpy()
    cl_prev = np.r_[np.nan, close_d[:-1]]
    liq = (dv_prev >= LIQ_USD) & (cl_prev >= MIN_PX)
    # same-slot prior-20 average
    cs = np.vstack([np.zeros((1, 390)), np.cumsum(V, 0)])
    k = np.arange(nd); n_prev = np.minimum(k, WIN)
    avg = (cs[k] - cs[k - n_prev]) / np.maximum(n_prev, 1)[:, None]
    avg[n_prev < NEED] = np.nan
    with np.errstate(divide="ignore", invalid="ignore"):
        mult = V / avg
    rng_pct = (Hh - L) / C * 100
    med_rng = np.nanmedian(np.where(V > 0, rng_pct, np.nan), 1)
    rng_prev = pd.Series(med_rng).rolling(WIN, min_periods=NEED).mean().shift(1).to_numpy()
    vday_prev = pd.Series(V.sum(1)).rolling(WIN, min_periods=NEED).mean().shift(1).to_numpy()
    sp = (avg > 0) & (mult >= X) & (V >= MIN_SH) & (V * np.nan_to_num(C) >= MIN_USD) & liq[:, None] & np.isfinite(C)
    # cluster: no spike in previous GAPM slots
    prev = np.zeros_like(sp)
    for g in range(1, GAPM + 1):
        prev[:, g:] |= sp[:, :-g]
    ev = sp & ~prev
    # forward returns grid (liquid days only) for baseline + events
    gi = DAYS.get_indexer(ud)
    res = {"sym": sym}
    base_s = np.zeros((len(DAYS), 390, 4)); base_n = np.zeros((len(DAYS), 390, 4))
    R = np.full((nd, 390, 4), np.nan)
    for j, h in enumerate(HZ):
        fut = np.full((nd, 390), np.nan); fut[:, :-h] = Cf[:, h:]
        ok = np.arange(390)[None, :] + h <= last_slot[:, None]
        R[:, :, j] = np.where(ok, fut / Cf - 1, np.nan) * 100
    R[:, :, 3] = (close_d[:, None] / Cf - 1) * 100
    R[~np.isfinite(C)] = np.nan                                                   # only minutes that traded
    good = liq & (gi >= 0)
    for j in range(4):
        x = R[good, :, j]; m = np.isfinite(x)
        np.add.at(base_s[:, :, j], gi[good], np.where(m, x, 0)); np.add.at(base_n[:, :, j], gi[good], m)
    res["base_s"] = base_s.astype(np.float32); res["base_n"] = base_n.astype(np.float32)
    d_i, s_i = np.nonzero(ev & (gi >= 0)[:, None])
    if len(d_i):
        o, hh, ll, c = O[d_i, s_i], Hh[d_i, s_i], L[d_i, s_i], C[d_i, s_i]
        dirn = np.sign(c - o)
        eat = np.zeros(len(d_i), bool)
        for q in range(len(d_i)):
            a, b = s_i[q] + 1, min(s_i[q] + 61, last_slot[d_i[q]] + 1)
            if b > a:
                eat[q] = (np.nanmin(L[d_i[q], a:b]) < ll[q]) if dirn[q] > 0 else (np.nanmax(Hh[d_i[q], a:b]) > hh[q]) if dirn[q] < 0 else False
        op = np.array([Cf[i, :][np.isfinite(O[i, :])][0] if np.isfinite(O[i, :]).any() else np.nan for i in d_i])
        first_o = np.array([O[i, np.flatnonzero(np.isfinite(O[i]))[0]] for i in d_i])
        pre30 = np.array([(Cf[i, s - 1] / Cf[i, max(s - 31, 0)] - 1) * 100 if s >= 31 else np.nan for i, s in zip(d_i, s_i)])
        res["ev"] = pd.DataFrame({"sym": sym, "d": ud[d_i], "gi": gi[d_i], "slot": s_i, "mult": mult[d_i, s_i], "usd": V[d_i, s_i] * c,
                                  "o": o, "h": hh, "l": ll, "c": c, "dir": dirn, "eaten60": eat,
                                  "from_open": (c / first_o - 1) * 100, "pre30": pre30,
                                  "r5": R[d_i, s_i, 0], "r15": R[d_i, s_i, 1], "r60": R[d_i, s_i, 2], "reod": R[d_i, s_i, 3],
                                  "n_ev_day": np.bincount(d_i, minlength=nd)[d_i],
                                  "rng_rel": rng_pct[d_i, s_i] / rng_prev[d_i], "share_day": V[d_i, s_i] / vday_prev[d_i] * 100, "dv_prev": dv_prev[d_i]})
    return res


if __name__ == "__main__":
    sample = int(sys.argv[sys.argv.index("--sample") + 1]) if "--sample" in sys.argv else 0
    W = int(sys.argv[sys.argv.index("--workers") + 1]) if "--workers" in sys.argv else 6
    DAYS = days_list(); syms = sorted(os.listdir(B))
    if sample:
        rng = np.random.default_rng(1); syms = sorted(set(["MCK", "AAPL", "NVDA"]) | set(rng.choice(syms, sample, replace=False)))
    log("days", len(DAYS), DAYS[0], DAYS[-1], "series", len(syms))
    BS = np.zeros((len(DAYS), 390, 4)); BN = np.zeros((len(DAYS), 390, 4)); EV = []
    with Pool(W) as p:
        for i, r in enumerate(p.imap_unordered(one, [(s, DAYS) for s in syms], chunksize=4)):
            if r is not None:
                BS += r["base_s"]; BN += r["base_n"]
                if "ev" in r:
                    EV.append(r["ev"])
            if (i + 1) % 250 == 0:
                log(i + 1, "/", len(syms), "events", sum(len(e) for e in EV))
    E = pd.concat(EV, ignore_index=True)
    base = np.where(BN > 0, BS / np.maximum(BN, 1), np.nan)
    for j, c in enumerate(("r5", "r15", "r60", "reod")):
        E[f"ex_{c[1:]}"] = E[c] - base[E.gi.to_numpy(), E.slot.to_numpy(), j]
    tag = "_sample" if sample else ""
    E.to_parquet(f"{OUT}/events{tag}.parquet"); np.save(f"{OUT}/base_mean{tag}.npy", base.astype(np.float32))
    log("saved", len(E), "events", E.sym.nunique(), "tickers")
