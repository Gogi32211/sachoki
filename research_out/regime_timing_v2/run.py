"""REGIME_TIMING_V2 — I1 (SPY < EMA200 → buy dips, else strength) on the independent 2017-2021 history. See spec.json.
usage: backend/.venv/bin/python research_out/regime_timing_v2/run.py <seal16>"""
import os, sys, json, hashlib, glob, gzip
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H)
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]; assert SEAL == sys.argv[1], SEAL
sys.path.insert(0, os.path.join(RO, "udn_confirm_v1"))
import numpy as np, pandas as pd, duckdb
from common import trail_many, log
from studio.paths import db_path; from studio.db import UNIVERSE_PRIORITY_SQL as U
from qlib_lab.combo_lab.search_v2 import russell_recon_days

SEED = 20261107; rng = np.random.default_rng(SEED)
HIST = "/Volumes/QUANT_RESEARCH/source_data/hist_1d/bars_hist.parquet"; SRC = "/Volumes/QUANT_RESEARCH/source_data/massive/grouped_daily_1d"
B = pd.read_parquet(HIST).sort_values(["ticker", "d"]).reset_index(drop=True)
log("hist rows", len(B), "tickers", B.ticker.nunique(), B.d.min(), B.d.max())

# ── data contract: overlap with the production DB ──
a = duckdb.connect(db_path("studio_analytics.duckdb"), read_only=True)
DB = a.execute(f"""SELECT ticker, CAST(date AS VARCHAR)[:10] d, close c_db, rsi_14 rsi_db, atr_14 atr_db FROM bars
    WHERE universe<>'index' AND date BETWEEN DATE '2021-07-01' AND DATE '2021-12-31'
    QUALIFY row_number() OVER (PARTITION BY ticker, date ORDER BY {U})=1""").fetchdf(); a.close()
J = B[(B.d >= "2021-07-01")].merge(DB, on=["ticker", "d"])
cdiff = (J.close / J.c_db - 1).abs() * 100; rdiff = (J.rsi_14 - J.rsi_db).abs(); adiff = (J.atr_14 / J.atr_db - 1).abs() * 100
CONTRACT = {"overlap_rows": int(len(J)), "tickers": int(J.ticker.nunique()), "close_med_abs_%": round(float(cdiff.median()), 4),
            "close_p95_abs_%": round(float(cdiff.quantile(0.95)), 3), "rsi_med_abs": round(float(rdiff.median()), 3),
            "rsi_p95_abs": round(float(rdiff.quantile(0.95)), 3), "atr_med_abs_%": round(float(adiff.median()), 3)}
log("contract", CONTRACT)
if CONTRACT["close_med_abs_%"] > 0.5 or CONTRACT["rsi_med_abs"] > 2:
    json.dump({"seal": SEAL, "contract": CONTRACT, "verdict": "STOPPED — data contract"}, open(f"{H}/RESULT.json", "w"), indent=1)
    raise SystemExit("data contract failed")

# ── Book on the hist frame (same rules as common.Book) ──
n = len(B); tk = B.ticker.to_numpy(); D = B.d.to_numpy()
starts = np.r_[0, np.flatnonzero(tk[1:] != tk[:-1]) + 1]; ends = np.r_[starts[1:], n]
ends_of = np.repeat(ends, ends - starts).astype(np.int64)
o, h, l, c = (B[x].to_numpy(float) for x in ("open", "high", "low", "close")); atrp = B.atr_14.to_numpy(float) / c
recon = np.isin(D, [str(x) for x in russell_recon_days(2016, 2021)])
liq = (c >= 8) & (c * B.avg_vol_20d.to_numpy(float) >= 3e6) & np.isfinite(atrp)
ok = liq & (np.arange(n) + 61 < ends_of) & ~recon
band = np.where(c >= 89, 2, np.where(c >= 21, 1, 0))
ctrl = np.concatenate([np.arange(s + rng.integers(40), e, 40) for s, e in zip(starts, ends)]); ctrl = ctrl[ok[ctrl]]
qs = np.quantile(atrp[ctrl], [0.2, 0.4, 0.6, 0.8]); aq = lambda ix: np.searchsorted(qs, atrp[ix])
ret = lambda ix: trail_many(o, h, l, c, atrp, np.asarray(ix, np.int64), ends_of) * 100
C = pd.DataFrame({"d": D[ctrl], "b": band[ctrl], "q": aq(ctrl), "r": ret(ctrl)}).dropna()
cm = C.groupby(["d", "b", "q"]).r.mean()
el = np.flatnonzero(ok); A = np.full(n, np.nan)
A[el] = ret(el) - cm.reindex(pd.MultiIndex.from_arrays([D[el], band[el], aq(el)])).to_numpy()
log("book ready: eligible", len(el), "controls", len(C))

rsi = B.rsi_14.to_numpy(float); m = ok & np.isfinite(A)
lo = pd.DataFrame({"d": D[m & (rsi < 35)], "x": A[m & (rsi < 35)]}).groupby("d").x.agg(["mean", "size"])
hi = pd.DataFrame({"d": D[m & (rsi >= 65)], "x": A[m & (rsi >= 65)]}).groupby("d").x.agg(["mean", "size"])
ci = lo.index.intersection(hi.index); lo, hi = lo.loc[ci], hi.loc[ci]
F = (lo["mean"] - hi["mean"])[(lo["size"] >= 20) & (hi["size"] >= 20)].dropna()
alld = pd.Index(sorted(set(D[ok]))); F = F.reindex(alld)


def refs(tkrs):
    s = {t: {} for t in tkrs}
    for p in sorted(glob.glob(f"{SRC}/*.json.gz")):
        for r in json.load(gzip.open(p)):
            if r["T"] in s: s[r["T"]][os.path.basename(p)[:10]] = r["c"]
    return [pd.Series(s[t]).sort_index() for t in tkrs]


spy, vix = refs(["SPY", "VIXY"])
ema = spy.ewm(span=200, adjust=False, min_periods=120).mean()
I1 = (spy < ema).where(ema.notna()).reindex(alld)
I2 = (vix > vix.rolling(50).mean()).where(vix.rolling(50).mean().notna()).reindex(alld)
fv = F.to_numpy(); fm = np.full(len(alld), np.nan)
for k in range(len(alld)):
    w = fv[max(0, k - 120): max(0, k - 60)]
    if np.isfinite(w).sum() >= 40: fm[k] = np.nanmean(w)
I3 = pd.Series(np.where(np.isfinite(fm), fm > 0, np.nan), index=alld)


def block_boot(x, nb=5000, L=60):
    x = x[np.isfinite(x)]; N = len(x)
    if N < L: return np.full(nb, np.nan)
    st = rng.integers(0, N, (nb, int(np.ceil(N / L)))); idx = (st[:, :, None] + np.arange(L)[None, None, :]) % N
    return x[idx.reshape(nb, -1)[:, :N]].mean(1)


W = ("2017-04-03", "2021-09-30"); inw = (alld >= W[0]) & (alld <= W[1])
R = {"seal": SEAL, "contract": CONTRACT, "window": W, "F_mean": round(float(np.nanmean(F[inw])), 3), "F_days": int(np.isfinite(F[inw]).sum())}
z = np.select([rsi < 35, rsi < 50, rsi < 65, rsi >= 65], [0, 1, 2, 3], -1); wz = m & (D >= W[0]) & (D <= W[1])
R["rsi_zone_main"] = {lab: round(float(np.nanmean(A[wz & (z == k)])), 3) for k, lab in enumerate(["<35", "35-50", "50-65", ">=65"])}
for nm, I in (("I1", I1), ("I2", I2), ("I3", I3)):
    mw = inw & I.notna().to_numpy() & np.isfinite(F.to_numpy())
    s = np.where(I.to_numpy()[mw] == 1, 1.0, -1.0); f = F.to_numpy()[mw]; T = s * f; bb = block_boot(T)
    runs = np.diff(np.r_[0, (s > 0).astype(int), 0]); ep_len = np.flatnonzero(runs == -1) - np.flatnonzero(runs == 1)
    y = alld.to_numpy()[mw].astype("U4")
    rec = {"T": round(float(T.mean()), 3), "lb95": round(float(np.nanpercentile(bb, 5)), 3), "days": int(len(T)),
           "dip_days": int((s > 0).sum()), "dip_episodes_ge5": int((ep_len >= 5).sum()),
           "F_in_DIP": round(float(f[s > 0].mean()), 3) if (s > 0).any() else None, "F_in_MOM": round(float(f[s < 0].mean()), 3),
           "T_by_year": {yy: round(float(T[y == yy].mean()), 3) for yy in sorted(set(y))}}
    if nm == "I1":
        sep = (rec["F_in_DIP"] or -99) - rec["F_in_MOM"]
        rec["separation"] = round(sep, 3)
        rec["verdict"] = "PASS" if (rec["T"] >= 1.0 and rec["lb95"] > 0 and sep >= 1.0) else "FAIL"
    R[nm] = rec; log(nm, rec)
json.dump(R, open(f"{H}/RESULT.json", "w"), indent=1, default=str)
print(json.dumps(R, indent=1, default=str))
