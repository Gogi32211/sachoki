"""REGIME_TIMING_V1 — can SPY trend / VIX trend / factor momentum, known on day d, pick the side (oversold vs strength)
that pays over the next 60 bars, in both windows? See spec.json. Research only.
usage: backend/.venv/bin/python research_out/regime_timing_v1/run.py <seal16>"""
import os, sys, json, hashlib
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H)
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]; assert SEAL == sys.argv[1], SEAL
sys.path.insert(0, os.path.join(RO, "udn_confirm_v1"))
import numpy as np, pandas as pd, duckdb
from common import Book, window, MINE, VERIFY, log
from studio.paths import db_path; from studio.db import UNIVERSE_PRIORITY_SQL as U

SEED = 20261106; rng = np.random.default_rng(SEED)
Bk = Book(seed=SEED); n = Bk.n; D = Bk.D
a = duckdb.connect(db_path("studio_analytics.duckdb"), read_only=True)
rsi = a.execute(f"""SELECT rsi_14 FROM bars WHERE universe<>'index' AND date >= DATE '2021-06-01'
    QUALIFY row_number() OVER (PARTITION BY ticker, date ORDER BY {U})=1 ORDER BY ticker, date""").fetchdf().rsi_14.to_numpy(float)
ref = a.execute("""SELECT ticker, CAST(date AS VARCHAR)[:10] d, any_value(close) c FROM bars WHERE ticker IN ('SPY','VIXY')
    GROUP BY 1, 2 ORDER BY 1, 2""").fetchdf(); a.close()
assert len(rsi) == n
el = np.flatnonzero(Bk.ok); A = np.full(n, np.nan); A[el] = Bk.adj(el); log("book adj done")
m = Bk.ok & np.isfinite(A)
lo = pd.DataFrame({"d": D[m & (rsi < 35)], "x": A[m & (rsi < 35)]}).groupby("d").x.agg(["mean", "size"])
hi = pd.DataFrame({"d": D[m & (rsi >= 65)], "x": A[m & (rsi >= 65)]}).groupby("d").x.agg(["mean", "size"])
ci = lo.index.intersection(hi.index); lo, hi = lo.loc[ci], hi.loc[ci]
F = (lo["mean"] - hi["mean"])[(lo["size"] >= 20) & (hi["size"] >= 20)].dropna()
alld = pd.Index(sorted(set(D[Bk.ok])))                                      # all eligible trading days
F = F.reindex(alld)                                                         # NaN where a side is thin

spy = ref[ref.ticker == "SPY"].set_index("d").c; vix = ref[ref.ticker == "VIXY"].set_index("d").c
ema = spy.ewm(span=200, adjust=False, min_periods=120).mean()
I1 = (spy < ema).where(ema.notna()).reindex(alld)
I2 = (vix > vix.rolling(50).mean()).where(vix.rolling(50).mean().notna()).reindex(alld)
fv = F.to_numpy(); fm = np.full(len(alld), np.nan)
for k in range(len(alld)):
    w = fv[max(0, k - 120): max(0, k - 60)]                                 # days d-120 .. d-61
    if np.isfinite(w).sum() >= 40: fm[k] = np.nanmean(w)
I3 = pd.Series(np.where(np.isfinite(fm), fm > 0, np.nan), index=alld)
IND = {"I1": I1, "I2": I2, "I3": I3}


def block_boot(x, nb=5000, L=60):
    x = x[np.isfinite(x)]; N = len(x)
    if N < L: return np.full(nb, np.nan)
    nbk = int(np.ceil(N / L)); st = rng.integers(0, N, (nb, nbk))
    idx = (st[:, :, None] + np.arange(L)[None, None, :]) % N
    return x[idx.reshape(nb, -1)[:, :N]].mean(1)


LV = 100 * 0.05 / 3; R = {"seal": SEAL, "F_mean": {}, "indicators": {}}
for wn, w in (("MINE", MINE), ("VERIFY", VERIFY)):
    mw = window(alld.to_numpy(), w); R["F_mean"][wn] = {"mean": round(float(np.nanmean(F[mw])), 3), "days": int(np.isfinite(F[mw]).sum())}
for nm, I in IND.items():
    rec = {}
    for wn, w in (("MINE", MINE), ("VERIFY", VERIFY)):
        mw = window(alld.to_numpy(), w) & I.notna().to_numpy() & np.isfinite(F.to_numpy())
        s = np.where(I.to_numpy()[mw] == 1, 1.0, -1.0); f = F.to_numpy()[mw]; T = s * f
        bb = block_boot(T)
        rec[wn] = {"T": round(float(T.mean()), 3), "lb": round(float(np.nanpercentile(bb, LV)), 3), "ub": round(float(np.nanpercentile(bb, 100 - LV)), 3),
                   "days": int(len(T)), "dip_share": round(float((s > 0).mean()), 3),
                   "F_in_DIP": round(float(f[s > 0].mean()), 3) if (s > 0).any() else None, "F_in_MOM": round(float(f[s < 0].mean()), 3) if (s < 0).any() else None}
    y = alld.to_numpy().astype("U4"); mm = I.notna().to_numpy() & np.isfinite(F.to_numpy())
    s_all = np.where(I.to_numpy() == 1, 1.0, -1.0)
    rec["T_by_year"] = {yy: round(float((s_all * F.to_numpy())[mm & (y == yy)].mean()), 3) for yy in ("2021", "2022", "2023", "2024", "2025", "2026") if (mm & (y == yy)).any()}
    ok = rec["MINE"]["T"] >= 1.0 and rec["VERIFY"]["T"] >= 1.0 and rec["VERIFY"]["lb"] > 0
    rec["verdict"] = "PASS" if ok else "FAIL"; R["indicators"][nm] = rec
    log(nm, rec)
json.dump(R, open(f"{H}/RESULT.json", "w"), indent=1, default=str)
print(json.dumps(R, indent=1, default=str))
