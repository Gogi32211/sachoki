"""EXPLOSION_FWD_V1 — FORWARD, sealed 2026-10-24 (k=3). Reads ONCE, not before 2027-10-01.
usage: python run_forward.py <seal16> [--census | --selftest]
  --census    counts only (no outcomes), any time
  --selftest  runs the identical pipeline on an OLD window (2025-01-02..2025-06-30, already read in VERIFY) to prove
              the code works; it never touches the forward window and never writes the ledger"""
import os, sys, json, hashlib, datetime as dt
H = os.path.dirname(os.path.abspath(__file__)); R = "/Users/sachoki/Desktop/sachoki-desktop"
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]; assert SEAL == sys.argv[1], SEAL
assert hashlib.sha256(open(f"{H}/frozen_common.py", "rb").read()).hexdigest()[:16] == "ccad8aaa93cb4d5b", "frozen_common.py changed"
sys.path.insert(0, H)
import numpy as np, pandas as pd
from numba import njit
import frozen_common as FC

CENSUS, SELFTEST = "--census" in sys.argv, "--selftest" in sys.argv
WIN, READ_AFTER = ("2026-10-26", "2027-03-31"), "2027-10-01"
if SELFTEST:
    WIN = ("2025-01-02", "2025-06-30")
LEDGER = os.path.join(H, "READ_LEDGER.json"); today = dt.date.today().isoformat()
if not (CENSUS or SELFTEST):
    if today < READ_AFTER:
        raise SystemExit(f"refusing: forward read not before {READ_AFTER} (today {today}); use --census")
    led = json.load(open(LEDGER)) if os.path.exists(LEDGER) else {"reads": []}
    if led["reads"]:
        raise SystemExit("refusing: this read was already done (see READ_LEDGER.json)")
    led["reads"].append({"at": dt.datetime.now().isoformat(timespec="seconds"), "seal": SEAL})
    json.dump(led, open(LEDGER, "w"), indent=1)

FC.FIRST, FC.LAST = WIN
import duckdb
from studio.paths import db_path
_a = duckdb.connect(db_path("studio_analytics.duckdb"), read_only=True)
_mx = str(_a.execute("SELECT max(date) FROM bars").fetchone()[0])[:10]; _a.close()
if _mx < WIN[0]:
    print(json.dumps({"window": WIN, "db_max_date": _mx, "note": "no bars inside the forward window yet"}))
    raise SystemExit(0)
FC.H = H + ("/selftest_cache" if SELFTEST else "/cache"); os.makedirs(FC.H, exist_ok=True)
LVL = 100 - 5 / 3
Bk = FC.Book(seed=20261024); rng = Bk.rng; D = Bk.D; n = Bk.n; tk = Bk.tk; c = Bk.c
start = np.r_[0, np.flatnonzero(tk[1:] != tk[:-1]) + 1]
pos_in = np.arange(n) - np.repeat(start, np.diff(np.r_[start, n]))
y = np.log(np.where(c > 0, c, np.nan)); yy = np.nan_to_num(y)
el = np.flatnonzero(Bk.ok)
FC.log("eligible rows in window", len(el))

# ── V1 fast run ───────────────────────────────────────────────────────────────────────────────────────────
N = 20; i = np.arange(N, dtype=float); Q, Rm = np.linalg.qr(np.vstack([np.ones(N), i, i * i]).T)
p = [np.convolve(yy, Q[::-1, k], "full")[:n] for k in range(3)]
b2 = p[2] / Rm[2, 2]; b1 = (p[1] - Rm[1, 2] * b2) / Rm[1, 1]; v = b1 + 2 * b2 * (N - 1)
v[(pos_in < N - 1) | (np.convolve(np.isnan(y).astype(float), np.ones(N), "full")[:n] > 0)] = np.nan


@njit(cache=False)
def episodes(v, y, ok, pos_in, th):
    T = np.empty(len(v), np.int64); S = np.empty(len(v), np.int64); m = 0; s = -1; done = False
    for t in range(len(v)):
        if pos_in[t] == 0:
            s = -1; done = False
        if v[t] > 0:
            if s < 0:
                s = t; done = False
            if not done and ok[t] and y[t] - y[s] >= th:
                T[m] = t; S[m] = s; m += 1; done = True
        else:
            s = -1; done = False
    return T[:m], S[:m]


@njit(cache=False)
def round_trip(c, t_idx, s_idx, ends_of, horizon):
    out = np.full(len(t_idx), np.nan)
    for k in range(len(t_idx)):
        t = t_idx[k]; s = s_idx[k]
        if t + horizon >= ends_of[t]:
            continue
        r = 0.0
        for q in range(t + 1, t + horizon + 1):
            if c[q] <= c[s]:
                r = 1.0; break
        out[k] = r
    return out


t1, s1 = episodes(np.nan_to_num(v, nan=-1.0), yy, Bk.ok, pos_in, np.log(1.3))
days = t1 - s1 + 1; fast, slow = days <= 10, days >= 17

# ── V2 post-peak on Edge fires ────────────────────────────────────────────────────────────────────────────
S = pd.DataFrame({"tk": tk, "c": c, "h": Bk.h, "l": Bk.l})
g = S.groupby("tk", sort=False)
pc = g.c.shift(1).to_numpy()
S["tr"] = np.nanmax(np.vstack([Bk.h - Bk.l, np.abs(Bk.h - pc), np.abs(Bk.l - pc)]), axis=0)
atr = S.groupby("tk", sort=False).tr.transform(lambda s: s.ewm(alpha=1 / 14, adjust=False).mean()).to_numpy()
S["ext"] = (c - g.c.transform(lambda s: s.ewm(span=50, adjust=False).mean()).to_numpy()) / atr
mx_ext40 = S.groupby("tk", sort=False).ext.transform(lambda s: s.shift(1).rolling(40, min_periods=40).max()).to_numpy()
mx_hi40 = g.h.transform(lambda s: s.shift(1).rolling(40, min_periods=40).max()).to_numpy()
F = FC.edge_fires(); fi = Bk.index_of(F.ticker, F.d); fi = np.unique(fi[np.isfinite(fi)].astype(np.int64)); fi = fi[Bk.ok[fi]]
post = (mx_ext40[fi] >= 6) & (c[fi] <= 0.70 * mx_hi40[fi])

# ── V3 flat after a volume spike ──────────────────────────────────────────────────────────────────────────
import duckdb
from studio.paths import db_path; from studio.db import UNIVERSE_PRIORITY_SQL as U
a = duckdb.connect(db_path("studio_analytics.duckdb"), read_only=True)
VV = a.execute(f"""SELECT ticker, CAST(date AS VARCHAR)[:10] d, volume FROM bars WHERE universe<>'index' AND date >= DATE '2021-06-01'
    QUALIFY row_number() OVER (PARTITION BY ticker, date ORDER BY {U})=1 ORDER BY ticker, date""").fetchdf(); a.close()
assert len(VV) == n and (VV.ticker.to_numpy() == tk).all()
vol = VV.volume.to_numpy(float); dl = np.r_[np.nan, np.diff(y)]; dl[pos_in == 0] = np.nan
S["vr"] = vol * dl; S["va"] = vol * np.abs(dl)
num = S.groupby("tk", sort=False).vr.transform(lambda s: s.rolling(20, min_periods=20).sum()).to_numpy()
den = S.groupby("tk", sort=False).va.transform(lambda s: s.rolling(20, min_periods=20).sum()).to_numpy()
mf20 = np.where(den > 0, num / den, np.nan)
y20 = np.r_[np.full(20, np.nan), y[:-20]]; y20[pos_in < 20] = np.nan
p20 = np.abs(y - y20) / Bk.atrp
v3 = el[(mf20[el] >= 0.34973948091799056) & (p20[el] <= 1)]

census = {"window": WIN, "V1_runs": int(len(t1)), "V1_fast": int(fast.sum()), "V1_slow": int(slow.sum()),
          "V2_fires": int(len(fi)), "V2_flagged": int(post.sum()), "V3_bars": int(len(v3)), "eligible_rows": int(len(el))}
print(json.dumps(census))
if CENSUS:
    raise SystemExit(0)

res = {"seal": SEAL, "selftest": SELFTEST, "census": census}
a1 = Bk.adj(t1); d1 = D[t1]
res["V1"] = dict(diff_ci=FC.ci_diff(rng, a1[fast], d1[fast], a1[slow], d1[slow], LVL),
                 fast=FC.ci_mean(rng, a1[fast], d1[fast]), slow=FC.ci_mean(rng, a1[slow], d1[slow]))
rt = round_trip(c, t1, s1, Bk.ends_of, 120)
res["V1"]["round_trip_fast_slow"] = [float(np.nanmean(rt[fast])), float(np.nanmean(rt[slow]))]
af = Bk.adj(fi); dfi = D[fi]
res["V2"] = dict(diff_ci=FC.ci_diff(rng, af[post], dfi[post], af[~post], dfi[~post], LVL), n_flagged=int(post.sum()))
a3 = Bk.adj(v3)
res["V3"] = dict(mean_ci=FC.ci_mean(rng, a3, D[v3], LVL), n=int(len(v3)))
for k_ in ("V1", "V2"):
    res[k_]["PASS"] = bool(res[k_]["diff_ci"][2] < 0)
res["V3"]["PASS"] = bool(res["V3"]["mean_ci"][2] < 0)
json.dump(res, open(f"{H}/{'SELFTEST' if SELFTEST else 'RESULT'}.json", "w"), indent=1, default=str)
print(json.dumps(res, indent=1, default=str))
