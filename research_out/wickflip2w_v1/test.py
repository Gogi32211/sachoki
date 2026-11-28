"""WICKFLIP2W_V1 — sealed test. usage (repo root):
    nice -n 10 backend/.venv/bin/python research_out/wickflip2w_v1/test.py <seal16> > research_out/wickflip2w_v1/test.out 2>&1"""
import hashlib, json, os, sys, time
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H); ROOT = os.path.dirname(RO)
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]
assert len(sys.argv) > 1 and SEAL == sys.argv[1], f"seal mismatch: spec hashes to {SEAL}"
sys.path.insert(0, f"{RO}/protocol_v2"); sys.path.insert(0, f"{RO}/hist_1d_v1"); sys.path.insert(0, f"{ROOT}/backend")
import numpy as np, pandas as pd, duckdb
import logging; logging.disable(logging.WARNING)
from book2 import Book21, verdict_v3, block_bound, day_bound
SPEC = json.load(open(f"{H}/spec.json")); WIN = {k: v for k, v in SPEC["windows"].items() if k != "purge"}
ALPHA = SPEC["tests"]["alpha"]; FT = SPEC["first_test_threshold"]
t0 = time.time(); log = lambda *a: print(f"[{time.time()-t0:5.0f}s]", *a, flush=True)
bk = Book21(first="2004-01-02", last=WIN["HOLDOUT"][1]); n = bk.n; D = bk.D; tk = bk.tk; Bf = bk.B
o, h, l, c = (x.astype(float) for x in (bk.o, bk.h, bk.l, bk.c))
ent = o[np.minimum(np.arange(n) + 1, n - 1)]
i_ = np.arange(n); j_ = i_ + 20; g_ = j_ < bk.ends_of
H20 = np.full(n, np.nan); H20[g_] = (c[j_[g_]] / ent[g_] - 1) * 100; H20[~bk.ok] = np.nan
dv = c * Bf.avg_vol_20d.to_numpy(float)
L500 = bk.ok & (pd.Series(dv).where(bk.ok).groupby(D).rank(ascending=False, method="first").to_numpy() <= 500)
import studio.paths as P
SP = set(duckdb.connect(P.ANALYTICS_DB, read_only=True).execute("select distinct ticker from bars where universe='sp500' and date >= '2026-11-01'").fetchdf().ticker)
inSP = pd.Series(Bf.sym.to_numpy()).isin(SP).to_numpy()
TEST = bk.ok & ~L500 & ~inSP & np.isfinite(H20)
log("TEST rows", int(TEST.sum()), "tickers", len(np.unique(tk[TEST])), "| SP symbols", len(SP))
# ── daily Z-absorption → ACC2 (and loose ACC, descriptive) ──
ZA = "('Z1','Z1G','Z2','Z2G','Z5','Z10','Z11')"
con = duckdb.connect(); con.execute("SET memory_limit='4GB'")
za = np.zeros(n, bool)
con.execute("ATTACH '/Volumes/QUANT_RESEARCH/source_data/hist_1d/studio_analytics_hist.duckdb' AS hh (READ_ONLY)")
Z = con.execute(f"select ticker, cast(date as varchar) d from hh.bars where z_sig in {ZA} and date >= '2003-11-01'").fetchdf()
r = bk.rows_of("series", Z.ticker.to_numpy(), Z.d.to_numpy()); za[r[r >= 0]] = True; log("hist Z matched", round(float((r >= 0).mean()), 4))
con.execute(f"ATTACH '{P.ANALYTICS_DB}' AS ap (READ_ONLY)")
Z = con.execute(f"select distinct ticker, cast(date as varchar) d from ap.bars where z_sig in {ZA} and date >= '2021-12-01'").fetchdf()
r = bk.rows_of("sym", Z.ticker.to_numpy(), Z.d.to_numpy()); rr = r[r >= 0]; za[rr[D[rr] >= "2022-01-01"]] = True; log("prod Z matched", round(float((r >= 0).mean()), 4))
hi25 = pd.Series(h).groupby(tk).rolling(25, min_periods=25).max().reset_index(level=0, drop=True).sort_index().to_numpy()
lo25 = pd.Series(l).groupby(tk).rolling(25, min_periods=25).min().reset_index(level=0, drop=True).sort_index().to_numpy()
cnt = np.zeros(n, np.int16); idx = np.arange(n)
for k in range(25):
    j = idx - k; ok = (j >= 0); ok[ok] &= tk[j[ok]] == tk[ok]; jj = np.where(ok, j, 0)
    cnt += (ok & za[jj] & (l[jj] <= 1.06 * lo25)).astype(np.int16)
ACC2 = (hi25 / lo25 - 1 <= 0.20) & (cnt >= 3); ACC = (hi25 / lo25 - 1 <= 0.35) & (cnt >= 2)
log("ACC2 share of TEST", round(float(ACC2[TEST].mean()), 3))
# ── wick events on 2W (and 1W / 1M descriptive) ──
dayN = D.astype("datetime64[D]").astype(np.int64); wk = (dayN + 3) // 7; dt = pd.to_datetime(D); ym = (dt.year * 12 + dt.month).to_numpy()
def events(key):
    nb = np.r_[True, (tk[1:] != tk[:-1]) | (key[1:] != key[:-1])]; g = np.cumsum(nb) - 1
    G = pd.DataFrame({"g": g, "tk": tk, "o": o, "h": h, "l": l, "c": c, "row": np.arange(n)})
    Wb = G.groupby("g").agg(tk=("tk", "first"), o=("o", "first"), h=("h", "max"), l=("l", "min"), c=("c", "last"), row=("row", "last"))
    rng_ = (Wb.h - Wb.l).where(Wb.h > Wb.l)
    up = (Wb.h - np.maximum(Wb.o, Wb.c)) / rng_; dn = (np.minimum(Wb.o, Wb.c) - Wb.l) / rng_
    pc = Wb.groupby("tk").c.shift(1)
    tr = np.maximum(Wb.h - Wb.l, np.maximum((Wb.h - pc).abs(), (Wb.l - pc).abs()))
    atr = tr.groupby(Wb.tk).transform(lambda s: s.ewm(alpha=1 / 14, adjust=False, min_periods=14).mean())
    U = ((up >= 0.30) & (up >= 1.5 * dn)).astype(float)
    run = U.groupby(Wb.tk).transform(lambda s: s.shift(1).rolling(4, min_periods=4).sum()) >= 3
    flip = (dn >= 0.35) & (up <= 0.10) & ((np.minimum(Wb.o, Wb.c) - Wb.l) >= 0.25 * atr)
    return Wb.row.to_numpy(), (run & flip).to_numpy(), (run & ~flip).to_numpy()
R2, E2, RN2 = events(wk // 2); log("2W bars", len(R2), "E", int(E2.sum()), "RUN∧¬FLIP", int(RN2.sum()))
# AMD sanity (should fire on 2026-03-23..04-02 2W bar if the anchor matches)
ia = R2[(tk[R2] == "AMD") & E2]; log("AMD 2W E dates (last 5)", sorted(D[ia].tolist())[-5:])
# ── arms on TEST rows ──
EVT = np.zeros(n, bool); EVT[R2[E2]] = True; RUNNF = np.zeros(n, bool); RUNNF[R2[RN2]] = True
arm1 = EVT & ACC2 & TEST; arm3 = RUNNF & TEST
def dm_excl(arm):
    base = TEST & ~arm; s = pd.Series(H20[base]).groupby(D[base]).mean(); return H20 - s.reindex(D).to_numpy()
M1 = dm_excl(arm1); M3 = dm_excl(arm3)
cb = TEST & ACC2 & ~EVT; s = pd.Series(H20[cb]).groupby(D[cb]).mean(); PC2 = H20 - s.reindex(D).to_numpy()
def wmask(w):
    m = np.zeros(n, bool); ix = np.flatnonzero(TEST); m[ix] = bk.in_window(ix, *WIN[w]); return m
WM = {w: wmask(w) for w in WIN}; HIST = WM["MINE"] | WM["VERIFY"]
yr = D.astype("U4").astype(int)
def desc(rows, x):
    rows = rows[np.isfinite(x[rows])]
    if len(rows) < 20: return {"n": int(len(rows))}
    pb = np.where(c[rows] < 21, "<21", np.where(c[rows] < 89, "21-89", ">=89"))
    top = pd.Series(x[rows], index=tk[rows]).groupby(level=0).sum().sort_values(ascending=False)
    return {"n": int(len(rows)), "days": int(len(np.unique(D[rows]))), "tickers": int(len(np.unique(tk[rows]))),
            "mean": round(float(x[rows].mean()), 3), "median": round(float(np.median(x[rows])), 3),
            "day_mean": round(float(pd.Series(x[rows]).groupby(D[rows]).mean().mean()), 3),
            "raw": round(float(H20[rows].mean()), 3), "raw_median": round(float(np.median(H20[rows])), 3), "up": round(float((H20[rows] > 0).mean() * 100), 1),
            "A2": round(float(np.nanmean(bk.A2[rows])), 3), "top20_out": round(float(x[rows][~np.isin(tk[rows], top.index[:20])].mean()), 3),
            "bands": {k: [round(float(x[rows][pb == k].mean()), 3), int((pb == k).sum())] for k in ("<21", "21-89", ">=89") if (pb == k).sum() >= 10}}
res = {"seal": SEAL, "tests": {}}
for hname, arm, x, side in (("H1", arm1, M1, 1), ("H2", arm1, PC2, 1), ("H3", arm3, M3, -1)):
    out = {w: desc(np.flatnonzero(arm & WM[w]), x) for w in WIN}
    mine = out["MINE"].get("mean"); stop = mine is None or side * mine < FT
    rows = np.flatnonzero(arm & HIST); rows = rows[np.isfinite(x[rows])]
    v = verdict_v3(H20[rows], x[rows], D[rows], tk[rows], ALPHA, side=side, a2=bk.A2[rows])
    ver = out["VERIFY"].get("mean")
    final = "STOP (first test)" if stop else (v["verdict"] if (ver is not None and side * ver > 0) or v["verdict"].startswith("NULL") else "NULL (VERIFY on the wrong side)")
    out.update({"first_test_STOP": bool(stop), "pooled": v, "VERDICT": final})
    res["tests"][hname] = out; log(hname, "MINE", mine, "VERIFY", ver, "pooled", v.get("mkt_mean"), "bb", v.get("block_bound"), "→", final)
# ── descriptive ──
D_ = {}
for tfn, key in (("1W", wk), ("1M", ym)):
    Rr, Ee, _ = events(key); ev = np.zeros(n, bool); ev[Rr[Ee]] = True; a = ev & ACC2 & TEST; M = dm_excl(a)
    D_[f"{tfn} E∧ACC2"] = {w: desc(np.flatnonzero(a & WM[w]), M) for w in ("MINE", "VERIFY", "HOLDOUT")}
a = EVT & ACC & TEST; M = dm_excl(a); D_["2W E∧ACC (loose)"] = {w: desc(np.flatnonzero(a & WM[w]), M) for w in ("MINE", "VERIFY", "HOLDOUT")}
a = EVT & TEST; M = dm_excl(a); D_["2W E (no ACC)"] = {w: desc(np.flatnonzero(a & WM[w]), M) for w in ("MINE", "VERIFY", "HOLDOUT")}
for k, v in D_.items(): log(k, {w: (x.get("n"), x.get("mean"), x.get("median")) for w, x in v.items()})
res["descriptive"] = D_
json.dump(res, open(f"{H}/RESULT.json", "w"), indent=1, ensure_ascii=False, default=str)
log("end")
