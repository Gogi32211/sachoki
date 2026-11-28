"""MTF_NEST_ACC_DESC — descriptive (not sealed). User 2026-11-28: the 1W/2W Z→T turn should work better when the 1D chart is in
accumulation. Definitions fixed before outcomes (the same as the AMD check):
  ACC1D(t) = 25-bar range high/low − 1 <= 0.35 AND >= 2 days in t−24..t with a Z-absorption code {Z1,Z1G,Z2,Z2G,Z5,Z10,Z11}
             whose low <= 1.06 × the 25-bar low (daily codes: hist DB 2004-21 by series, app DB 2022+ by symbol)
  E0 = 1W bar is T and the previous 1W bar is Z ; E1 = E0 and the 2W bar ending the same day is T
Stamp = the week's last trading day, entry next open; liquid-500 at the stamp. Outcomes: M20 / M60 (minus the same-day
liquid-500 mean), Book60 A2 (date × price band × ATR-quintile cell excess), BIG = +40 % max high within 63 bars, BIGx = BIG minus
the same-day liquid-500 rate. Contrast that answers the question: E1∧ACC vs ACC alone, and E1∧ACC vs E1∧¬ACC."""
import os, sys, json, time
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H); ROOT = os.path.dirname(RO)
sys.path.insert(0, f"{RO}/protocol_v2"); sys.path.insert(0, f"{RO}/hist_1d_v1")
import numpy as np, pandas as pd, duckdb
import logging; logging.disable(logging.WARNING)
from book2 import Book21
t0 = time.time(); log = lambda *a: print(f"[{time.time()-t0:5.0f}s]", *a, flush=True)
bk = Book21(first="2004-01-02", last="2026-10-28"); n = bk.n; D = bk.D; tk = bk.tk; Bf = bk.B
o, h, l, c = (x.astype(float) for x in (bk.o, bk.h, bk.l, bk.c))
ent = o[np.minimum(np.arange(n) + 1, n - 1)]
def hz(k):
    i = np.arange(n); j = i + k; g = j < bk.ends_of; x = np.full(n, np.nan); x[g] = (c[j[g]] / ent[g] - 1) * 100; return x
H20, H60 = hz(20), hz(60)
mh = pd.Series(h)[::-1].groupby(tk[::-1]).rolling(63, min_periods=63).max().reset_index(level=0, drop=True).sort_index().to_numpy()
mh = np.r_[mh[1:], np.nan]; mh[np.r_[tk[1:] != tk[:-1], True]] = np.nan
BIG = np.where(np.isfinite(mh), (mh / ent - 1 >= 0.40).astype(float), np.nan)
dv = c * Bf.avg_vol_20d.to_numpy(float)
L500 = bk.ok & (pd.Series(dv).where(bk.ok).groupby(D).rank(ascending=False, method="first").to_numpy() <= 500)
def dm(y):
    k = L500 & np.isfinite(y); s = pd.Series(y[k]).groupby(D[k]).mean(); return y - s.reindex(D).to_numpy()
M20, M60, BIGx = dm(H20), dm(H60), dm(BIG)
# ── daily Z-absorption ──
ZA = "('Z1','Z1G','Z2','Z2G','Z5','Z10','Z11')"
con = duckdb.connect(); con.execute("SET memory_limit='4GB'")
za = np.zeros(n, bool)
con.execute("ATTACH '/Volumes/QUANT_RESEARCH/source_data/hist_1d/studio_analytics_hist.duckdb' AS hh (READ_ONLY)")
Z = con.execute(f"select ticker, cast(date as varchar) d from hh.bars where z_sig in {ZA} and date >= '2003-11-01'").fetchdf()
r = bk.rows_of("series", Z.ticker.to_numpy(), Z.d.to_numpy()); log("hist Z rows", len(Z), "matched", round((r >= 0).mean(), 4)); za[r[r >= 0]] = True
sys.path.insert(0, f"{ROOT}/backend"); import studio.paths as P
con.execute(f"ATTACH '{P.ANALYTICS_DB}' AS ap (READ_ONLY)")
Z = con.execute(f"select distinct ticker, cast(date as varchar) d from ap.bars where z_sig in {ZA} and date >= '2021-12-01'").fetchdf()
r = bk.rows_of("sym", Z.ticker.to_numpy(), Z.d.to_numpy()); log("prod Z rows", len(Z), "matched", round((r >= 0).mean(), 4))
za[r[(r >= 0)] [D[r[r >= 0]] >= "2022-01-01"]] = True
# ── ACC1D ──
g = pd.Series(tk)
hi25 = pd.Series(h).groupby(tk).rolling(25, min_periods=25).max().reset_index(level=0, drop=True).sort_index().to_numpy()
lo25 = pd.Series(l).groupby(tk).rolling(25, min_periods=25).min().reset_index(level=0, drop=True).sort_index().to_numpy()
cnt = np.zeros(n, np.int16); idx = np.arange(n)
for k in range(25):
    j = idx - k; ok = (j >= 0); ok[ok] &= tk[j[ok]] == tk[ok]
    jj = np.where(ok, j, 0)
    cnt += (ok & za[jj] & (l[jj] <= 1.06 * lo25)).astype(np.int16)
ACC = (hi25 / lo25 - 1 <= 0.35) & (cnt >= 2)
ACC2 = (hi25 / lo25 - 1 <= 0.20) & (cnt >= 3)   # post-hoc sensitivity (added after the first run: ACC covered 77 % of rows)
log("ACC share of L500 rows", round(float(ACC[L500].mean()), 3), "ACC2", round(float(ACC2[L500].mean()), 3))
# ── weekly codes ──
CW = pd.read_parquet(f"{H}/codes_W.parquet")
for x in ("t_sig", "z_sig"): CW[x] = CW[x].fillna("")
W1 = CW[CW.tf == "1W"].sort_values(["chain", "last"]).copy(); W2 = CW[CW.tf == "2W"]
W1["T"] = W1.t_sig != ""; W1["pZ"] = W1.groupby("chain").z_sig.shift(1).fillna("") != ""
W1 = W1.merge(W2[["chain", "last", "t_sig"]].rename(columns={"t_sig": "t2"}), on=["chain", "last"], how="left")
W1["E0"] = W1["T"] & W1.pZ; W1["E1"] = W1.E0 & (W1.t2.fillna("") != "")
W1["row"] = bk.rows_of("ticker", W1.chain.to_numpy(), W1["last"].to_numpy())
W1 = W1[W1.row >= 0]; R = W1.row.to_numpy(); log("weekly rows", len(W1), "E0", int(W1.E0.sum()), "E1", int(W1.E1.sum()))
yr = D.astype("U4").astype(int)
def stats(rows):
    rows = rows[L500[rows] & np.isfinite(M20[rows])]
    out = {"n": int(len(rows))}
    for w, (a, b) in {"04-21": (2004, 2021), "22-26": (2022, 2026)}.items():
        r = rows[(yr[rows] >= a) & (yr[rows] <= b)]
        if len(r) < 30: out[w] = None; continue
        d = pd.Series(M20[r]).groupby(D[r]).mean(); yy = pd.Series(M20[r]).groupby(yr[r]).mean()
        rng = np.random.default_rng(20261124); bs = [rng.choice(d.values, len(d)).mean() for _ in range(500)]
        pb = np.where(c[r] < 21, "<21", np.where(c[r] < 89, "21-89", ">=89"))
        out[w] = {"n": int(len(r)), "days": int(len(d)), "tk": int(len(np.unique(tk[r]))), "M20": round(float(M20[r].mean()), 2),
                  "M20_dm": round(float(d.mean()), 2), "ci": [round(float(np.percentile(bs, 2.5)), 2), round(float(np.percentile(bs, 97.5)), 2)],
                  "M60": round(float(np.nanmean(M60[r])), 2), "A2": round(float(np.nanmean(bk.A2[r])), 2),
                  "BIG%": round(float(np.nanmean(BIG[r]) * 100), 1), "BIGx": round(float(np.nanmean(BIGx[r]) * 100), 2),
                  "yrs+": f"{int((yy > 0).sum())}/{len(yy)}",
                  "bands": {k: round(float(M20[r][pb == k].mean()), 2) if (pb == k).sum() >= 30 else None for k in ("<21", "21-89", ">=89")}}
    return out
acc = ACC[R]; acc2 = ACC2[R]
arms = {"all weeks": np.ones(len(W1), bool), "ACC (any week)": acc, "E0 1W Z→T": W1.E0.to_numpy(), "E0∧ACC": W1.E0.to_numpy() & acc,
        "E0∧¬ACC": W1.E0.to_numpy() & ~acc, "E1 1W Z→T ∧ 2W T": W1.E1.to_numpy(), "E1∧ACC": W1.E1.to_numpy() & acc,
        "E1∧¬ACC": W1.E1.to_numpy() & ~acc, "ACC∧¬E0": acc & ~W1.E0.to_numpy(),
        "ACC2 tight (any week)": acc2, "E1∧ACC2": W1.E1.to_numpy() & acc2, "E0∧ACC2": W1.E0.to_numpy() & acc2, "ACC2∧¬E0": acc2 & ~W1.E0.to_numpy()}
res = {k: stats(R[m]) for k, m in arms.items()}
json.dump(res, open(f"{H}/RESULT.json", "w"), indent=1, ensure_ascii=False)
for k, s in res.items():
    for w in ("04-21", "22-26"):
        x = s.get(w)
        if x: print(f"{k:20s} {w} n={x['n']:7d} d={x['days']:5d} tk={x['tk']:5d} | M20 {x['M20']:+.2f} dm {x['M20_dm']:+.2f} {x['ci']} | M60 {x['M60']:+.2f} A2 {x['A2']:+.2f} | BIG {x['BIG%']:4.1f}% x {x['BIGx']:+.2f} | yrs {x['yrs+']} | {x['bands']}")
log("end")
