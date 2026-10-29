"""V15_TURN20_V1 — the sealed run (SPEC.md). Turn identification only (3-3 pivot either side); no returns.
Step 1 (DuckDB): per-session norms crel / oq / mq from v15_all (rolling over the symbol's previous sessions) → colour flags.
Step 2: join to liquid frame bars, shape cells per window, raw and in-cell (O/E) lifts."""
import os, json, time
import numpy as np, pandas as pd, duckdb
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H)
SRC = f"{RO}/v15_du_v1/data/v15_all.parquet"; F26 = "/Volumes/QUANT_RESEARCH/source_data/hist_1d/bars_hist_2026.parquet"
WINS = {"MINE": ("2004-01-02", "2012-12-31"), "VERIFY": ("2013-01-02", "2021-12-31"), "HOLDOUT": ("2022-01-03", "2026-10-28")}
t0 = time.time(); log = lambda *a: print(f"[{time.time()-t0:5.0f}s]", *a, flush=True)

# ---- step 1: norms (previous sessions of the same symbol)
NP = f"{H}/data/v15_norms.parquet"
if not os.path.exists(NP):
    c = duckdb.connect(); c.execute("SET memory_limit='8GB'"); c.execute("SET threads=6")
    c.execute(f"""COPY (
      WITH v AS (SELECT sym, d, round(o, 1) o, round(c, 1) c, round(m, 1) m FROM '{SRC}')
      SELECT sym, d, o, c, m,
        CASE WHEN count(c) OVER w60 >= 40 THEN c / nullif(median(c) OVER w60, 0) END crel,
        CASE WHEN count(o) OVER w120 >= 60 THEN quantile_cont(o, 0.70) OVER w120 END oq,
        CASE WHEN count(m) OVER w120 >= 60 THEN quantile_cont(m, 0.70) OVER w120 END mq
      FROM v
      WINDOW w60 AS (PARTITION BY sym ORDER BY d ROWS BETWEEN 60 PRECEDING AND 1 PRECEDING),
             w120 AS (PARTITION BY sym ORDER BY d ROWS BETWEEN 120 PRECEDING AND 1 PRECEDING)
    ) TO '{NP}' (FORMAT parquet)""")
    log("norms written")
V = pd.read_parquet(NP)
log("sessions", len(V))

# ---- step 2: frame bars + turn label
B = pd.read_parquet(F26, columns=["ticker", "sym", "d", "open", "high", "low", "close", "volume", "atr_14", "avg_vol_20d"])
n = len(B); tk = B.ticker.to_numpy(); D = B.d.to_numpy()
o, h, l, c = (B[x].to_numpy(float) for x in ("open", "high", "low", "close"))
lo3 = np.ones(n, bool); hi3 = np.ones(n, bool); full = np.ones(n, bool)
for k in (1, 2, 3):
    sp = np.r_[np.full(k, False), tk[k:] == tk[:-k]]; sn = np.r_[tk[:-k] == tk[k:], np.full(k, False)]; full &= sp & sn
    lp = np.r_[np.full(k, np.inf), l[:-k]]; ln = np.r_[l[k:], np.full(k, np.inf)]; hp = np.r_[np.full(k, -np.inf), h[:-k]]; hn = np.r_[h[k:], np.full(k, -np.inf)]
    lo3 &= (l < lp) & (l < ln); hi3 &= (h > hp) & (h > hn)
lo3 &= full; hi3 &= full; turn = lo3 | hi3
same_prev = np.r_[False, tk[1:] == tk[:-1]]
pc = np.where(same_prev, np.r_[np.nan, c[:-1]], np.nan); patr = np.where(same_prev, np.r_[np.nan, B.atr_14.to_numpy(float)[:-1]], np.nan)
pav = np.where(same_prev, np.r_[np.nan, B.avg_vol_20d.to_numpy(float)[:-1]], np.nan)
liq = (c >= 8) & (c * B.avg_vol_20d.to_numpy(float) >= 3e6)
clv = np.where(h > l, (c - l) / np.where(h > l, h - l, 1), 0.5); rng_ = (h - l) / patr; gap = o / pc - 1; vr = B.volume.to_numpy(float) / pav
# location (stricter, descriptive): position in the 20-bar range and new 10-bar low / high
g = B.groupby("ticker", sort=False)
h20 = g.high.transform(lambda s: s.rolling(20, min_periods=20).max()).to_numpy(); l20 = g.low.transform(lambda s: s.rolling(20, min_periods=20).min()).to_numpy()
h10p = g.high.transform(lambda s: s.shift(1).rolling(10, min_periods=10).max()).to_numpy(); l10p = g.low.transform(lambda s: s.shift(1).rolling(10, min_periods=10).min()).to_numpy()
pos20 = np.where(h20 > l20, (c - l20) / np.where(h20 > l20, h20 - l20, 1), 0.5); nl = np.where(l < l10p, 1, np.where(h > h10p, 2, 0))
# 15m join on (sym, d)
J = pd.DataFrame({"sym": B.sym.to_numpy(), "d": D, "i": np.arange(n)}).merge(V, on=["sym", "d"], how="inner")
del V, B
idx = J.i.to_numpy(); O_ = np.full(n, np.nan); C_ = O_.copy(); M_ = O_.copy(); CR = O_.copy(); OQ = O_.copy(); MQ = O_.copy()
for arr, col in ((O_, "o"), (C_, "c"), (M_, "m"), (CR, "crel"), (OQ, "oq"), (MQ, "mq")): arr[idx] = J[col].to_numpy(float)
del J
base = liq & full & np.isfinite(C_) & np.isfinite(O_) & np.isfinite(M_) & np.isfinite(clv) & np.isfinite(rng_) & np.isfinite(gap) & np.isfinite(vr)
log("frame", n, "base bars", int(base.sum()))
dl = np.round(M_ - C_, 1); dlo = np.round(O_ - M_, 1); du = np.round(C_ - O_, 1)
light = np.where(np.isfinite(CR), CR < 0.8, C_ < 4.0)
gold = (np.abs(dl) <= 0.8) & (np.abs(dlo) <= 0.8)
FL = {"🟦 blue": (O_ >= 4.5) & (M_ >= 3) & light,
      "🩵 rel-blue": np.isfinite(OQ) & np.isfinite(MQ) & np.isfinite(CR) & (O_ >= OQ) & (M_ >= MQ) & (CR < 0.8),
      "🟪 purple": (dl >= 0) & ~gold & np.isfinite(CR) & (CR < 0.8),
      "🟨 gold": gold}
WM = base & (D >= WINS["MINE"][0]) & (D <= WINS["MINE"][1])
for nm, x in (("O", O_), ("M", M_), ("C", C_), ("Δ=M−C", dl), ("ΔO=O−M", dlo), ("Δu=C−O", du)):
    p10, p90 = np.quantile(x[WM], [0.1, 0.9])
    FL[f"{nm} ≥p90 ({p90:.1f})"] = x >= p90; FL[f"{nm} ≤p10 ({p10:.1f})"] = x <= p10

# shape cells per window
def qcell(x, m, k=5): return np.searchsorted(np.quantile(x[m], np.arange(1, k) / k), x)
Y = D.astype("U4"); res = {"spec": "SPEC.md (V15_TURN20_V1)", "base_turn_share": {}, "tests": {}}
CELL, CELL2 = np.full(n, -1), np.full(n, -1)
for w, (a, b) in WINS.items():
    m = base & (D >= a) & (D <= b)
    gc = np.select([gap < -0.005, gap <= 0.005], [0, 1], 2)
    cc = ((qcell(clv, m) * 5 + qcell(rng_, m)) * 5 + qcell(vr, m)) * 3 + gc
    CELL[m] = cc[m]; CELL2[m] = (cc * 5 + qcell(pos20, m)) [m] * 3 + nl[m]
    res["base_turn_share"][w] = {"all": round(float(turn[m].mean()), 4), "low": round(float(lo3[m].mean()), 4), "high": round(float(hi3[m].mean()), 4), "bars": int(m.sum())}


def oe(flag, lab, m, cell):
    """observed / expected turns among flagged bars in mask m, expected from cell rates over all bars in m."""
    rate = pd.Series(lab[m]).groupby(cell[m]).mean()
    f = m & flag; e = rate.reindex(cell[f]).to_numpy()
    return float(lab[f].sum() / max(np.nansum(e), 1e-9)), f


rng = np.random.default_rng(20261029)
for nm, flag in FL.items():
    rec = {}
    for w, (a, b) in WINS.items():
        m = base & (D >= a) & (D <= b)
        r_all, f = oe(flag, turn, m, CELL); r_loc, _ = oe(flag, turn, m, CELL2)
        r_lo, _ = oe(flag, lo3, m, CELL); r_hi, _ = oe(flag, hi3, m, CELL)
        raw = float(turn[f].mean() / turn[m].mean())
        rec[w] = {"share_of_days": round(float(f.sum() / m.sum()), 4), "n": int(f.sum()), "turn_share": round(float(turn[f].mean()), 4),
                  "raw_lift": round(raw, 3), "in_cell_lift": round(r_all, 3), "in_cell_low": round(r_lo, 3), "in_cell_high": round(r_hi, 3),
                  "in_cell_plus_location": round(r_loc, 3)}
    # yearly in-cell lift 2004-2021 (cell rates of the year's own window) + day-bootstrap CI on MINE ∪ VERIFY
    yl = {}
    for y in range(2004, 2022):
        m = base & (Y == str(y));
        if m.sum() == 0: continue
        f = m & flag
        rate = pd.Series(turn[m]).groupby(CELL[m]).mean(); e = rate.reindex(CELL[f]).to_numpy()
        yl[str(y)] = round(float(turn[f].sum() / max(np.nansum(e), 1e-9)), 3)
    mv = base & (D >= WINS["MINE"][0]) & (D <= WINS["VERIFY"][1]); f = mv & flag
    rate_m = {w: pd.Series(turn[base & (D >= a) & (D <= b)]).groupby(CELL[base & (D >= a) & (D <= b)]).mean() for w, (a, b) in WINS.items() if w != "HOLDOUT"}
    e = np.where(D[f] <= WINS["MINE"][1], rate_m["MINE"].reindex(CELL[f]).to_numpy(), rate_m["VERIFY"].reindex(CELL[f]).to_numpy())
    days, ix = np.unique(D[f], return_inverse=True); so = np.bincount(ix, turn[f].astype(float)); se = np.bincount(ix, np.nan_to_num(e))
    bs = [so[s].sum() / se[s].sum() for s in (rng.integers(0, len(days), len(days)) for _ in range(1000))]
    yrs_up = sum(v > 1 for v in yl.values())
    ok = rec["MINE"]["in_cell_lift"] >= 1.10 and rec["VERIFY"]["in_cell_lift"] >= 1.10 and yrs_up >= 14
    rec.update({"yearly_in_cell": yl, "years_above_1": f"{yrs_up}/{len(yl)}", "MV_in_cell_CI95": [round(float(np.percentile(bs, 2.5)), 3), round(float(np.percentile(bs, 97.5)), 3)],
                "verdict": "PASS" if ok else "FAIL"})
    res["tests"][nm] = rec
    log(nm, rec["verdict"], "raw M/V", rec["MINE"]["raw_lift"], rec["VERIFY"]["raw_lift"], "in-cell M/V", rec["MINE"]["in_cell_lift"], rec["VERIFY"]["in_cell_lift"],
        "+loc", rec["VERIFY"]["in_cell_plus_location"], "H", rec["HOLDOUT"]["in_cell_lift"], "yrs", rec["years_above_1"], "days%", rec["VERIFY"]["share_of_days"])
json.dump(res, open(f"{H}/RESULT.json", "w"), indent=1, ensure_ascii=False); log("written RESULT.json")
