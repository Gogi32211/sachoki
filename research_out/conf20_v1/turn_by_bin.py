"""Descriptive (user 2026-10-30 "midi" after the offer): which 3-3 turn follows within 5 bars, by CONF20 decile (TRAIN cuts),
per era. No outcome claim, no ledger entry. Uses the cached feature files (data/feat_*.parquet) + the frozen model."""
import os, sys, json, glob
import numpy as np, pandas as pd
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H)
sys.path.insert(0, f"{RO}/protocol_v2")
from book2 import Book2                                                          # noqa: E402
sys.path.insert(0, "/Users/sachoki/Desktop/sachoki-desktop/backend")
import conf_score as cs                                                          # noqa: E402
F26 = "/Volumes/QUANT_RESEARCH/source_data/hist_1d/bars_hist_2026.parquet"
ERAS = {"2004-12": ("2004-01-02", "2012-12-31"), "2013-21": ("2013-01-02", "2021-12-31"), "2022-26": ("2022-01-03", "2026-10-28")}
bk = Book2(first="2004-01-02", last="2026-10-28", hist=F26)
n = bk.n; tk = bk.tk; D = bk.D; A2 = bk.A2; h, l = bk.h, bk.l
M = json.load(open(f"{H}/conf20_model.json"))["model"]
FEATS = sorted(set(cs.cells().a) | set(cs.cells().b)); col = {f: f"f{FEATS.index(f)}" for f in M["features"]}
SC = np.full(n, np.nan)
for f in sorted(glob.glob(f"{H}/data/feat_*.parquet")):
    x = pd.read_parquet(f, columns=["fi"] + list(col.values()))
    SC[x.fi.to_numpy()] = sum(b * x[col[ft]].to_numpy() for ft, b in zip(M["features"], M["betas"]))
# 3-3 pivots on the frame, LL/HL vs the previous low pivot, HH/LH vs the previous high pivot
lo3 = np.ones(n, bool); hi3 = np.ones(n, bool)
for k in (1, 2, 3):
    sp = np.r_[np.full(k, False), tk[k:] == tk[:-k]]; sn = np.r_[tk[:-k] == tk[k:], np.full(k, False)]
    lo3 &= sp & sn & (l < np.r_[np.full(k, np.inf), l[:-k]]) & (l < np.r_[l[k:], np.full(k, np.inf)])
    hi3 &= sp & sn & (h > np.r_[np.full(k, -np.inf), h[:-k]]) & (h > np.r_[h[k:], np.full(k, -np.inf)])
typ = np.zeros(n, np.int8)                                         # 1 LL 2 HL 3 HH 4 LH
for mask, lev, a, b_, cmp in ((lo3, l, 1, 2, np.less), (hi3, h, 3, 4, np.greater)):
    ix = np.flatnonzero(mask); prev = np.r_[np.nan, lev[ix][:-1]]; same = np.r_[False, tk[ix][1:] == tk[ix][:-1]]
    t_ = np.where(same & cmp(lev[ix], prev), a, np.where(same, b_, 0)); typ[ix] = t_
first = np.zeros(n, np.int8)
for k in range(5, 0, -1):
    v = np.zeros(n, np.int8); v[:-k] = typ[k:]; s = np.zeros(n, bool); s[:-k] = tk[:-k] == tk[k:]
    first = np.where(s & (v > 0), v, first)
ok = np.isfinite(SC) & bk.ok & np.isfinite(A2)
W = {e: ok & bk.in_window(np.arange(n), *r) for e, r in ERAS.items()}
cuts = np.percentile(SC[W["2004-12"]], np.arange(10, 100, 10)); BIN = np.searchsorted(cuts, SC, side="right")
NM = {1: "LL", 2: "HL", 3: "HH", 4: "LH"}
out = {"cuts_2004_12": [round(float(c), 3) for c in cuts], "eras": {}}
for e, m in W.items():
    base = {NM[t]: round(float((first[m] == t).mean() * 100), 1) for t in NM}; base["none"] = round(float((first[m] == 0).mean() * 100), 1)
    rows = {}
    for b in range(10):
        mb = m & (BIN == b)
        rows[b] = {"n": int(mb.sum()), **{NM[t]: round(float((first[mb] == t).mean() * 100), 1) for t in NM}, "none": round(float((first[mb] == 0).mean() * 100), 1),
                   "A2": round(float(A2[mb].mean()), 3)}
    out["eras"][e] = {"all": base, "bins": rows}
json.dump(out, open(f"{H}/TURN_BY_BIN.json", "w"), indent=1)
print("cuts", out["cuts_2004_12"])
for e, v in out["eras"].items():
    print("==", e, "all", v["all"])
    for b, r in v["bins"].items(): print(f"  D{b+1:<2} n {r['n']:>8}  LL {r['LL']:5}  HL {r['HL']:5}  HH {r['HH']:5}  LH {r['LH']:5}  none {r['none']:5}  A2 {r['A2']:+.3f}")
