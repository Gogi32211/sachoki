"""CHECK_RS — descriptive follow-up to the Z2G auto run: does ↑ add beyond RS / Edge families? usage: check_rs.py Z2G"""
import os, sys, json
import numpy as np, pandas as pd
from numba import njit
CODE = sys.argv[1]; ROOT = "/Users/sachoki/Desktop/sachoki-desktop"; H = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, f"{ROOT}/backend")
from analytics import paths
from analytics.engine import Store
st = Store.get(); N = st.N; tid = np.asarray(st.tid); day = np.asarray(st.day).astype(np.int64); nd = len(st.days); yr = st.year[day]
elig = pd.read_parquet(paths.OUTCOMES, columns=["eligible"]).eligible.to_numpy(bool)
Bx = pd.read_parquet(paths.BARS, columns=["sym", "d", "open", "close", "avg_vol_20d"]); o, c, av = (Bx[k].to_numpy(float) for k in ("open", "close", "avg_vol_20d"))
key = pd.DataFrame({"sym": Bx.sym.astype(str).to_numpy(), "d": Bx.d.astype(str).str[:10].to_numpy(), "i": np.arange(N)}); del Bx
zz = pd.read_parquet("/Volumes/QUANT_RESEARCH/source_data/research_features/zone_pcross/daily.parquet", columns=["sym", "d", "tz"])
zz = zz[zz.tz.astype(str) == CODE]; zz["sym"] = zz.sym.astype(str); zz["d"] = zz.d.astype(str).str[:10]
EVM = np.zeros(N, bool); EVM[key.merge(zz[["sym", "d"]], on=["sym", "d"]).i.to_numpy()] = True; del key, zz
@njit(cache=False)
def fwd(o, c, tid, h):
    out = np.full(len(c), np.nan)
    for i in range(len(c) - h):
        if tid[i + h] == tid[i] and o[i + 1] > 0: out[i] = (c[i + h] / o[i + 1] - 1) * 100
    return out
r20 = fwd(o, c, tid, 20); U = elig & np.isfinite(r20)
n_ = np.bincount(day[U], minlength=nd); s_ = np.bincount(day[U], r20[U], minlength=nd); EX = r20 - np.divide(s_, n_, out=np.full(nd, np.nan), where=n_ > 0)[day]
rk = pd.Series(c * av).where(U).groupby(day).rank(ascending=False, method="first").to_numpy(); LIQ = U & (rk <= 500)
atrq = np.asarray(st.dense_arr("C:atrq")).astype(int); band = np.asarray(st.dense_arr("C:band")).astype(int)
ev = np.flatnonzero(EVM & U & (atrq >= 0) & (band >= 0)); E = len(ev)
er = np.where(yr[ev] <= 2012, 0, np.where(yr[ev] <= 2021, 1, 2)); x = EX[ev]; raw = r20[ev]
cell = er * 100 + band[ev] * 10 + atrq[ev]
cm = pd.Series(x).groupby(cell).transform("mean").to_numpy(); res_ = x - cm          # matched residual
rng = np.random.default_rng(20261202); res_s = res_.copy()
for cc in np.unique(cell):
    m = np.flatnonzero(cell == cc); res_s[m] = rng.permutation(res_s[m])
liq = LIQ[ev]; yrs = yr[ev]; dd = day[ev]
print(f"{CODE}: {E} bars · era n", [int((er == e).sum()) for e in range(3)], flush=True)
# ---- CHECK_RS (2026-12-02, descriptive, after the Z2G auto run): is the Z2G ↑ just RS / Edge re-expressed?
import re, tz_arrows
TAG = sys.argv[2] if len(sys.argv) > 2 else "auto"
R = json.load(open(f"{H}/RESULT_{CODE}_{TAG}.json")); fams = []
for f in R["families"]:
    fams.append({"sign": f["sign"], "lead": f["lead"], "members": [list(re.match(r"^(.*) \[(t|t-5\.\.t)\]$", m).groups()) for m in f["members"]]})
def arrows(F):
    tz_arrows.RULES = {"codes": {CODE: {"show": ["up", "dn"], "families": F}}}
    A = tz_arrows.compute(st, paths, None); s = np.full(N, -99, np.int16); s[A.row.to_numpy()] = A.score.to_numpy(); return s[ev]
isRS = lambda f: any(("🏆" in m) or m.startswith("C:rs") for m, w in f["members"])
isEDGE = lambda f: any(m.startswith(("EDGE:", "v4:uf_edge", "TOP·")) for m, w in f["members"])
sc = arrows(fams); sc_nors = arrows([f for f in fams if not isRS(f)]); sc_none = arrows([f for f in fams if not isRS(f) and not isEDGE(f)])
print("families: all", len(fams), "· RS", sum(map(isRS, fams)), "· EDGE/TOP (non-RS)", sum(isEDGE(f) and not isRS(f) for f in fams), flush=True)
rs = (np.asarray(st.dense_arr("C:rs"))[ev] == 1)
def cmp(tag, a, b, m):
    a = a & m; b = b & m
    if a.sum() < 50 or b.sum() < 50: return f"{tag}: n<50"
    return (f"{tag}: Δ {res_[a].mean() - res_[b].mean():+.2f} med {np.median(res_[a]) - np.median(res_[b]):+.2f} "
            f"n {int(a.sum())}/{int(b.sum())} · liquid {(res_[a & liq].mean() - res_[b & liq].mean()) if (a & liq).sum() > 30 else float('nan'):+.2f}")
OUT = {}
for e, nm in ((0, "2004-12"), (1, "2013-21"), (2, "2022-26")):
    E_ = er == e; up = sc >= 2; no = (sc > -2) & (sc < 2)
    print(f"\n== {nm}  RS share: ↑ {rs[E_ & up].mean():.0%} · none {rs[E_ & no].mean():.0%}")
    print("  ", cmp("all  ↑ vs none          ", up, no, E_))
    print("  ", cmp("RS=1 ↑ vs none          ", up, no, E_ & rs))
    print("  ", cmp("RS=0 ↑ vs none          ", up, no, E_ & ~rs))
    u2 = sc_nors >= 2; n2 = (sc_nors > -2) & (sc_nors < 2)
    print("  ", cmp("no-RS-families ↑ vs none", u2, n2, E_))
    print("  ", cmp("  … inside RS=1         ", u2, n2, E_ & rs))
    u3 = sc_none >= 2; n3 = (sc_none > -2) & (sc_none < 2)
    print("  ", cmp("no RS, no EDGE ↑ vs none", u3, n3, E_), f"· share ↑ {u3[E_].mean():.0%}")
    print("  ", cmp("RS=1 alone vs RS=0      ", rs, ~rs, E_))
