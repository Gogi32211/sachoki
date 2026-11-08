"""V3 RE-READ (B) — today's custom sealed studies re-read under Protocol v3 with their saved, outcome-free feature files (descriptive;
the sealed v2 verdicts stay). Measure: lake R (raw %, h10 / h20 / Book60) and M = R − same-day mean of all eligible matured bars.
Contrasts (arm vs control) = arm M − same-month control M, like the original designs. Verdict v3: mean ≥ +0.19, block bound > 0
(stationary blocks, 20 d), ≥ 200 days, ≥ 100 tickers; eras reported."""
import os, sys, json, time
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H); ROOT = os.path.dirname(RO)
sys.path.insert(0, os.path.join(ROOT, "backend")); sys.path.insert(0, os.path.join(RO, "protocol_v2"))
import numpy as np, pandas as pd
from analytics.engine import Store
from analytics import paths
from book2 import verdict_v3

t0 = time.time(); log = lambda *a: print(f"[{time.time()-t0:5.0f}s]", *a, flush=True)
st = Store.get(); N = st.N; days = np.asarray(st.days); ND = len(days); day = np.asarray(st.day).astype(np.int64); tid = np.asarray(st.tid)
O = pd.read_parquet(paths.OUTCOMES, columns=["R_h10", "R_h20", "R_book60", "matured_h10", "matured_h20", "matured_book60"])
elig = np.asarray(st.elig); R, M, OK = {}, {}, {}
for h in ("h10", "h20", "book60"):
    r = O[f"R_{h}"].to_numpy(float); mat = O[f"matured_{h}"]
    ok = elig & np.isfinite(r) & mat.notna().to_numpy() & (mat.fillna("9999").astype(str).to_numpy() <= "2026-11-07")
    n = np.bincount(day[ok], minlength=ND).astype(float); s = np.bincount(day[ok], r[ok], minlength=ND)
    mu = np.divide(s, n, out=np.full(ND, np.nan), where=n > 0); R[h], M[h], OK[h] = r, r - mu[day], ok
del O
D = days[day]; MON = np.array([x[:7] for x in days])[day]
log("outcomes ready")
OUT = {}


def single(name, rows):
    res = {}
    for h in ("h10", "h20", "book60"):
        r_ = rows[OK[h][rows]]
        v = verdict_v3(R[h][r_], M[h][r_], D[r_], tid[r_], 0.025)
        res[h] = {k: v.get(k) for k in ("n", "days", "tickers", "raw_mean", "raw_median", "up", "mkt_mean", "block_bound", "verdict", "works_in", "against_in", "flags")}
    OUT[name] = res; log(name, {h: (res[h]["raw_mean"], res[h]["mkt_mean"], res[h]["verdict"]) for h in res})


def contrast(name, arm, ctrl):
    res = {}
    for h in ("h10", "h20", "book60"):
        a = arm[OK[h][arm]]; c = ctrl[OK[h][ctrl]]
        cm = pd.Series(M[h][c]).groupby(MON[c]).mean(); cr = pd.Series(R[h][c]).groupby(MON[c]).mean()
        xm = M[h][a] - pd.Series(MON[a]).map(cm).to_numpy(float); xr = R[h][a] - pd.Series(MON[a]).map(cr).to_numpy(float)
        v = verdict_v3(xr, xm, D[a], tid[a], 0.025)
        res[h] = {k: v.get(k) for k in ("n", "days", "tickers", "raw_mean", "mkt_mean", "block_bound", "verdict", "works_in", "against_in", "flags")}
    OUT[name] = res; log(name, {h: (res[h]["mkt_mean"], res[h]["verdict"]) for h in res})


def atom(n):
    return np.asarray(st.atom_rows(n), np.int64)


# 1 ── EMA89_GATE_V1: same signal above EMA89 minus the same signal below (per signal, same day), averaged over signal groups
G = os.path.join(RO, "ema89_gate_v1"); s89 = np.load(f"{G}/data/st89.npy"); SIG = json.load(open(f"{G}/data/signals.json"))["selected"]
for h in ("book60", "h20", "h10"):
    ok = OK[h] & (s89 >= 0); per = []; dsum = np.zeros(ND); dcnt = np.zeros(ND)
    for s in SIG:
        r_ = atom(s); r_ = r_[ok[r_]]; up = r_[s89[r_] == 1]; dn = r_[s89[r_] == 0]
        nu = np.bincount(day[up], minlength=ND); nd_ = np.bincount(day[dn], minlength=ND)
        mu_ = np.divide(np.bincount(day[up], M[h][up], minlength=ND), nu, out=np.full(ND, np.nan), where=nu > 0)
        md_ = np.divide(np.bincount(day[dn], M[h][dn], minlength=ND), nd_, out=np.full(ND, np.nan), where=nd_ > 0)
        g = mu_ - md_; f = np.isfinite(g); dsum[f] += g[f]; dcnt[f] += 1
        if f.sum() >= 100:
            se = g[f].std(ddof=1) / np.sqrt(f.sum()); per.append((s, float(g[f].mean()), float(g[f].mean() / se)))
    d1 = np.divide(dsum, dcnt, out=np.full(ND, np.nan), where=dcnt > 0); f = np.isfinite(d1)
    v = verdict_v3(d1[f], d1[f], days[f], np.arange(f.sum()).astype(str), 0.025)
    helps = [p for p in per if p[1] >= 0.19 and p[2] > 1.96]; hurts = [p for p in per if p[1] <= -0.19 and p[2] < -1.96]
    OUT.setdefault("EMA89_GATE (above − below, signal-day mean)", {})[h] = {"mean": v["mkt_mean"], "block_bound": v["block_bound"], "verdict": v["verdict"].split(" (")[0],
        "works_in": v["works_in"], "against_in": v["against_in"], "signals_helped": len(helps), "signals_hurt": len(hurts), "n_signals": len(per),
        "top_helped": sorted(helps, key=lambda x: -x[1])[:6]}
    log("EMA89", h, v["mkt_mean"], v["verdict"], "helped", len(helps), "hurt", len(hurts), "of", len(per))
# 2 ── BOX_LOWER_V1: lower third of a wide high base vs ordinary trend pullback (same month); LOWER alone
E = pd.read_parquet(os.path.join(RO, "box_lower_v1/data/events.parquet")); E = E[E.L == 40]
low = E[E.kind == "LOWER"].row.to_numpy(np.int64); ctl = E[E.kind == "CONTROL"].row.to_numpy(np.int64)
single("BOX_LOWER: lower-third entry alone", low); contrast("BOX_LOWER: lower third − trend pullback", low, ctl)
noedge = E[(E.kind == "LOWER") & ~E.edge5].row.to_numpy(np.int64); single("BOX_LOWER: lower third, no Edge nearby", noedge)
# 3 ── ZRT_BOX_V1: Zone-Retest in a BOX lower third vs ZR outside a box
pos = np.load(os.path.join(RO, "zrt_box_v1/data/pos40.npy"))
zr = np.r_[atom("EDGE:Zone-Retest")[D[atom("EDGE:Zone-Retest")] <= "2021-12-31"], atom("EDGEP:ZRT")[D[atom("EDGEP:ZRT")] >= "2022-01-01"]]
single("ZRT_BOX: Zone-Retest in box lower ⅓", zr[pos[zr] == 0]); contrast("ZRT_BOX: ZR in box lower ⅓ − ZR outside a box", zr[pos[zr] == 0], zr[pos[zr] == -1])
# 4 ── TR_SPRING_V1: 🏛 TR springs by context; ↑ − ↓; spring − Zone-Retest; exits
T = pd.read_parquet(os.path.join(RO, "tr_spring_v1/data/events.parquet")); sp = T[T.ev.str.contains("SPRING")]
for c in ("UP", "DOWN", "FLAT"):
    single(f"TR_SPRING: spring after {'rise' if c == 'UP' else 'fall' if c == 'DOWN' else 'flat base'}", sp[sp.dir == c].row.to_numpy(np.int64))
contrast("TR_SPRING: spring ↑ − spring ↓", sp[sp.dir == "UP"].row.to_numpy(np.int64), sp[sp.dir == "DOWN"].row.to_numpy(np.int64))
contrast("TR_SPRING: spring − Zone-Retest", sp.row.to_numpy(np.int64), np.setdiff1d(zr, sp.row.to_numpy(np.int64)))
for k in ("SOS", "SOW", "ATTACK↑"):
    single(f"TR event {k}", T[T.ev.str.contains(k, regex=False)].row.to_numpy(np.int64))
json.dump(OUT, open(f"{H}/custom.json", "w"), ensure_ascii=False, indent=1, default=str)
log("done")
