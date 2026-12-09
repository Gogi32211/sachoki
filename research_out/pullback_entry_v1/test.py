"""PULLBACK_ENTRY_V1 — sealed test. usage (repo root): nice -n 10 backend/.venv/bin/python research_out/pullback_entry_v1/test.py <seal16>"""
import hashlib, json, os, sys, time
H_ = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H_)
SEAL = hashlib.sha256(open(f"{H_}/spec.json", "rb").read()).hexdigest()[:16]
assert len(sys.argv) > 1 and SEAL == sys.argv[1], f"seal mismatch: spec hashes to {SEAL}"
sys.path.insert(0, f"{RO}/ll_count_turn_v1")
import numpy as np, pandas as pd, duckdb  # noqa: E401
from numba import njit  # noqa: E402
import run as LLC  # noqa: E402  (scan_lows + Book21 via protocol_v2)
t0 = time.time(); log = lambda *a: print(f"[{time.time() - t0:5.0f}s]", *a, flush=True)
SPEC = json.load(open(f"{H_}/spec.json")); ALPHA = SPEC["tests"]["alpha"]
WIN = {k: v for k, v in SPEC["windows"].items() if k != "purge"}
LAKE = "/Volumes/QUANT_RESEARCH/source_data/analytics_lake"
COST = 0.0015; HZN = 60; K = 5; HL_, LL_ = 4, 5


def r3(x):
    return None if x is None or not np.isfinite(x) else round(float(x), 3)


@njit(cache=False)
def setups(o, h, l, c, ends_of, p, c0, atr):
    n = len(p)
    eA2 = np.full(n, -1, np.int64); SA2 = np.full(n, np.nan); TA2 = np.full(n, np.nan)
    jB = np.full(n, -1, np.int64); fB = np.full(n, np.nan); TB = np.full(n, np.nan); kB = np.full(n, -1, np.int64); rbB = np.full(n, -1, np.int64)
    for x in range(n):
        q = p[x]; lo = l[q]; end = min(q + 121, ends_of[q]); a = atr[x]
        if c0[x] + 1 >= end or not (a > 0):
            continue
        H = -1.0; hI = -1; pbl = 1e18; broken = False
        for j in range(q + 1, c0[x] + 1):
            if l[j] < lo:
                broken = True; break
            if h[j] > H:
                H = h[j]; hI = j; pbl = 1e18
            elif l[j] < pbl:
                pbl = l[j]
        if broken or hI < 0:
            continue
        armed = H - lo >= 4 * a
        arm = c0[x] if armed else -1
        if armed and pbl <= H - 0.5 * (H - lo):
            continue                                     # the pullback already reached 50 % by the confirmation
        a2_done = False; b_done = False
        for j in range(c0[x] + 1, end):
            if a2_done and b_done:
                break
            if h[j] > H:
                H = h[j]; hI = j; pbl = 1e18
                if not armed and H - lo >= 4 * a:
                    armed = True; arm = j
            else:
                if armed:
                    lvl = H - 0.5 * (H - lo)
                    if not b_done and l[j] <= lvl:
                        jB[x] = j; fB[x] = min(o[j], lvl); TB[x] = H; kB[x] = j - hI; rbB[x] = hI - q; b_done = True
                    if not a2_done:
                        npb = min(pbl, l[j])
                        if npb <= lvl:
                            a2_done = True
                        elif j >= hI + 2 and c[j] > h[j - 1] and j + 1 < ends_of[q]:
                            eA2[x] = j + 1; SA2[x] = npb - 0.1 * a; TA2[x] = H; a2_done = True
                if l[j] < pbl:
                    pbl = l[j]
            if l[j] < lo:
                a2_done = True; b_done = True
            if armed and not b_done and j - arm > 60:
                b_done = True
    return eA2, SA2, TA2, jB, fB, TB, kB, rbB


@njit(cache=False)
def trade(o, h, l, c, ends_of, b0, ent, S, T, intrabar, hzn, cost):
    n = len(b0); R = np.full(n, np.nan); P = np.full(n, np.nan); kind = np.zeros(n, np.int8)
    for x in range(n):
        b = b0[x]
        if b < 0 or b >= len(o) or not (ent[x] > S[x]) or not (ent[x] < T[x]) or not np.isfinite(ent[x]):
            kind[x] = -1; continue
        e = ent[x] * (1 + cost); end = min(b + hzn, ends_of[b]); ex = np.nan; k = 3
        for j in range(b, end):
            if j > b:
                if o[j] <= S[x]:
                    ex = o[j]; k = 2; break
                if o[j] >= T[x]:
                    ex = o[j]; k = 1; break
            if l[j] <= S[x]:
                ex = S[x]; k = 2; break
            if h[j] >= T[x] and not (j == b and intrabar[x]):
                ex = T[x]; k = 1; break
        if k == 3:
            ex = c[end - 1]
        xn = ex * (1 - cost)
        R[x] = (xn - e) / (e - S[x]); P[x] = xn / e - 1; kind[x] = k
    return R, P, kind


bk = LLC.Book21(first="2004-01-02", last="2026-10-28"); D = bk.D
tk = bk.tk; starts = np.r_[0, np.flatnonzero(tk[1:] != tk[:-1]) + 1]; ends = np.r_[starts[1:], len(tk)]
dv = bk.c * bk.B.avg_vol_20d.to_numpy(float)
rk = pd.Series(np.where(bk.ok, dv, np.nan)).groupby(bk.D).rank(ascending=False, method="first").to_numpy()
L5 = bk.ok & (rk <= 500)
row, ser, typ, mm, piv, hhp = LLC.scan_lows(bk.h, bk.l, starts, ends)
# ── LL universe for A2 / B / B+
sel = (typ == LL_) & (mm >= 1)
c0 = row[sel]; p = c0 - 3
okc = bk.ok[c0]; c0, p = c0[okc], p[okc]
atr = bk.atrp[p] * bk.c[p]
eA2, SA2, TA2, jB, fB, TB, kB, rbB = setups(bk.o, bk.h, bk.l, bk.c, bk.ends_of, p, c0, atr)
log("LLs", len(p), "| A2 entries", int((eA2 >= 0).sum()), "| B fills", int((jB >= 0).sum()))
# ── A1 from the app's LL → HL pivot pairs
nxt = np.full(len(row), -1, np.int64); last = -1; cur = -1
for i in range(len(row) - 1, -1, -1):
    if ser[i] != cur:
        cur = ser[i]; last = -1
    nxt[i] = last
    if typ[i] in (HL_, LL_):
        last = i
s1 = (typ == LL_) & (mm >= 1) & (nxt >= 0); s1[s1] = typ[nxt[s1]] == HL_
xi = np.flatnonzero(s1); pA = row[xi] - 3; qA = row[nxt[xi]] - 3
okA = bk.ok[qA + 3] & (qA + 4 < bk.ends_of[qA])
pA, qA = pA[okA], qA[okA]
atrA = bk.atrp[pA] * bk.c[pA]
HA = np.array([bk.h[a + 1:b].max() if b - a > 1 else np.nan for a, b in zip(pA, qA)])
condA = (HA - bk.l[pA] >= 4 * atrA) & (bk.l[qA] > HA - 0.5 * (HA - bk.l[pA]))
pA, qA, atrA, HA = pA[condA], qA[condA], atrA[condA], HA[condA]
log("A1 setups", len(pA))
# ── volume event at the LL (lake)
ev = pd.DataFrame({"k": np.arange(len(p)), "t": tk[p], "dP": D[p], "d3": D[p + 3]})
con = duckdb.connect(); con.register("ev", ev)
J = con.execute(f"""WITH b AS (SELECT ticker, CAST(d AS VARCHAR) d, file_row_number AS rid FROM read_parquet('{LAKE}/bars_1d.parquet', file_row_number = true)
                      WHERE ticker IN (SELECT DISTINCT t FROM ev))
                    SELECT ev.k, x.rid AS rP, y.rid AS r3 FROM ev JOIN b x ON x.ticker = ev.t AND x.d = ev.dP
                    JOIN b y ON y.ticker = ev.t AND y.d = ev.d3""").fetchdf(); con.close()
rP = np.full(len(p), -1, np.int64); r3_ = np.full(len(p), -1, np.int64)
rP[J.k.to_numpy()] = J.rP.to_numpy(); r3_[J.k.to_numpy()] = J.r3.to_numpy()
okj = (rP >= 0) & (r3_ - rP == 3)
meta = json.load(open(f"{LAKE}/atoms/atoms.json")); j_ = meta["names"].index("v4:_l5_any")
indptr = np.load(f"{LAKE}/atoms/indptr.npy"); Rr = np.asarray(np.load(f"{LAKE}/atoms/rows.npy", mmap_mode="r")[indptr[j_]:indptr[j_ + 1]])
volev = okj & (np.searchsorted(Rr, rP + 3, side="right") > np.searchsorted(Rr, rP, side="left"))
log("lake join", int(okj.sum()), "of", len(p), "| volume event share", round(float(volev[okj].mean()) * 100, 1))
# ── variant trades: (entry bar, entry price, stop, target, intrabar, event atr, % stop or None)
V = {}
mA2 = eA2 >= 0
V["A2"] = (eA2[mA2], bk.o[eA2[mA2]], SA2[mA2], TA2[mA2], np.zeros(mA2.sum(), bool), atr[mA2], None)
V["A1"] = (qA + 4, bk.o[qA + 4], bk.l[qA] - 0.1 * atrA, HA, np.zeros(len(qA), bool), atrA, None)
mB = jB >= 0
mBp = mB & (rbB >= 6) & volev & (kB >= 3)
for tag, m in (("B", mB), ("Bp", mBp)):
    for s in (3, 5, 7):
        V[f"{tag}{s}"] = (jB[m], fB[m], fB[m] * (1 - s / 100), TB[m], np.ones(m.sum(), bool), atr[m], s / 100)
    V[f"{tag}ATR"] = (jB[m], fB[m], fB[m] - atr[m], TB[m], np.ones(m.sum(), bool), atr[m], None)
okr = np.flatnonzero(bk.ok & (np.arange(bk.n) + 1 < bk.ends_of))
dayi = np.searchsorted(np.unique(D), D)
keyall = dayi[okr].astype(np.int64) * 15 + bk.band[okr] * 5 + bk.aq(okr)
order = np.argsort(keyall, kind="stable"); ks = keyall[order]; rs_ = okr[order]


def block(vals, dd, nb=5000, mb=20, seed=20261124):
    days, di = np.unique(dd, return_inverse=True); nd = len(days)
    Sd = np.bincount(di, vals, nd); Nd = np.bincount(di, minlength=nd).astype(float)
    rng2 = np.random.default_rng(seed); out = np.empty(nb)
    for b in range(nb):
        idx = np.empty(nd, np.int64); i = 0
        while i < nd:
            s0 = rng2.integers(nd); L = rng2.geometric(1 / mb); k2 = min(L, nd - i); idx[i:i + k2] = (s0 + np.arange(k2)) % nd; i += k2
        out[b] = Sd[idx].sum() / max(Nd[idx].sum(), 1)
    return float(np.percentile(out, 100 * ALPHA))


out = {"spec": f"seal {SEAL}", "LLs": int(len(p)), "variants": {}}
ERAS = (("2004-07", "2004", "2007"), ("2008-12", "2008", "2012"), ("2013-17", "2013", "2017"), ("2018-21", "2018", "2021"), ("2022-26", "2022", "2026"))
for name, (b0, ent, S, T, ib, at, spct) in V.items():
    R, Pc, kind = trade(bk.o, bk.h, bk.l, bk.c, bk.ends_of, b0, ent, S, T, ib, HZN, COST)
    tr = kind > 0
    dec_row = b0 - 1
    ek = dayi[dec_row].astype(np.int64) * 15 + bk.band[dec_row] * 5 + bk.aq(dec_row)
    lo_ = np.searchsorted(ks, ek, "left"); hi_ = np.searchsorted(ks, ek, "right")
    rng = np.random.default_rng(20261124)
    dS = (ent - S) / at; dT = (T - ent) / at
    pb, pE, pS, pT, pidx = [], [], [], [], []
    for x in np.flatnonzero(tr):
        cand = rs_[lo_[x]:hi_[x]]; cand = cand[tk[cand] != tk[b0[x]]]
        if len(cand) == 0:
            continue
        for cr in rng.choice(cand, size=K, replace=True):
            e2 = bk.o[cr + 1]; a2 = bk.atrp[cr] * bk.c[cr]
            pb.append(cr + 1); pE.append(e2); pS.append(e2 * (1 - spct) if spct else e2 - dS[x] * a2); pT.append(e2 + dT[x] * a2); pidx.append(x)
    pb, pE, pS, pT, pidx = (np.array(z) for z in (pb, pE, pS, pT, pidx))
    Rp, _, kp = trade(bk.o, bk.h, bk.l, bk.c, bk.ends_of, pb, pE, pS, pT, np.zeros(len(pb), bool), HZN, COST)
    okp = kp > 0
    s_ = np.bincount(pidx[okp], Rp[okp], len(b0)); n_ = np.bincount(pidx[okp], minlength=len(b0))
    Rpl = np.full(len(b0), np.nan); Rpl[n_ > 0] = s_[n_ > 0] / n_[n_ > 0]
    pair = tr & np.isfinite(Rpl); dl = R - Rpl
    endb = D[np.minimum(b0 + HZN, bk.ends_of[np.maximum(b0, 0)] - 1)]
    Wv = {w: (D[b0] >= a) & (endb <= b) for w, (a, b) in WIN.items()}
    yrs = D[b0].astype("U4")
    o = {"setups": int(len(b0)), "traded": int(tr.sum())}
    for w in WIN:
        m = pair & Wv[w]; t_ = tr & Wv[w]
        o[w] = {"n": int(m.sum()), "days": int(len(np.unique(D[b0[m]]))), "R": r3(np.nanmean(R[t_])), "placebo_R": r3(np.nanmean(Rpl[m])),
                "delta": r3(np.nanmean(dl[m])), "bound": r3(block(dl[m], D[b0[m]])) if w != "HOLDOUT" and m.sum() > 50 else None,
                "win_%": r3((kind[t_] == 1).mean() * 100), "stop_%": r3((kind[t_] == 2).mean() * 100), "timeout_%": r3((kind[t_] == 3).mean() * 100),
                "win_R": r3(np.nanmean(R[t_ & (kind == 1)])), "loss_R": r3(np.nanmean(R[t_ & (kind == 2)])), "pct_%": r3(np.nanmean(Pc[t_]) * 100)}
    yr = {y: r3(np.nanmean(dl[pair & (yrs == y)])) for y in sorted(set(yrs[pair])) if "2004" <= y <= "2021"}
    npos = sum(1 for v in yr.values() if v is not None and v > 0)
    o["years_positive"] = f"{npos}/{len(yr)}"
    dec = Wv["MINE"] | Wv["VERIFY"]
    o["bands"] = {bn: r3(np.nanmean(dl[pair & dec & (bk.c[b0 - 1] >= lo) & (bk.c[b0 - 1] < hi)])) for bn, lo, hi in (("<21", 0, 21), ("21-89", 21, 89), (">=89", 89, 1e12))}
    o["liquid500"] = r3(np.nanmean(dl[pair & dec & L5[b0 - 1]]))
    o["eras"] = {e: r3(np.nanmean(dl[pair & (yrs >= a) & (yrs <= b)])) for e, a, b in ERAS}
    good = all(o[w]["delta"] is not None and o[w]["delta"] >= 0.10 and o[w]["bound"] is not None and o[w]["bound"] > 0 for w in ("MINE", "VERIFY"))
    weak = all(o[w]["delta"] is not None and o[w]["delta"] >= 0.05 and o[w]["bound"] is not None and o[w]["bound"] > 0 for w in ("MINE", "VERIFY"))
    o["verdict"] = "SUPPORTED (IN-SAMPLE)" if good and npos >= 12 else "WEAK (IN-SAMPLE)" if weak else "NULL"
    out["variants"][name] = o
    log(name, "setups", len(b0), "traded", int(tr.sum()), {w: (o[w]["n"], o[w]["R"], o[w]["placebo_R"], o[w]["delta"], o[w]["bound"], o[w]["win_%"]) for w in WIN}, o["years_positive"], "→", o["verdict"])
json.dump(out, open(f"{H_}/RESULT.json", "w"), indent=1, ensure_ascii=False, default=str)
log("done")
