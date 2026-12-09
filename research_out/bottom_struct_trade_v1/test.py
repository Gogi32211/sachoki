"""BOTTOM_STRUCT_TRADE_V1 — sealed test. usage (repo root): nice -n 10 backend/.venv/bin/python research_out/bottom_struct_trade_v1/test.py <seal16>"""
import hashlib, json, os, sys, time
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H)
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]
assert len(sys.argv) > 1 and SEAL == sys.argv[1], f"seal mismatch: spec hashes to {SEAL}"
sys.path.insert(0, f"{RO}/v_vs_retest_v1")
import numpy as np, pandas as pd, duckdb  # noqa: E401
from numba import njit  # noqa: E402
import run as VR  # noqa: E402  (V_VS_RETEST_V1 events; puts protocol_v2 on the path)
t0 = time.time(); log = lambda *a: print(f"[{time.time() - t0:5.0f}s]", *a, flush=True)
SPEC = json.load(open(f"{H}/spec.json")); ALPHA = SPEC["tests"]["alpha"]
WIN = {k: v for k, v in SPEC["windows"].items() if k != "purge"}
LAKE = "/Volumes/QUANT_RESEARCH/source_data/analytics_lake"
COST = 0.0015; HZN = 120; K = 5


def r3(x):
    return None if x is None or not np.isfinite(x) else round(float(x), 3)


@njit(cache=False)
def trade(o, h, l, c, ends_of, b0, S, T, hzn, cost):
    n = len(b0); R = np.full(n, np.nan); P = np.full(n, np.nan); kind = np.zeros(n, np.int8); held = np.zeros(n, np.int32)
    for x in range(n):
        b = b0[x]
        if b < 0 or b >= len(o):
            kind[x] = -2; continue
        er = o[b]
        if not (er > S[x]) or not (er < T[x]) or not np.isfinite(er):
            kind[x] = -1; continue
        e = er * (1 + cost); end = min(b + hzn, ends_of[b]); ex = np.nan; k = 3; jj = end - 1
        for j in range(b, end):
            if j > b:
                if o[j] <= S[x]:
                    ex = o[j]; k = 2; jj = j; break
                if o[j] >= T[x]:
                    ex = o[j]; k = 1; jj = j; break
            if l[j] <= S[x]:
                ex = S[x]; k = 2; jj = j; break
            if h[j] >= T[x]:
                ex = T[x]; k = 1; jj = j; break
        if k == 3:
            ex = c[end - 1]
        xn = ex * (1 - cost)
        R[x] = (xn - e) / (e - S[x]); P[x] = xn / e - 1; kind[x] = k; held[x] = jj - b + 1
    return R, P, kind, held


bk = VR.Book21(first="2004-01-02", last="2026-10-28"); M = bk.market_excess(); D = bk.D
tk = bk.tk; starts = np.r_[0, np.flatnonzero(tk[1:] != tk[:-1]) + 1]; ends = np.r_[starts[1:], len(tk)]
dv = bk.c * bk.B.avg_vol_20d.to_numpy(float)
rk = pd.Series(np.where(bk.ok, dv, np.nan)).groupby(bk.D).rank(ascending=False, method="first").to_numpy()
L5 = bk.ok & (rk <= 500)
oL, oH, oC, oB, oR = VR.events(bk.h, bk.l, starts, ends)
keep = bk.ok[oC] & (oC + 1 < bk.ends_of[oC])
oL, oC, oB = oL[keep], oC[keep], oB[keep]
atrL = bk.atrp[oL] * bk.c[oL]; S = bk.l[oL] - 0.1 * atrL; T = np.maximum(bk.h[oB], bk.l[oL] + 4 * atrL)
R, P, kind, held = trade(bk.o, bk.h, bk.l, bk.c, bk.ends_of, oC + 1, S, T, HZN, COST)
traded = kind > 0
log("events", len(oC), "traded", int(traded.sum()), "skipped (gap beyond S or T)", int((kind == -1).sum()))
# placebo: same day × band × ATR quintile, other tickers, same ATR geometry
okr = np.flatnonzero(bk.ok & (np.arange(bk.n) + 1 < bk.ends_of))
dayi = np.searchsorted(np.unique(D), D)
key_all = dayi[okr].astype(np.int64) * 15 + bk.band[okr] * 5 + bk.aq(okr)
order = np.argsort(key_all, kind="stable"); ks = key_all[order]; rows_sorted = okr[order]
ek = dayi[oC].astype(np.int64) * 15 + bk.band[oC] * 5 + bk.aq(oC)
lo_ = np.searchsorted(ks, ek, "left"); hi_ = np.searchsorted(ks, ek, "right")
rng = np.random.default_rng(20261124)
er = bk.o[oC + 1]; dS = (er - S) / atrL; dT = (T - er) / atrL
pb, pS, pT, pidx = [], [], [], []
for x in np.flatnonzero(traded):
    cand = rows_sorted[lo_[x]:hi_[x]]
    cand = cand[tk[cand] != tk[oC[x]]]
    if len(cand) == 0:
        continue
    for p in rng.choice(cand, size=K, replace=True):
        ep = bk.o[p + 1]; ap = bk.atrp[p] * bk.c[p]
        pb.append(p + 1); pS.append(ep - dS[x] * ap); pT.append(ep + dT[x] * ap); pidx.append(x)
pb, pS, pT, pidx = (np.array(a) for a in (pb, pS, pT, pidx))
Rp, Pp, kp, _ = trade(bk.o, bk.h, bk.l, bk.c, bk.ends_of, pb, pS, pT, HZN, COST)
okp = kp > 0
Rpl = np.full(len(oC), np.nan)
s_ = np.bincount(pidx[okp], Rp[okp], len(oC)); n_ = np.bincount(pidx[okp], minlength=len(oC))
Rpl[n_ > 0] = s_[n_ > 0] / n_[n_ > 0]
pair = traded & np.isfinite(Rpl)
log("placebo trades", int(okp.sum()), "events with a placebo", int(pair.sum()))
# lake join for the features
ev = pd.DataFrame({"k": np.arange(len(oL)), "tkL": tk[oL], "dL": D[oL], "dC": D[oC]})
con = duckdb.connect(); con.register("ev", ev)
J = con.execute(f"""WITH b AS (SELECT ticker, CAST(d AS VARCHAR) d, file_row_number AS rid FROM read_parquet('{LAKE}/bars_1d.parquet', file_row_number = true)
                      WHERE ticker IN (SELECT DISTINCT tkL FROM ev))
                    SELECT ev.k, l.rid AS rL, c.rid AS rC FROM ev JOIN b l ON l.ticker = ev.tkL AND l.d = ev.dL
                    JOIN b c ON c.ticker = ev.tkL AND c.d = ev.dC""").fetchdf(); con.close()
rL = np.full(len(oL), -1, np.int64); rC = np.full(len(oL), -1, np.int64)
rL[J.k.to_numpy()] = J.rL.to_numpy(); rC[J.k.to_numpy()] = J.rC.to_numpy()
okj = (rL >= 0) & (rC >= 0) & ((rC - rL) == (oC - oL))
log("lake join", int(okj.sum()), "of", len(oL))
meta = json.load(open(f"{LAKE}/atoms/atoms.json")); nidx = {n: j for j, n in enumerate(meta["names"])}
indptr = np.load(f"{LAKE}/atoms/indptr.npy"); rows = np.load(f"{LAKE}/atoms/rows.npy", mmap_mode="r")


def sparse(atom):
    j = nidx[atom]; Rr = np.asarray(rows[indptr[j]:indptr[j + 1]])
    return okj & (np.searchsorted(Rr, rC, side="right") > np.searchsorted(Rr, rL, side="left"))


rsi_d = np.load(f"{LAKE}/atoms/dense/P:rsi.npy", mmap_mode="r")
ARM = {"H1": sparse("PHYS:K0") & sparse("PHYS:M1"), "H2": okj & (np.asarray(rsi_d[np.where(rC >= 0, rC, 0)]) == 0)}
u = np.clip((bk.c[oC] - bk.l[oL]) / (T - bk.l[oL]), 0, 1.5)
endbar = np.minimum(oC + 1 + HZN, bk.ends_of[oC] - 1)
W = {w: (D[oC] >= a) & (D[endbar] <= b) for w, (a, b) in WIN.items()}
ucut = np.percentile(u[W["MINE"] & traded], [33.33, 66.67]); u3 = np.digitize(u, ucut)
dd = D[oC]; yrs = dd.astype("U4")


def block(vals, sel, side, nb=5000, mb=20, seed=20261124):
    days, di = np.unique(dd[sel], return_inverse=True); nd = len(days)
    Sd = np.bincount(di, vals[sel], nd); Nd = np.bincount(di, minlength=nd).astype(float)
    rng2 = np.random.default_rng(seed); out = np.empty(nb)
    for b in range(nb):
        idx = np.empty(nd, np.int64); i = 0
        while i < nd:
            s0 = rng2.integers(nd); L = rng2.geometric(1 / mb); k2 = min(L, nd - i); idx[i:i + k2] = (s0 + np.arange(k2)) % nd; i += k2
        out[b] = Sd[idx].sum() / max(Nd[idx].sum(), 1)
    return float(np.percentile(out, 100 * ALPHA if side > 0 else 100 * (1 - ALPHA)))


def umatched(vals, arm, m):
    na = int((arm & m).sum()); v = 0.0
    if na == 0:
        return None
    for t in range(3):
        a_ = arm & m & (u3 == t); c_ = ~arm & m & (u3 == t)
        if a_.sum() == 0:
            continue
        if c_.sum() == 0:
            return None
        v += a_.sum() / na * (vals[a_].mean() - vals[c_].mean())
    return v


def bootu(vals, arm, m, side, nb=5000, mb=20, seed=20261124):
    sel = np.flatnonzero(m)
    days, di = np.unique(dd[sel], return_inverse=True); nd = len(days)
    cell = arm[sel].astype(int) * 3 + u3[sel]
    Sd = np.zeros((nd, 6)); Nd = np.zeros((nd, 6)); np.add.at(Sd, (di, cell), vals[sel]); np.add.at(Nd, (di, cell), 1)
    rng2 = np.random.default_rng(seed); out = np.empty(nb)
    for b in range(nb):
        idx = np.empty(nd, np.int64); i = 0
        while i < nd:
            s0 = rng2.integers(nd); L = rng2.geometric(1 / mb); k2 = min(L, nd - i); idx[i:i + k2] = (s0 + np.arange(k2)) % nd; i += k2
        s = Sd[idx].sum(0); n = Nd[idx].sum(0); na = n[3:].sum(); v = 0.0
        for t in range(3):
            if n[3 + t] > 0 and n[t] > 0:
                v += n[3 + t] / na * (s[3 + t] / n[3 + t] - s[t] / n[t])
        out[b] = v
    return float(np.percentile(out, 100 * ALPHA if side > 0 else 100 * (1 - ALPHA)))


def desc(m):
    if m.sum() < 20:
        return {"n": int(m.sum())}
    b = oC[m] + 1
    raw = {f"raw{k}_%": r3(np.nanmean(np.where(b + k < bk.ends_of[oC[m]], bk.c[np.minimum(b + k, bk.n - 1)] / bk.o[b] - 1, np.nan)) * 100) for k in (20, 60, 120)}
    return {"n": int(m.sum()), "days": int(len(np.unique(dd[m]))), "tickers": int(len(np.unique(tk[oC[m]]))),
            "R": r3(R[m].mean()), "R_median": r3(np.median(R[m])), "pct_%": r3(P[m].mean() * 100), "pct_median_%": r3(np.median(P[m]) * 100),
            "win_%": r3((kind[m] == 1).mean() * 100), "stop_%": r3((kind[m] == 2).mean() * 100), "timeout_%": r3((kind[m] == 3).mean() * 100),
            "win_R": r3(R[m & (kind == 1)].mean()), "loss_R": r3(R[m & (kind == 2)].mean()), "bars_held": r3(held[m].mean()),
            "placebo_R": r3(np.nanmean(Rpl[m])), "book60_M": r3(np.nanmean(M[oC[m]])), **raw}


out = {"spec": f"seal {SEAL}", "events": int(len(oC)), "traded": int(traded.sum()), "skipped": int((kind == -1).sum()),
       "u_cuts": ucut.tolist(), "tests": {}}
dA = R - Rpl
A = {"claimed": "+"}
for w in WIN:
    m = pair & W[w]
    A[w] = {"setup": desc(traded & W[w]), "delta_R": r3(dA[m].mean()), "bound": r3(block(dA, m, +1)) if w in ("MINE", "VERIFY") else None,
            "n_pairs": int(m.sum())}
yr18 = {y: r3(dA[pair & (yrs == y)].mean()) for y in sorted(set(yrs[pair])) if "2004" <= y <= "2021"}
A["years_2004_21"] = yr18; A["years_positive"] = f"{sum(1 for v in yr18.values() if v is not None and v > 0)}/{len(yr18)}"
dec = W["MINE"] | W["VERIFY"]
A["bands"] = {bn: r3(dA[pair & dec & (bk.c[oC] >= lo) & (bk.c[oC] < hi)].mean()) for bn, lo, hi in (("<21", 0, 21), ("21-89", 21, 89), (">=89", 89, 1e12))}
A["liquid500"] = r3(dA[pair & dec & L5[oC]].mean())
A["eras"] = {e: r3(dA[pair & (yrs >= a) & (yrs <= b)].mean()) for e, a, b in (("2004-07", "2004", "2007"), ("2008-12", "2008", "2012"), ("2013-17", "2013", "2017"), ("2018-21", "2018", "2021"), ("2022-26", "2022", "2026"))}
okA = all(A[w]["delta_R"] is not None and A[w]["delta_R"] >= 0.10 and A[w]["bound"] is not None and A[w]["bound"] > 0 for w in ("MINE", "VERIFY"))
npos = sum(1 for v in yr18.values() if v is not None and v > 0)
weakA = all(A[w]["delta_R"] is not None and A[w]["delta_R"] >= 0.05 and A[w]["bound"] is not None and A[w]["bound"] > 0 for w in ("MINE", "VERIFY"))
A["verdict"] = "SUPPORTED" if okA and npos >= 12 else "WEAK" if weakA else "NULL"
out["tests"]["A"] = A
log("A", {w: (A[w]["delta_R"], A[w]["bound"], A[w]["setup"].get("R"), A[w]["setup"].get("placebo_R")) for w in WIN}, A["years_positive"], "→", A["verdict"])
for h, sg in (("H1", +1), ("H2", -1)):
    arm = ARM[h] & traded; Tt = {"claimed": "+" if sg > 0 else "−"}
    for w in WIN:
        m = traded & okj & W[w]
        d = umatched(R, arm, m)
        Tt[w] = {"arm": desc(arm & m), "contrast": desc(~arm & m), "delta_R_u_matched": r3(d),
                 "bound": r3(bootu(R, arm, m, sg)) if w in ("MINE", "VERIFY") else None}
    ok = all(Tt[w]["delta_R_u_matched"] is not None and sg * Tt[w]["delta_R_u_matched"] >= 0.10 and Tt[w]["bound"] is not None
             and sg * Tt[w]["bound"] > 0 for w in ("MINE", "VERIFY"))
    Tt["verdict"] = "IN-SAMPLE SUPPORTED" if ok else "NULL"
    Tt["bands"] = {bn: r3(umatched(R, arm, traded & okj & dec & (bk.c[oC] >= lo) & (bk.c[oC] < hi))) for bn, lo, hi in (("<21", 0, 21), ("21-89", 21, 89), (">=89", 89, 1e12))}
    out["tests"][h] = Tt
    log(h, {w: (Tt[w]["delta_R_u_matched"], Tt[w]["bound"]) for w in WIN}, "→", Tt["verdict"])
json.dump(out, open(f"{H}/RESULT.json", "w"), indent=1, ensure_ascii=False, default=str)
log("done")
