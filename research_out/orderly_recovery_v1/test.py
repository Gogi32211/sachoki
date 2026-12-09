"""ORDERLY_RECOVERY_V1 — sealed stage-1 test. usage (repo root): nice -n 10 backend/.venv/bin/python research_out/orderly_recovery_v1/test.py <seal16>"""
import hashlib, json, os, sys, time
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H)
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]
assert len(sys.argv) > 1 and SEAL == sys.argv[1], f"seal mismatch: spec hashes to {SEAL}"
sys.path.insert(0, f"{RO}/v_vs_retest_v1")
import numpy as np, pandas as pd, duckdb  # noqa: E401
import run as VR  # noqa: E402  (events / outcomes of V_VS_RETEST_V1; it puts protocol_v2 on the path)
t0 = time.time(); log = lambda *a: print(f"[{time.time() - t0:5.0f}s]", *a, flush=True)
SPEC = json.load(open(f"{H}/spec.json")); ALPHA = SPEC["tests"]["alpha"]
WIN = {k: v for k, v in SPEC["windows"].items() if k != "purge"}
LAKE = "/Volumes/QUANT_RESEARCH/source_data/analytics_lake"


def r3(x):
    return None if x is None or not np.isfinite(x) else round(float(x), 3)


bk = VR.Book21(first="2004-01-02", last="2026-10-28"); M = bk.market_excess(); D = bk.D; R2 = bk.R2
tk = bk.tk; starts = np.r_[0, np.flatnonzero(tk[1:] != tk[:-1]) + 1]; ends = np.r_[starts[1:], len(tk)]
dv = bk.c * bk.B.avg_vol_20d.to_numpy(float)
rk = pd.Series(np.where(bk.ok, dv, np.nan)).groupby(bk.D).rank(ascending=False, method="first").to_numpy()
L5 = bk.ok & (rk <= 500)
oL, oH, oC, oB, oR = VR.events(bk.h, bk.l, starts, ends)
atrL = bk.atrp[oL] * bk.c[oL]; zone = bk.l[oL] + atrL; T = np.maximum(bk.h[oB], bk.l[oL] + 4 * atrL)
res, _ = VR.outcomes(bk.h, bk.l, bk.ends_of, oL, oC, T, zone)
keep = bk.ok[oC] & np.isfinite(M[oC])
oL, oC, T, res = oL[keep], oC[keep], T[keep], res[keep]
u = np.clip((bk.c[oC] - bk.l[oL]) / (T - bk.l[oL]), 0, 1.5)
log("events (ok at c, M known)", len(oC))
# lake join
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
oL, oC, T, res, u, rL, rC = (x[okj] for x in (oL, oC, T, res, u, rL, rC))
meta = json.load(open(f"{LAKE}/atoms/atoms.json")); nidx = {n: j for j, n in enumerate(meta["names"])}
indptr = np.load(f"{LAKE}/atoms/indptr.npy"); rows = np.load(f"{LAKE}/atoms/rows.npy", mmap_mode="r")


def sparse(atom):
    j = nidx[atom]; Rr = np.asarray(rows[indptr[j]:indptr[j + 1]])
    return np.searchsorted(Rr, rC, side="right") > np.searchsorted(Rr, rL, side="left")


ARM = {"H1": sparse("PHYS:K0") & sparse("PHYS:M1"),
       "H2": np.asarray(np.load(f"{LAKE}/atoms/dense/P:rsi.npy", mmap_mode="r")[rC]) == 0}
SIDE = {"H1": +1, "H2": -1}
W = {w: bk.in_window(oC, a, b) for w, (a, b) in WIN.items()}
ucut = np.percentile(u[W["MINE"]], [33.33, 66.67]); u3 = np.digitize(u, ucut)
log("u cuts", ucut.round(3).tolist(), "| arm shares", {h: round(float(a.mean()) * 100, 1) for h, a in ARM.items()})
mc = M[oC]; dd = D[oC]; tkc = tk[oC]; r2 = R2[oC]; succ = np.isin(res, (1, 2))


def delta(arm, m):
    out, wsum = 0.0, 0
    na = int((arm & m).sum())
    if na == 0:
        return None
    for t in range(3):
        a_ = arm & m & (u3 == t); c_ = ~arm & m & (u3 == t)
        if a_.sum() == 0:
            continue
        if c_.sum() == 0:
            return None
        out += a_.sum() / na * (mc[a_].mean() - mc[c_].mean())
    return out


def boot(arm, m, side, nb=5000, mb=20, seed=20261124):
    sel = np.flatnonzero(m)
    days, di = np.unique(dd[sel], return_inverse=True); nd = len(days)
    cell = (arm[sel].astype(int) * 3 + u3[sel])
    S = np.zeros((nd, 6)); N = np.zeros((nd, 6))
    np.add.at(S, (di, cell), mc[sel]); np.add.at(N, (di, cell), 1)
    rng = np.random.default_rng(seed); out = np.empty(nb)
    for b in range(nb):
        idx = np.empty(nd, np.int64); i = 0
        while i < nd:
            s0 = rng.integers(nd); L = rng.geometric(1 / mb); k = min(L, nd - i); idx[i:i + k] = (s0 + np.arange(k)) % nd; i += k
        s = S[idx].sum(0); n = N[idx].sum(0)
        na = n[3:].sum(); v = 0.0
        for t in range(3):
            if n[3 + t] > 0 and n[t] > 0:
                v += n[3 + t] / na * (s[3 + t] / n[3 + t] - s[t] / n[t])
        out[b] = v
    return float(np.percentile(out, 100 * ALPHA if side > 0 else 100 * (1 - ALPHA)))


def st(m):
    if m.sum() < 20:
        return {"n": int(m.sum())}
    return {"n": int(m.sum()), "days": int(len(np.unique(dd[m]))), "tickers": int(len(np.unique(tkc[m]))), "raw": r3(r2[m].mean()),
            "M": r3(mc[m].mean()), "M_median": r3(np.median(mc[m])), "up": r3((r2[m] > 0).mean() * 100), "success_%": r3(succ[m].mean() * 100)}


res_out = {"spec": f"seal {SEAL}", "events": int(len(oC)), "u_cuts": ucut.tolist(), "tests": {}}
for h, arm in ARM.items():
    sg = SIDE[h]; Tt = {"claimed": "+" if sg > 0 else "−"}
    for w in WIN:
        m = W[w]
        d = delta(arm, m)
        Tt[w] = {"arm": st(arm & m), "contrast": st(~arm & m), "delta_u_matched": r3(d),
                 "delta_raw": r3(mc[arm & m].mean() - mc[~arm & m].mean()) if (arm & m).any() else None,
                 "bound": r3(boot(arm, m, sg)) if w in ("MINE", "VERIFY") else None,
                 "succ_by_u": [[r3(succ[arm & m & (u3 == t)].mean() * 100), r3(succ[~arm & m & (u3 == t)].mean() * 100)] for t in range(3)]}
    gate = all(Tt[w]["delta_u_matched"] is not None and sg * Tt[w]["delta_u_matched"] >= 0.19 and Tt[w]["bound"] is not None
               and sg * Tt[w]["bound"] > 0 for w in ("MINE", "VERIFY"))
    Tt["stage1_gate"] = bool(gate); Tt["label"] = "IN-SAMPLE SUPPORTED → stage 2 forward seal" if gate else "NULL (stage-1 STOP)"
    dec = W["MINE"] | W["VERIFY"]
    Tt["bands"] = {bn: r3(delta(arm, dec & (bk.c[oC] >= lo) & (bk.c[oC] < hi))) for bn, lo, hi in (("<21", 0, 21), ("21-89", 21, 89), (">=89", 89, 1e12))}
    Tt["liquid500"] = r3(delta(arm, dec & L5[oC]))
    yrs = dd.astype("U4"); Tt["years"] = {y: r3(delta(arm, (W["MINE"] | W["VERIFY"] | W["HOLDOUT"]) & (yrs == y))) for y in sorted(set(yrs))}
    Tt["years_claimed_side"] = f"{sum(1 for v in Tt['years'].values() if v is not None and sg * v > 0)}/{len(Tt['years'])}"
    res_out["tests"][h] = Tt
    log(h, {w: (Tt[w]["delta_u_matched"], Tt[w]["delta_raw"], Tt[w]["bound"], Tt[w]["arm"].get("days")) for w in WIN}, "→", Tt["label"])
json.dump(res_out, open(f"{H}/RESULT.json", "w"), indent=1, ensure_ascii=False, default=str)
log("done")
