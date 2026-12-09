"""BOTTOM_FINGERPRINT_V1 · position control — descriptive mining (no returns): which app signals (Analytics lake atoms, 2004-26) present between a deep
low and its first HL1 go with bottoms that HOLD (V or retest) vs bottoms that FAIL? User 2026-12-09 ("warmatebul SemtxvevebSi romeli
signalebebis ertoblioba gvaqvs xolme chveni appidan"), 5-line plan approved ("ki, daiwye").

Events = research_out/v_vs_retest_v1 (deep low: typed LL, lowest low of 120 bars, ≤ 75 % of the 250-bar high; HL1 that directly
follows; target max(last pivot high, low + 4 ATR); zone low + 1 ATR; 120 bars). Kept: V / RETEST (= success) and FAIL; NONE and
PRE_BROKEN (target hit before the HL1 confirmed — the outcome is already known at the state time) are dropped.
Atom present = in any bar from the low L to the HL1 confirmation bar c (all knowable at c); dense P:/C: atoms = their value at c.
Only atoms with a hist history (coverage.hist). Events are joined to lake rows by (ticker, date) (match rate logged).
Pre-registered (written before the run):
  single atom: MINE (c in 2004-12) lift = P(success | present) − P(success | absent) ≥ +8 pp (≤ −8 for a FAILURE fingerprint)
  with BH-FDR q ≤ 0.10 over all MINE-tested atoms (n present ≥ 100), AND VERIFY (2013-21) lift ≥ +5 pp same sign, n ≥ 100,
  AND inside each HL1-height tercile (V_VS_RETEST cuts 0.5518 / 1.3032 ATR, MINE + VERIFY pooled) lift ≥ +3 pp same sign,
  AND liquid-500 events (MINE + VERIFY pooled) lift ≥ +3 pp same sign. HOLDOUT 2022-26 reported only.
  pairs: the 50 atoms with the largest MINE |lift| (n ≥ 100) → all 1,225 pairs (both present), same rule, own FDR family;
  a pair's interaction = its lift − the larger single lift (reported).
usage (repo root): nice -n 10 backend/.venv/bin/python research_out/bottom_fingerprint_v1/run.py
"""
import json
import os
import sys
import time
from itertools import combinations

import numpy as np
import pandas as pd

H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H)
sys.path.insert(0, f"{RO}/v_vs_retest_v1")
import run as VR  # noqa: E402

LAKE_A = "/Volumes/QUANT_RESEARCH/source_data/analytics_lake/atoms"
t0 = time.time()
log = lambda *a: print(f"[{time.time() - t0:5.0f}s]", *a, flush=True)
CUTS_H = [0.5518, 1.3032]
WIN = {"MINE": ("2004", "2012"), "VERIFY": ("2013", "2021"), "HOLDOUT": ("2022", "2026")}


def bh(p):
    p = np.asarray(p, float); n = len(p); o = np.argsort(p); q = np.empty(n)
    r = p[o] * n / (np.arange(n) + 1); q[o] = np.minimum.accumulate(r[::-1])[::-1]
    return np.minimum(q, 1.0)


def ztest(s1, n1, s0, n0):
    from math import erf, sqrt
    if n1 == 0 or n0 == 0:
        return 1.0
    p = (s1 + s0) / (n1 + n0)
    se = sqrt(max(p * (1 - p) * (1 / n1 + 1 / n0), 1e-12))
    z = (s1 / n1 - s0 / n0) / se
    return 2 * (1 - 0.5 * (1 + erf(abs(z) / sqrt(2))))


def main():
    bk = VR.Book21(first="2004-01-02", last="2026-10-28")
    tk = bk.tk; starts = np.r_[0, np.flatnonzero(tk[1:] != tk[:-1]) + 1]; ends = np.r_[starts[1:], len(tk)]
    dv = bk.c * bk.B.avg_vol_20d.to_numpy(float)
    rk = pd.Series(np.where(bk.ok, dv, np.nan)).groupby(bk.D).rank(ascending=False, method="first").to_numpy()
    L5 = bk.ok & (rk <= 500)
    oL, oH, oC, oB, oR = VR.events(bk.h, bk.l, starts, ends)
    atrL = bk.atrp[oL] * bk.c[oL]; zone = bk.l[oL] + atrL; tgt = np.maximum(bk.h[oB], bk.l[oL] + 4 * atrL)
    res, when = VR.outcomes(bk.h, bk.l, bk.ends_of, oL, oC, tgt, zone)
    keep = bk.ok[oC] & np.isin(res, (1, 2, 3))
    oL, oC, oH, res = oL[keep], oC[keep], oH[keep], res[keep]
    succ = res != 3
    yr = bk.D[oC].astype("U4"); liq = L5[oC]
    h3 = np.digitize((bk.l[oH] - bk.l[oL]) / (bk.atrp[oL] * bk.c[oL]), CUTS_H)
    win = {w: (yr >= a) & (yr <= b) for w, (a, b) in WIN.items()}
    log("events kept", len(oL), "success", int(succ.sum()), {w: int(m.sum()) for w, m in win.items()}, "liquid-500", int(liq.sum()))
    # ── lake join: the lake (built nightly) has more rows than this Book21 frame, so rows are matched by (ticker, date) through
    #    the lake's own bars_1d.parquet file row numbers; a window counts only if both ends match and span the same bar count.
    import duckdb
    ev = pd.DataFrame({"k": np.arange(len(oL)), "tkL": bk.tk[oL], "dL": bk.D[oL], "dC": bk.D[oC], "span": oC - oL})
    con = duckdb.connect()
    con.register("ev", ev)
    lake = "/Volumes/QUANT_RESEARCH/source_data/analytics_lake/bars_1d.parquet"
    J = con.execute(f"""WITH b AS (SELECT ticker, CAST(d AS VARCHAR) d, file_row_number AS rid FROM read_parquet('{lake}', file_row_number = true)
                          WHERE ticker IN (SELECT DISTINCT tkL FROM ev))
                        SELECT ev.k, l.rid AS rL, c.rid AS rC FROM ev
                        JOIN b l ON l.ticker = ev.tkL AND l.d = ev.dL
                        JOIN b c ON c.ticker = ev.tkL AND c.d = ev.dC""").fetchdf()
    con.close()
    rL = np.full(len(oL), -1, np.int64); rC = np.full(len(oL), -1, np.int64)
    rL[J.k.to_numpy()] = J.rL.to_numpy(); rC[J.k.to_numpy()] = J.rC.to_numpy()
    okj = (rL >= 0) & (rC >= 0) & ((rC - rL) == (oC - oL))
    log("lake join: matched", int(okj.sum()), "of", len(oL), f"({okj.mean() * 100:.2f} %)",
        "| by window", {w: round(float(okj[m].mean()) * 100, 2) for w, m in win.items()})
    oL, oC, oH, res, succ, yr, liq, h3, rL, rC = (x[okj] for x in (oL, oC, oH, res, succ, yr, liq, h3, rL, rC))
    win = {w: m[okj] for w, m in win.items()}
    # ── position control (added before reporting; can only remove claims): the price at the HL1 confirmation close between the low
    #    and the target, u = (close_c − low) / (T − low), and the driftless random-walk success expectation E = u.
    #    SURVIVES if the residual lift (success − E, present − absent) is ≥ +3 pp with the atom's sign in MINE AND VERIFY, and the
    #    lift inside each u-tercile (MINE + VERIFY pooled, cuts fixed on MINE) is ≥ +3 pp with the same sign.
    T_ = tgt[keep][okj]; lowL = bk.l[oL]; u = np.clip((bk.c[oC] - lowL) / (T_ - lowL), 0, 1); E = u
    ucut = np.nanpercentile(u[win["MINE"]], [33.33, 66.67]); u3 = np.digitize(u, ucut)
    meta = json.load(open(f"{LAKE_A}/atoms.json"))
    names = meta["names"]; indptr = np.load(f"{LAKE_A}/indptr.npy"); rows = np.load(f"{LAKE_A}/rows.npy", mmap_mode="r")
    nidx = {n: j for j, n in enumerate(names)}
    R0 = json.load(open(f"{H}/RESULT.json"))
    def presence(atom):
        if "=" in atom and (atom.startswith("P:") or atom.startswith("C:")):
            nm, val = atom.rsplit("=", 1)
            return np.asarray(np.load(f"{LAKE_A}/dense/{nm}.npy", mmap_mode="r")[rC]) == int(val)
        j = nidx[atom]; Rr = np.asarray(rows[indptr[j]:indptr[j + 1]])
        return np.searchsorted(Rr, rC, side="right") > np.searchsorted(Rr, rL, side="left")
    resid = succ.astype(float) - E
    def rl(pres, m):
        a_, b_ = m & pres, m & ~pres
        return None if a_.sum() < 30 or b_.sum() < 30 else round(float(resid[a_].mean() - resid[b_].mean()) * 100, 1)
    def tl(pres, m):
        a_, b_ = m & pres, m & ~pres
        return None if a_.sum() < 30 or b_.sum() < 30 else round(float(succ[a_].mean() - succ[b_].mean()) * 100, 1)
    dec = win["MINE"] | win["VERIFY"]
    out = []
    for o in R0["singles_pass"] + R0["pairs_pass"]:
        parts = o["atom"].split(" & ")
        pres = presence(parts[0])
        for q in parts[1:]:
            pres = pres & presence(q)
        sg = 1 if o["side"] == "success" else -1
        rm, rv, rh = rl(pres, win["MINE"]), rl(pres, win["VERIFY"]), rl(pres, win["HOLDOUT"])
        ut = [tl(pres, dec & (u3 == t)) for t in range(3)]
        surv = (rm is not None and rv is not None and sg * rm >= 3 and sg * rv >= 3 and all(x is not None and sg * x >= 3 for x in ut))
        out.append({"atom": o["atom"], "side": o["side"], "raw_mine": o["mine_lift"], "raw_verify": o["verify_lift"],
                    "resid_mine": rm, "resid_verify": rv, "resid_holdout": rh, "u_terciles": ut, "survives": bool(surv)})
    surv = [x for x in out if x["survives"]]
    log("u cuts", [round(float(x), 3) for x in ucut], "| E vs actual success by u-tercile:",
        [(round(float(E[dec & (u3 == t)].mean()) * 100, 1), round(float(succ[dec & (u3 == t)].mean()) * 100, 1)) for t in range(3)])
    log("checked", len(out), "survive", len(surv), "(singles", sum(" & " not in x["atom"] for x in surv), "pairs", sum(" & " in x["atom"] for x in surv), ")")
    for x in sorted(surv, key=lambda x: -abs(x["resid_verify"] or 0))[:40]:
        log("SURV", x["side"], x["atom"], "raw", x["raw_mine"], x["raw_verify"], "resid", x["resid_mine"], x["resid_verify"], x["resid_holdout"], "u3", x["u_terciles"])
    json.dump({"u_cuts": [float(x) for x in ucut], "checked": out}, open(f"{H}/CONTROL_POSITION.json", "w"), indent=1, ensure_ascii=False)


if __name__ == "__main__":
    main()
