"""BOTTOM_FINGERPRINT_V1 — descriptive mining (no returns): which app signals (Analytics lake atoms, 2004-26) present between a deep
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
    meta = json.load(open(f"{LAKE_A}/atoms.json"))
    names = meta["names"]; cov = meta["coverage"]; indptr = np.load(f"{LAKE_A}/indptr.npy"); rows = np.load(f"{LAKE_A}/rows.npy", mmap_mode="r")
    two_era = set(meta.get("two_era", []))
    # ── presence matrix (events × atoms), sparse atoms: any lake row in [L, c]
    cols, keys = [], []
    for j, nm in enumerate(names):
        if not (cov.get(nm) or {}).get("hist"):
            continue
        R = np.asarray(rows[indptr[j]:indptr[j + 1]])
        if len(R) < 500:
            continue
        pres = np.searchsorted(R, rC, side="right") > np.searchsorted(R, rL, side="left")
        if pres.sum() >= 100:
            cols.append(pres); keys.append(nm)
    dn = sorted(f[:-4] for f in os.listdir(f"{LAKE_A}/dense") if f.endswith(".npy"))
    for nm in dn:
        x = np.load(f"{LAKE_A}/dense/{nm}.npy", mmap_mode="r")
        v = np.asarray(x[rC])
        for val in sorted(set(v.tolist()) - {-1}):
            pres = v == val
            if pres.sum() >= 100:
                cols.append(pres); keys.append(f"{nm}={val}")
    P = np.column_stack(cols); log("atoms tested", P.shape[1], "(sparse hist + dense values, ≥ 100 events)")

    def lift(pres, m):
        a = m & pres; b = m & ~pres
        n1, n0 = int(a.sum()), int(b.sum())
        if n1 == 0 or n0 == 0:
            return None, n1, 1.0
        s1, s0 = int(succ[a].sum()), int(succ[b].sum())
        return (s1 / n1 - s0 / n0) * 100, n1, ztest(s1, n1, s0, n0)

    def evaluate(pres_list, labels, family):
        mi = [lift(p, win["MINE"]) for p in pres_list]
        tested = [i for i, (l_, n1, _) in enumerate(mi) if l_ is not None and n1 >= 100]
        q = np.ones(len(pres_list)); q[tested] = bh([mi[i][2] for i in tested])
        out = []
        dec = win["MINE"] | win["VERIFY"]
        for i in tested:
            lm, nm_, _ = mi[i]
            lv, nv, _ = lift(pres_list[i], win["VERIFY"])
            lh, nh, _ = lift(pres_list[i], win["HOLDOUT"])
            th = [lift(pres_list[i], dec & (h3 == t))[0] for t in range(3)]
            ll, nl, _ = lift(pres_list[i], dec & liq)
            sg = 1 if lm > 0 else -1
            ok = (abs(lm) >= 8 and q[i] <= 0.10 and lv is not None and sg * lv >= 5 and nv >= 100
                  and all(t is not None and sg * t >= 3 for t in th) and ll is not None and sg * ll >= 3)
            out.append({"atom": labels[i], "mine_lift": round(lm, 1), "mine_n": nm_, "q": round(float(q[i]), 4),
                        "verify_lift": None if lv is None else round(lv, 1), "verify_n": nv,
                        "holdout_lift": None if lh is None else round(lh, 1), "holdout_n": nh,
                        "h_terciles": [None if t is None else round(t, 1) for t in th],
                        "liquid500_lift": None if ll is None else round(ll, 1), "liquid500_n": nl,
                        "two_era": labels[i] in two_era, "passes": bool(ok), "side": "success" if sg > 0 else "failure"})
        log(family, "tested", len(tested), "pass", sum(o["passes"] for o in out))
        return out

    singles = evaluate([P[:, i] for i in range(P.shape[1])], keys, "singles")
    top = sorted([o for o in singles], key=lambda o: -abs(o["mine_lift"]))[:50]
    idx = {k: i for i, k in enumerate(keys)}
    pair_pres, pair_lab = [], []
    for a, b in combinations([o["atom"] for o in top], 2):
        pair_pres.append(P[:, idx[a]] & P[:, idx[b]]); pair_lab.append(f"{a} & {b}")
    pairs = evaluate(pair_pres, pair_lab, "pairs")
    sl = {o["atom"]: o["mine_lift"] for o in singles}
    for o in pairs:
        a, b = o["atom"].split(" & ")
        o["interaction_mine"] = round(o["mine_lift"] - (max(sl[a], sl[b]) if o["mine_lift"] > 0 else min(sl[a], sl[b])), 1)
    base = {w: round(float(succ[m].mean()) * 100, 1) for w, m in win.items()}
    R = {"events": int(len(oL)), "base_success_%": base, "atoms_tested": len(keys),
         "singles_pass": [o for o in singles if o["passes"]], "pairs_pass": [o for o in pairs if o["passes"]],
         "top_singles_by_mine_lift": sorted(singles, key=lambda o: -o["mine_lift"])[:25],
         "bottom_singles_by_mine_lift": sorted(singles, key=lambda o: o["mine_lift"])[:25],
         "top_pairs_by_mine_lift": sorted(pairs, key=lambda o: -o["mine_lift"])[:25]}
    json.dump(R, open(f"{H}/RESULT.json", "w"), indent=1, ensure_ascii=False)
    log("base success %", base)
    for o in R["singles_pass"] + R["pairs_pass"]:
        log("PASS", o["side"], o["atom"], "MINE", o["mine_lift"], "VER", o["verify_lift"], "HOLD", o["holdout_lift"], "H3", o["h_terciles"], "L5", o["liquid500_lift"])
    log("done")


if __name__ == "__main__":
    main()
