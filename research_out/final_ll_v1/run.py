"""FINAL_LL_V1 — descriptive: which app signals mark a lower low (LL) and does the FINAL LL of a decline differ from the intermediate
ones that are followed by a short pullback and another LL? User 2026-12-09 ("LL ze gvaqvs mokle pullbakebi … romeli signalebi
axasiatebs … gamoirCeva ramiti sul qveda LL"), 5-line plan approved ("ki, daiwye"). Prior: research_out bottom-identification week
(2026-10-12..14: signals at new lows = the reversal candle; ⚖️ evidence ladder identifies, does not pay).

Events: every typed LL pivot p of the app's swing chips (3-3, known on c = p + 3; same scan as ll_count_turn_v1, parity 60/60) with a
known LL run m (lower lows in a row since the last HL) and Book21 ok at c; 120 bars after p must exist.
Label: FINAL = no bar in p+1 … p+120 trades below low_p AND the highest high there reaches low_p + 4 ATR_p; INTERMEDIATE = some bar in
p+1 … p+120 trades below low_p; STALL (neither) dropped and counted.
Atoms (Analytics lake, 2004+ history): sparse marks present on any bar p … c; dense P:/C: values on c. Joined by (ticker, date).
Controls (strata): bounce at c = (close_c − low_p) / ATR_p terciles × close location of the LL bar (close − low) / (high − low)
terciles × m (1, 2, 3+) = 27 cells. Matched Δ = Σ w_k (P(final | atom, k) − P(final | no atom, k)), w = atom share; CMH test.
Pre-registered: an atom MARKS THE FINAL LL (or the intermediate one, negative) if MINE (2004-12) matched Δ ≥ +3 pp with BH-FDR
q ≤ 0.10 (CMH p over all atoms with ≥ 200 events in MINE), VERIFY (2013-21) ≥ +3 pp same sign, and ≥ +3 pp same sign inside each
bounce tercile (MINE + VERIFY pooled, strata = CLV × m). HOLDOUT 2022-26 and liquid-500 reported.
usage (repo root): nice -n 10 backend/.venv/bin/python research_out/final_ll_v1/run.py
"""
import json
import os
import sys
import time

import numpy as np
import pandas as pd
from numba import njit

H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H)
sys.path.insert(0, f"{RO}/ll_count_turn_v1")
import run as LLC  # noqa: E402  (scan_lows; puts protocol_v2 on the path)

LAKE = "/Volumes/QUANT_RESEARCH/source_data/analytics_lake"
t0 = time.time()
log = lambda *a: print(f"[{time.time() - t0:5.0f}s]", *a, flush=True)
WIN = {"MINE": ("2004-01-02", "2012-12-31"), "VERIFY": ("2013-01-02", "2021-12-31"), "HOLDOUT": ("2022-01-03", "2026-10-28")}
HZ = 120


@njit(cache=False)
def label(h, l, ends_of, p, atr):
    n = len(p); lab = np.zeros(n, np.int8); nxt = np.full(n, -1, np.int64); bounce = np.full(n, np.nan); rise = np.full(n, np.nan)
    for x in range(n):
        q = p[x]; e = q + 1 + HZ
        if e > ends_of[q]:
            lab[x] = -1; continue
        lo = l[q]; hi = lo; brk = -1
        for j in range(q + 1, e):
            if l[j] < lo:
                brk = j; break
            if h[j] > hi:
                hi = h[j]
        if brk >= 0:
            lab[x] = 2; nxt[x] = brk - q; bounce[x] = (hi - lo) / atr[x]
        else:
            rise[x] = (hi - lo) / atr[x]
            lab[x] = 1 if hi >= lo + 4 * atr[x] else 3
    return lab, nxt, bounce, rise


def cmh(a, n1, m1, N):
    """Cochran–Mantel–Haenszel over strata (arrays per stratum): a = atom & final, n1 = atom, m1 = final, N = all."""
    from math import erf, sqrt
    ok = N > 1
    a, n1, m1, N = a[ok], n1[ok], m1[ok], N[ok]
    E = n1 * m1 / N; V = n1 * (N - n1) * m1 * (N - m1) / (N * N * (N - 1))
    v = V.sum()
    if v <= 0:
        return 1.0
    z = (a.sum() - E.sum()) / sqrt(v)
    return 2 * (1 - 0.5 * (1 + erf(abs(z) / sqrt(2))))


def bh(p):
    p = np.asarray(p, float); n = len(p); o = np.argsort(p); q = np.empty(n)
    r = p[o] * n / (np.arange(n) + 1); q[o] = np.minimum.accumulate(r[::-1])[::-1]
    return np.minimum(q, 1.0)


def main():
    bk = LLC.Book21(first="2004-01-02", last="2026-10-28")
    tk = bk.tk; D = bk.D; starts = np.r_[0, np.flatnonzero(tk[1:] != tk[:-1]) + 1]; ends = np.r_[starts[1:], len(tk)]
    dv = bk.c * bk.B.avg_vol_20d.to_numpy(float)
    rk = pd.Series(np.where(bk.ok, dv, np.nan)).groupby(bk.D).rank(ascending=False, method="first").to_numpy()
    L5 = bk.ok & (rk <= 500)
    row, ser, typ, mm, piv, hhp = LLC.scan_lows(bk.h, bk.l, starts, ends)
    sel = (typ == LLC.LL_) & (mm >= 1)
    c = row[sel]; m = mm[sel]; p = c - 3
    keep = bk.ok[c]
    c, m, p = c[keep], m[keep], p[keep]
    atr = bk.atrp[p] * bk.c[p]
    lab, nxt, bounce_i, rise_f = label(bk.h, bk.l, bk.ends_of, p, atr)
    log("LL events (ok at c)", len(p), {k: int((lab == v).sum()) for v, k in ((1, "FINAL"), (2, "INTERMEDIATE"), (3, "STALL"), (-1, "no 120 bars"))})
    use = np.isin(lab, (1, 2))
    c, m, p, atr, lab, nxt, bounce_i, rise_f = (x[use] for x in (c, m, p, atr, lab, nxt, bounce_i, rise_f))
    fin = lab == 1
    bnc = (bk.c[c] - bk.l[p]) / atr
    rng_ = bk.h[p] - bk.l[p]; clv = np.where(rng_ > 0, (bk.c[p] - bk.l[p]) / rng_, 0.5)
    mb = np.minimum(m, 3) - 1
    end_d = D[np.minimum(p + 1 + HZ, bk.ends_of[p] - 1)]
    W = {w: (D[c] >= a) & (end_d <= b) for w, (a, b) in WIN.items()}
    bcut = np.percentile(bnc[W["MINE"]], [33.33, 66.67]); ccut = np.percentile(clv[W["MINE"]], [33.33, 66.67])
    b3 = np.digitize(bnc, bcut); c3 = np.digitize(clv, ccut)
    strat = b3 * 9 + c3 * 3 + mb                     # 27 cells
    strat_in_b = c3 * 3 + mb                         # 9 cells inside a bounce tercile
    liq = L5[c]
    R = {"events": int(len(c)), "final_share_%": {w: round(float(fin[W[w]].mean()) * 100, 1) for w in WIN},
         "cuts": {"bounce_atr": bcut.round(3).tolist(), "clv": ccut.round(3).tolist()}}
    # ── the controls themselves (descriptive)
    dec = W["MINE"] | W["VERIFY"]
    R["P_final_by_m"] = {f"LL{k + 1}" if k < 2 else "LL3+": round(float(fin[dec & (mb == k)].mean()) * 100, 1) for k in range(3)}
    R["P_final_by_bounce_tercile"] = [round(float(fin[dec & (b3 == t)].mean()) * 100, 1) for t in range(3)]
    R["P_final_by_clv_tercile"] = [round(float(fin[dec & (c3 == t)].mean()) * 100, 1) for t in range(3)]
    inter = dec & ~fin
    R["intermediate_pullback"] = {"bars_to_next_LL_median": float(np.median(nxt[inter])), "bounce_atr_median": round(float(np.nanmedian(bounce_i[inter])), 2),
                                  "bounce_pct_median": round(float(np.nanmedian((bounce_i * atr / bk.l[p])[inter])) * 100, 1)}
    R["final_rise_atr_median"] = round(float(np.nanmedian(rise_f[dec & fin])), 2)
    log("events used", len(c), "final %", R["final_share_%"], "| by m", R["P_final_by_m"], "| by bounce", R["P_final_by_bounce_tercile"],
        "| by CLV", R["P_final_by_clv_tercile"], "| pullback", R["intermediate_pullback"], "| final rise ATR", R["final_rise_atr_median"])
    # ── lake join
    import duckdb
    ev = pd.DataFrame({"k": np.arange(len(c)), "t": tk[c], "dP": D[p], "dC": D[c]})
    con = duckdb.connect(); con.register("ev", ev)
    J = con.execute(f"""WITH b AS (SELECT ticker, CAST(d AS VARCHAR) d, file_row_number AS rid FROM read_parquet('{LAKE}/bars_1d.parquet', file_row_number = true)
                          WHERE ticker IN (SELECT DISTINCT t FROM ev))
                        SELECT ev.k, x.rid AS rP, y.rid AS rC FROM ev JOIN b x ON x.ticker = ev.t AND x.d = ev.dP
                        JOIN b y ON y.ticker = ev.t AND y.d = ev.dC""").fetchdf(); con.close()
    rP = np.full(len(c), -1, np.int64); rC = np.full(len(c), -1, np.int64)
    rP[J.k.to_numpy()] = J.rP.to_numpy(); rC[J.k.to_numpy()] = J.rC.to_numpy()
    okj = (rP >= 0) & (rC >= 0) & ((rC - rP) == 3)
    log("lake join", int(okj.sum()), "of", len(c))
    meta = json.load(open(f"{LAKE}/atoms/atoms.json")); names = meta["names"]; cov = meta["coverage"]
    indptr = np.load(f"{LAKE}/atoms/indptr.npy"); rows = np.load(f"{LAKE}/atoms/rows.npy", mmap_mode="r")
    NS = 27; Wm = {w: W[w] & okj for w in WIN}

    def cells(pres, msk, st, ns):
        a = np.bincount(st[msk & pres & fin], minlength=ns).astype(float); n1 = np.bincount(st[msk & pres], minlength=ns).astype(float)
        m1 = np.bincount(st[msk & fin], minlength=ns).astype(float); N = np.bincount(st[msk], minlength=ns).astype(float)
        return a, n1, m1, N

    def matched(a, n1, m1, N):
        n0 = N - n1; b0 = m1 - a; ok = (n1 > 0) & (n0 > 0)
        if n1[ok].sum() < 30:
            return None
        w = n1[ok] / n1[ok].sum()
        return float((w * (a[ok] / n1[ok] - b0[ok] / n0[ok])).sum() * 100)

    out = []
    def evaluate(nm, pres):
        if (pres & Wm["MINE"]).sum() < 200:
            return
        o = {"atom": nm}
        for w in WIN:
            cl = cells(pres, Wm[w], strat, NS)
            o[w] = (None if cl[1].sum() == 0 else round(matched(*cl), 1) if matched(*cl) is not None else None, int(cl[1].sum()))
            if w == "MINE":
                o["p"] = cmh(*cl)
        o["raw_mine"] = round(float(fin[Wm["MINE"] & pres].mean() - fin[Wm["MINE"] & ~pres].mean()) * 100, 1)
        o["bounce_terciles"] = [None if (v := matched(*cells(pres, (Wm["MINE"] | Wm["VERIFY"]) & (b3 == t), strat_in_b, 9))) is None else round(v, 1) for t in range(3)]
        cl5 = cells(pres, (Wm["MINE"] | Wm["VERIFY"]) & liq, strat, NS); v5 = matched(*cl5)
        o["liquid500"] = None if v5 is None else round(v5, 1)
        out.append(o)

    for j, nm in enumerate(names):
        if not (cov.get(nm) or {}).get("hist"):
            continue
        Rr = np.asarray(rows[indptr[j]:indptr[j + 1]])
        if len(Rr) < 1000:
            continue
        pres = okj & (np.searchsorted(Rr, rC, side="right") > np.searchsorted(Rr, rP, side="left"))
        evaluate(nm, pres)
    for f in sorted(x[:-4] for x in os.listdir(f"{LAKE}/atoms/dense") if x.endswith(".npy")):
        v = np.asarray(np.load(f"{LAKE}/atoms/dense/{f}.npy", mmap_mode="r")[np.where(rC >= 0, rC, 0)])
        for val in sorted(set(v.tolist()) - {-1}):
            evaluate(f"{f}={val}", okj & (v == val))
    q = bh([o["p"] for o in out])
    for o, qq in zip(out, q):
        o["q"] = round(float(qq), 4)
        lm, lv = o["MINE"][0], o["VERIFY"][0]
        sg = 1 if (lm or 0) > 0 else -1
        o["side"] = "final" if sg > 0 else "intermediate"
        o["passes"] = bool(lm is not None and abs(lm) >= 3 and qq <= 0.10 and lv is not None and sg * lv >= 3
                           and all(t is not None and sg * t >= 3 for t in o["bounce_terciles"]))
    passed = sorted([o for o in out if o["passes"]], key=lambda o: -abs(o["VERIFY"][0]))
    R["atoms_tested"] = len(out); R["passed"] = passed
    R["evidence_atoms"] = [o for o in out if "⚖" in o["atom"]]
    R["top_raw_mine"] = sorted(out, key=lambda o: -abs(o["raw_mine"]))[:25]
    json.dump(R, open(f"{H}/RESULT.json", "w"), indent=1, ensure_ascii=False, default=str)
    log("atoms tested", len(out), "pass", len(passed))
    for o in passed[:40]:
        log("PASS", o["side"], o["atom"], "MINE", o["MINE"], "VER", o["VERIFY"], "HOLD", o["HOLDOUT"], "b3", o["bounce_terciles"], "L5", o["liquid500"], "raw", o["raw_mine"], "q", o["q"])
    for o in R["evidence_atoms"]:
        log("⚖️", o["atom"], "MINE", o["MINE"], "VER", o["VERIFY"], "HOLD", o["HOLDOUT"], "raw", o["raw_mine"], "pass", o["passes"])
    log("done")


if __name__ == "__main__":
    main()
