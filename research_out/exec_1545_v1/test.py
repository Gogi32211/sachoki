"""EXEC_1545_V1 — the sealed test (spec.json / SPEC.md). usage (repo root):
    nice -n 15 backend/.venv/bin/python research_out/exec_1545_v1/test.py <seal16>"""
import hashlib
import json
import os
import sys
import time

H = os.path.dirname(os.path.abspath(__file__)); ROOT = os.path.dirname(os.path.dirname(H))
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]
assert len(sys.argv) > 1 and SEAL == sys.argv[1], f"seal mismatch: spec hashes to {SEAL}"
sys.path.insert(0, os.path.join(ROOT, "backend")); os.chdir(os.path.join(ROOT, "backend"))
import numpy as np  # noqa: E402
import pandas as pd  # noqa: E402
from numba import njit  # noqa: E402
from brain.expectation import Bars, brain_sim  # noqa: E402

t0 = time.time()
log = lambda *a: print(f"[{time.time() - t0:5.0f}s]", *a, flush=True)
SPEC = json.load(open(f"{H}/spec.json"))
A_END = SPEC["windows"]["A"][1]
COST, SEED, NB = 0.0015, SPEC["seed"], 2000

Bk = Bars(); n = Bk.n
E = pd.read_parquet(f"{H}/data/events.parquet"); S = pd.read_parquet(f"{H}/data/states.parquet")
si = Bk.index_of(S.ticker.to_numpy(), S.d.to_numpy()); S = S[si >= 0]; si = si[si >= 0]
k = Bk.o[si] / S.open15.to_numpy()
LP = np.full(n, np.nan); PP = np.full(n, np.nan); OK = np.zeros(n, bool)
LP[si] = S.low_pre.to_numpy() * k; PP[si] = S.px_pre.to_numpy() * k
OK[si] = (np.abs(S.open15.to_numpy() / Bk.o[si] - 1) <= 0.005) & S.last_bar_et.isin(["15:45", "13:00"]).to_numpy()
log("events", len(E), "states", len(S), "day_ok", int(OK.sum()))


@njit(cache=False)
def decide(o, l, c, LP, PP, OK, starts_of, ends_of, idx):
    """per event: structural stop, P0 / P1 entry bar (-1 none), flags. Mirrors brain_sim mode 0's entry + the pending.py
    invalidation (fill close at/below the structural stop = no trade)."""
    m = len(idx)
    q0 = np.full(m, -1, np.int64); q1 = np.full(m, -1, np.int64); inv0 = np.zeros(m, np.bool_); inv1 = np.zeros(m, np.bool_)
    res0 = np.zeros(m, np.bool_); res1 = np.zeros(m, np.bool_); elig = np.ones(m, np.bool_); stp = np.full(m, np.nan)
    for t in range(m):
        b = idx[t]; e = ends_of[b]; s0 = starts_of[b]; P = c[b]
        sw = 1e300
        for j in range(max(s0, b - 14), b + 1):
            if l[j] < sw:
                sw = l[j]
        st = max(min(sw * 0.995, P * 0.96), P * 0.85) if 0 < sw < P else P * 0.85
        stp[t] = st
        bl = l[b]; nb = 0
        for j in range(b + 1, min(b + 6, e)):
            nb += 1
            if not OK[j]:
                elig[t] = False
            if q0[t] < 0 and not inv0[t] and not res0[t]:
                if l[j] <= bl and c[j] > o[j]:
                    if c[j] <= st:
                        inv0[t] = True
                    else:
                        q0[t] = j
                    res0[t] = True
            if q1[t] < 0 and not inv1[t] and not res1[t] and OK[j]:
                if LP[j] <= bl and PP[j] > o[j]:
                    if PP[j] <= st:
                        inv1[t] = True
                    else:
                        q1[t] = j
                    res1[t] = True
        if nb >= 5:
            res0[t] = True; res1[t] = True
    return q0, q1, inv0, inv1, res0, res1, elig, stp


@njit(cache=False)
def sim(o, h, l, c, atrp, ends_of, q, Ein, cost):
    """Book exit after buying Ein on bar q (brain_sim mode 0 exit loop, stop = Ein x 0.85)."""
    m = len(q); ret = np.full(m, np.nan); why = np.zeros(m, np.int64)
    for t in range(m):
        j = q[t]
        if j < 0:
            continue
        Ent = Ein[t]; st = Ent * 0.85; jend = ends_of[j]
        tr = atrp[j] * 12.0
        if not (tr == tr):
            tr = 0.25
        tr = min(max(tr, 0.15), 0.60)
        Ec = Ent * (1 + cost); pk = Ent; x = np.nan; rs = 0; i = 0
        for r in range(j + 1, jend):
            i += 1
            if o[r] <= st:
                x = o[r]; rs = 1; break
            if o[r] <= pk * (1 - tr):
                x = o[r]; rs = 2; break
            if l[r] <= st:
                x = st; rs = 1; break
            if h[r] > pk:
                pk = h[r]
            ts = pk * (1 - tr)
            if l[r] <= ts:
                x = ts; rs = 2; break
            if i >= 60:
                x = c[r]; rs = 3; break
        if rs == 0:
            if i > 0:
                ret[t] = (c[min(j + i, jend - 1)] / Ec - 1 - cost) * 100
            why[t] = 4
        else:
            ret[t] = (x / Ec - 1 - cost) * 100
            why[t] = rs
    return ret, why


idx = E.b.to_numpy(np.int64)
q0, q1, inv0, inv1, res0, res1, elig, stp = decide(Bk.o, Bk.l, Bk.c, LP, PP, OK, Bk.starts_of, Bk.ends_of, idx)
E0 = np.where(q0 >= 0, Bk.c[np.maximum(q0, 0)], np.nan)
E1 = np.where(q1 >= 0, Bk.c[np.maximum(q1, 0)], np.nan)
E1b = np.where(q1 >= 0, PP[np.maximum(q1, 0)], np.nan)
r0, w0 = sim(Bk.o, Bk.h, Bk.l, Bk.c, Bk.atrp, Bk.ends_of, q0, E0, COST)
r1, w1 = sim(Bk.o, Bk.h, Bk.l, Bk.c, Bk.atrp, Bk.ends_of, q1, E1, COST)
r1b, _ = sim(Bk.o, Bk.h, Bk.l, Bk.c, Bk.atrp, Bk.ends_of, q1, E1b, COST)

# parity: P0 = brain_sim mode 0 entry + the B exit (stop = entry x 0.85), as in EXIT_COMPARE_V1
nan = np.full(len(idx), np.nan)
A = (Bk.o, Bk.h, Bk.l, Bk.c, Bk.atrp, Bk.starts_of, Bk.ends_of, idx)
flL, qL, eL, sL, _, _, _ = brain_sim(*A, nan, nan, 0, True, COST)
okL = (flL == 1) & (eL > sL)
assert np.array_equal(okL, q0 >= 0), "P0 entry differs from brain_sim mode 0"
assert np.array_equal(qL[okL], q0[okL])
flB, qB, eB, sB, rB, hB, wB = brain_sim(*A, nan, np.where(okL, eL * 0.85, np.nan), 0, True, COST)
assert np.allclose(rB[okL], r0[okL], equal_nan=True), "P0 exit differs from brain_sim"
log("parity with brain_sim OK:", int(okL.sum()), "P0 trades")

# ── first test: coverage ──
trade0 = q0 >= 0
cov = float(elig[trade0].mean())
STOP = cov < 0.70
log(f"FIRST TEST coverage {cov:.4f} (bar 0.70) → {'STOP' if STOP else 'go'}")

paired = elig & res0 & res1
fin = lambda r, q: np.where(q >= 0, np.nan_to_num(r, nan=np.nan), 0.0)
ev0, ev1, ev1b = fin(r0, q0), fin(r1, q1), fin(r1b, q1)
paired &= np.isfinite(ev0) & np.isfinite(ev1) & np.isfinite(ev1b)
D = E.d.to_numpy()


def boot(x, days, seed=SEED):
    u, inv = np.unique(days, return_inverse=True)
    Sx = np.bincount(inv, weights=x); N = np.bincount(inv).astype(float)
    dr = np.random.default_rng(seed).integers(0, len(u), (NB, len(u)))
    bm = Sx[dr].sum(1) / N[dr].sum(1)
    return {"n": int(len(x)), "days": int(len(u)), "mean": round(float(x.mean()), 4), "median": round(float(np.median(x)), 4),
            "q05": round(float(np.quantile(bm, .05)), 4), "q95": round(float(np.quantile(bm, .95)), 4)}


res = {"spec": f"seal {SEAL}", "first_test": {"coverage": round(cov, 4), "bar": 0.70, "STOP": bool(STOP),
                                              "P0_trades": int(trade0.sum()), "in_eligible_events": int((trade0 & elig).sum())},
       "sizes": {"events": int(len(E)), "eligible": int(elig.sum()), "paired": int(paired.sum())}}
if not STOP:
    m = paired; d = D[m]; gap = ev0[m] - ev1[m]
    g_all = boot(gap, d)
    hA = D[m] <= A_END
    g_A, g_B = boot(gap[hA], d[hA]), boot(gap[~hA], d[~hA])
    if g_all["mean"] >= 0.25 and g_all["q05"] > 0 and g_A["mean"] > 0 and g_B["mean"] > 0:
        verdict = "MATERIAL_GAP"
    elif g_all["q05"] > -0.25 and g_all["q95"] < 0.25:
        verdict = "NEGLIGIBLE"
    elif g_all["mean"] <= -0.25 and g_all["q95"] < 0 and g_A["mean"] < 0 and g_B["mean"] < 0:
        verdict = "EXEC_BETTER"
    else:
        verdict = "INCONCLUSIVE"
    res["H_GAP"] = {"all": g_all, "A": g_A, "B": g_B, "verdict": verdict}
    log("H_GAP", g_all, "A", g_A["mean"], "B", g_B["mean"], "→", verdict)
    # descriptive
    a0, a1 = q0[m] >= 0, q1[m] >= 0
    cat = np.where(a0 & a1 & (q0[m] == q1[m]), "same day", np.where(a0 & a1 & (q1[m] < q0[m]), "P1 earlier",
          np.where(a0 & a1, "P1 later", np.where(a0, "P0 only (missed)", np.where(a1, "P1 only (false)", "neither")))))
    agree = {}
    for cname in ("same day", "P1 earlier", "P1 later", "P0 only (missed)", "P1 only (false)", "neither"):
        mm = cat == cname
        agree[cname] = {"n": int(mm.sum()), "share": round(float(mm.mean()), 4),
                        "gap_mean": round(float(gap[mm].mean()), 3) if mm.any() else None,
                        "gap_contrib_pp": round(float(gap[mm].sum() / len(gap)), 4)}
    res["agreement"] = agree
    tr = lambda r, q: r[m][q[m] >= 0]
    res["per_trade"] = {nm: {"n": int(len(x)), "fill_rate": round(float(len(x) / m.sum()), 4), "mean": round(float(np.mean(x)), 3),
                             "median": round(float(np.median(x)), 3), "win": round(float((x > 0).mean()), 4)}
                        for nm, x in (("P0", tr(r0, q0)), ("P1", tr(r1, q1)), ("P1b_1545px", tr(r1b, q1)))}
    res["P1b_minus_P0_event"] = boot(ev1b[m] - ev0[m], d)
    res["P1b_minus_P1_event"] = boot(ev1b[m] - ev1[m], d)
    day = pd.DataFrame({"d": d, "g": gap}).groupby("d").g.sum()
    res["per_day_sum"] = {"days": int(len(day)), "mean": round(float(day.mean()), 3), "median": round(float(day.median()), 3)}
    band = np.array(["$5-21", "$21-89", "$89+"])[Bk.band[idx[m]]]
    res["bands"] = {bn: boot(gap[band == bn], d[band == bn]) for bn in ("$5-21", "$21-89", "$89+")}
    setups = E.setup.to_numpy()[m]
    vc = pd.Series(setups).value_counts()
    res["setups"] = {s: boot(gap[setups == s], d[setups == s]) for s in vc.index[:12]}
    res["exit_reasons_P0"] = {int(k_): int(v) for k_, v in zip(*np.unique(w0[m][q0[m] >= 0], return_counts=True))}
    log("agreement", agree)
    log("per_trade", res["per_trade"])
    log("P1b-P0", res["P1b_minus_P0_event"])
json.dump(res, open(f"{H}/RESULT.json", "w"), indent=1, default=str)
log("done")
