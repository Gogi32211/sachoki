"""EMA89_GATE_V1 — the sealed test (spec.json / SPEC.md). usage: backend/.venv/bin/python research_out/ema89_gate_v1/test.py <seal16>"""
import os, sys, json, hashlib, time, re
H = os.path.dirname(os.path.abspath(__file__)); ROOT = os.path.abspath(os.path.join(H, "..", ".."))
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]; assert SEAL == sys.argv[1], SEAL
sys.path.insert(0, os.path.join(ROOT, "backend")); sys.path.insert(0, os.path.join(ROOT, "research_out", "protocol_v2"))
import numpy as np, pandas as pd
from numba import njit
from analytics.engine import Store
from stats2 import fmb, dummies, power                                               # noqa: E402

t0 = time.time(); log = lambda *a: print(f"[{time.time()-t0:5.0f}s]", *a, flush=True)
SPEC = json.load(open(f"{H}/spec.json")); ALPHA = 0.05 / 2
assert hashlib.sha256(open(f"{H}/data/signals.json", "rb").read()).hexdigest()[:16] == "a4de0570af014780"
SIG = json.load(open(f"{H}/data/signals.json")); SEL = SIG["selected"]; FAMOF = {o["atom"]: o["family"] for o in SIG["all"]}
assert len(SEL) == 192
st = Store.get(); assert st.built == "2026-11-07T15:59:15", st.built
N = st.N; days = st.days; ND = len(days)
day = np.asarray(st.day).astype(np.int64); tid = np.asarray(st.tid); A = np.asarray(st.Akind["book60"], np.float64)
s89 = np.load(f"{H}/data/st89.npy"); d89 = np.load(f"{H}/data/dist89.npy"); a89 = np.load(f"{H}/data/age89.npy")
ok = np.asarray(st.elig) & np.isfinite(A) & (np.asarray(st.Mkind["book60"]) >= 0) & (s89 >= 0)
band = np.asarray(st.dense_arr("C:band")); spy = np.asarray(st.dense_arr("C:spy"))
WIN = SPEC["windows"]; wday = np.full(ND, -1, np.int8)
for k, w in enumerate(("MINE", "VERIFY", "HOLDOUT")):
    lo = int(np.searchsorted(days, WIN[w][0])); hi = int(np.searchsorted(days, WIN[w][1], side="right")) - 1
    wday[lo:max(lo, hi - 61) + 1] = k
ok &= wday[day] >= 0
YRD = np.array([int(x[:4]) for x in days]); BEAR = {2008, 2011, 2015, 2016, 2018, 2020, 2022}
spyd = np.full(ND, -1, np.int8); r_ = np.flatnonzero(ok); spyd[day[r_]] = spy[r_]; del r_
RN = {0: "SPY↑ calm", 1: "SPY↑ volatile", 2: "SPY↓ calm", 3: "SPY↓ volatile"}


def grp(nm):
    if FAMOF[nm] != "EDGE":
        return FAMOF[nm]
    m = re.search(r"[A-Za-z0-9+]+", nm[5:]); return "EDGE:" + (m.group(0) if m else nm[5:])


GR = {s: grp(s) for s in SEL}; GNAMES = sorted(set(GR.values())); GI = {g: i for i, g in enumerate(GNAMES)}
log("groups", len(GNAMES))
ROWS = {}
for s in SEL:
    r = np.asarray(st.atom_rows(s)); ROWS[s] = r[ok[r]].astype(np.int64)
log("rows cached", sum(len(v) for v in ROWS.values()))


def daymean(r):
    n = np.bincount(day[r], minlength=ND).astype(float); sm = np.bincount(day[r], A[r], minlength=ND)
    with np.errstate(invalid="ignore", divide="ignore"):
        return np.where(n > 0, sm / n, np.nan), n


def build(up_mask=None, row_mask=None, sigs=None):
    """→ per-signal g matrix (len(sigs) × ND) and D1 (ND)."""
    sigs = sigs or SEL; Gm = np.full((len(sigs), ND), np.nan)
    for i, s in enumerate(sigs):
        r = ROWS[s]
        if row_mask is not None:
            r = r[row_mask[r]]
        up = r[s89[r] == 1]; dn = r[s89[r] == 0]
        if up_mask is not None:
            up = up[up_mask[up]]
        mu, _ = daymean(up); md, _ = daymean(dn); Gm[i] = mu - md
    gsum = np.zeros((len(GNAMES), ND)); gcnt = np.zeros((len(GNAMES), ND))
    for i, s in enumerate(sigs):
        f = np.isfinite(Gm[i]); gsum[GI[GR[s]], f] += Gm[i, f]; gcnt[GI[GR[s]], f] += 1
    with np.errstate(invalid="ignore", divide="ignore"):
        gm = np.where(gcnt > 0, gsum / gcnt, np.nan)
        D1 = np.nanmean(gm, 0) if True else None
    return Gm, D1


@njit(cache=True)
def boot_means(x, reps, mb, seed, block):
    np.random.seed(seed); n = len(x); out = np.empty(reps)
    for r in range(reps):
        s = 0.0; i = 0
        while i < n:
            if block:
                st_ = np.random.randint(n); L = np.random.geometric(1.0 / mb)
                for j in range(min(L, n - i)):
                    s += x[(st_ + j) % n]
                i += min(L, n - i)
            else:
                s += x[np.random.randint(n)]; i += 1
        out[r] = s / n
    return out


def summ(D, m=None):
    m = np.isfinite(D) & (wday >= 0) if m is None else (m & np.isfinite(D))
    out = {}
    for k, w in enumerate(("MINE", "VERIFY", "HOLDOUT")):
        v = D[m & (wday == k)]; out[w] = {"mean": round(float(v.mean()), 3) if len(v) else None, "days": int(len(v))}
    v = D[m & (wday <= 1) & (wday >= 0)]
    out["pooled"] = {"mean": round(float(v.mean()), 3) if len(v) else None, "median": round(float(np.median(v)), 3) if len(v) else None, "days": int(len(v))}
    return out


def full(D, name):
    f = np.isfinite(D) & (wday >= 0) & (wday <= 1); x = D[f]
    R = summ(D)
    R["block_bound"] = round(float(np.percentile(boot_means(x, 2000, 20, 20261124, True), 100 * ALPHA)), 3)
    R["day_bound"] = round(float(np.percentile(boot_means(x, 2000, 20, 20261124, False), 100 * ALPHA)), 3)
    yrs = {}
    for y in range(2004, 2027):
        v = D[np.isfinite(D) & (YRD == y) & (wday >= 0)]
        if len(v):
            yrs[y] = {"mean": round(float(v.mean()), 3), "days": int(len(v)), "sum": float(v.sum()), "bear": y in BEAR}
    R["years"] = {y: {k: v for k, v in d.items() if k != "sum"} for y, d in yrs.items()}
    y18 = [yrs[y] for y in range(2004, 2022) if y in yrs]
    R["years_pos"] = f"{sum(d['mean'] > 0 for d in y18)}/{len(y18)}"
    pos = sum(max(d["sum"], 0) for d in y18); R["max_year_share"] = round(max(max(d["sum"], 0) for d in y18) / pos, 3) if pos > 0 else None
    R["regime"] = {RN[k]: summ(D, spyd == k)["pooled"] for k in RN}
    R["holdout_regime"] = {RN[k]: summ(D, spyd == k)["HOLDOUT"] for k in RN}
    p, mi, ve, ho = R["pooled"]["mean"], R["MINE"]["mean"], R["VERIFY"]["mean"], R["HOLDOUT"]["mean"]
    npos = sum(d["mean"] > 0 for d in y18)
    if p >= 0.5 and R["block_bound"] > 0 and mi > 0 and ve > 0 and (ho or -1) > 0 and npos >= 12 and (R["max_year_share"] or 1) <= 0.25 and R["pooled"]["days"] >= 200:
        R["verdict"] = "SUPPORTED"
    elif p >= 0.3 and R["day_bound"] > 0 and mi > 0 and ve > 0:
        R["verdict"] = "WEAK"
    else:
        R["verdict"] = "NULL"
    log(name, "pooled", p, "MINE", mi, "VERIFY", ve, "HOLDOUT", ho, "block", R["block_bound"], "day", R["day_bound"], "yrs", R["years_pos"], "→", R["verdict"])
    return R


RES = {"seal": SEAL, "n_signals": len(SEL), "groups": len(GNAMES)}
Gm, D1 = build()
# general gate on all eligible rows
ra = np.flatnonzero(ok); mu, _ = daymean(ra[s89[ra] == 1]); md, _ = daymean(ra[s89[ra] == 0]); G = mu - md; del ra
# ── first test ──
ps = {}
for i, s in enumerate(SEL):
    g = Gm[i]; ps[s] = {w: (round(float(np.nanmean(g[(wday == k) & np.isfinite(g)])), 3) if ((wday == k) & np.isfinite(g)).sum() else None)
                        for k, w in enumerate(("MINE", "VERIFY", "HOLDOUT"))}
med = float(np.median([ps[s]["MINE"] for s in SEL if ps[s]["MINE"] is not None]))
STOP = med < 0.25
RES["first_test"] = {"median_MINE_per_signal_delta": round(med, 3), "share_signals_MINE_pos": round(float(np.mean([ps[s]["MINE"] > 0 for s in SEL if ps[s]["MINE"] is not None])), 3), "STOP": bool(STOP)}
log("FIRST TEST median per-signal MINE delta", round(med, 3), "STOP" if STOP else "pass")
RES["G_all_bars"] = summ(G)
log("general gate all bars", RES["G_all_bars"])
RES["H1"] = full(D1, "H1 D1"); RES["H2"] = full(D1 - G, "H2 D2")
if STOP:
    RES["H1"]["verdict_final"] = RES["H2"]["verdict_final"] = "NULL (first-test STOP)"
else:
    RES["H1"]["verdict_final"] = RES["H1"]["verdict"]; RES["H2"]["verdict_final"] = RES["H2"]["verdict"]
# marks vs edge
MK = [s for s in SEL if FAMOF[s] != "EDGE"]; ED = [s for s in SEL if FAMOF[s] == "EDGE"]
RES["marks_only"] = summ(build(sigs=MK)[1]); RES["edge_only"] = summ(build(sigs=ED)[1])
log("marks only", RES["marks_only"]["pooled"], "| edge only", RES["edge_only"]["pooled"])
# dynamics + distance
RES["age"] = {}
for nm, lo, hi in (("1-5", 1, 5), ("6-20", 6, 20), (">=21", 21, 10**6)):
    RES["age"][nm] = summ(build(up_mask=(a89 >= lo) & (a89 <= hi))[1]); log("age", nm, RES["age"][nm]["pooled"], {w: RES["age"][nm][w]["mean"] for w in ("MINE", "VERIFY", "HOLDOUT")})
RES["distance"] = {}
for nm, lo, hi in (("0-5%", 0, 0.05), ("5-15%", 0.05, 0.15), (">15%", 0.15, 99)):
    RES["distance"][nm] = summ(build(up_mask=(d89 > lo) & (d89 <= hi))[1]); log("dist", nm, RES["distance"][nm]["pooled"], {w: RES["distance"][nm][w]["mean"] for w in ("MINE", "VERIFY", "HOLDOUT")})
RES["bands"] = {}
for k, nm in enumerate(("<$21", "$21-89", ">=$89")):
    RES["bands"][nm] = summ(build(row_mask=band == k)[1]); log("band", nm, RES["bands"][nm]["pooled"], {w: RES["bands"][nm][w]["mean"] for w in ("MINE", "VERIFY", "HOLDOUT")})
# ── per-signal table ──
tab = []
for i, s in enumerate(SEL):
    g = Gm[i]; f = np.isfinite(g) & (wday >= 0) & (wday <= 1); x = g[f]
    bm = boot_means(x, 1000, 20, 20261124, True); p2 = float(min(1.0, 2 * min((bm <= 0).mean(), (bm >= 0).mean()) + 1e-3))
    r = ROWS[s]; rmv = r[wday[day[r]] <= 1]; up = rmv[s89[rmv] == 1]; dn = rmv[s89[rmv] == 0]
    tab.append({"signal": s, "group": GR[s], **{w: ps[s][w] for w in ("MINE", "VERIFY", "HOLDOUT")}, "pooled": round(float(x.mean()), 3), "days": int(len(x)),
                "block_bound": round(float(np.percentile(bm, 100 * ALPHA)), 3), "p2": p2, "above_share": round(len(up) / max(len(rmv), 1), 3),
                "A_up_mean": round(float(A[up].mean()), 3) if len(up) else None, "A_dn_mean": round(float(A[dn].mean()), 3) if len(dn) else None,
                "A_up_median": round(float(np.median(A[up])), 3) if len(up) else None, "A_dn_median": round(float(np.median(A[dn])), 3) if len(dn) else None})
pv = np.array([t["p2"] for t in tab]); o = np.argsort(pv); q = np.empty(len(pv)); m = len(pv)
q[o] = np.minimum.accumulate((pv[o] * m / np.arange(1, m + 1))[::-1])[::-1]
for t, qq in zip(tab, q):
    t["q"] = round(float(min(qq, 1)), 4); ho_ok = lambda sg: t["HOLDOUT"] is None or sg * t["HOLDOUT"] > 0
    t["label"] = ("HELPS" if (t["MINE"] or 0) > 0 and (t["VERIFY"] or 0) > 0 and ho_ok(1) and t["pooled"] >= 0.5 and t["q"] <= 0.10 else
                  "HURTS" if (t["MINE"] or 0) < 0 and (t["VERIFY"] or 0) < 0 and ho_ok(-1) and t["pooled"] <= -0.5 and t["q"] <= 0.10 else "")
RES["per_signal"] = sorted(tab, key=lambda t: -t["pooled"])
log("per-signal HELPS", sum(t["label"] == "HELPS" for t in tab), "HURTS", sum(t["label"] == "HURTS" for t in tab), "pos pooled", sum(t["pooled"] > 0 for t in tab), "/", len(tab))
# ── power ──
xm = D1[np.isfinite(D1) & (wday == 0)]
RES["power"] = power(xm, 1000, alpha=ALPHA, bar_mean=0.5, true_effects=(0.25, 0.5, 1.0), halves=False)
log("power MDE", RES["power"]["MDE"], RES["power"]["MDE_by_days"])
# ── Fama-MacBeth on unique fire rows ──
U = np.zeros(N, bool)
for s in SEL:
    U[ROWS[s]] = True
U &= wday[day] >= 0
if U.sum() > 12_000_000:
    rng = np.random.default_rng(20261124); keep = rng.random(N) < 12_000_000 / U.sum(); U &= keep; RES["fmb_sample"] = "random 12M of union rows"
idx = np.flatnonzero(U); log("FMB rows", len(idx))
y = A[idx]; dd = day[idx]; sg = (s89[idx] == 1).astype(np.float32)
C1 = np.hstack([dummies(np.asarray(st.dense_arr(nm))[idx]) for nm in ("P:ret60", "P:rsi", "C:band", "C:atrq")])
Wd = {w: (int(np.flatnonzero(wday == k)[0]), int(np.flatnonzero(wday == k)[-1])) for k, w in enumerate(("MINE", "VERIFY", "HOLDOUT"))}
f1, _, _ = fmb(y, dd, sg, C1, np.ones(len(idx), bool), day_labels=days, windows=Wd); RES["fmb_ctrl"] = f1; log("FMB ctrl", {k: f1[k] for k in ("all", "MINE", "VERIFY", "HOLDOUT") if k in f1})
C2 = np.hstack([C1, dummies(np.asarray(st.dense_arr("P:e200"))[idx])])
f2, _, _ = fmb(y, dd, sg, C2, np.ones(len(idx), bool), day_labels=days, windows=Wd); RES["fmb_ctrl_e200"] = f2; log("FMB +e200", {k: f2[k] for k in ("all", "MINE", "VERIFY", "HOLDOUT") if k in f2})
json.dump(RES, open(f"{H}/RESULT.json", "w"), ensure_ascii=False, indent=1, default=str)
log("done")
