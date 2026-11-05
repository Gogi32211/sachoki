"""GATE_STACK_V1 — the sealed test (spec.json / SPEC.md). Needs data/fires_A.parquet, data/fires_B.parquet (features.py, no outcomes).
usage: backend/.venv/bin/python research_out/gate_stack_v1/test.py <seal16>"""
import os, sys, json, hashlib, time
H = os.path.dirname(os.path.abspath(__file__)); ROOT = os.path.dirname(os.path.dirname(H))
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]; assert SEAL == sys.argv[1], SEAL
sys.path.insert(0, os.path.join(ROOT, "backend"))
import numpy as np, pandas as pd
from analytics.engine import Store

t0 = time.time(); log = lambda *a: print(f"[{time.time()-t0:5.0f}s]", *a, flush=True)
SPEC = json.load(open(f"{H}/spec.json")); ALPHA = 0.005; MAXM = 1.20
ACT = SPEC["gates_tested"]["veto"] + SPEC["gates_tested"]["size"]
INS = {"gate_sub200", "gate_vol_adjacency", "gate_hurst_rough", "gate_pinned", "gate_h1dr", "gate_sector_lag", "gate_wk_evidence", "gate_wk_repeat"}
st = Store.get(); D = len(st.days); day = np.asarray(st.day).astype(np.int64)
A = np.asarray(st.Akind["book60"], np.float64); M = np.asarray(st.Mkind["book60"]); band = np.asarray(st.dense_arr("C:band"))
ok = np.asarray(st.elig) & np.isfinite(A) & (M >= 0) & (M <= D - 1)


def load(part):
    F = pd.read_parquet(f"{H}/data/fires_{part}.parquet"); r = F.row.to_numpy()
    F = F[ok[r]].reset_index(drop=True); F["A"] = A[F.row]; F["d"] = day[F.row]; F["band"] = band[F.row]
    return F


def w_of(F, drop=None):
    w = np.ones(len(F)); veto = np.zeros(len(F), bool)
    for g in ACT:
        if g == drop:
            continue
        veto |= F[f"{g}__veto"].to_numpy(bool); w *= F[f"{g}__mult"].to_numpy(float)
    return np.where(veto, 0.0, np.minimum(w, MAXM))


def lift_days(F, w):
    """per day: Σ w·A / Σ w − mean A (Σ w = 0 → the day earns 0)."""
    d = F.d.to_numpy(); a = F.A.to_numpy()
    n = np.bincount(d, minlength=D); sa = np.bincount(d, a, D); sw = np.bincount(d, w, D); swa = np.bincount(d, w * a, D)
    v = n > 0; eq = np.where(v, sa / np.maximum(n, 1), np.nan)
    wt = np.where(sw > 0, swa / np.where(sw > 0, sw, 1), 0.0)
    return np.where(v, wt - eq, np.nan)


def boot(x, B=2000, mb=20, seed=20261124):
    z = x[np.isfinite(x)]; T = len(z); rng = np.random.default_rng(seed); out = np.empty(B)
    ar = np.arange(T)
    for b in range(B):                                     # stationary bootstrap, vectorised: position = last block start + offset
        starts = rng.random(T) < 1.0 / mb; starts[0] = True; jumps = rng.integers(T, size=T)
        s0 = np.maximum.accumulate(np.where(starts, ar, 0)); idx = (jumps[s0] + (ar - s0)) % T
        out[b] = z[idx].mean()
    return float(z.mean()), float(np.quantile(out, ALPHA)), float(np.quantile(out, 1 - ALPHA)), int(T)


def yearly(x):
    yr = np.array([int(s[:4]) for s in st.days]); out = {}
    for y in np.unique(yr[np.isfinite(x)]):
        m = (yr == y) & np.isfinite(x); out[int(y)] = round(float(x[m].mean()), 3)
    return out


res = {"seal": SEAL, "run": time.strftime("%FT%T")}
for part in ("A", "B"):
    F = load(part); log("part", part, "fires", len(F), "days", F.d.nunique(), st.days[F.d.min()], "→", st.days[F.d.max()])
    wf = w_of(F); L = lift_days(F, wf); m, lo, hi, T = boot(L)
    P = {"fires": int(len(F)), "days": T, "stack_lift": round(m, 3), "stack_ci": [round(lo, 3), round(hi, 3)], "stack_years": yearly(L),
         "equal_mean_A": round(float(F.A.mean()), 3), "weighted_mean_A": round(float((wf * F.A).sum() / max(wf.sum(), 1e-9)), 3),
         "vetoed_pct": round(float((wf == 0).mean() * 100), 2), "mean_weight": round(float(wf.mean()), 3),
         "first_test_STOP": bool(m <= 0), "bands": {}}
    for b in range(3):
        Fb = F[F.band == b]
        if len(Fb):
            P["bands"][["<$21", "$21-89", ">=$89"][b]] = round(float(np.nanmean(lift_days(Fb, w_of(Fb)))), 3)
    G = {}
    for g in ACT:
        app = F[f"{g}__app"].to_numpy(bool)
        if not app.any():
            G[g] = {"computable": False}; continue
        Ld = L - lift_days(F, w_of(F, drop=g)); dm, dlo, dhi, dT = boot(Ld)
        touch = F[f"{g}__veto"].to_numpy(bool) | (F[f"{g}__mult"].to_numpy(float) != 1.0)
        G[g] = {"computable": True, "delta": round(dm, 4), "ci": [round(dlo, 4), round(dhi, 4)], "days": dT,
                "verdict": "KEEP" if dlo > 0 else "HARMFUL" if dhi < 0 else "REDUNDANT",
                "touch_pct": round(float(touch.mean() * 100), 2), "applicable_pct": round(float(app.mean() * 100), 1),
                "A_touched": round(float(F.A[touch].mean()), 3) if touch.any() else None, "A_untouched": round(float(F.A[~touch].mean()), 3),
                "in_sample_2021_26": g in INS, "years": yearly(Ld)}
        log(part, g, G[g]["verdict"], "Δ", G[g]["delta"], G[g]["ci"], "touch", G[g]["touch_pct"], "%")
    P["gates"] = G
    tm = {g: (F[f"{g}__veto"].to_numpy(bool) | (F[f"{g}__mult"].to_numpy(float) != 1.0)) for g in ACT if G[g].get("computable")}
    P["overlap_jaccard"] = {f"{a}~{b}": round(float((tm[a] & tm[b]).sum() / max((tm[a] | tm[b]).sum(), 1)), 3)
                            for i, a in enumerate(tm) for b in list(tm)[i + 1:] if (tm[a] | tm[b]).any()}
    res[part] = P
    log("part", part, "STACK lift", P["stack_lift"], P["stack_ci"], "vetoed", P["vetoed_pct"], "%", "years", P["stack_years"])
for g in ACT:
    a = res["A"]["gates"].get(g, {}); b = res["B"]["gates"].get(g, {})
    v = a.get("verdict", "n/a")
    if v == "KEEP" and b.get("computable"):
        v = "KEEP-REPLICATED" if b.get("delta", 0) > 0 else "KEEP (not replicated 2004-21)"
    res.setdefault("verdicts", {})[g] = v
res["k_keep"] = sum(1 for v in res["verdicts"].values() if v.startswith("KEEP")); res["verdict"] = res["verdicts"]
json.dump(res, open(f"{H}/RESULT.json", "w"), indent=1, ensure_ascii=False)
log("DONE", res["verdicts"])
