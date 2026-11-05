"""VETO_HOLDOUT_V1 — the sealed test (spec.json / SPEC.md). One read of the HOLDOUT 2023-26.
usage: backend/.venv/bin/python research_out/veto_holdout_v1/test.py <seal16>"""
import os, sys, json, hashlib, time
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H); ROOT = os.path.dirname(RO)
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]; assert SEAL == sys.argv[1], SEAL
sys.path.insert(0, os.path.join(ROOT, "backend"))
import numpy as np, pandas as pd
from analytics.engine import Store

t0 = time.time(); log = lambda *a: print(f"[{time.time()-t0:5.0f}s]", *a, flush=True)
SPEC = json.load(open(f"{H}/spec.json")); ALPHA = 0.01; Z = 2.326
st = Store.get(); N = st.N; days = st.days; D = len(days)
day = np.asarray(st.day).astype(np.int64); year = st.year[day]
A = np.asarray(st.Akind["book60"], np.float64); AI = np.asarray(st.AI["book60"], np.float64)
M = np.asarray(st.Mkind["book60"]); last = D - 1
ok = np.asarray(st.elig) & np.isfinite(A) & (M >= 0) & (M <= last)
dense = {k: np.asarray(st.dense_arr(k)) for k in ("P:ret20", "C:atrq", "C:band", "C:junk")}
h0, h1 = int(np.searchsorted(days, SPEC["windows"]["HOLDOUT"][0])), int(np.searchsorted(days, SPEC["windows"]["HOLDOUT"][1], side="right"))
HOLD = ok & (day >= h0) & (day < h1)
log("lake", N, "eligible+matured", int(ok.sum()), "HOLDOUT rows", int(HOLD.sum()), "days", days[h0], "→", days[int(day[HOLD].max())])


def rows(terms):
    sp = [t for t in terms if not t.startswith(("P:", "C:"))]
    R = st.atom_rows(sp[0])
    for t in sp[1:]:
        R = np.intersect1d(R, st.atom_rows(t), assume_unique=True)
    for t in terms:
        if t.startswith(("P:", "C:")):
            k, v = t.split(" in ")
            R = R[np.isin(dense[k][R], [int(x) for x in v.strip("{}").split(",")])]
    return R


def daymeans(R, y=A, mask=None):
    m = ok[R] if mask is None else ok[R] & mask[R]
    r = R[m]; d = day[r]; n = np.bincount(d, minlength=D).astype(float); s = np.bincount(d, y[r], D)
    v = n > 0; out = np.full(D, np.nan); out[v] = s[v] / n[v]; return out


def stat(x, w):
    z = x[w & np.isfinite(x)]
    if len(z) < 2:
        return {"mean": None, "days": int(len(z))}
    return {"mean": round(float(z.mean()), 3), "se": round(float(z.std(ddof=1) / np.sqrt(len(z))), 3), "days": int(len(z))}


def block_upper(x, w, B=2000, mb=20, seed=20261124):
    z = x[w & np.isfinite(x)]; T = len(z); rng = np.random.default_rng(seed); out = np.empty(B)
    for b in range(B):
        idx = np.empty(T, np.int64); j = rng.integers(T)
        starts = rng.random(T) < 1.0 / mb; jumps = rng.integers(T, size=T)
        for k in range(T):
            j = jumps[k] if (k == 0 or starts[k]) else (j + 1) % T; idx[k] = j
        out[b] = z[idx].mean()
    return float(np.quantile(out, 1 - ALPHA))


def inter(Rx, c, w):
    """[m(X∧c) − m(X∧¬c)] − [m(c) − m(¬c)] per day, paired; c = 'P:ret20 in {4}' style dense condition."""
    k, v = c.split(" in "); vals = [int(x) for x in v.strip("{}").split(",")]
    inc = np.isin(dense[k], vals)
    xc, xn = daymeans(Rx, mask=inc), daymeans(Rx, mask=~inc)
    U = np.flatnonzero(ok & w_rows(w)); cc = daymeans(U, mask=inc); cn = daymeans(U, mask=~inc)
    f = (xc - xn) - (cc - cn); return f


def w_rows(w):
    return w[day]


Wh = np.zeros(D, bool); Wh[h0:h1] = True
Whist = np.zeros(D, bool); Whist[: int(np.searchsorted(days, "2023-01-01"))] = True
res = {}; hit_rows = {}
for hk, hd in SPEC["hypotheses"].items():
    terms = [t for t in hd["terms"]]
    R = rows(terms); x = daymeans(R); xi = daymeans(R, AI)
    s = stat(x, Wh); r = {"terms": terms, "HOLDOUT": s, "HOLDOUT_idio": stat(xi, Wh)}
    hold_rows = R[HOLD[R]]; hit_rows[hk] = hold_rows
    r["events"] = int(len(hold_rows)); r["tickers"] = int(len(np.unique(np.asarray(st.tid[hold_rows]))))
    a = A[hold_rows]; r["median"] = round(float(np.median(a)), 3) if len(a) else None; r["win_pct"] = round(float((a > 0).mean() * 100), 1) if len(a) else None
    r["STOP"] = bool(s["mean"] is None or s["mean"] >= 0 or s["days"] < 200)
    yrs = {}
    for yy in range(2023, 2027):
        wy = Wh & (np.asarray(st.year) == yy); yrs[yy] = stat(x, wy)
    r["years"] = yrs; neg_years = sum(1 for v in yrs.values() if v["mean"] is not None and v["mean"] < 0)
    r["years_neg"] = f"{neg_years}/{sum(1 for v in yrs.values() if v['mean'] is not None)}"
    bands = {}
    for b in range(3):
        sb = stat(daymeans(R, mask=dense["C:band"] == b), Wh)
        bands[["<$21", "$21-89", ">=$89"][b]] = sb
    r["bands"] = bands; neg_bands = sum(1 for v in bands.values() if v["mean"] is not None and v["days"] >= 30 and v["mean"] < 0)
    r["J0"] = stat(daymeans(R, mask=dense["C:junk"] == 0), Wh)
    r["junk_share_pct"] = {f"J{k}": round(float((dense["C:junk"][hold_rows] == k).mean() * 100), 1) for k in range(4)} if len(hold_rows) else {}
    if "interaction" in hd:
        par = [t for t in terms if not t.startswith(("P:", "C:"))]; c = [t for t in terms if t.startswith(("P:", "C:"))][0]
        r["interaction"] = stat(inter(rows(par), c, Wh), Wh)
    if not r["STOP"]:
        r["block_upper"] = round(block_upper(x, Wh), 3); r["day_upper"] = round(s["mean"] + Z * s["se"], 3)
    else:
        r["block_upper"] = r["day_upper"] = None
    sup = (not r["STOP"] and s["mean"] <= -0.5 and r["block_upper"] < 0 and neg_years >= 3 and (r["J0"]["mean"] or 0) < 0
           and neg_bands >= 2 and s["days"] >= 200 and ("interaction" not in r or (r["interaction"]["mean"] is not None and r["interaction"]["mean"] < 0)))
    weak = (not r["STOP"] and s["mean"] <= -0.3 and r["day_upper"] < 0)
    r["verdict"] = "SUPPORTED" if sup else "WEAK" if weak else ("STOP" if r["STOP"] else "NULL")
    # descriptive: 2004-26 year table (H1: hist EDGE:G3→G3 up to 2021-09, then EDGEP:G3²)
    Rd = rows(["EDGE:G3→G3"]) if hk == "H1_G3G3" else R
    xd = daymeans(Rd); yt = {}
    for yy in range(2004, 2027):
        src = xd if (hk != "H1_G3G3" or yy <= 2021) else x
        yt[yy] = stat(src, np.asarray(st.year) == yy)["mean"]
    r["years_2004_26"] = yt
    res[hk] = r
    log(hk, r["verdict"], "HOLDOUT", s, "years", r["years_neg"], "J0", r["J0"].get("mean"), "bands neg", neg_bands,
        "inter", r.get("interaction", {}).get("mean"), "block_up", r["block_upper"])

# descriptive: overlap and Brain-candidate hit share
ks = list(hit_rows); ov = {}
for i, a in enumerate(ks):
    for b in ks[i + 1:]:
        u = len(np.union1d(hit_rows[a], hit_rows[b])); ov[f"{a}~{b}"] = round(len(np.intersect1d(hit_rows[a], hit_rows[b])) / u, 3) if u else None
cand = np.unique(np.concatenate([st.atom_rows(n) for n in st.meta["names"] if n.startswith("EDGEP:")]))
cand = cand[HOLD[cand]]; brain = {"candidate_rows": int(len(cand)), "A_all": round(float(A[cand].mean()), 3)}
for k in ks:
    hit = np.isin(cand, hit_rows[k]); brain[k] = {"hit_pct": round(float(hit.mean() * 100), 2), "A_hit": round(float(A[cand[hit]].mean()), 3) if hit.any() else None,
                                                  "A_not": round(float(A[cand[~hit]].mean()), 3), "n_hit": int(hit.sum())}
anyhit = np.isin(cand, np.unique(np.concatenate(list(hit_rows.values()))))
brain["any_veto"] = {"hit_pct": round(float(anyhit.mean() * 100), 2), "A_hit": round(float(A[cand[anyhit]].mean()), 3), "A_not": round(float(A[cand[~anyhit]].mean()), 3)}
out = {"name": SPEC["name"], "seal": SEAL, "run": time.strftime("%FT%T"), "holdout_last_fire": str(days[int(day[HOLD].max())]),
       "tests": res, "overlap_jaccard": ov, "brain_candidates": brain,
       "k_pass": sum(1 for r in res.values() if r["verdict"] == "SUPPORTED"), "k_weak": sum(1 for r in res.values() if r["verdict"] == "WEAK")}
json.dump(out, open(f"{H}/RESULT.json", "w"), indent=1, ensure_ascii=False, default=str)
log("DONE", {k: v["verdict"] for k, v in res.items()}, "brain", brain["any_veto"])

# ── descriptive robustness (spec: neighbours + horizons) ──
def hold_mean(terms, kind="book60"):
    R = rows(terms); y = np.asarray(st.Akind[kind], np.float64); Mk = np.asarray(st.Mkind[kind])
    m = np.asarray(st.elig)[R] & np.isfinite(y[R]) & (Mk[R] >= 0) & (Mk[R] <= last) & (day[R] >= h0) & (day[R] < h1); r = R[m]
    if not len(r):
        return None
    d = day[r]; n = np.bincount(d, minlength=D); s = np.bincount(d, y[r], D); v = n > 0
    return {"mean": round(float((s[v] / n[v]).mean()), 3), "days": int(v.sum())}
NB = {"H1_G3G3": [["EDGEP:G3"], ["EDGEP:G3RL"], ["EDGEP:G3²RL🟡"]],
      "H2_S2D_RET20Q5": [["PHYS:S2D", "P:ret20 in {3}"], ["PHYS:S2D", "P:ret20 in {3,4}"], ["PHYS:S2D"]],
      "H3_MKDN_RET20Q5": [["wyc_phase:MKDN", "P:ret20 in {3}"], ["wyc_phase:MKDN", "P:ret20 in {3,4}"], ["wyc_phase:MKDN"]],
      "H4_G3N_GAP": [[n] for n in st.meta["names"] if n.startswith("bar_gap_range:G3") and n != "bar_gap_range:G3-N"],
      "H5_DISTTR_ATRQ1": [["PHYS:W:DIST-TR", "C:atrq in {1}"], ["PHYS:W:DIST-TR", "C:atrq in {0,1,2}"], ["PHYS:W:DIST-TR"]]}
rob = {}
for hk, alts in NB.items():
    rob[hk] = {"neighbours": {" ∧ ".join(t): hold_mean(t) for t in alts if all(x in st.idx or x.startswith(("P:", "C:")) for x in t)},
               "horizons": {k: hold_mean(SPEC["hypotheses"][hk]["terms"], k) for k in ("h5", "h10", "h20", "book60")}}
    log("robust", hk, rob[hk])
out["robustness"] = rob
json.dump(out, open(f"{H}/RESULT.json", "w"), indent=1, ensure_ascii=False, default=str)
