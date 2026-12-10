"""P89_LADDER_V1 — sealed test. usage (repo root):
    nice -n 10 backend/.venv/bin/python research_out/p89_ladder_v1/test.py <seal16> > research_out/p89_ladder_v1/test.out 2>&1"""
import hashlib, json, os, sys, time
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H); ROOT = os.path.dirname(RO)
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]
assert len(sys.argv) > 1 and SEAL == sys.argv[1], f"seal mismatch: spec hashes to {SEAL}"
FSHA = hashlib.sha256(open(f"{H}/features.py", "rb").read()).hexdigest()[:16]
sys.path.insert(0, f"{RO}/protocol_v2"); sys.path.insert(0, f"{ROOT}/backend")
import numpy as np, pandas as pd
import logging; logging.disable(logging.WARNING)
from book2 import Book21, verdict_v3
from stats2 import fmb
SPEC = json.load(open(f"{H}/spec.json")); assert SPEC["data"]["features_sha"] == FSHA, f"features.py changed: {FSHA}"
WIN = {k: v for k, v in SPEC["windows"].items() if k != "purge"}
SCR = SPEC["screen"]; CO = SPEC["co_signals"]; FT = SPEC["first_test_threshold"]; BAR = 0.19
t0 = time.time(); log = lambda *a: print(f"[{time.time()-t0:5.0f}s]", *a, flush=True)

bk = Book21(first="2004-01-02", last="2026-10-28"); n = bk.n; D = bk.D; tk = bk.tk; Bf = bk.B
o, h, l, c = (np.asarray(x, float) for x in (bk.o, bk.h, bk.l, bk.c))
idx = np.arange(n); ent = o[np.minimum(idx + 1, n - 1)]
def fwd(k):
    j = idx + k; g = j < bk.ends_of; r = np.full(n, np.nan); r[g] = (c[j[g]] / ent[g] - 1) * 100; r[~bk.ok] = np.nan; return r
HZ = {"h5": fwd(5), "h10": fwd(10), "h20": fwd(20), "Book60": np.where(bk.ok, bk.R2, np.nan)}
FL = np.load(f"{H}/data/flags.npz"); L500 = FL["L500"]; cov = FL["cov"]
assert len(L500) == n
ELIG = {"LIQ": bk.ok & L500, "ALL": bk.ok.copy()}
def day_mean(x, m):
    s = pd.Series(x[m]).groupby(D[m]).mean(); return s.reindex(D).to_numpy()
M = {u: {hz: v - day_mean(v, ELIG[u] & np.isfinite(v)) for hz, v in HZ.items()} for u in ELIG}

X = pd.read_parquet(f"{H}/data/p89_events.parquet"); r = X.row.to_numpy(np.int64)
assert (tk[r] == X.tk.to_numpy()).all() and (D[r] == X.d.to_numpy()).all(), "event rows do not align with Book21"
st_ = np.r_[np.nan, np.abs(np.diff(np.log(np.where(c > 0, c, np.nan))))]; st_[np.r_[True, tk[1:] != tk[:-1]]] = np.nan
cb = np.r_[0, np.cumsum(np.nan_to_num(st_, nan=0) > 0.35)]
SEAM = (cb[np.minimum(r + 22, n)] - cb[np.maximum(r - 20, 0)]) > 0
UNI = {"LIQ": X.L500.to_numpy(bool) & X.ok.to_numpy(bool), "ALL": X.ok.to_numpy(bool)}
WM = {w: bk.in_window(r, *WIN[w]) for w in WIN}; HIST = WM["MINE"] | WM["VERIFY"]
DD = X.d.to_numpy(); TT = X.tk.to_numpy(); CC = X.close.to_numpy()

# ── cells: band × atrp tercile × pos60 tercile × d89 tercile × body tercile; cuts from LIQ P89 events in MINE (no outcome) ──
mc = UNI["LIQ"] & WM["MINE"]
cuts = {v: np.nanpercentile(X[v].to_numpy()[mc], [33.33, 66.67]) for v in ("atrp", "pos60", "d89", "body")}
CELL = X.band.to_numpy(np.int64)
fin = np.ones(len(X), bool)
for v in ("atrp", "pos60", "d89", "body"):
    x = X[v].to_numpy(float); fin &= np.isfinite(x); CELL = CELL * 3 + np.digitize(np.nan_to_num(x), cuts[v])
CELL = np.where(fin, CELL, -1); NS = int(CELL.max()) + 1
log("cells", NS, "| cuts", {k: v.round(4).tolist() for k, v in cuts.items()}, "| events with a NaN cell var (LIQ)", int((UNI["LIQ"] & ~fin).sum()))

# breadth cuts from MINE days (no outcome)
bd = X[mc].drop_duplicates("d")[["d", "breadth"]]
BQ = {q: float(np.nanpercentile(bd.breadth, q)) for q in (80, 90)}
log("breadth cuts (MINE days)", BQ, "| MINE days", len(bd))
BR = X.breadth.to_numpy(float)

def pc_of(Mv, arm, base):
    """PC = M − the base cell mean M (same cell, same window); cells with < 20 base events → NaN."""
    out = np.full(len(X), np.nan)
    for w in WIN:
        mb = base & WM[w] & np.isfinite(Mv) & (CELL >= 0); s = np.bincount(CELL[mb], Mv[mb], NS); k = np.bincount(CELL[mb], None, NS)
        mean = np.where(k >= 20, s / np.maximum(k, 1), np.nan)
        a = arm & WM[w] & np.isfinite(Mv) & (CELL >= 0); out[a] = Mv[a] - mean[CELL[a]]
    return out

def ev(univ, hz="h20"):
    v = M[univ][hz][r]; return v, UNI[univ] & np.isfinite(v) & ~SEAM

def desc(rows, x, raw):
    rows = rows[np.isfinite(x[rows])]
    if len(rows) < 20: return {"n": int(len(rows))}
    dd = DD[rows]; tt = TT[rows]; cc = CC[rows]
    pb = np.where(cc < 21, "<21", np.where(cc < 89, "21-89", ">=89"))
    top = pd.Series(x[rows], index=tt).groupby(level=0).sum().sort_values(ascending=False)
    yy = pd.Series(x[rows]).groupby(dd.astype("U4")).agg(["mean", "size"])
    return {"n": int(len(rows)), "days": int(len(np.unique(dd))), "tickers": int(len(np.unique(tt))),
            "mean": round(float(x[rows].mean()), 3), "median": round(float(np.median(x[rows])), 3),
            "raw": round(float(np.nanmean(raw[rows])), 3), "raw_median": round(float(np.nanmedian(raw[rows])), 3),
            "up": round(float((raw[rows] > 0).mean() * 100), 1),
            "years_pos": f"{int((yy['mean'] > 0).sum())}/{len(yy)}", "yearly": {k: [round(float(a), 3), int(b)] for k, (a, b) in yy.iterrows()},
            "top20_out": round(float(x[rows][~np.isin(tt, top.index[:20])].mean()), 3),
            "bands": {k: [round(float(x[rows][pb == k].mean()), 3), int((pb == k).sum())] for k in ("<21", "21-89", ">=89") if (pb == k).sum() >= 10}}

def col(k): return X[k].to_numpy(bool)
# ── arms (spec "screen") ──
CNT3 = X.count3.to_numpy(); CNT5 = X.count5.to_numpy()
K = SCR["count"]
ARMS = {}                                               # name → (arm, base, neighbour_arm, neighbour_base)
for k in CO:
    ARMS[k] = (col(f"{k}_w3"), ~col(f"{k}_w3"), col(f"{k}_w5"), ~col(f"{k}_w5"))
p3n = col("p3_same") | col("ladder_p3")
ARMS["P3_SAME"] = (col("p3_same"), ~col("p3_same"), p3n, ~p3n)
ARMS["BREADTH"] = (BR >= BQ[90], BR < BQ[90], BR >= BQ[80], BR < BQ[80])
ARMS["COUNT"] = (CNT3 >= K["hi3"], CNT3 <= K["lo3"], CNT5 >= K["hi5"], CNT5 <= K["lo5"])
LAD = col("ladder")

res = {"seal": SEAL, "features_sha": FSHA, "cuts": {k: v.tolist() for k, v in cuts.items()}, "breadth_cuts": BQ, "tests": {}, "screen": {}, "descriptive": {}}
Mv, ok = ev("LIQ"); RAW = HZ["h20"][r]

# ── first test + H_L on MINE ──
PCL = pc_of(Mv, ok & LAD, ok & ~LAD)
hl = {w: desc(np.flatnonzero(ok & LAD & WM[w]), PCL, RAW) for w in WIN}
hl_mine = hl["MINE"].get("mean"); hl_go = hl_mine is not None and hl_mine >= FT
log("H_L ladder", {w: (z.get("n"), z.get("mean"), z.get("median"), z.get("years_pos")) for w, z in hl.items()}, "| MINE ≥ +0.19:", hl_go)

# ── screen on MINE ──
rows_scr = []
for name, (a, b, na, nb) in ARMS.items():
    pc = pc_of(Mv, ok & a, ok & b); pcn = pc_of(Mv, ok & na, ok & nb)
    dm = desc(np.flatnonzero(ok & a & WM["MINE"]), pc, RAW); dn = desc(np.flatnonzero(ok & na & WM["MINE"]), pcn, RAW)
    yp = dm.get("years_pos", "0/0").split("/")
    passed = (dm.get("mean") is not None and dm["mean"] >= SCR["min_mean"] and int(yp[0]) >= SCR["min_years_pos"]
              and dn.get("mean") is not None and dn["mean"] >= SCR["neighbour_min"]
              and dm["n"] >= SCR["min_n"] and dm["tickers"] >= SCR["min_tickers"] and dm["days"] >= SCR["min_days"])
    res["screen"][name] = {"MINE": dm, "neighbour_MINE": dn, "pass": bool(passed)}
    rows_scr.append((name, dm.get("n"), dm.get("mean"), dm.get("median"), dm.get("years_pos"), dn.get("mean"), passed))
    log(f"screen {name:9s} n {dm.get('n')!s:>6} mean {dm.get('mean')!s:>7} median {dm.get('median')!s:>7} yrs {dm.get('years_pos')} "
        f"| neighbour {dn.get('mean')} | top20out {dm.get('top20_out')} → {'PASS' if passed else '-'}")
surv = sorted([z for z in rows_scr if z[6]], key=lambda z: -z[2])[:SCR["max_survivors"]]
SURV = [z[0] for z in surv]
STOP = (not hl_go) and not SURV
log("survivors", SURV, "| H_L carried", hl_go, "| STOP", STOP)

# ── VERIFY decides ──
tests = (["H_L"] if hl_go else []) + SURV; k = max(len(tests), 1); alpha = 0.05 / k
res["k_verify"] = k; res["alpha"] = alpha; res["STOP"] = bool(STOP)
def arm_of(name):
    return (LAD, ~LAD) if name == "H_L" else ARMS[name][:2]
for name in (["H_L"] + list(ARMS)):
    a, b = arm_of(name); pc = pc_of(Mv, ok & a, ok & b)
    out = {w: desc(np.flatnonzero(ok & a & WM[w]), pc, RAW) for w in WIN}
    vr = np.flatnonzero(ok & a & WM["VERIFY"] & np.isfinite(pc))
    v = verdict_v3(RAW[vr], pc[vr], DD[vr], TT[vr], alpha, side=1, bar=BAR, a2=bk.A2[r[vr]])
    carried = name in tests
    out["VERIFY_verdict_v3"] = v
    out["VERDICT"] = (v["verdict"] if carried else ("STOP (first test)" if name == "H_L" else "not carried (screen) — VERIFY descriptive"))
    # M vs market of the arm and of the base (context: is P89 itself ≈ 0?)
    out["arm_M_vs_market"] = {w: desc(np.flatnonzero(ok & a & WM[w]), Mv, RAW) for w in WIN}
    out["base_M_vs_market"] = {w: desc(np.flatnonzero(ok & b & WM[w]), Mv, RAW) for w in WIN}
    (res["tests"] if carried or name == "H_L" else res["descriptive"].setdefault("all_arms_by_window", {}))[name] = out
    log(f"{name:9s} {'CARRIED' if carried else 'desc':7s}", {w: (z.get("n"), z.get("mean"), z.get("median")) for w, z in out.items() if w in WIN},
        "| VERIFY bb", v.get("block_bound"), "db", v.get("day_bound"), "yrs", v.get("years_sign"), "days", v.get("days"), "→", out["VERDICT"])

# ── descriptive ──
DS = res["descriptive"]
for name in ["H_L"] + SURV:
    a, b = arm_of(name)
    for hz in ("h5", "h10", "Book60"):
        v_, o_ = ev("LIQ", hz); x = pc_of(v_, o_ & a, o_ & b)
        DS.setdefault(name, {})[f"PC {hz}"] = {w: desc(np.flatnonzero(o_ & a & WM[w]), x, HZ[hz][r]) for w in WIN}
    v_, o_ = ev("ALL"); x = pc_of(v_, o_ & a, o_ & b)
    DS[name]["ALL universe PC h20"] = {w: desc(np.flatnonzero(o_ & a & WM[w]), x, RAW) for w in WIN}
    log(f"{name} robustness", {hz: {w: z.get("mean") for w, z in DS[name][hz].items()} for hz in DS[name]})
# all P89 vs market, P89 repeat, AMD-like composite
DS["all P89 M vs market (LIQ)"] = {w: desc(np.flatnonzero(ok & WM[w]), Mv, RAW) for w in WIN}
rep = col("p89_prev"); x = pc_of(Mv, ok & rep, ok & ~rep)
DS["P89 after a P89 on t-3..t-1 (PC)"] = {w: desc(np.flatnonzero(ok & rep & WM[w]), x, RAW) for w in WIN}
amd = LAD & (CNT3 >= K["hi3"]) & (BR >= BQ[90]); x = pc_of(Mv, ok & amd, ok & ~amd)
DS["AMD-like: ladder ∧ count3 ≥ hi3 ∧ breadth ≥ p90 (PC)"] = {w: desc(np.flatnonzero(ok & amd & WM[w]), x, RAW) for w in WIN}
lad2 = LAD & (CNT3 >= K["hi3"]); x = pc_of(Mv, ok & lad2, ok & ~lad2)
DS["ladder ∧ count3 ≥ hi3 (PC)"] = {w: desc(np.flatnonzero(ok & lad2 & WM[w]), x, RAW) for w in WIN}
tiers = {}
for t_ in sorted(set(np.clip(CNT3[ok], 0, 9))):
    m_ = ok & (np.clip(CNT3, 0, 9) == t_)
    tiers[int(t_)] = {w: desc(np.flatnonzero(m_ & WM[w]), Mv, RAW) for w in ("MINE", "VERIFY")}
DS["count3 tiers, M vs market"] = tiers
log("count3 tiers M", {t_: {w: (z.get("n"), z.get("mean")) for w, z in v.items()} for t_, v in tiers.items()})
for lab in ("all P89 M vs market (LIQ)", "P89 after a P89 on t-3..t-1 (PC)", "AMD-like: ladder ∧ count3 ≥ hi3 ∧ breadth ≥ p90 (PC)", "ladder ∧ count3 ≥ hi3 (PC)"):
    log(lab, {w: (z.get("n"), z.get("mean"), z.get("median")) for w, z in DS[lab].items()})
# the co-signal WITHOUT a P89 (CF lesson): bars where it fired on t and no P89 on t-2..t, M vs market, vs P89 ∧ signal on t
FLB = {kk: np.zeros(n, bool) for kk in list(CO) + ["P89", "P3"]}
for kk in FLB: FLB[kk][FL[kk]] = True
cs = np.r_[0, np.cumsum(FLB["P89"])]; p89w3 = (cs[idx + 1] - cs[np.maximum(idx - 2, bk.starts.repeat(np.diff(np.r_[bk.starts, n])))]) > 0
MLall = M["LIQ"]["h20"]; okL = ELIG["LIQ"] & np.isfinite(MLall)
alone = {}; WALL = {w: bk.in_window(idx, *WIN[w]) for w in WIN}
for kk in CO:
    m1 = okL & FLB[kk] & ~p89w3; m2 = okL & FLB[kk] & FLB["P89"]
    alone[kk] = {}
    for w in ("MINE", "VERIFY", "HOLDOUT"):
        g1 = m1 & WALL[w]; g2 = m2 & WALL[w]
        alone[kk][w] = {"alone_n": int(g1.sum()), "alone_M": round(float(MLall[g1].mean()), 3) if g1.any() else None,
                        "with_P89_same_bar_n": int(g2.sum()), "with_P89_same_bar_M": round(float(MLall[g2].mean()), 3) if g2.any() else None}
DS["co-signal without P89 vs with P89 (same bar), M h20 vs market, LIQ"] = alone
log("alone vs with P89", {kk: {w: (z["alone_M"], z["with_P89_same_bar_M"]) for w, z in v.items()} for kk, v in alone.items()})
# Fama-MacBeth for the carried tests (controls = the five cell variables)
try:
    u, dayi = np.unique(DD, return_inverse=True)
    ctrl = np.column_stack([X[v].to_numpy(float) for v in ("atrp", "pos60", "d89", "body")] + [X.band.to_numpy(float)])
    wins = {w: (int(np.searchsorted(u, WIN[w][0])), int(np.searchsorted(u, WIN[w][1], side="right") - 1)) for w in WIN}
    for name in tests:
        a, _ = arm_of(name)
        f, _, _ = fmb(Mv, dayi, a.astype(float), ctrl, ok & np.isfinite(Mv) & fin, min_rows=20, day_labels=u, windows=wins)
        DS.setdefault(name, {})["Fama-MacBeth (M h20, controls atrp/pos60/d89/body/band)"] = f
        log("FMB", name, {kk: f.get(kk) for kk in ("all", "MINE", "VERIFY", "HOLDOUT", "years_pos")})
except Exception as e:
    log("FMB failed", e)
json.dump(res, open(f"{H}/RESULT.json", "w"), indent=1, ensure_ascii=False, default=str)
log("end")
