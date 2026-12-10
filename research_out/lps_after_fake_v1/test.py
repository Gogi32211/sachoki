"""LPS_AFTER_FAKE_V1 — sealed test. usage (repo root):
    nice -n 10 backend/.venv/bin/python research_out/lps_after_fake_v1/test.py <seal16> > research_out/lps_after_fake_v1/test.out 2>&1"""
import hashlib, json, os, sys, time
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H)
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]
assert len(sys.argv) > 1 and SEAL == sys.argv[1], f"seal mismatch: spec hashes to {SEAL}"
sha = lambda p: hashlib.sha256(open(p, "rb").read()).hexdigest()[:16]
assert sha(f"{H}/data/lps_events.parquet") == "1ee1110a539d0bbf" and sha(f"{H}/data/fake_conf_rows.npz") == "5ec44eba0feb8476", "inputs changed"
sys.path.insert(0, f"{RO}/protocol_v2")
import numpy as np, pandas as pd
import logging; logging.disable(logging.WARNING)
from book2 import Book21, verdict_v3
SPEC = json.load(open(f"{H}/spec.json")); WIN = {k: v for k, v in SPEC["windows"].items() if k != "purge"}
ALPHA = SPEC["tests"]["alpha"]; FT = SPEC["first_test_threshold"]; BAR = 0.19
t0 = time.time(); log = lambda *a: print(f"[{time.time()-t0:5.0f}s]", *a, flush=True)

bk = Book21(first="2004-01-02", last="2026-10-28"); n = bk.n; D = bk.D; tk = bk.tk
o, c = np.asarray(bk.o, float), np.asarray(bk.c, float); idx = np.arange(n)
ent = o[np.minimum(idx + 1, n - 1)]
def fwd(k):
    j = idx + k; g = j < bk.ends_of; r = np.full(n, np.nan); r[g] = (c[j[g]] / ent[g] - 1) * 100; r[~bk.ok] = np.nan; return r
HZ = {"h5": fwd(5), "h10": fwd(10), "h20": fwd(20), "Book60": np.where(bk.ok, bk.R2, np.nan)}
FL = np.load(f"{H}/data/fake_conf_rows.npz"); L500 = np.zeros(n, bool); L500[FL["L500"]] = True
EL = bk.ok & L500
def dmean(x, m):
    s = pd.Series(x[m]).groupby(D[m]).mean(); return s.reindex(D).to_numpy()
M = {hz: v - dmean(v, EL & np.isfinite(v)) for hz, v in HZ.items()}
st_ = np.r_[np.nan, np.abs(np.diff(np.log(np.where(c > 0, c, np.nan))))]; st_[np.r_[True, tk[1:] != tk[:-1]]] = np.nan
cb = np.r_[0, np.cumsum(np.nan_to_num(st_, nan=0) > 0.35)]
seam = lambda r: (cb[np.minimum(r + 22, n)] - cb[np.maximum(r - 20, 0)]) > 0
log("frame ready")

E = pd.read_parquet(f"{H}/data/lps_events.parquet"); r = E.row.to_numpy(np.int64)
assert (D[r] == E.d.to_numpy()).all() and (tk[r] == E.tk.to_numpy()).all()
E = E[E.L500.to_numpy() & np.isfinite(M["h20"][r]) & ~seam(r)].reset_index(drop=True); r = E.row.to_numpy(np.int64)
WM = {w: bk.in_window(r, *WIN[w]) for w in WIN}; HIST = WM["MINE"] | WM["VERIFY"]
CELL = (E.band.to_numpy(np.int64) * 5 + E.aq.to_numpy(np.int64)); NS = 15
FU, FD = E.fake_up.to_numpy(bool), E.fake_down.to_numpy(bool); BASE = ~FU & ~FD
DD, TT, CC = E.d.to_numpy(), E.tk.to_numpy(), E.close.to_numpy()
log("events", len(E), "| fake_up", int(FU.sum()), "| fake_down", int(FD.sum()), "| base", int(BASE.sum()))


def pc_of(Mv, arm, base):
    out = np.full(len(E), np.nan)
    for w in WIN:
        mb = base & WM[w] & np.isfinite(Mv); s = np.bincount(CELL[mb], Mv[mb], NS); k = np.bincount(CELL[mb], None, NS)
        mean = np.where(k >= 20, s / np.maximum(k, 1), np.nan)
        a = arm & WM[w] & np.isfinite(Mv); out[a] = Mv[a] - mean[CELL[a]]
    return out


def desc(rows, x, raw):
    rows = rows[np.isfinite(x[rows])]
    if len(rows) < 20: return {"n": int(len(rows))}
    dd, tt, cc = DD[rows], TT[rows], CC[rows]
    pb = np.where(cc < 21, "<21", np.where(cc < 89, "21-89", ">=89"))
    top = pd.Series(x[rows], index=tt).groupby(level=0).sum().sort_values(ascending=False)
    yy = pd.Series(x[rows]).groupby(dd.astype("U4")).mean()
    return {"n": int(len(rows)), "days": int(len(np.unique(dd))), "tickers": int(len(np.unique(tt))), "mean": round(float(x[rows].mean()), 3),
            "median": round(float(np.median(x[rows])), 3), "raw": round(float(np.nanmean(raw[rows])), 3), "up": round(float((raw[rows] > 0).mean() * 100), 1),
            "years_pos": f"{int((yy > 0).sum())}/{len(yy)}", "top20_out": round(float(x[rows][~np.isin(tt, top.index[:20])].mean()), 3),
            "bands": {k: [round(float(x[rows][pb == k].mean()), 3), int((pb == k).sum())] for k in ("<21", "21-89", ">=89") if (pb == k).sum() >= 10}}


res = {"seal": SEAL, "tests": {}, "descriptive": {}}
Mv = M["h20"][r]; RAW = HZ["h20"][r]
for hh, arm in (("H1", FU), ("H2", FD)):
    PC = pc_of(Mv, arm, BASE)
    out = {w: desc(np.flatnonzero(arm & WM[w]), PC, RAW) for w in WIN}
    cov = {w: round(float(np.isfinite(PC[arm & WM[w]]).mean()), 3) if (arm & WM[w]).any() else None for w in WIN}
    mine = out["MINE"].get("mean"); stop = mine is None or mine < FT
    rows = np.flatnonzero(arm & HIST & np.isfinite(PC))
    v = verdict_v3(RAW[rows], PC[rows], DD[rows], TT[rows], ALPHA, side=1, bar=BAR)
    ver = out["VERIFY"].get("mean")
    final = "STOP (first test)" if stop else (v["verdict"] if (ver is not None and ver > 0) or v["verdict"].startswith("NULL") else "NULL (VERIFY on the wrong side)")
    out.update({"coverage": cov, "first_test_STOP": bool(stop), "pooled": v, "VERDICT": final,
                "arm_M_vs_market": {w: desc(np.flatnonzero(arm & WM[w]), Mv, RAW) for w in WIN}})
    for hz in ("h5", "h10", "Book60"):
        x = pc_of(M[hz][r], arm, BASE); out[f"PC {hz}"] = {w: desc(np.flatnonzero(arm & WM[w]), x, HZ[hz][r]) for w in WIN}
    res["tests"][hh] = out
    log(hh, {w: (z.get("n"), z.get("mean"), z.get("median"), z.get("years_pos")) for w, z in out.items() if w in WIN}, "| cov", cov,
        "| pooled", v.get("mkt_mean"), "bb", v.get("block_bound"), "db", v.get("day_bound"), "→", final)
    log("   M vs market", {w: (z.get("mean"), z.get("median")) for w, z in out["arm_M_vs_market"].items()}, "| Book60 PC", {w: z.get("mean") for w, z in out["PC Book60"].items()},
        "| bands VERIFY", out["VERIFY"].get("bands"))
DS = res["descriptive"]
DS["LPS base vs market"] = {w: desc(np.flatnonzero(BASE & WM[w]), Mv, RAW) for w in WIN}
for lab, a in (("held_up before LPS", E.held_up.to_numpy(bool) & BASE), ("held_down before LPS", E.held_down.to_numpy(bool) & BASE)):
    x = pc_of(Mv, a, BASE & ~a); DS[lab] = {w: desc(np.flatnonzero(a & WM[w]), x, RAW) for w in WIN}
# the fake exits at their own re-entry bar (liquid-500), M vs market — is it the fake's own move?
for lab, key in (("fake UP at its re-entry bar", "FU"), ("fake DOWN at its re-entry bar", "FD")):
    rr = FL[key]; rr = rr[EL[rr] & np.isfinite(M["h20"][rr])]
    DS[lab] = {w: {"n": int(bk.in_window(rr, *WIN[w]).sum()), "M": round(float(np.nanmean(M["h20"][rr][bk.in_window(rr, *WIN[w])])), 3)} for w in WIN}
for k_, v_ in DS.items():
    log(k_, {w: (z.get("n"), z.get("mean", z.get("M"))) for w, z in v_.items()})
json.dump(res, open(f"{H}/RESULT.json", "w"), indent=1, ensure_ascii=False, default=str)
log("end")
