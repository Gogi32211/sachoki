"""MTF_TANGLE_V1 — the sealed test (k = 3). usage (repo root): taskpolicy -t2 -l2 nice -n 10 backend/.venv/bin/python research_out/mtf_tangle_v1/test.py <seal16>   (RA_DRY=1 → noise)
x = M2 (Book21 market excess, entry next open, Book exit) of an arm row minus the mean M2 of CONTROL rows in the same day x ATR quintile x price band cell (>= 3).
Arms are episodes (first day of the state, none in the previous 5 bars); CONTROL = covered (warm snapshot, clean, ok) rows NOT in that state.
H1 K0 · H2 SMX = SMXc episode with daily RSI14 > 33 · H3 = the grid combination picked on MINE only (spec.json "grid"), then read once.
Structure copied from research_out/ema200_retest_v1/test.py (reviewed today)."""
import os, sys, json, hashlib, time
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H)
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]; assert SEAL == sys.argv[1], SEAL
sys.path.insert(0, f"{RO}/protocol_v2")
import numpy as np, pandas as pd  # noqa: E401
import logging; logging.disable(logging.WARNING)  # noqa: E401,E702
from book2 import Book21, verdict_v3, day_bound  # noqa: E402

t0 = time.time(); log = lambda *a: print(f"[{time.time() - t0:5.0f}s]", *a, flush=True)
DRY = os.environ.get("RA_DRY") == "1"; SFX = "_DRY" if DRY else ""
SPEC = json.load(open(f"{H}/spec.json")); W = SPEC["windows"]; ALPHA = SPEC["tests"]["alpha"]; BAR = SPEC["bar_number"]
for f_, h_ in SPEC["inputs_sha256"].items():
    assert hashlib.sha256(open(os.path.join(RO, f_), "rb").read()).hexdigest()[:16] == h_, f"input changed after sealing: {f_}"
bk = Book21(first="2004-01-02", last="2026-10-28"); n = bk.n; M2 = bk.market_excess(); R2 = bk.R2; A2 = bk.A2; D = bk.D.astype(str); tk = bk.tk
if DRY:
    rg = np.random.default_rng(3); fin = np.isfinite(M2); M2 = np.where(fin, rg.normal(0.0, 12.0, n), np.nan); R2 = np.where(fin, M2 + 0.3, np.nan); A2 = M2.copy()
F = pd.read_parquet(f"{H}/data/rows.parquet"); row = F.row.to_numpy()
assert (D[row] == F.d.to_numpy()).all() and (bk.B.sym.to_numpy()[row].astype(str) == F.sym.to_numpy()).all(), "flags do not match the frame"
GN = [f"g_{a_}_{b_}_{c_}" for a_ in (1, 2, 3) for b_ in (1, 2, 3) for c_ in "abc"]
fl = {k: np.zeros(n, bool) for k in ["covd", "k0", "smxc", "k0_ep", "smxc_ep"] + GN + [g + "_ep" for g in GN]}
for k in fl: fl[k][row] = F[k].to_numpy()
rsi = bk.B.rsi_14.to_numpy(float)
ok = bk.ok & np.isfinite(M2) & np.isfinite(R2)
idx = np.arange(n); inw = {w: np.zeros(n, bool) for w in ("MINE", "VERIFY", "HOLDOUT")}
for w in inw: inw[w][idx[bk.in_window(idx, *W[w])]] = True
dec = inw["MINE"] | inw["VERIFY"]
dcode, days = pd.factorize(pd.Series(D), sort=True); ND = len(days); yr = pd.Series(D).str[:4].astype(int).to_numpy()
atrq = np.searchsorted(bk.qs, bk.atrp); band = bk.band; cell_day = dcode.astype(np.int64) * 15 + atrq * 3 + band; cell_year = (yr.astype(np.int64) - 2000) * 15 + atrq * 3 + band; cell = cell_day
rng = np.random.default_rng(SPEC["seed"])

def vs_control(a_mask, c_mask):
    g = pd.Series(M2[c_mask]).groupby(cell[c_mask]); cm = g.mean(); cn = g.size()
    x = np.full(n, np.nan); fr = np.flatnonzero(a_mask); cmv = cm.reindex(cell[fr]).to_numpy(); cnv = cn.reindex(cell[fr]).to_numpy()
    x[fr] = np.where(cnv >= 3, M2[fr] - cmv, np.nan); return x


def st(mask, v):
    m = mask & np.isfinite(v)
    if m.sum() < 30: return {"n": int(m.sum())}
    dd = dcode[m]; s = np.bincount(dd, weights=v[m], minlength=ND); c_ = np.bincount(dd, minlength=ND); kk = c_ > 0
    return {"n": int(m.sum()), "days": int(kk.sum()), "tickers": int(len(np.unique(tk[m]))), "mean": round(float(v[m].mean()), 3), "median": round(float(np.median(v[m])), 3),
            "CI95": [round(day_bound(v[m], D[m], 0.025), 3), round(day_bound(v[m], D[m], 0.025, side=-1), 3)], "equal_per_day": round(float((s[kk] / c_[kk]).mean()), 3)}


def hyp(name, arm, ctl, cl_):
    global cell
    cell = cl_
    x = vs_control(arm, ctl); m_ok = arm & np.isfinite(x); mine = m_ok & inw["MINE"]; ver = m_ok & inw["VERIFY"]; pool = m_ok & dec; ho = m_ok & inw["HOLDOUT"]
    ft = float(x[mine].mean()) if (mine.sum() > 0) else float('nan'); stop = bool(not np.isfinite(ft) or ft < BAR)
    stop = stop and not (DRY and os.environ.get("RA_DRY_LOOSE") == "1")   # rehearsal only
    r = {"n_arm": int(arm.sum()), "n_with_cell": int(m_ok.sum()), "n_control": int(ctl.sum()), "first_test_MINE": round(ft, 3), "STOP": stop, "MINE": st(mine, x)}
    log(name, "FIRST TEST MINE", round(ft, 3), "STOP" if stop else "pass")
    if stop:
        r["verdict"] = "NULL (first-test STOP)"; return r
    r["VERIFY"] = st(ver, x); r["HOLDOUT_2022_26"] = st(ho, x)
    v3 = verdict_v3(R2[pool], x[pool], D[pool], tk[pool], ALPHA, side=1, bar=BAR, a2=A2[pool]); r["verdict_v3"] = v3; lab = v3["verdict"].split(" (")[0]
    if lab == "SUPPORTED" and not (x[mine].mean() > 0 and x[ver].mean() > 0): lab = "WEAK"
    cc = np.flatnonzero(ctl); cc = cc[np.argsort(cell[cc], kind="stable")]; ccell = cell[cc]; ar = np.flatnonzero(pool)
    lo_ = np.searchsorted(ccell, cell[ar], "left"); hi_ = np.searchsorted(ccell, cell[ar], "right"); cmean = pd.Series(M2[ctl]).groupby(cell[ctl]).mean().reindex(cell[ar]).to_numpy()
    pv = np.array([float((M2[cc[lo_ + (rng.random(len(ar)) * (hi_ - lo_)).astype(np.int64)]] - cmean).mean()) for _ in range(200)]); est = float(x[pool].mean())
    r["placebo"] = {"mean": round(float(pv.mean()), 4), "sd": round(float(pv.std(ddof=1)), 4), "p95": round(float(np.percentile(pv, 95)), 4), "p_value": round(float((1 + (pv >= est).sum()) / 201), 4)}
    if lab == "SUPPORTED" and est <= r["placebo"]["p95"]: lab = "WEAK"
    r["verdict"] = lab
    yy = pd.Series(x[pool]).groupby(yr[pool]).agg(["size", "mean"]); r["yearly"] = {int(k): [int(a), round(float(b), 2)] for k, (a, b) in yy.iterrows()}
    r["bands"] = {nm: st(pool & (band == i), x) for i, nm in enumerate(("<21", "21-89", ">=89"))}
    top = pd.Series(x[pool]).groupby(tk[pool]).sum().sort_values(ascending=False).index[:20]
    r["top20_tickers_removed_mean"] = round(float(x[pool & ~np.isin(tk, top)].mean()), 3)
    r["trim_1_99_mean"] = round(float(pd.Series(x[pool]).clip(*np.percentile(x[pool], [1, 99])).mean()), 3)
    r["raw"] = {"win_%": round(100 * float((R2[pool] > 0).mean()), 1), "mean_%": round(float(R2[pool].mean()), 3), "median_%": round(float(np.median(R2[pool])), 3)}
    log(name, lab, "| MINE", round(ft, 3), "VERIFY", r["VERIFY"].get("mean"), "| pooled", v3.get("mkt_mean"), "block", v3.get("block_bound"), "| placebo p95", r["placebo"]["p95"])
    return r


cl = ok & fl["covd"]
OUT = {"seal": SEAL}
OUT["H1_K0"] = hyp("H1", cl & fl["k0_ep"], cl & ~fl["k0"], cell_day)
OUT["H2_SMX"] = hyp("H2", cl & fl["smxc_ep"] & (rsi > 33), cl & ~fl["smxc"], cell_day)
# H3: pick the grid combination on MINE only
GR = SPEC["grid"]; sel = []
h1_ = yr <= 2008
for g in GN:
    arm_ = cl & fl[g + "_ep"]; x_ = vs_control(arm_, cl & ~fl[g]); m_ = arm_ & np.isfinite(x_) & inw["MINE"]
    nn = int(m_.sum()); mm = float(x_[m_].mean()) if nn else float("nan")
    a1 = float(x_[m_ & h1_].mean()) if (m_ & h1_).sum() else float("nan"); a2 = float(x_[m_ & ~h1_].mean()) if (m_ & ~h1_).sum() else float("nan")
    sel.append({"combo": g, "n_MINE": nn, "MINE_mean": round(mm, 4) if nn else None, "MINE_2004_08": round(a1, 4) if np.isfinite(a1) else None, "MINE_2009_12": round(a2, 4) if np.isfinite(a2) else None,
                "eligible": bool(nn >= GR["min_events"] and np.isfinite(a1) and np.isfinite(a2) and a1 > 0 and a2 > 0)})
el = [r_ for r_ in sel if r_["eligible"]]
OUT["grid_MINE"] = sel
if el:
    win = max(el, key=lambda r_: r_["MINE_mean"])["combo"]; OUT["H3_frozen_combo"] = win; log("H3 frozen on MINE:", win)
    OUT["H3_GRID"] = hyp("H3", cl & fl[win + "_ep"], cl & ~fl[win], cell_day)
    if OUT["H3_GRID"].get("STOP") is False:
        OUT["grid_all_VERIFY (descriptive, after the freeze)"] = {g: st(cl & fl[g + "_ep"] & inw["VERIFY"], vs_control(cl & fl[g + "_ep"], cl & ~fl[g])).get("mean") for g in GN}
else:
    OUT["H3_frozen_combo"] = None; OUT["H3_GRID"] = {"verdict": "NULL (STOP: no grid combination met the MINE eligibility rule)", "first_test_MINE": None}
cell = cell_day
b = ok & dec; c_ = bk.c.astype(float); o_ = bk.o.astype(float); ends = bk.ends_of.astype(np.int64)
def rawfwd(mask, h):
    r = np.flatnonzero(mask); e = r + h; k = e < ends[r]
    v = np.random.default_rng(h).normal(0.5, 10, int(k.sum())) if DRY else (c_[e[k]] / o_[r[k] + 1] - 1) * 100
    v = v[np.abs(v) < 300]; return {"n": int(len(v)), "up_%": round(100 * float((v > 0).mean()), 1), "median_%": round(float(np.median(v)), 2), "mean_%": round(float(v.mean()), 2)} if len(v) else {}
mon = pd.Series(D).str[5:7].astype(int).to_numpy(); decmar = np.isin(mon, [12, 1, 2, 3])
OUT["descriptive"] = {"raw_fixed_horizon (decision window)": {nm: {f"{h}d": rawfwd(b & m_, h) for h in (20, 60)} for nm, m_ in
                          (("K0 episode", cl & fl["k0_ep"]), ("SMX episode", cl & fl["smxc_ep"] & (rsi > 33)), ("covered rows", cl))},
                      "K0_Dec_Mar_vs_rest": [st(b & decmar, vs_control(cl & fl["k0_ep"], cl & ~fl["k0"])).get("mean"), st(b & ~decmar, vs_control(cl & fl["k0_ep"], cl & ~fl["k0"])).get("mean")],
                      "HOLDOUT_K0": st(inw["HOLDOUT"], vs_control(cl & fl["k0_ep"], cl & ~fl["k0"])), "HOLDOUT_SMX": st(inw["HOLDOUT"], vs_control(cl & fl["smxc_ep"] & (rsi > 33), cl & ~fl["smxc"]))}
OUT["final"] = {h: {"verdict": OUT[h]["verdict"], "MINE": OUT[h].get("first_test_MINE"), "VERIFY": OUT[h].get("VERIFY", {}).get("mean"), "pooled": OUT[h].get("verdict_v3", {}).get("mkt_mean"),
                    "block_bound": OUT[h].get("verdict_v3", {}).get("block_bound")} for h in ("H1_K0", "H2_SMX", "H3_GRID")}
OUT["final"]["H3_GRID"]["combo"] = OUT["H3_frozen_combo"]
json.dump(OUT, open(f"{H}/RESULT{SFX}.json", "w"), indent=1, ensure_ascii=False, default=float); log("done")
