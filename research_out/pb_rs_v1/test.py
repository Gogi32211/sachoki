"""PB_RS_V1 — the sealed test (k = 1). usage (repo root): taskpolicy -t2 -l2 nice -n 10 backend/.venv/bin/python research_out/pb_rs_v1/test.py <seal16>   (RA_DRY=1 → noise outcomes)
H1: ARM = PB ∧ RS21 ∧ CLEAN. Deciding series x = M2 (Book21 market excess, entry next open, Book exit) of the arm row minus the mean M2 of the CONTROL rows
(CTX ∧ RS21 ∧ CLEAN ∧ not PB) in the same cell = day x ATR quintile x price band (>= 3 control rows, else the arm row is dropped). Structure copied from the reviewed
research_out/floor_repeat_rs_v1/test.py (H2)."""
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
F = pd.read_parquet(f"{H}/data/flags.parquet"); row = F.row.to_numpy()
assert (D[row] == F.d.to_numpy()).all() and (bk.B.sym.to_numpy()[row].astype(str) == F.sym.to_numpy()).all(), "flags do not match the frame"
fl = {k: np.zeros(n, bool) for k in ("ctx", "pb", "pb0", "rs21", "clean")}
for k in fl: fl[k][row] = F[k].to_numpy()
ok = bk.ok & np.isfinite(M2) & np.isfinite(R2)
arm = ok & fl["pb"] & fl["rs21"] & fl["clean"]; ctl = ok & fl["ctx"] & fl["rs21"] & fl["clean"] & ~fl["pb"]
idx = np.arange(n); inw = {w: np.zeros(n, bool) for w in ("MINE", "VERIFY", "HOLDOUT")}
for w in inw: inw[w][idx[bk.in_window(idx, *W[w])]] = True
dec = inw["MINE"] | inw["VERIFY"]
dcode, days = pd.factorize(pd.Series(D), sort=True); ND = len(days); yr = pd.Series(D).str[:4].astype(int).to_numpy()
atrq = np.searchsorted(bk.qs, bk.atrp); band = bk.band; cell = dcode.astype(np.int64) * 15 + atrq * 3 + band
rng = np.random.default_rng(SPEC["seed"])


def vs_control(a_mask, c_mask):
    g = pd.Series(M2[c_mask]).groupby(cell[c_mask]); cm = g.mean(); cn = g.size()
    x = np.full(n, np.nan); fr = np.flatnonzero(a_mask); cmv = cm.reindex(cell[fr]).to_numpy(); cnv = cn.reindex(cell[fr]).to_numpy()
    x[fr] = np.where(cnv >= 3, M2[fr] - cmv, np.nan); return x


x = vs_control(arm, ctl); fr = np.flatnonzero(arm)
log("ARM rows", int(arm.sum()), "| with a control cell %", round(100 * float(np.isfinite(x[fr]).mean()), 1), "| control pool", int(ctl.sum()))


def st(mask, v):
    m = mask & np.isfinite(v)
    if m.sum() < 30: return {"n": int(m.sum())}
    dd = dcode[m]; s = np.bincount(dd, weights=v[m], minlength=ND); c_ = np.bincount(dd, minlength=ND); kk = c_ > 0
    return {"n": int(m.sum()), "days": int(kk.sum()), "tickers": int(len(np.unique(tk[m]))), "mean": round(float(v[m].mean()), 3), "median": round(float(np.median(v[m])), 3),
            "CI95": [round(day_bound(v[m], D[m], 0.025), 3), round(day_bound(v[m], D[m], 0.025, side=-1), 3)], "equal_per_day": round(float((s[kk] / c_[kk]).mean()), 3)}


m_ok = arm & np.isfinite(x); mine = m_ok & inw["MINE"]; ver = m_ok & inw["VERIFY"]; pool = m_ok & dec; ho = m_ok & inw["HOLDOUT"]
OUT = {"seal": SEAL, "counts": {"ARM": int(arm.sum()), "ARM_with_cell": int(m_ok.sum()), "ARM_in_decision_window": int(pool.sum()), "control_pool": int(ctl.sum())}}
ft = float(x[mine].mean()); stop = bool(ft < BAR); H1 = {"first_test_MINE": round(ft, 3), "n_MINE": int(mine.sum()), "STOP": stop, "MINE": st(mine, x)}
stop = stop and not (DRY and os.environ.get("RA_DRY_LOOSE") == "1")   # rehearsal only
log("FIRST TEST MINE", round(ft, 3), "STOP" if stop else "pass")
if stop:
    H1["verdict"] = "NULL (first-test STOP)"; OUT["H1"] = H1; OUT["final"] = {"H1": {"verdict": H1["verdict"], "MINE": round(ft, 3)}}
    json.dump(OUT, open(f"{H}/RESULT{SFX}.json", "w"), indent=1, ensure_ascii=False, default=float); log("STOP — VERIFY / HOLDOUT not read"); sys.exit(0)
H1["VERIFY"] = st(ver, x); H1["HOLDOUT_2022_26"] = st(ho, x)
v3 = verdict_v3(R2[pool], x[pool], D[pool], tk[pool], ALPHA, side=1, bar=BAR, a2=A2[pool]); H1["verdict_v3"] = v3; lab = v3["verdict"].split(" (")[0]
if lab == "SUPPORTED" and not (x[mine].mean() > 0 and x[ver].mean() > 0): lab = "WEAK"
# PLACEBO: 200 draws — each arm row replaced by a random control row of its own cell (same day, ATR quintile, price band), the same contrast computed on it.
cc = np.flatnonzero(ctl); cc = cc[np.argsort(cell[cc], kind="stable")]; ccell = cell[cc]; ar = np.flatnonzero(pool)
lo_ = np.searchsorted(ccell, cell[ar], "left"); hi_ = np.searchsorted(ccell, cell[ar], "right"); cmean = pd.Series(M2[ctl]).groupby(cell[ctl]).mean().reindex(cell[ar]).to_numpy()
pv = []
for q in range(200):
    pick = cc[lo_ + (rng.random(len(ar)) * (hi_ - lo_)).astype(np.int64)]; pv.append(float((M2[pick] - cmean).mean()))
pv = np.array(pv); est = float(x[pool].mean())
H1["placebo"] = {"mean": round(float(pv.mean()), 4), "sd": round(float(pv.std(ddof=1)), 4), "p95": round(float(np.percentile(pv, 95)), 4), "p_value": round(float((1 + (pv >= est).sum()) / 201), 4)}
if lab == "SUPPORTED" and est <= H1["placebo"]["p95"]: lab = "WEAK"
if lab == "SUPPORTED": lab = "FORWARD_CANDIDATE (bar met; PB and RS21 were each read on these years before, so only a forward read can confirm)"
H1["verdict"] = lab
yy = pd.Series(x[pool]).groupby(yr[pool]).agg(["size", "mean"]); H1["yearly"] = {int(k): [int(a), round(float(b), 2)] for k, (a, b) in yy.iterrows()}
H1["bands"] = {nm: st(pool & (band == i), x) for i, nm in enumerate(("<21", "21-89", ">=89"))}
top = pd.Series(x[pool]).groupby(tk[pool]).sum().sort_values(ascending=False).index[:20]
H1["top20_tickers_removed_mean"] = round(float(x[pool & ~np.isin(tk, top)].mean()), 3)
H1["trim_1_99_mean"] = round(float(pd.Series(x[pool]).clip(*np.percentile(x[pool], [1, 99])).mean()), 3)
H1["raw"] = {"win_%": round(100 * float((R2[pool] > 0).mean()), 1), "mean_%": round(float(R2[pool].mean()), 3), "median_%": round(float(np.median(R2[pool])), 3)}
OUT["H1"] = H1
log("H1", lab, "| MINE", round(ft, 3), "VERIFY", H1["VERIFY"].get("mean"), "| pooled", v3.get("mkt_mean"), "block", v3.get("block_bound"), "| placebo p95", H1["placebo"]["p95"])
# ── descriptive ──
b = ok & dec
DES = {"PB_any_RS_vs_ctx_not_PB (= PB_EXHAUST H1 trigger, read before)": st(b, vs_control(ok & fl["pb"] & fl["clean"], ok & fl["ctx"] & fl["clean"] & ~fl["pb"])),
       "PB_RS_broken_vs_ctx_RS_broken_not_PB": st(b, vs_control(ok & fl["pb"] & ~fl["rs21"] & fl["clean"], ok & fl["ctx"] & ~fl["rs21"] & fl["clean"] & ~fl["pb"])),
       "PB0_no_compression_RS21_vs_control": st(b, vs_control(ok & fl["pb0"] & fl["rs21"] & fl["clean"], ctl & ~fl["pb0"])),
       "ARM_market_excess_M (not vs control)": st(b & arm, M2), "CONTROL_market_excess_M": st(b & ctl, M2), "ARM_A2": st(b & arm, A2)}
DES["HOLDOUT"] = {"ARM_vs_control": st(inw["HOLDOUT"] & arm, x), "ARM_M": st(inw["HOLDOUT"] & arm, M2), "CONTROL_M": st(inw["HOLDOUT"] & ctl, M2)}
OUT["descriptive"] = DES
OUT["final"] = {"H1": {"verdict": lab, "MINE": round(ft, 3), "VERIFY": H1["VERIFY"].get("mean"), "pooled": v3.get("mkt_mean"), "block_bound": v3.get("block_bound"), "placebo_p95": H1["placebo"]["p95"]}}
json.dump(OUT, open(f"{H}/RESULT{SFX}.json", "w"), indent=1, ensure_ascii=False, default=float); log("done")
