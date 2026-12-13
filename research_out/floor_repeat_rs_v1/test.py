"""FLOOR_REPEAT_RS_V1 — the sealed test. usage (repo root): taskpolicy -t2 -l2 nice -n 10 backend/.venv/bin/python research_out/floor_repeat_rs_v1/test.py <seal16>"""
import os, sys, json, hashlib, time
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H)
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]; assert SEAL == sys.argv[1], SEAL
sys.path.insert(0, f"{RO}/protocol_v2")
import numpy as np, pandas as pd  # noqa: E401
import logging; logging.disable(logging.WARNING)  # noqa: E401,E702
from book2 import Book21, verdict_v3, day_bound  # noqa: E402

t0 = time.time(); log = lambda *a: print(f"[{time.time() - t0:5.0f}s]", *a, flush=True)
SPEC = json.load(open(f"{H}/spec.json")); W = SPEC["windows"]; ALPHA = SPEC["tests"]["alpha"]; BAR = 0.19
bk = Book21(first="2004-01-02", last="2026-10-28"); n = bk.n; M2 = bk.market_excess(); R2 = bk.R2; A2 = bk.A2; D = bk.D.astype(str); tk = bk.tk
F = pd.read_parquet(f"{H}/data/flags.parquet"); row = F.row.to_numpy()
fl = {k: np.zeros(n, bool) for k in ("green", "floor", "rep", "rep_lt", "rs21")}
for k in fl: fl[k][row] = F[k].to_numpy()
ok = bk.ok & np.isfinite(M2) & np.isfinite(R2)
full = ok & fl["green"] & fl["floor"] & fl["rep"] & fl["rs21"]
idx = np.arange(n); inw = {w: np.zeros(n, bool) for w in ("MINE", "VERIFY", "HOLDOUT")}
for w in inw: inw[w][idx[bk.in_window(idx, *W[w])]] = True
dec = inw["MINE"] | inw["VERIFY"]
dcode, days = pd.factorize(pd.Series(D), sort=True); ND = len(days); yr = pd.Series(D).str[:4].astype(int).to_numpy()
atrq = np.searchsorted(bk.qs, bk.atrp); band = bk.band; cell = dcode.astype(np.int64) * 15 + atrq * 3 + band
rng = np.random.default_rng(SPEC["seed"])
# H2 control: RS + GREEN, not FULL, same date x band x ATR quintile
ctl = ok & fl["green"] & fl["rs21"] & ~full
g = pd.Series(M2[ctl]).groupby(cell[ctl]); cm = g.mean(); cn = g.size()
x = np.full(n, np.nan); fr = np.flatnonzero(full)
cmv = cm.reindex(cell[fr]).to_numpy(); cnv = cn.reindex(cell[fr]).to_numpy()
x[fr] = np.where(cnv >= 3, M2[fr] - cmv, np.nan)
log("FULL rows", int(full.sum()), "| with a control cell %", round(100 * float(np.isfinite(x[fr]).mean()), 1), "| control pool", int(ctl.sum()))


def st(mask, v=M2):
    m = mask & np.isfinite(v)
    if m.sum() < 30: return {"n": int(m.sum())}
    dd = dcode[m]; s = np.bincount(dd, weights=v[m], minlength=ND); c_ = np.bincount(dd, minlength=ND); kk = c_ > 0
    return {"n": int(m.sum()), "days": int(kk.sum()), "tickers": int(len(np.unique(tk[m]))), "mean": round(float(v[m].mean()), 3), "median": round(float(np.median(v[m])), 3),
            "CI95": [round(day_bound(v[m], D[m], 0.025), 3), round(day_bound(v[m], D[m], 0.025, side=-1), 3)], "equal_per_day": round(float((s[kk] / c_[kk]).mean()), 3)}


def diff(a, b, v=M2):
    a, b = a & np.isfinite(v), b & np.isfinite(v)
    sa = np.bincount(dcode[a], weights=v[a], minlength=ND); na = np.bincount(dcode[a], minlength=ND)
    sb = np.bincount(dcode[b], weights=v[b], minlength=ND); nb = np.bincount(dcode[b], minlength=ND)
    kk = np.flatnonzero((na + nb) > 0); sa, na, sb, nb = sa[kk], na[kk], sb[kk], nb[kk]; bs = []
    for _ in range(2000):
        k = rng.integers(0, len(kk), len(kk))
        if na[k].sum() and nb[k].sum(): bs.append(sa[k].sum() / na[k].sum() - sb[k].sum() / nb[k].sum())
    return {"diff": round(float(v[a].mean() - v[b].mean()), 3), "CI95": [round(float(np.percentile(bs, 2.5)), 3), round(float(np.percentile(bs, 97.5)), 3)],
            "MINE": round(float(v[a & inw["MINE"]].mean() - v[b & inw["MINE"]].mean()), 3), "VERIFY": round(float(v[a & inw["VERIFY"]].mean() - v[b & inw["VERIFY"]].mean()), 3)}


def hyp(v_dec, v_raw, a2=None):
    """v_dec = the deciding series (M for H1, x for H2), defined on FULL rows."""
    m = full & np.isfinite(v_dec); r = {}
    mine = m & inw["MINE"]; ver = m & inw["VERIFY"]; pool = m & dec; ho = m & inw["HOLDOUT"]
    r["first_test_MINE"] = round(float(v_dec[mine].mean()), 3); r["n_MINE"] = int(mine.sum()); r["STOP"] = bool(v_dec[mine].mean() < BAR)
    r["MINE"] = st(mine, v_dec); r["VERIFY"] = st(ver, v_dec); r["HOLDOUT_2022_26"] = st(ho, v_dec)
    v3 = verdict_v3(v_raw[pool], v_dec[pool], D[pool], tk[pool], ALPHA, side=1, bar=BAR, a2=None if a2 is None else a2[pool])
    r["verdict_v3"] = v3; lab = v3["verdict"].split(" (")[0]
    if r["STOP"]: lab = "NULL"
    elif lab == "SUPPORTED" and not (v_dec[mine].mean() > 0 and v_dec[ver].mean() > 0): lab = "WEAK"
    r["verdict"] = lab
    yy = pd.Series(v_dec[pool]).groupby(yr[pool]).agg(["size", "mean"]); r["yearly"] = {int(k): [int(a), round(float(b), 2)] for k, (a, b) in yy.iterrows()}
    r["bands"] = {nm: st(pool & (band == i), v_dec) for i, nm in enumerate(("<21", "21-89", ">=89"))}
    top = pd.Series(v_dec[pool]).groupby(tk[pool]).sum().sort_values(ascending=False).index[:20]
    r["top20_tickers_removed_mean"] = round(float(v_dec[pool & ~np.isin(tk, top)].mean()), 3)
    r["win_%"] = round(100 * float((R2[pool] > 0).mean()), 1); r["raw_mean_%"] = round(float(R2[pool].mean()), 3); r["raw_median_%"] = round(float(np.median(R2[pool])), 3)
    return r


OUT = {"seal": SEAL, "counts": {"FULL": int(full.sum()), "FULL_in_decision_window": int((full & dec).sum()), "control_pool": int(ctl.sum()),
                                 "H2_cell_coverage_%": round(100 * float(np.isfinite(x[fr]).mean()), 1)}}
OUT["H1_FULL_vs_MARKET"] = hyp(M2, R2, A2)
OUT["H2_FULL_vs_RS_GREEN"] = hyp(x, x)
for hn in ("H1_FULL_vs_MARKET", "H2_FULL_vs_RS_GREEN"):
    r = OUT[hn]; log(hn, r["verdict"], "| MINE", r["first_test_MINE"], "VERIFY", r["VERIFY"].get("mean"), "| pooled", r["verdict_v3"].get("mkt_mean"), "bb", r["verdict_v3"].get("block_bound"))
# ── descriptive (decision window) ──
gr, fo, rp, rs = fl["green"], fl["floor"], fl["rep"], fl["rs21"]; base = ok & dec
DES = {"alone": {"GREEN": st(base & gr), "FLOOR": st(base & fo), "REP": st(base & rp), "RS": st(base & rs), "all ok rows": st(base)},
       "pairs_with_RS": {"RS & GREEN (the H2 pool incl. FULL)": st(base & rs & gr), "RS & FLOOR": st(base & rs & fo), "RS & REP": st(base & rs & rp)},
       "leave_one_out": {}, "REP_L34_T9_only": {}}
loo = {"not GREEN (red day), rest true": ~gr & fo & rp & rs, "not FLOOR, rest true": gr & ~fo & rp & rs, "not REP, rest true": gr & fo & ~rp & rs, "not RS, rest true": gr & fo & rp & ~rs}
for nm, m in loo.items():
    DES["leave_one_out"][nm] = {"arm": st(base & m), "FULL_minus_it": diff(base & full, base & m)}
flt = ok & gr & fo & fl["rep_lt"] & rs
DES["REP_L34_T9_only"] = {"FULL_LT": st(base & flt), "FULL_LT_HOLDOUT": st(inw["HOLDOUT"] & flt), "FULL_LT_minus_RS_GREEN_not_FULL_LT": diff(base & flt, base & gr & rs & ~flt)}
DES["FULL_A2"] = st(base & full, A2); DES["FULL_raw"] = st(base & full, R2)
DES["HOLDOUT_FULL_minus_RS_GREEN"] = diff(inw["HOLDOUT"] & full, inw["HOLDOUT"] & ctl)
OUT["descriptive"] = DES
OUT["final"] = {hn: {"verdict": OUT[hn]["verdict"]} for hn in ("H1_FULL_vs_MARKET", "H2_FULL_vs_RS_GREEN")}
OUT["final"]["note"] = "; ".join(f"{hn}: " + ("first-test STOP (MINE " + str(OUT[hn]["first_test_MINE"]) + " < +0.19)" if OUT[hn]["STOP"] else f"pooled {OUT[hn]['verdict_v3'].get('mkt_mean')}, block bound {OUT[hn]['verdict_v3'].get('block_bound')}") for hn in ("H1_FULL_vs_MARKET", "H2_FULL_vs_RS_GREEN"))
json.dump(OUT, open(f"{H}/RESULT.json", "w"), indent=1, ensure_ascii=False, default=float)
print(json.dumps(OUT, indent=1, ensure_ascii=False, default=float)); log("done")
