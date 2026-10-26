"""PB_EXHAUST_RECLAIM_V1 — uptrend pullback + exhaustion + first reclaim, Protocol v2 (spec.json).
usage: backend/.venv/bin/python research_out/pb_exhaust_v1/run.py <seal16>"""
import os, sys, json, hashlib, time
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H)
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]; assert SEAL == sys.argv[1], SEAL
for p in ("protocol_v2", "hist_1d_v1", "udn_confirm_v1"): sys.path.insert(0, os.path.join(RO, p))
sys.path.insert(0, "/Users/sachoki/Desktop/sachoki-desktop/backend")
import numpy as np, pandas as pd, duckdb
from numba import njit
import logging; logging.disable(logging.WARNING)
from book2 import Book2, trail_v2, S_
from common import Book
from studio.db import UNIVERSE_PRIORITY_SQL as U

t0 = time.time(); log = lambda *a: print(f"[{time.time()-t0:5.0f}s]", *a, flush=True)
SP = json.load(open(f"{H}/spec.json")); W = SP["windows"]; FZ = json.load(open(f"{RO}/protocol_v2/LEDGER_FREEZE.json")); assert FZ["sha256_16"] == "12b5bc255df0632a"
AF, AC, AG = 0.05 / 3, 0.05 / (FZ["CONFIRMATORY_LEDGER_K"] + 3), 0.05 / (FZ["GLOBAL_LEDGER_K"] + 3); NB, MB = 5000, 20


@njit(cache=False)
def features(o, h, l, c, v, starts, ends):
    n = len(c); R = np.zeros((n, 5), np.bool_)          # context, H0, H1, H2, H3 (before episode de-dup)
    tr = np.zeros(n); e50 = np.zeros(n); e200 = np.zeros(n)
    for s, e in zip(starts, ends):
        a = c[s]; b = c[s]
        for i in range(s, e):
            if i > s:
                a += 2 / 51 * (c[i] - a); b += 2 / 201 * (c[i] - b)
                tr[i] = max(h[i] - l[i], abs(h[i] - c[i - 1]), abs(l[i] - c[i - 1]))
            else:
                tr[i] = h[i] - l[i]
            e50[i] = a; e200[i] = b
        for t in range(s + 200, e):
            ctx = e50[t] > e200[t] and c[t] > e200[t]
            R[t, 0] = ctx
            if not ctx or t - 23 < s: continue
            p = t - 15; pk = h[p]
            for q in range(t - 15, t):
                if h[q] >= pk: pk = h[q]; p = q
            if t - p < 5 or t - p > 15: continue
            lo = l[p]; okc = True
            for q in range(p, t):
                lo = min(lo, l[q])
                if c[q] <= e200[q]: okc = False
            if not okc or (pk - lo) / pk < 0.08: continue
            trig = c[t] > max(o[t - 1], c[t - 1]) and (c[t] > h[t - 1] or c[t] > max(max(o[t - 1], c[t - 1]), max(o[t - 2], c[t - 2])))
            if not trig: continue
            comp = (tr[t - 3] + tr[t - 2] + tr[t - 1]) / 3 < 0.70 * np.median(tr[t - 23:t - 3])
            dry = (v[t - 3] + v[t - 2] + v[t - 1]) / 3 < 0.80 * np.median(v[t - 23:t - 3])
            R[t, 1] = True; R[t, 2] = comp; R[t, 3] = dry; R[t, 4] = comp and dry
    return R


def dedup(m, tk):
    m = m.copy(); idx = np.flatnonzero(m); last_t = None; last_i = -10**9
    for i in idx:
        if tk[i] == last_t and i - last_i <= 10: m[i] = False
        else: last_t, last_i = tk[i], i
    return m


def block_W(nd, seed):
    rng = np.random.default_rng(seed); out = np.zeros((NB, nd))
    for b in range(NB):
        i = 0
        while i < nd:
            st = rng.integers(nd); L = rng.geometric(1 / MB); k = min(L, nd - i); np.add.at(out[b], (st + np.arange(k)) % nd, 1.0); i += k
    return out


def day_tables(days_all, d, x):
    di = np.searchsorted(days_all, d); s = np.bincount(di, x, len(days_all)); n = np.bincount(di, None, len(days_all)).astype(float); return s, n


def run_frame(o, h, l, c, v, tk, D, A2, okmask, win_lo, win_hi, horizon_end, full=True, seed=0):
    st = np.r_[0, np.flatnonzero(tk[1:] != tk[:-1]) + 1].astype(np.int64); en = np.r_[st[1:], len(tk)].astype(np.int64)
    F = features(o, h, l, c, v, st, en); ctx = F[:, 0]
    inw = lambda lo, hi: (D >= lo) & (horizon_end <= hi) & okmask & np.isfinite(A2)
    out = {}; cmask = ctx & inw(win_lo, win_hi)
    cday = pd.Series(A2[cmask]).groupby(D[cmask]).mean()
    for j, nm in ((1, "H0"), (2, "H1"), (3, "H2"), (4, "H3")):
        m = dedup(F[:, j] & okmask, tk); out[nm] = m
    return out, ctx, cday


# ═════ hist ═════
Bk = Book2(seed=20261126, first="2004-01-02", last="2020-12-31"); vol = Bk.B.volume.to_numpy(float)
EV, ctx, _ = run_frame(Bk.o, Bk.h, Bk.l, Bk.c, vol, Bk.tk, Bk.D, Bk.A2, Bk.ok, *W["VERIFY"], Bk.horizon_end)
inM = (Bk.D >= W["MINE"][0]) & (Bk.horizon_end <= W["MINE"][1]) & np.isfinite(Bk.A2)
inV = (Bk.D >= W["VERIFY"][0]) & (Bk.horizon_end <= W["VERIFY"][1]) & np.isfinite(Bk.A2)
cm = ctx & Bk.ok & (inM | inV); cday = pd.Series(Bk.A2[cm]).groupby(Bk.D[cm]).mean()
rel = Bk.A2 - cday.reindex(Bk.D).to_numpy()
y = Bk.D.astype("U4"); R = {"seal": SEAL, "alphas": {"family": AF, "confirmatory_ledger": AC, "global_ledger": AG}, "counts": {}, "variants": {}}
for nm, m in EV.items():
    R["counts"][nm] = {"mine": int((m & inM).sum()), "verify": int((m & inV).sum())}
log("counts", R["counts"])
vdays = np.unique(Bk.D[np.any([EV[k] & inV for k in EV], axis=0)]); BW = block_W(len(vdays), 20261126)
s0, n0 = day_tables(vdays, Bk.D[EV["H0"] & inV], Bk.A2[EV["H0"] & inV])
for j, nm in enumerate(("H1", "H2", "H3")):
    m = EV[nm]; mv = m & inV; x = Bk.A2[mv]; dd = Bk.D[mv]; s, n = day_tables(vdays, dd, x); sr, _ = day_tables(vdays, dd, rel[mv])
    est = float(x.mean()); bb = (BW @ s) / (BW @ n); br = (BW @ sr) / (BW @ n); bh = bb - (BW @ s0) / (BW @ n0)
    yy = pd.Series(Bk.A2[m & (inM | inV)]).groupby(y[m & (inM | inV)]).mean(); vy = yy[(yy.index >= "2013") & (yy.index <= "2020")]
    pos = vy.clip(lower=0); share = float(pos.max() / pos.sum()) if pos.sum() > 0 else 1.0; blk = yy.rolling(3).mean()
    rec = {"n_verify": int(mv.sum()), "verify_mean": round(est, 3), "mine_mean": round(float(Bk.A2[m & inM].mean()), 3),
           "block_bound_family": round(float(np.nanpercentile(bb, 100 * AF)), 3), "block_bound_95": round(float(np.nanpercentile(bb, 5)), 3),
           "clears_confirmatory_ledger": bool(np.nanpercentile(bb, 100 * AC) > 0), "clears_global_ledger": bool(np.nanpercentile(bb, 100 * AG) > 0),
           "years": yy.round(2).to_dict(), "years_pos_2004_2020": f"{int((yy > 0).sum())}/{len(yy)}", "median_year": round(float(yy.median()), 3),
           "worst_year": round(float(yy.min()), 3), "worst_3yr_block": round(float(blk.min()), 3), "max_verify_year_share": round(share, 3),
           "verify_days": int(len(np.unique(dd))), "verify_tickers": int(len(np.unique(Bk.tk[mv]))),
           "incr_vs_same_day_context": {"mean": round(float(rel[mv].mean()), 3), "bound_95": round(float(np.nanpercentile(br, 5)), 3)},
           "incr_vs_H0": {"mean": round(est - float(Bk.A2[EV["H0"] & inV].mean()), 3), "bound_95": round(float(np.nanpercentile(bh, 5)), 3)},
           "bands": {lab: round(float(Bk.A2[mv & (Bk.band == b)].mean()), 3) for b, lab in ((0, "$8-21"), (1, "$21-89"), (2, "$89+")) if (mv & (Bk.band == b)).sum() >= 30}}
    ok = (est >= 0.5 and rec["block_bound_family"] > 0 and rec["mine_mean"] > 0 and int((yy > 0).sum()) >= 12 and rec["verify_days"] >= 200
          and rec["verify_tickers"] >= 100 and share <= 0.25)
    v = "PASS" if ok else ("WEAK" if (est >= 0.3 and rec["block_bound_95"] > 0) else "FAIL")
    if v == "PASS" and not (rec["incr_vs_same_day_context"]["bound_95"] > 0 and rec["incr_vs_H0"]["bound_95"] > 0): v = "PASS (context-only)"
    rec["verdict"] = v; R["variants"][nm] = rec; log(nm, {k: vv for k, vv in rec.items() if k != "years"})
R["H0_descriptive"] = {"verify_mean": round(float(Bk.A2[EV["H0"] & inV].mean()), 3), "mine_mean": round(float(Bk.A2[EV["H0"] & inM].mean()), 3),
                       "verify_vs_context": round(float(rel[EV["H0"] & inV].mean()), 3)}
R["context_descriptive"] = {"verify_mean": round(float(Bk.A2[cm & inV].mean()), 3), "mine_mean": round(float(Bk.A2[cm & inM].mean()), 3)}
log("H0", R["H0_descriptive"], "context", R["context_descriptive"]); json.dump(R, open(f"{H}/RESULT.json", "w"), indent=1, default=str); del Bk

# ═════ holdout (production, survivorship-biased, descriptive) ═════
BP = Book(seed=20261126)
V = duckdb.connect("/Users/sachoki/Desktop/sachoki-desktop/data/studio_analytics.duckdb", read_only=True).execute(f"""SELECT ticker, volume FROM bars
    WHERE universe <> 'index' AND date >= DATE '2021-06-01' QUALIFY row_number() OVER (PARTITION BY ticker, date ORDER BY {U}) = 1 ORDER BY ticker, date""").fetchdf()
assert len(V) == BP.n and (V.ticker.to_numpy() == BP.tk).all()
el = np.flatnonzero(BP.ok); r2, _ = trail_v2(BP.o, BP.h, BP.l, BP.c, BP.atrp, el.astype(np.int64), BP.ends_of, S_); R2 = np.full(BP.n, np.nan); R2[el] = r2 * 100
C = pd.DataFrame({"d": BP.D[el], "b": BP.band[el], "q": BP.aq(el), "r": R2[el]}); cmp_ = C.groupby(["d", "b", "q"]).r.mean()
A2p = np.full(BP.n, np.nan); A2p[el] = R2[el] - cmp_.reindex(pd.MultiIndex.from_arrays([BP.D[el], BP.band[el], BP.aq(el)])).to_numpy()
inH = (BP.D >= W["HOLDOUT"][0]) & (BP.D <= W["HOLDOUT"][1]); A2p[~inH] = np.nan
he = BP.D[np.minimum(np.arange(BP.n) + 61, BP.ends_of) - 1]
EVp, ctxp, _ = run_frame(BP.o, BP.h, BP.l, BP.c, V.volume.to_numpy(float), BP.tk, BP.D, A2p, BP.ok, *W["HOLDOUT"], he)
cmh = ctxp & np.isfinite(A2p); cdh = pd.Series(A2p[cmh]).groupby(BP.D[cmh]).mean(); relp = A2p - cdh.reindex(BP.D).to_numpy()
R["holdout"] = {nm: {"n": int((m & np.isfinite(A2p)).sum()), "mean": round(float(np.nanmean(A2p[m])), 3), "vs_context": round(float(np.nanmean(relp[m])), 3)}
                for nm, m in EVp.items()}
R["holdout"]["context_mean"] = round(float(np.nanmean(A2p[cmh])), 3); log("HOLDOUT", R["holdout"])
json.dump(R, open(f"{H}/RESULT.json", "w"), indent=1, default=str); log("done", {k: v["verdict"] for k, v in R["variants"].items()})
