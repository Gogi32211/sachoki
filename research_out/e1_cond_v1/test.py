"""E1_COND_V1 — sealed test (event construction copied from research_out/e1_pre2013_v1/test.py). usage (repo root): nice -n 10 backend/.venv/bin/python research_out/e1_cond_v1/test.py <seal16> > research_out/e1_pre2013_v1/test.out 2>&1
Event construction and the E1s shock control copied from research_out/earn_e123_v1/e123.py (frame / mapping / AR / shocks); the
AR cut is the frozen 2.9523; windows MINE 2004-08 / VERIFY 2009-12; decision on market-excess M2 (Protocol v3)."""
import os, sys, json, time, hashlib
import numpy as np, pandas as pd
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H)
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]
assert len(sys.argv) > 1 and SEAL == sys.argv[1], f"seal mismatch: spec hashes to {SEAL}"
sys.path.insert(0, f"{RO}/protocol_v2")
from book2 import Book2, block_bound, day_bound
SPEC = json.load(open(f"{H}/spec.json")); ALPHA = SPEC["tests"]["alpha"]; FT = SPEC["first_test_threshold"]; BAR = 0.19
F26 = "/Volumes/QUANT_RESEARCH/source_data/hist_1d/bars_hist_2026.parquet"
EARN = f"{RO}/earn_stage0_v1/data"
MINE, VER, HOLD = (tuple(SPEC["windows"][w]) for w in ("MINE", "VERIFY", "HOLDOUT"))
t0 = time.time(); log = lambda *a: print(f"[{time.time()-t0:5.0f}s]", *a, flush=True)
bk = Book2(first="2004-01-02", last="2026-10-28", hist=F26)
n = bk.n; tk = bk.tk; D = bk.D; o, h, l, c = bk.o, bk.h, bk.l, bk.c; A2 = bk.A2
same_prev = np.r_[False, tk[1:] == tk[:-1]]; same_next = np.r_[tk[1:] == tk[:-1], False]
log("frame rows", n, "eligible", int(bk.ok.sum()), "bad prints", bk.n_bad)

# ---- AR for every bar
spy = pd.read_parquet(f"{RO}/earn_e123_v1/data/spy_1d.parquet").set_index("d").close
Dprev = np.r_[np.array([""], dtype=object), D[:-1]]
spy_r = spy.reindex(D).to_numpy() / spy.reindex(Dprev).to_numpy() - 1      # SPY over the stock's own two dates (gaps ≤ 10 inside a series)
cp = np.r_[np.nan, c[:-1]]; atr_prev = np.r_[np.nan, bk.atrp[:-1]]
AR = np.where(same_prev, (c / cp - 1 - spy_r) / atr_prev, np.nan)
log("AR finite", int(np.isfinite(AR).sum()))

# ---- events → frame rows
E = pd.read_parquet(f"{EARN}/earn_timing.parquet")


SYMC, SYMU = pd.factorize(bk.B.sym.to_numpy()); DAYS = np.unique(D); DC = np.searchsorted(DAYS, D)
KEYS = SYMC.astype(np.int64) * 10000 + DC; ORD = np.argsort(KEYS, kind="stable"); SK = KEYS[ORD]
SYMIX = pd.Index(SYMU)


def row_of(sym, d, forward=False):
    """frame row of (symbol, session); forward=True rolls a calendar date to the first session on/after it."""
    sym = np.asarray(sym, object); d = np.asarray(d, object); ok = pd.notna(d) & pd.notna(sym)
    out = np.full(len(sym), np.nan); sc = SYMIX.get_indexer(sym[ok]); dd = d[ok].astype(str)
    dc = np.searchsorted(DAYS, dd, side="left"); dc_ok = dc < len(DAYS)
    if not forward: dc_ok &= DAYS[np.minimum(dc, len(DAYS) - 1)] == dd
    q = sc.astype(np.int64) * 10000 + dc; pos = np.minimum(np.searchsorted(SK, q), len(SK) - 1)
    hit = (sc >= 0) & dc_ok & (SK[pos] == q); r = np.full(len(q), np.nan); r[hit] = ORD[pos[hit]]; out[ok] = r
    return out


E["R"] = np.where(E.timing_class == "HIGH", E.reaction_session, np.where(E.timing_class == "MEDIUM", E.reaction_window_end, None))
E["r"] = row_of(E.ticker_asof_event.to_numpy(), E.R.to_numpy())
mp = {}
for cl in ("HIGH", "MEDIUM"):
    x = E[E.timing_class == cl]; y = x.R.str[:4]
    mp[cl] = {"events": int(len(x)), "mapped": int(x.r.notna().sum()),
              "mapped_share_by_year": {k: round(float(v), 3) for k, v in x.r.notna().groupby(y).mean().items() if k >= "2012"}}
hm = E[(E.db == "hist") & E.r.notna()]
mp["hist_series_equal_frame_ticker"] = round(float((tk[hm.r.astype(int)] == hm.series.to_numpy()).mean()), 4)
log("mapping", json.dumps({k: (v if not isinstance(v, dict) else {kk: vv for kk, vv in v.items() if kk != "mapped_share_by_year"}) for k, v in mp.items()}))


def events(cl):
    x = E[(E.timing_class == cl) & E.r.notna()].copy(); x["r"] = x.r.astype(np.int64)
    x = x[np.isfinite(AR[x.r]) & bk.ok[x.r]].drop_duplicates("r")
    x["ar"] = AR[x.r]; return x.reset_index(drop=True)


EH, EM = events("HIGH"), events("MEDIUM")
win = lambda ix, w: bk.in_window(ix, *w)
AR_CUT = 2.9523   # frozen by EARN_E123_V1 on 2013-18 event variables (spec)
cuts = {"AR_p90_frozen": AR_CUT}
log("cuts (MINE variables only)", cuts)

# ---- shocks without a report (E1s control arm)
anch = []
for col in ("rel_date", "reaction_window_start", "reaction_window_end", "reaction_session", "post1_session"):
    anch.append(pd.DataFrame({"acc": E.accessionNumber.to_numpy(), "rel": E.rel_date.to_numpy(),
                              "i": row_of(E.ticker_asof_event.to_numpy(), E[col].to_numpy(), forward=True)}))
anch = pd.concat(anch, ignore_index=True).dropna(subset=["i", "rel"])
ev = anch.groupby("acc").agg(lo=("i", "min"), hi=("i", "max"), rel=("rel", "first")).reset_index()
ev["lo"] = ev.lo.astype(np.int64); ev["hi"] = ev.hi.astype(np.int64); ev["t"] = tk[ev.lo]
ev = ev[tk[ev.hi] == ev.t].sort_values("lo").reset_index(drop=True)
LO, HI, T, REL = ev.lo.to_numpy(), np.maximum.accumulate(ev.hi.to_numpy()), ev.t.to_numpy(), pd.to_datetime(ev.rel).to_numpy()
cand = np.flatnonzero(bk.ok & (AR >= AR_CUT))
k = np.searchsorted(LO, cand, side="right"); okk = (k >= 1) & (k < len(LO)); cand, k = cand[okk], k[okk]
gapd = (REL[k] - REL[k - 1]).astype("timedelta64[D]").astype(float)
shock = cand[(T[k - 1] == tk[cand]) & (T[k] == tk[cand]) & (cand - HI[k - 1] >= 20) & (LO[k] - cand >= 20) & (gapd <= 120) & (gapd > 0)]
log("shock candidates", len(cand), "shocks", len(shock))


M2 = bk.market_excess()
e1 = EH[EH.ar >= AR_CUT].r.to_numpy().astype(np.int64)
log("E1 events (all frame dates)", len(e1), "shocks", len(shock))
def inw(ix, *ws):
    ix = np.asarray(ix, np.int64); m = np.zeros(len(ix), bool)
    for w in ws: m |= win(ix, w)
    return ix[m & np.isfinite(M2[ix])]
def bnd(x, d, side=1, block=True, alpha=ALPHA):
    return block_bound(x, d, alpha, side) if block else day_bound(x, d, alpha, side)
def two_bound(xa, da, xb, db, block=True, nb=5000, mb=20, seed=20261124):
    days = np.unique(np.r_[da, db]); m = len(days); ia, ib = np.searchsorted(days, da), np.searchsorted(days, db)
    sa, wa, sb, wb = np.bincount(ia, xa, m), np.bincount(ia, None, m).astype(float), np.bincount(ib, xb, m), np.bincount(ib, None, m).astype(float)
    rng = np.random.default_rng(seed); out = []
    for _ in range(nb):
        if block:
            ix = np.empty(m, np.int64); i = 0
            while i < m:
                s = rng.integers(m); L = rng.geometric(1 / mb); k = min(L, m - i); ix[i:i + k] = (s + np.arange(k)) % m; i += k
        else:
            ix = rng.integers(0, m, m)
        A, B_ = wa[ix].sum(), wb[ix].sum()
        if A and B_: out.append(sa[ix].sum() / A - sb[ix].sum() / B_)
    return float(np.percentile(out, 100 * ALPHA))
def desc(ix):
    if len(ix) < 20: return {"n": int(len(ix))}
    top = pd.Series(M2[ix], index=tk[ix]).groupby(level=0).sum().sort_values(ascending=False)
    bands = {nm: [round(float(M2[ix][bk.band[ix] == b_].mean()), 3), int((bk.band[ix] == b_).sum())] for b_, nm in ((0, "$8-21"), (1, "$21-89"), (2, ">=$89")) if (bk.band[ix] == b_).sum() >= 20}
    return {"n": int(len(ix)), "days": int(len(np.unique(D[ix]))), "tickers": int(len(np.unique(tk[ix]))), "M": round(float(M2[ix].mean()), 3),
            "M_median": round(float(np.median(M2[ix])), 3), "raw": round(float(bk.R2[ix].mean()), 3), "raw_median": round(float(np.median(bk.R2[ix])), 3),
            "up": round(float((bk.R2[ix] > 0).mean() * 100), 1), "A2": round(float(np.nanmean(bk.A2[ix])), 3),
            "top20_out": round(float(M2[ix][~np.isin(tk[ix], top.index[:20])].mean()), 3), "bands": bands,
            "yearly": {k: round(float(v), 2) for k, v in pd.Series(M2[ix]).groupby(D[ix].astype("U4")).mean().items()}}

sys.path.insert(0, os.path.join(os.path.dirname(RO), "backend"))
from spy_regime import spy_up_flags
vol = bk.B.volume.to_numpy(float); av20 = bk.B.avg_vol_20d.to_numpy(float)
r_ = e1; ok61 = (r_ - 61 >= 0); ok61[ok61] &= tk[r_[ok61] - 61] == tk[r_[ok61]]
ret60 = np.full(len(r_), np.nan); ret60[ok61] = c[r_[ok61] - 1] / c[r_[ok61] - 61] - 1
volx = vol[r_] / av20[r_ - 1]
fl = spy_up_flags(); spyup = pd.Series(D[r_]).map(fl).to_numpy()
F = {"ret60": ret60, "volx": volx, "spyup": spyup}
ARM = {"H1": (ret60 <= 0, ret60 > 0), "H2": (volx >= 3, volx < 3), "H3": (spyup == True, spyup == False)}
log("feature coverage", {k: round(float(np.mean(pd.notna(v))), 3) for k, v in F.items()}, "arm shares", {h: round(float(a.mean()), 3) for h, (a, b) in ARM.items()})
res = {"seal": SEAL, "cuts": cuts, "n_e1": int(len(e1)), "tests": {}}
for hname, (am, bm) in ARM.items():
    A_, B_ = e1[np.asarray(am, bool)], e1[np.asarray(bm, bool)]
    w = {nm: (inw(A_, *ws), inw(B_, *ws)) for nm, ws in (("MINE", (MINE,)), ("VERIFY", (VER,)), ("HOLDOUT", (HOLD,)), ("POOL", (MINE, VER)))}
    diff = {nm: (float(M2[a].mean() - M2[b].mean()) if len(a) and len(b) else np.nan) for nm, (a, b) in w.items()}
    a, b = w["POOL"]
    bb = two_bound(M2[a], D[a], M2[b], D[b]); db = two_bound(M2[a], D[a], M2[b], D[b], block=False)
    stop = not (diff["MINE"] >= FT)
    nd = min(len(np.unique(D[a])), len(np.unique(D[b]))); nt = min(len(np.unique(tk[a])), len(np.unique(tk[b])))
    ok = diff["POOL"] >= BAR and bb > 0 and diff["VERIFY"] > 0 and nd >= 200 and nt >= 100
    v = "STOP (first test)" if stop else ("SUPPORTED" if ok else ("WEAK" if diff["POOL"] >= BAR / 2 and db > 0 else "NULL"))
    yy = pd.Series(M2[a]).groupby(D[a].astype("U4")).mean().sub(pd.Series(M2[b]).groupby(D[b].astype("U4")).mean()).dropna()
    res["tests"][hname] = {"contrast": {k: round(x, 3) for k, x in diff.items()}, "block_bound": round(bb, 3), "day_bound": round(db, 3),
                           "years_sign": f"{int((yy > 0).sum())}/{len(yy)}", "min_days": nd, "min_tickers": nt,
                           "arm": {nm: desc(w[nm][0]) for nm in ("MINE", "VERIFY", "HOLDOUT")}, "rest": {nm: desc(w[nm][1]) for nm in ("MINE", "VERIFY", "HOLDOUT")},
                           "first_test_STOP": bool(stop), "VERDICT": v}
    log(hname, {k: round(x, 3) for k, x in diff.items()}, "bb", round(bb, 3), "db", round(db, 3), "yrs", res["tests"][hname]["years_sign"], "→", v)
# descriptive: timing and band (seen before)
po = inw(e1, MINE, VER)
cue = EH.set_index("r").time_cue.reindex(po).astype(str).str.upper().to_numpy() if "time_cue" in EH.columns else np.array([])
res["timing_seen"] = {k: round(float(M2[po][cue == k].mean()), 3) for k in np.unique(cue) if (cue == k).sum() >= 30} if len(cue) else {}
res["band_seen"] = {nm: round(float(M2[po][bk.band[po] == b_].mean()), 3) for b_, nm in ((0, "$8-21"), (1, "$21-89"), (2, ">=$89"))}
json.dump(res, open(f"{H}/RESULT.json", "w"), indent=1, ensure_ascii=False, default=str)
log("timing", res["timing_seen"], "band", res["band_seen"]); log("end")
