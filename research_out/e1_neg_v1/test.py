"""E1_NEG_V1 — sealed test (event construction copied from research_out/e1_pre2013_v1/test.py). usage (repo root): nice -n 10 backend/.venv/bin/python research_out/e1_neg_v1/test.py <seal16> > research_out/e1_pre2013_v1/test.out 2>&1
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


ROOT = os.path.dirname(RO)
# ── E1NEG events and the mirrored report-less shocks ──
neg = EH[EH.ar <= -AR_CUT].r.to_numpy().astype(np.int64)
candn = np.flatnonzero(bk.ok & (AR <= -AR_CUT))
kn = np.searchsorted(LO, candn, side="right"); okn = (kn >= 1) & (kn < len(LO)); candn, kn = candn[okn], kn[okn]
gapn = (REL[kn] - REL[kn - 1]).astype("timedelta64[D]").astype(float)
shock_neg = candn[(T[kn - 1] == tk[candn]) & (T[kn] == tk[candn]) & (candn - HI[kn - 1] >= 20) & (LO[kn] - candn >= 20) & (gapn <= 120) & (gapn > 0)]
log("E1NEG events", len(neg), "negative shocks", len(shock_neg))
res = {"seal": SEAL, "cuts": cuts, "n_neg": int(len(neg)), "n_shock_neg": int(len(shock_neg)), "tests": {}}
def verdict_neg(x, d, t, mine_v, ver_v):
    pooled = float(np.mean(x)); bb = block_bound(x, d, ALPHA, -1); db = day_bound(x, d, ALPHA, -1)
    stop = not (-mine_v >= FT)
    ok = -pooled >= BAR and bb < 0 and ver_v < 0 and len(np.unique(d)) >= 200 and len(np.unique(t)) >= 100
    v = "STOP (first test)" if stop else ("SUPPORTED" if ok else ("WEAK" if -pooled >= BAR / 2 and db < 0 else "NULL"))
    return pooled, bb, db, v
# H1
mi, ve, ho, po = inw(neg, MINE), inw(neg, VER), inw(neg, HOLD), inw(neg, MINE, VER)
pooled, bb, db, v = verdict_neg(M2[po], D[po], tk[po], float(M2[mi].mean()), float(M2[ve].mean()))
yy = pd.Series(M2[po]).groupby(D[po].astype("U4")).mean()
cue = EH.set_index("r").time_cue.reindex(po).astype(str).str.upper().to_numpy() if "time_cue" in EH.columns else np.array([])
res["tests"]["H1"] = {"MINE": desc(mi), "VERIFY": desc(ve), "HOLDOUT": desc(ho), "pooled": round(pooled, 3), "block_bound": round(bb, 3), "day_bound": round(db, 3),
                      "years_neg": f"{int((yy < 0).sum())}/{len(yy)}", "timing": {k: round(float(M2[po][cue == k].mean()), 3) for k in np.unique(cue) if (cue == k).sum() >= 30} if len(cue) else {},
                      "shock_neg": {w: desc(inw(shock_neg, *ws)) for w, ws in (("MINE", (MINE,)), ("VERIFY", (VER,)), ("HOLDOUT", (HOLD,)))}, "VERDICT": v}
log("H1 MINE", round(float(M2[mi].mean()), 3), "VERIFY", round(float(M2[ve].mean()), 3), "pooled", round(pooled, 3), "bb", round(bb, 3), "db", round(db, 3), "yrs-", res["tests"]["H1"]["years_neg"], "→", v)
# H2: Edge fires within 60 sessions after an E1NEG of the same series
fire = np.zeros(n, bool)
F = pd.read_parquet(f"{RO}/edge_hist_v1/fires.parquet"); F = F[F.d.astype(str) <= "2021-09-30"]
r = bk.rows_of("series", F.ticker.to_numpy(), F.d.astype(str).to_numpy()) if hasattr(bk, "rows_of") else None
if r is None:
    key = pd.Series(np.arange(n), index=pd.MultiIndex.from_arrays([tk, D])); key = key[~key.index.duplicated()]
    r = key.reindex(pd.MultiIndex.from_arrays([F.ticker.astype(str).to_numpy(), F.d.astype(str).to_numpy()])).fillna(-1).astype(np.int64).to_numpy()
fire[r[r >= 0]] = True; log("hist fires", len(F), "mapped", round(float((r >= 0).mean()), 3))
Pf = pd.read_parquet(f"{ROOT}/data/brain_edge_fires.parquet"); Pf = Pf[Pf.d.astype(str) >= "2021-10-01"]
symkey = pd.Series(np.arange(n), index=pd.MultiIndex.from_arrays([bk.B.sym.astype(str).to_numpy(), D])); symkey = symkey[~symkey.index.duplicated()]
rp = symkey.reindex(pd.MultiIndex.from_arrays([Pf.ticker.astype(str).to_numpy(), Pf.d.astype(str).to_numpy()])).dropna().astype(np.int64).to_numpy()
fire[rp] = True; log("prod fires", len(Pf), "mapped", round(len(rp) / max(len(Pf), 1), 3))
fire &= bk.ok & np.isfinite(M2)
since = np.full(n, 10**6, np.int64); negmask = np.zeros(n, bool); negmask[neg] = True
last = -10**6; idx = np.arange(n); starts = np.r_[True, tk[1:] != tk[:-1]]
lastpos = np.where(negmask, idx, -1); s_ = pd.Series(lastpos).groupby(np.cumsum(starts)).cummax().to_numpy()
prev_neg = np.r_[-1, s_[:-1]]; prev_neg[starts] = -1                       # last E1NEG strictly before the bar, same series
since = np.where(prev_neg >= 0, idx - prev_neg, 10**6)
ARM = fire & (since >= 1) & (since <= 60); REST = fire & ~((since >= 1) & (since <= 60))
dm_rest = pd.Series(M2[REST]).groupby(D[REST]).mean(); X = M2 - dm_rest.reindex(D).to_numpy()
def wrows(m, *ws): return inw(np.flatnonzero(m & np.isfinite(X)), *ws)
a_mi, a_ve, a_ho, a_po = wrows(ARM, MINE), wrows(ARM, VER), wrows(ARM, HOLD), wrows(ARM, MINE, VER)
pooled2, bb2, db2, v2 = verdict_neg(X[a_po], D[a_po], tk[a_po], float(X[a_mi].mean()), float(X[a_ve].mean()))
yy2 = pd.Series(X[a_po]).groupby(D[a_po].astype("U4")).mean()
res["tests"]["H2"] = {"x": {"MINE": round(float(X[a_mi].mean()), 3), "VERIFY": round(float(X[a_ve].mean()), 3), "HOLDOUT": round(float(X[a_ho].mean()), 3) if len(a_ho) else None},
                      "pooled": round(pooled2, 3), "block_bound": round(bb2, 3), "day_bound": round(db2, 3), "years_neg": f"{int((yy2 < 0).sum())}/{len(yy2)}",
                      "n": {"MINE": int(len(a_mi)), "VERIFY": int(len(a_ve)), "HOLDOUT": int(len(a_ho))}, "days": int(len(np.unique(D[a_po]))), "tickers": int(len(np.unique(tk[a_po]))),
                      "coverage": round(float(np.isfinite(X[ARM]).mean()), 3), "arm_vs_market": {w: desc(wrows(ARM, *ws)) for w, ws in (("MINE", (MINE,)), ("VERIFY", (VER,)), ("HOLDOUT", (HOLD,)))},
                      "by_since": {lab: round(float(X[wrows(ARM & (since >= lo_) & (since <= hi_), MINE, VER)].mean()), 3) for lab, lo_, hi_ in (("1-20", 1, 20), ("21-60", 21, 60))},
                      "VERDICT": v2}
log("H2", res["tests"]["H2"]["x"], "pooled", round(pooled2, 3), "bb", round(bb2, 3), "db", round(db2, 3), "yrs-", res["tests"]["H2"]["years_neg"], "n", res["tests"]["H2"]["n"], "→", v2)
json.dump(res, open(f"{H}/RESULT.json", "w"), indent=1, ensure_ascii=False, default=str); log("end")
