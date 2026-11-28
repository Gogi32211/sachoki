"""E1_BOOK_V1 — step 1 (no outcomes): the report-less shock control rows, EARN_E123_V1 construction (copied from e123.py) on
bars_hist_2026 2004-2026, written as (sym, d) to data/shocks.parquet for the lake-frame account. usage: backend/.venv/bin/python research_out/e1_book_v1/shocks.py"""
import os, sys, json, time
import numpy as np, pandas as pd
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H)
sys.path.insert(0, f"{RO}/protocol_v2")
from book2 import Book2
F26 = "/Volumes/QUANT_RESEARCH/source_data/hist_1d/bars_hist_2026.parquet"; EARN = f"{RO}/earn_stage0_v1/data"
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
AR_CUT = 2.9523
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


os.makedirs(f"{H}/data", exist_ok=True)
pd.DataFrame({"sym": bk.B.sym.astype(str).to_numpy()[shock], "d": D[shock], "ar": AR[shock]}).to_parquet(f"{H}/data/shocks.parquet", index=False)
log("shocks written", len(shock), "by year", pd.Series(D[shock]).str[:4].value_counts().sort_index().to_dict())
