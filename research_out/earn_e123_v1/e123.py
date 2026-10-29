"""EARN_E123_V1 — the sealed test (SPEC.md, sealed d4bbd04). One run; HOLDOUT read once.
Frame: Book2 (Protocol v2) on bars_hist_2026.parquet, first 2013-01-02, last 2026-10-28.
Events: earn_timing.parquet, timing class HIGH (R = reaction_session); MEDIUM (R = reaction_window_end) = robustness only.
Event → frame row by (raw symbol as of the event, R): frame `sym` + `d` (a symbol is in one series on a given day).
Implementation notes fixed before the run (they define, not change, the SPEC text):
  · SPY's return for AR is taken over the same two sessions as the stock's (D[r−1] → D[r]).
  · E1s "≥ 20 sessions from any earnings event of that series": every anchor of an event (release date, window start/end,
    reaction, post-1; any timing class) is mapped to the first series session on/after it; a shock bar must be ≥ 20 series
    sessions after the last anchor of the previous event and ≥ 20 before the first anchor of the next one, and those two
    events must be ≤ 120 calendar days apart (so no unmapped quarter can hide between them). Series without events give no shocks.
  · Contrasts (E1s, E2): both arms' day sums on the union calendar of event days, one stationary block bootstrap (mean block
    20) and one iid-day bootstrap; years / year-share / MINE sign are read on the yearly difference of means;
    ≥ 200 days and ≥ 100 tickers are required in EACH arm.
  · Verdict sample = MINE ∪ VERIFY, purged (Book2.in_window on the signal bar), years 2013-2023.
Diagnostic, never deciding: 2022+ events exist only for prod-universe names (current members) while the control is the
survivorship-free frame, so A2 is also reported against a control restricted to series that carry earnings events (A2u)."""
import os, sys, json, time
import numpy as np, pandas as pd
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H)
sys.path.insert(0, f"{RO}/protocol_v2")
from book2 import Book2, block_bound, day_bound                                   # noqa: E402

F26 = "/Volumes/QUANT_RESEARCH/source_data/hist_1d/bars_hist_2026.parquet"
EARN = f"{RO}/earn_stage0_v1/data"
MINE, VER, HOLD = ("2013-01-02", "2018-12-31"), ("2019-01-02", "2023-12-29"), ("2024-01-02", "2026-10-28")
ALPHA, MIN_YEARS = 0.05 / 5, 8
t0 = time.time(); log = lambda *a: print(f"[{time.time()-t0:5.0f}s]", *a, flush=True)

bk = Book2(first="2013-01-02", last="2026-10-28", hist=F26)
n = bk.n; tk = bk.tk; D = bk.D; o, h, l, c = bk.o, bk.h, bk.l, bk.c; A2 = bk.A2
same_prev = np.r_[False, tk[1:] == tk[:-1]]; same_next = np.r_[tk[1:] == tk[:-1], False]
log("frame rows", n, "eligible", int(bk.ok.sum()), "bad prints", bk.n_bad)

# ---- AR for every bar
spy = pd.read_parquet(f"{H}/data/spy_1d.parquet").set_index("d").close
Dprev = np.r_[np.array([""], dtype=object), D[:-1]]
spy_r = spy.reindex(D).to_numpy() / spy.reindex(Dprev).to_numpy() - 1      # SPY over the stock's own two dates (gaps ≤ 10 inside a series)
cp = np.r_[np.nan, c[:-1]]; atr_prev = np.r_[np.nan, bk.atrp[:-1]]
AR = np.where(same_prev, (c / cp - 1 - spy_r) / atr_prev, np.nan)
log("AR finite", int(np.isfinite(AR).sum()))

# ---- events → frame rows
E = pd.read_parquet(f"{EARN}/earn_timing.parquet")
S = pd.read_parquet(f"{EARN}/earn_sue.parquet")[["series", "accessionNumber", "sue", "sue_primary"]]
E = E.merge(S.drop_duplicates(["series", "accessionNumber"]), on=["series", "accessionNumber"], how="left")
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
mineH = EH[win(EH.r.to_numpy(), MINE)]
AR_CUT = float(np.quantile(mineH.ar, 0.90))
ms = mineH[mineH.sue_primary.fillna(False).astype(bool) & np.isfinite(mineH.sue)]
SUE_HI, SUE_LO = float(np.quantile(ms.sue, 0.80)), float(np.quantile(ms.sue, 0.20))
cuts = {"AR_p90": round(AR_CUT, 4), "SUE_p80": round(SUE_HI, 4), "SUE_p20": round(SUE_LO, 4),
        "n_MINE_events_for_AR": int(len(mineH)), "n_MINE_events_for_SUE": int(len(ms))}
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

# ---- inference
def years(d): return np.asarray(d).astype("U4")


def bstat(arms, side, mb=20, nb=5000, seed=20261124, block=True):
    """arms = [(x, d)] (1 arm: mean; 2 arms: mean A − mean B); one-sided bound at ALPHA."""
    days = np.unique(np.concatenate([a[1] for a in arms])); sw = []
    for x, d in arms:
        ix = np.searchsorted(days, d); sw.append((np.bincount(ix, x, len(days)), np.bincount(ix, None, len(days)).astype(float)))
    rng = np.random.default_rng(seed); N = len(days); out = np.empty(nb)
    for b in range(nb):
        if block:
            idx = np.empty(N, np.int64); i = 0
            while i < N:
                st = rng.integers(N); L = rng.geometric(1 / mb); kk = min(L, N - i); idx[i:i + kk] = (st + np.arange(kk)) % N; i += kk
        else:
            idx = rng.integers(0, N, N)
        m = [s[idx].sum() / max(w[idx].sum(), 1e-9) for s, w in sw]
        out[b] = m[0] if len(m) == 1 else m[0] - m[1]
    return float(np.percentile(out, 100 * ALPHA if side > 0 else 100 * (1 - ALPHA)))


def yearly(arms):
    ys = [pd.Series(x).groupby(years(d)).mean() for x, d in arms]
    return ys[0] if len(ys) == 1 else (ys[0] - ys[1]).dropna()


def verdict(arms, tks, mine_arms, side):
    m = [float(np.mean(x)) for x, _ in arms]; mean = m[0] if len(m) == 1 else m[0] - m[1]
    yy = yearly(arms); pos = (side * yy).clip(lower=0); share = float(pos.max() / max(pos.sum(), 1e-9))
    mm = [float(np.mean(x)) for x, _ in mine_arms]; mine = mm[0] if len(mm) == 1 else mm[0] - mm[1]
    bb = bstat(arms, side); db = bstat(arms, side, block=False)
    nd = [len(np.unique(d)) for _, d in arms]; nt = [len(np.unique(t)) for t in tks]
    blk3 = yy.rolling(3).mean()
    rec = {"n": [len(x) for x, _ in arms], "mean": round(mean, 3), "arm_means": [round(v, 3) for v in m], "block_bound": round(bb, 3),
           "day_bound": round(db, 3), "years_sign": f"{int((side * yy > 0).sum())}/{len(yy)}", "yearly": {k: round(float(v), 2) for k, v in yy.items()},
           "median_year": round(float(yy.median()), 3), "worst_year": round(float(side * (side * yy).min()), 3),
           "worst_3yr_block": round(float(side * (side * blk3).min()), 3), "max_year_share": round(share, 3), "mine_mean": round(mine, 3),
           "unique_days": nd, "tickers": nt}
    ok = (side * mean >= 0.5 and side * bb > 0 and int((side * yy > 0).sum()) >= MIN_YEARS and np.sign(mine) == side
          and min(nd) >= 200 and min(nt) >= 100 and share <= 0.25)
    rec["verdict"] = "SUPPORTED" if ok else ("WEAK" if (side * mean >= 0.3 and side * db > 0) else "NULL")
    return rec


def describe(arms, side):
    m = [float(np.mean(x)) if len(x) else np.nan for x, _ in arms]
    return {"n": [len(x) for x, _ in arms], "mean": round(m[0] if len(m) == 1 else m[0] - m[1], 3), "arm_means": [round(v, 3) for v in m],
            "day_bound": round(bstat(arms, side, block=False, nb=2000), 3) if min(len(x) for x, _ in arms) >= 30 else None}


# ---- hypotheses: each returns arms of signal-bar indices
def hyp(Ev):
    e1 = Ev[Ev.ar >= AR_CUT]
    r1 = e1.r.to_numpy(); nx = r1[same_next[r1]]; nx = nx[bk.ok[nx + 1]] if len(nx) else nx
    held = c[nx + 1] >= (h[nx] + l[nx]) / 2
    sp = Ev.sue_primary.fillna(False).astype(bool) & np.isfinite(Ev.sue)
    return {"E1": ([r1], +1), "E1s": ([r1, shock], +1), "E2": ([nx[held] + 1, nx[~held] + 1], +1),
            "E3a": ([Ev[sp & (Ev.sue >= SUE_HI) & (Ev.ar <= 0)].r.to_numpy()], +1),
            "E3b": ([Ev[sp & (Ev.sue <= SUE_LO) & (Ev.ar >= 0)].r.to_numpy()], -1)}


def arms_in(ix_list, *ws, val=A2):
    out = []
    for ix in ix_list:
        ix = np.asarray(ix, np.int64); m = np.zeros(len(ix), bool)
        for w in ws: m |= win(ix, w)
        ix = ix[m & np.isfinite(val[ix])]; out.append(ix)
    return out


band_name = {0: "$8-21", 1: "$21-89", 2: ">=$89"}
res = {"spec": "SPEC.md (sealed d4bbd04)", "alpha": ALPHA, "min_years": f"{MIN_YEARS}/11", "cuts": cuts, "mapping": mp,
       "n_shocks_all_windows": int(len(shock)), "tests": {}}
# survivorship diagnostic control: cell means over eligible bars of series that carry earnings events
evser = np.isin(tk, np.unique(tk[E.r.dropna().astype(np.int64)]))
el = np.flatnonzero(bk.ok & evser)
cmu = pd.DataFrame({"d": D[el], "b": bk.band[el], "q": bk.aq(el), "r": bk.R2[el]}).groupby(["d", "b", "q"]).r.mean()
A2u = np.full(n, np.nan); allel = np.flatnonzero(bk.ok)
A2u[allel] = bk.R2[allel] - cmu.reindex(pd.MultiIndex.from_arrays([D[allel], bk.band[allel], bk.aq(allel)])).to_numpy()
yA = pd.Series(A2[el]).groupby(years(D[el])).mean()
res["diag_event_universe_mean_A2_by_year"] = {k: round(float(v), 3) for k, v in yA.items()}

HH = hyp(EH); HM = hyp(EM)
for name, (ixs, side) in HH.items():
    vm = arms_in(ixs, MINE, VER); mm = arms_in(ixs, MINE)
    rec = verdict([(A2[ix], D[ix]) for ix in vm], [tk[ix] for ix in vm], [(A2[ix], D[ix]) for ix in mm], side)
    rec["side"] = side
    rec["VERIFY_only"] = describe([(A2[ix], D[ix]) for ix in arms_in(ixs, VER)], side)
    bands = {}
    for b in (0, 1, 2):
        sub = [ix[bk.band[ix] == b] for ix in vm]
        if min(len(s) for s in sub) >= 30: bands[band_name[b]] = describe([(A2[s], D[s]) for s in sub], side)
    rec["by_band"] = bands
    ho = arms_in(ixs, HOLD); rec["HOLDOUT"] = describe([(A2[ix], D[ix]) for ix in ho], side) if min(len(x) for x in ho) else None
    vu = arms_in(ixs, MINE, VER, val=A2u); rec["diag_A2u_MINE_VERIFY"] = describe([(A2u[ix], D[ix]) for ix in vu], side)
    hu = arms_in(ixs, HOLD, val=A2u); rec["diag_A2u_HOLDOUT"] = describe([(A2u[ix], D[ix]) for ix in hu], side) if min(len(x) for x in hu) else None
    mx = arms_in(HM[name][0], MINE, VER); rec["MEDIUM_robustness"] = describe([(A2[ix], D[ix]) for ix in mx], side) if min(len(x) for x in mx) else None
    res["tests"][name] = rec
    log(name, rec["verdict"], "mean", rec["mean"], "block", rec["block_bound"], "years", rec["years_sign"], "n", rec["n"])

json.dump(res, open(f"{H}/RESULT.json", "w"), indent=1, default=str)
log("written RESULT.json")
