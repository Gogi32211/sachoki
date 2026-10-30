"""DELIST_V1 step 3 — impact of including signals whose series ends (delisting / rename / deal) within the 60-bar horizon.
OLD = Book2 as used (requires 61 bars ahead in the series). NEW = same, but bars of series that END before 2026-10-01 are eligible while
1 bar remains; the trade exits at the last known close (trail_v2 already does this). NEW_HC = NEW with an extra −30 pp on trades still
open at the end of a 'distress-like' series (last close < $1 or −50 % in its last 20 bars). Series active at the data end stay
right-censored in all versions. Cell means (date × band × ATR quintile) are recomputed over each version's own eligible set."""
import os, sys, json, glob, time
import numpy as np, pandas as pd
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H)
sys.path.insert(0, f"{RO}/protocol_v2"); sys.path.insert(0, f"{RO}/hist_1d_v1"); sys.path.insert(0, "/Users/sachoki/Desktop/sachoki-desktop/backend")
from book2 import Book2, trail_v2, S_                                            # noqa: E402
from hbook import russell_recon_days                                             # noqa: E402
F26 = "/Volumes/QUANT_RESEARCH/source_data/hist_1d/bars_hist_2026.parquet"
W = {"2004-12": ("2004-01-02", "2012-12-31"), "2013-21": ("2013-01-02", "2021-12-31"), "2022-26": ("2022-01-03", "2026-10-28")}
t0 = time.time(); log = lambda *a: print(f"[{time.time()-t0:5.0f}s]", *a, flush=True)
bk = Book2(first="2004-01-02", last="2026-10-28", hist=F26)
n = bk.n; tk = bk.tk; D = bk.D; idx = np.arange(n)
SA = pd.read_parquet(f"{H}/data/series_audit.parquet")[["ticker", "end_cat"]]
cat = pd.Series(tk).map(dict(zip(SA.ticker, SA.end_cat))).fillna("active").to_numpy()
ended = cat != "active"
recon = np.isin(D, [str(x) for x in russell_recon_days(2003, 2026)])
base = bk.liq & (D >= "2004-01-02") & (D <= "2026-10-28") & ~recon & ~bk.bad_window
ok_old = bk.ok
ok_new = base & ((idx + 61 < bk.ends_of) | (ended & (idx + 1 < bk.ends_of)))
added = ok_new & ~ok_old
log("old eligible", int(ok_old.sum()), "new", int(ok_new.sum()), "added", int(added.sum()))
el = np.flatnonzero(ok_new).astype(np.int64)
r, xb = trail_v2(bk.o, bk.h, bk.l, bk.c, bk.atrp, el, bk.ends_of, S_)
R2n = np.full(n, np.nan); R2n[el] = r * 100
open_at_end = np.zeros(n, bool); open_at_end[el] = (xb == bk.ends_of[el] - 1) & (el + 61 > bk.ends_of[el])
R2h = R2n.copy(); hc = open_at_end & (cat == "distress-like"); R2h[hc] -= 30.0


def a2(R2, ok):
    e = np.flatnonzero(ok & np.isfinite(R2)); cm = pd.Series(R2[e]).groupby([D[e], bk.band[e], bk.aq(e)]).transform("mean").to_numpy()
    out = np.full(n, np.nan); out[e] = R2[e] - cm; return out


A2o = bk.A2; A2n = a2(R2n, ok_new); A2h = a2(R2h, ok_new)
win = {k: (D >= a) & (D <= b) for k, (a, b) in W.items()}
res = {"eligible": {"old": int(ok_old.sum()), "new": int(ok_new.sum()), "added": int(added.sum()), "added_share": round(float(added.sum() / ok_old.sum()), 4)},
       "added_by_end_cat": {}, "haircut_trades": int(hc.sum())}
for k in ("rename", "pinned (deal-like)", "distress-like", "other end"):
    m = added & (cat == k)
    res["added_by_end_cat"][k] = {"n": int(m.sum()), "R2_mean": round(float(np.nanmean(R2n[m])), 3) if m.any() else None,
                                  "R2_median": round(float(np.nanmedian(R2n[m])), 3) if m.any() else None,
                                  "A2_new_mean": round(float(np.nanmean(A2n[m])), 3) if m.any() else None,
                                  "open_at_end_share": round(float(open_at_end[m].mean()), 3) if m.any() else None}
res["opportunity_set_mean_R2"] = {w: {"old": round(float(np.nanmean(bk.R2[ok_old & win[w]])), 3), "new": round(float(np.nanmean(R2n[ok_new & win[w]])), 3),
                                      "new_haircut": round(float(np.nanmean(R2h[ok_new & win[w]])), 3)} for w in W}
log("added", res["added_by_end_cat"]); log("base", res["opportunity_set_mean_R2"])


def cmp(mask_new, label):
    """mean A2 of a signal set: OLD (only its old-eligible bars) vs NEW vs NEW_HC (incl. added bars)"""
    out = {}
    for w in W:
        mo = mask_new & ok_old & win[w]; mn = mask_new & ok_new & win[w]
        out[w] = {"n_old": int(mo.sum()), "n_new": int(mn.sum()), "A2_old": round(float(np.nanmean(A2o[mo])), 3) if mo.any() else None,
                  "A2_new": round(float(np.nanmean(A2n[mn])), 3) if mn.any() else None, "A2_new_hc": round(float(np.nanmean(A2h[mn])), 3) if mn.any() else None}
    log(label, out); return out


pos = pd.Series(idx, index=pd.MultiIndex.from_arrays([tk, D]))
def rows(tick, dd):
    v = pos.reindex(pd.MultiIndex.from_arrays([np.asarray(tick), np.asarray(dd).astype(str)])).to_numpy(); return v[np.isfinite(v)].astype(np.int64)
sets = {}
EF = pd.read_parquet(f"{RO}/edge_hist_v1/fires.parquet")
core = EF[EF.setup.str.contains("🏆RS|🕐DR|Coil-Floor")]
m = np.zeros(n, bool); m[rows(core.ticker, core.d)] = True; sets["edge core (RS/DR/Coil) 2004-21"] = m
m = np.zeros(n, bool); m[rows(EF.ticker, EF.d)] = True; sets["edge book all setups 2004-21"] = m
E1 = pd.read_parquet(f"{RO}/earn_e123_v1/data/events_audit.parquet"); E1 = E1[E1.test == "E1"]
m = np.zeros(n, bool); m[rows(E1.ticker, E1.d)] = True; sets["E1 (audit events, old-eligible only)"] = m
MD = json.load(open(f"{RO}/conf20_v1/conf20_model.json"))["model"]
import conf_score as cs                                                          # noqa: E402
FEATS = sorted(set(cs.cells().a) | set(cs.cells().b)); col = {f: f"f{FEATS.index(f)}" for f in MD["features"]}
SC = np.full(n, np.nan)
for f in sorted(glob.glob(f"{RO}/conf20_v1/data/feat_*.parquet")):
    x = pd.read_parquet(f, columns=["fi"] + list(col.values())); SC[x.fi.to_numpy()] = sum(b * x[col[ft]].to_numpy() for ft, b in zip(MD["features"], MD["betas"]))
sets["CONF20 bottom decile (old rows)"] = np.isfinite(SC) & (SC <= MD["p10_p90_train"][0])
res["signal_sets"] = {k: cmp(v, k) for k, v in sets.items()}
json.dump(res, open(f"{H}/IMPACT.json", "w"), indent=1, default=str); log("written IMPACT.json")
