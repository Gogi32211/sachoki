"""DAY_STATS_MAP_V1 — the map (descriptive, no verdict). Reads data/days_<year>.parquet (extract.py) + Book21 (ATR, basis check).
Every "touch / break" frequency is shown next to its GEOMETRY yardstick: the same distance (in ATR) covered on an ordinary day of the
same ATR quintile (empirical survival of the day's excursion from the same anchor). actual − geometry > 0 = the level attracts (gets
reached more than an arbitrary level at that distance); < 0 = it repels / holds.
Guards: full sessions only (≥ 300 RTH minutes), 1m previous day = Book21 previous day, basis consistent (|f_t / f_t−1 − 1| ≤ 2 %,
f = Book21 close / 1m close), ATR = Book21 ATR14 of the previous day converted to the 1m basis.
usage (repo root): taskpolicy -t2 -l2 nice -n 10 backend/.venv/bin/python research_out/day_stats_map_v1/map.py"""
import os, sys, json, glob, time
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H)
sys.path.insert(0, f"{RO}/protocol_v2")
import numpy as np, pandas as pd  # noqa: E401
import logging; logging.disable(logging.WARNING)  # noqa: E401,E702
from book2 import Book21  # noqa: E402

t0 = time.time(); log = lambda *a: print(f"[{time.time() - t0:5.0f}s]", *a, flush=True)
X = pd.concat([pd.read_parquet(p) for p in sorted(glob.glob(f"{H}/data/days_*.parquet"))], ignore_index=True)
X["d"] = X.d.astype(str); X["pd"] = X.pd.astype(str).str[:10]
L = pd.read_parquet(f"{H}/data/liquid500.parquet")
log("extracted days", len(X), "liquid-500 rows", len(L))
bk = Book21(first="2004-01-02", last="2026-10-28"); B = bk.B; n = bk.n
D = bk.D.astype(str); atr = B.atr_14.to_numpy(float); sof = np.repeat(bk.starts, np.diff(np.r_[bk.starts, n]))
# liquid-500 (series, d) → Book21 row; attach the 1m day by key = series (fallback sym)
r = bk.rows_of("series", L.series.to_numpy(), L.d.to_numpy()); L["row"] = r
L = L[L.row >= 0]
A1 = L.merge(X, left_on=["series", "d"], right_on=["key", "d"], how="inner")
miss = L[~L.set_index(["series", "d"]).index.isin(A1.set_index(["series", "d"]).index)]
A2 = miss.merge(X, left_on=["sym", "d"], right_on=["key", "d"], how="inner")
Z = pd.concat([A1, A2], ignore_index=True)
log("matched liquid-500 days", len(Z), "of", len(L))
r = Z.row.to_numpy(); rp = r - 1
okp = rp >= sof[r]
Z["B_c"] = bk.c[r]; Z["B_cp"] = np.where(okp, bk.c[np.maximum(rp, 0)], np.nan); Z["B_dp"] = np.where(okp, D[np.maximum(rp, 0)], "")
Z["atrp_prev"] = np.where(okp, atr[np.maximum(rp, 0)], np.nan)
f = Z.B_c / Z.cl; fp = Z.B_cp / Z.pdc
keep = (Z.n_rth >= 300) & (Z.pd == Z.B_dp) & (np.abs(f / fp - 1) <= 0.02) & (Z.op > 0) & np.isfinite(Z.atrp_prev)
Z = Z[keep].reset_index(drop=True)
Z["A"] = Z.atrp_prev / (Z.B_cp / Z.pdc)                             # ATR in the 1m basis
Z = Z[Z.A > 0].reset_index(drop=True)
Z["year"] = Z.d.str[:4].astype(int)
Z["era"] = np.select([Z.year <= 2012, Z.year <= 2021], ["2004-12", "2013-21"], "2022-26")
Z["atrq"] = np.searchsorted(bk.qs, Z.A / Z.pdc)
Z["band"] = np.select([Z.pdc < 21, Z.pdc < 89], ["<$21", "$21-89"], ">=$89")
mkt = (Z.cl / Z.op - 1).groupby(Z.d).transform("mean"); Z["mkt_up"] = mkt > 0
log("clean days", len(Z), Z.era.value_counts().to_dict())
OUT = {"n_days": int(len(Z)), "by_era": {k: int(v) for k, v in Z.era.value_counts().items()}}


def surv_table(x, by):
    """empirical survival S(v) = P(x ≥ v) per group, on a 0.02-ATR grid up to 6 ATR."""
    grid = np.arange(0, 6.0001, 0.02); T = {}
    for g, s in pd.Series(x).groupby(by):
        v = np.sort(s.dropna().to_numpy()); T[g] = 1 - np.searchsorted(v, grid, side="left") / max(len(v), 1)
    return grid, T


def geo(dist, grp, grid, T):
    i = np.clip(np.round(np.asarray(dist) / 0.02).astype(int), 0, len(grid) - 1)
    return np.array([T[g][k] if g in T else np.nan for g, k in zip(grp, i)])


def pct(m):
    return round(100 * float(np.mean(m)), 1) if len(m) else None


def by_era(mask_event, mask_base, geo_vals=None):
    out = {}
    for e in ("2004-12", "2013-21", "2022-26"):
        mb = mask_base & (Z.era == e).to_numpy()
        if mb.sum() < 200:
            continue
        out[e] = {"n": int(mb.sum()), "actual_%": pct(mask_event[mb])}
        if geo_vals is not None:
            out[e]["geometry_%"] = round(100 * float(np.nanmean(geo_vals[mb])), 1)
    return out


# ---------- S1 range & timing ----------
rng = (Z.hi - Z.lo) / Z.A
OUT["S1_range"] = {"range_ATR_median": round(float(rng.median()), 2), "p84 (≈1σ)": round(float(rng.quantile(0.84)), 2), "p97.7 (≈2σ)": round(float(rng.quantile(0.977)), 2),
                   "share_of_range_done_by_10:30_median_%": round(100 * float(((Z.ib_h - Z.ib_l) / (Z.hi - Z.lo)).median()), 1),
                   "share_of_range_done_by_12:00_median_%": round(100 * float(((Z.noon_h - Z.noon_l) / (Z.hi - Z.lo)).median()), 1)}
bins = [570, 600, 630, 690, 750, 810, 870, 930, 960]; lab = ["9:30-10", "10-10:30", "10:30-11:30", "11:30-12:30", "12:30-13:30", "13:30-14:30", "14:30-15:30", "15:30-16"]
OUT["S1_time_of_day_high_%"] = dict(zip(lab, (100 * pd.cut(Z.m_hi, bins, right=False, labels=lab).value_counts(normalize=True).reindex(lab)).round(1).tolist()))
OUT["S1_time_of_day_low_%"] = dict(zip(lab, (100 * pd.cut(Z.m_lo, bins, right=False, labels=lab).value_counts(normalize=True).reindex(lab)).round(1).tolist()))
OUT["S1_by_era_range_median"] = {e: round(float(rng[Z.era == e].median()), 2) for e in ("2004-12", "2013-21", "2022-26")}

# ---------- S2 initial balance (first hour) ----------
up_p = (Z.p_hi - Z.c1030) / Z.A; dn_p = (Z.c1030 - Z.p_lo) / Z.A
ibw = (Z.ib_h - Z.ib_l) / Z.A; Z["ibw_t"] = pd.qcut(ibw.rank(method="first"), 3, labels=["narrow", "mid", "wide"]).astype(str)
grp = Z.atrq.astype(str) + "|" + Z.ibw_t
gU, TU = surv_table(up_p, grp); gD, TD = surv_table(dn_p, grp)
du = (Z.ib_h - Z.c1030) / Z.A; dd = (Z.c1030 - Z.ib_l) / Z.A
gu = geo(du, grp, gU, TU); gd = geo(dd, grp, gD, TD)
brk_u = Z.t_ibh.notna().to_numpy(); brk_d = Z.t_ibl.notna().to_numpy(); allm = np.ones(len(Z), bool)
both = brk_u & brk_d
first_u = brk_u & (~brk_d | (Z.t_ibh.fillna(9999) <= Z.t_ibl.fillna(9999)).to_numpy())
first_d = brk_d & ~first_u
OUT["S2_IB"] = {
    "P_break_high_%": pct(brk_u), "geometry_high_%": round(100 * float(np.nanmean(gu)), 1),
    "P_break_low_%": pct(brk_d), "geometry_low_%": round(100 * float(np.nanmean(gd)), 1),
    "P_break_either_%": pct(brk_u | brk_d), "P_break_both_%": pct(both),
    "P_low_break_given_high_broke_first_%": pct(brk_d[first_u]), "P_high_break_given_low_broke_first_%": pct(brk_u[first_d]),
    "by_ib_width": {t: {"P_either_%": pct((brk_u | brk_d)[(Z.ibw_t == t).to_numpy()]), "P_high_%": pct(brk_u[(Z.ibw_t == t).to_numpy()]),
                        "geo_high_%": round(100 * float(np.nanmean(gu[(Z.ibw_t == t).to_numpy()])), 1),
                        "P_low_%": pct(brk_d[(Z.ibw_t == t).to_numpy()]), "geo_low_%": round(100 * float(np.nanmean(gd[(Z.ibw_t == t).to_numpy()])), 1)} for t in ("narrow", "mid", "wide")},
    "high_by_era": by_era(brk_u, allm, gu), "low_by_era": by_era(brk_d, allm, gd)}
# after the first IB break: does the day close beyond it?
cl_beyond_u = (Z.cl > Z.ib_h).to_numpy(); cl_beyond_d = (Z.cl < Z.ib_l).to_numpy()
OUT["S2_IB"]["close_above_IB_high_given_first_break_up_%"] = pct(cl_beyond_u[first_u])
OUT["S2_IB"]["close_below_IB_low_given_first_break_down_%"] = pct(cl_beyond_d[first_d])

# ---------- S3 opening range 30 min ----------
ou = Z.t_orh.notna().to_numpy(); od = Z.t_orl.notna().to_numpy()
of_u = ou & (~od | (Z.t_orh.fillna(9999) <= Z.t_orl.fillna(9999)).to_numpy()); of_d = od & ~of_u
OUT["S3_OR30"] = {"P_break_either_%": pct(ou | od), "first_up_%": pct(of_u), "first_down_%": pct(of_d),
                  "close_above_OR_high_given_first_up_%": pct((Z.cl > Z.or30_h).to_numpy()[of_u]),
                  "close_below_OR_low_given_first_down_%": pct((Z.cl < Z.or30_l).to_numpy()[of_d]),
                  "other_side_broken_given_first_up_%": pct(od[of_u]), "other_side_broken_given_first_down_%": pct(ou[of_d]),
                  "close_up_vs_open_given_first_up_%": pct((Z.cl > Z.op).to_numpy()[of_u]), "close_down_vs_open_given_first_down_%": pct((Z.cl < Z.op).to_numpy()[of_d])}

# ---------- S4 prior-day levels from the open (+ gap fill) ----------
upx = (Z.hi - Z.op) / Z.A; dnx = (Z.op - Z.lo) / Z.A
gq = Z.atrq.astype(str)
gU2, TU2 = surv_table(upx, gq); gD2, TD2 = surv_table(dnx, gq)
loc = np.select([Z.op > Z.pdh, Z.op < Z.pdl], ["above_PDH", "below_PDL"], "inside")
gap = (Z.op - Z.pdc) / Z.A
S4 = {}
for lc in ("above_PDH", "inside", "below_PDL"):
    m = (loc == lc)
    S4[lc] = {"share_of_days_%": pct(m), "n": int(m.sum())}
    # touch PDC (the gap fill for gaps outside the range)
    if lc == "above_PDH":
        g_ = geo(((Z.op - Z.pdc) / Z.A)[m], gq[m], gD2, TD2); S4[lc]["touch_PDC_%"] = pct(Z.t_pdc_dn.notna().to_numpy()[m]); S4[lc]["touch_PDC_geometry_%"] = round(100 * float(np.nanmean(g_)), 1)
        g2 = geo(((Z.op - Z.pdh) / Z.A)[m], gq[m], gD2, TD2); S4[lc]["back_to_PDH_%"] = pct((Z.lo <= Z.pdh).to_numpy()[m]); S4[lc]["back_to_PDH_geometry_%"] = round(100 * float(np.nanmean(g2)), 1)
    elif lc == "below_PDL":
        g_ = geo(((Z.pdc - Z.op) / Z.A)[m], gq[m], gU2, TU2); S4[lc]["touch_PDC_%"] = pct(Z.t_pdc_up.notna().to_numpy()[m]); S4[lc]["touch_PDC_geometry_%"] = round(100 * float(np.nanmean(g_)), 1)
        g2 = geo(((Z.pdl - Z.op) / Z.A)[m], gq[m], gU2, TU2); S4[lc]["back_to_PDL_%"] = pct((Z.hi >= Z.pdl).to_numpy()[m]); S4[lc]["back_to_PDL_geometry_%"] = round(100 * float(np.nanmean(g2)), 1)
    else:
        gh = geo(((Z.pdh - Z.op) / Z.A)[m], gq[m], gU2, TU2); gl = geo(((Z.op - Z.pdl) / Z.A)[m], gq[m], gD2, TD2)
        S4[lc]["touch_PDH_%"] = pct(Z.t_pdh.notna().to_numpy()[m]); S4[lc]["touch_PDH_geometry_%"] = round(100 * float(np.nanmean(gh)), 1)
        S4[lc]["touch_PDL_%"] = pct(Z.t_pdl.notna().to_numpy()[m]); S4[lc]["touch_PDL_geometry_%"] = round(100 * float(np.nanmean(gl)), 1)
OUT["S4_prior_day"] = S4
# gap fill by gap size (both directions), actual vs geometry, per era
gb = pd.cut(gap.abs(), [0.1, 0.25, 0.5, 0.75, 1.0, 1.5, 2.0, 3.0, 99], right=False)
fill = np.where(gap > 0, Z.t_pdc_dn.notna(), Z.t_pdc_up.notna())
geo_fill = np.where(gap > 0, geo(gap.clip(lower=0), gq, gD2, TD2), geo((-gap).clip(lower=0), gq, gU2, TU2))
GF = {}
for k, g_ in pd.Series(np.arange(len(Z))).groupby(gb, observed=True):
    i = g_.to_numpy()
    if len(i) < 300: continue
    GF[str(k)] = {"n": int(len(i)), "fill_%": pct(fill[i]), "geometry_%": round(100 * float(np.nanmean(geo_fill[i])), 1),
                  "fill_up_gaps_%": pct(fill[i][gap.to_numpy()[i] > 0]), "fill_down_gaps_%": pct(fill[i][gap.to_numpy()[i] < 0]),
                  "by_era_fill_minus_geo": {e: round(100 * float(fill[i][(Z.era.to_numpy()[i] == e)].mean() - np.nanmean(geo_fill[i][(Z.era.to_numpy()[i] == e)])), 1)
                                            for e in ("2004-12", "2013-21", "2022-26") if (Z.era.to_numpy()[i] == e).sum() >= 200}}
OUT["S4_gap_fill_by_gap_ATR"] = GF
# MIRROR yardstick on the SAME gap days (controls the higher volatility of gap days): fill = reach back to PDC (distance |gap|);
# mirror = run the same distance FURTHER in the gap direction. fill > mirror = the gap is pulled back (mean reversion), not just volatility.
mirror = np.where(gap > 0, (Z.hi - Z.op).to_numpy() >= (Z.op - Z.pdc).to_numpy(), (Z.op - Z.lo).to_numpy() >= (Z.pdc - Z.op).to_numpy())
for k, g_ in pd.Series(np.arange(len(Z))).groupby(gb, observed=True):
    i = g_.to_numpy()
    if str(k) in GF:
        GF[str(k)]["mirror_continue_%"] = pct(mirror[i])
        GF[str(k)]["fill_minus_mirror_by_era"] = {e: round(100 * float(fill[i][(Z.era.to_numpy()[i] == e)].mean() - mirror[i][(Z.era.to_numpy()[i] == e)].mean()), 1)
                                                for e in ("2004-12", "2013-21", "2022-26") if (Z.era.to_numpy()[i] == e).sum() >= 200}
        GF[str(k)]["fill_up_gaps_minus_mirror"] = round(100 * float(fill[i][gap.to_numpy()[i] > 0].mean() - mirror[i][gap.to_numpy()[i] > 0].mean()), 1)
        GF[str(k)]["fill_down_gaps_minus_mirror"] = round(100 * float(fill[i][gap.to_numpy()[i] < 0].mean() - mirror[i][gap.to_numpy()[i] < 0].mean()), 1)

# ---------- S5 premarket / overnight range ----------
pm_ok = ((Z.pm_n >= 30) & Z.on_h.between(-1e17, 1e17) & Z.on_l.between(-1e17, 1e17)).to_numpy()
inside_on = pm_ok & (Z.op <= Z.on_h).to_numpy() & (Z.op >= Z.on_l).to_numpy()
t_h = Z.t_onh.notna().to_numpy(); t_l = Z.t_onl.notna().to_numpy()
# joint geometry for "either": P(upx ≥ du or dnx ≥ dd) from the 2-D empirical distribution (0.05-ATR grid, per ATR quintile)
du5 = ((Z.on_h - Z.op) / Z.A).to_numpy(); dd5 = ((Z.op - Z.on_l) / Z.A).to_numpy()
grid = np.arange(0, 6.0001, 0.05); geo_either = np.full(len(Z), np.nan)
for q in range(5):
    mq = (Z.atrq == q).to_numpy() & pm_ok                   # geometry built on PREMARKET days only (news-day volatility controlled)
    u = np.clip(np.floor(upx[mq].to_numpy() / 0.05).astype(int), 0, len(grid) - 1); dn = np.clip(np.floor(dnx[mq].to_numpy() / 0.05).astype(int), 0, len(grid) - 1)
    Hh = np.zeros((len(grid), len(grid))); np.add.at(Hh, (u, dn), 1); C = Hh.cumsum(0).cumsum(1); N = mq.sum()
    mm = mq & inside_on
    iu = np.clip(np.ceil(du5[mm] / 0.05).astype(int) - 1, -1, len(grid) - 1); idd = np.clip(np.ceil(dd5[mm] / 0.05).astype(int) - 1, -1, len(grid) - 1)
    neither = np.where((iu >= 0) & (idd >= 0), C[np.maximum(iu, 0), np.maximum(idd, 0)], 0) / N
    geo_either[mm] = 1 - neither
fu = t_h & (~t_l | (Z.t_onh.fillna(9999) <= Z.t_onl.fillna(9999)).to_numpy()); fd = t_l & ~fu
OUT["S5_overnight"] = {"days_with_premarket_≥30min_%": pct(pm_ok), "pm_coverage_by_era_%": {e: pct(pm_ok[(Z.era == e).to_numpy()]) for e in ("2004-12", "2013-21", "2022-26")},
                       "open_inside_ON_range_%": pct(inside_on[pm_ok]),
                       "P_touch_ON_high_or_low_given_inside_%": pct((t_h | t_l)[inside_on]), "geometry_%": round(100 * float(np.nanmean(geo_either[inside_on])), 1),
                       "P_touch_ON_high_%": pct(t_h[inside_on]), "P_touch_ON_low_%": pct(t_l[inside_on]),
                       "P_touch_ON_low_given_high_first_%": pct(t_l[inside_on & fu]), "P_touch_ON_high_given_low_first_%": pct(t_h[inside_on & fd]),
                       "by_era_either": {e: {"actual_%": pct((t_h | t_l)[inside_on & (Z.era == e).to_numpy()]), "geometry_%": round(100 * float(np.nanmean(geo_either[inside_on & (Z.era == e).to_numpy()])), 1)}
                                         for e in ("2004-12", "2013-21", "2022-26") if (inside_on & (Z.era == e).to_numpy()).sum() >= 200}}
# ---------- S6 breakdowns of the main IB / gap stats ----------
S6 = {}
for nm, col in (("band", Z.band), ("atrq", Z.atrq.astype(str)), ("market_day", np.where(Z.mkt_up, "market up", "market down"))):
    S6[nm] = {}
    for k in sorted(pd.unique(col)):
        m = (np.asarray(col) == k)
        S6[nm][str(k)] = {"n": int(m.sum()), "IB_high_%": pct(brk_u[m]), "IB_high_geo_%": round(100 * float(np.nanmean(gu[m])), 1), "IB_low_%": pct(brk_d[m]),
                          "IB_low_geo_%": round(100 * float(np.nanmean(gd[m])), 1), "range_ATR_median": round(float(rng[m].median()), 2)}
OUT["S6_breakdowns"] = S6
json.dump(OUT, open(f"{H}/RESULT.json", "w"), indent=1, ensure_ascii=False, default=str)
Z[["series", "d", "era", "atrq", "band", "op", "hi", "lo", "cl", "A", "pdc", "m_hi", "m_lo"]].to_parquet(f"{H}/data/clean_days.parquet", index=False)
print(json.dumps(OUT, indent=1, ensure_ascii=False, default=str)); log("done")
