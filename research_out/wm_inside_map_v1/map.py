"""WM_INSIDE_MAP_V1 — descriptive map, no verdict (user 2026-12-14 "ki, daiwye", from the PLTR 2026-07-31 case: week Z10 + month T9 = both
INSIDE candles, quiet daily base at a low, then +29.5 % on the report).
Question: when the last COMPLETED calendar week and the last COMPLETED calendar month are both inside candles (body inside the previous body =
codes T9 / T10 / Z9 / Z10), does (1) the chance of a big move in the next 20 bars rise — up, down, both? (2) does it add to the 🔭 4-axis
ladder? (3) does the trade (next open, Book exit) change?
Causal: a week / month counts from its last market day (known from the calendar) until the next one completes. Universe, big-move label,
axes, seam guard = big_move_anatomy_v1/odds_table.py (Book21 2004-01-02 … 2026-10-28, ok rows, >= 260 bars back, 20 ahead).
Big up = max(high t+1..t+20) >= 1.25 x close and >= close + 6 ATR · big down = min(low t+1..t+20) <= 0.75 x close and <= close - 6 ATR.
Lift = actual rate / the rate of all base rows of the same era x ATR quintile (ATR-mix expectation).
Stated BEFORE the run (descriptive reading, not a verdict): "5th-axis candidate" if the up-lift inside (era x ATR quintile x 🔭 count) is
>= 1.15 in all three eras; "trade candidate" (-> a sealed plan) if M(both) - M(none) >= +0.19 with a day-bootstrap CI above 0 and the same
sign in all three eras; otherwise "odds only / nothing".
usage (repo root): taskpolicy -t2 -l2 nice -n 10 backend/.venv/bin/python research_out/wm_inside_map_v1/map.py"""
import os, sys, json, time
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H); ROOT = os.path.dirname(RO)
sys.path.insert(0, f"{RO}/protocol_v2")
import numpy as np, pandas as pd  # noqa: E401
import logging; logging.disable(logging.WARNING)  # noqa: E401,E702
from book2 import Book21  # noqa: E402

t0_ = time.time(); log = lambda *a: print(f"[{time.time() - t0_:5.0f}s]", *a, flush=True)
L = json.load(open(f"{RO}/big_move_anatomy_v1/LADDER.json")); CUT = L["cuts"]
bk = Book21(first="2004-01-02", last="2026-10-28"); B = bk.B; n = bk.n; M2 = bk.market_excess(); A2 = bk.A2; R2 = bk.R2
o, c, h, lo_ = bk.o, bk.c, bk.h, bk.l; tk = bk.tk; D = bk.D
atr = B.atr_14.to_numpy(float); vol = B.volume.to_numpy(float); av20 = B.avg_vol_20d.to_numpy(float)
idx = np.arange(n); ends = bk.ends_of; sof = np.repeat(bk.starts, np.diff(np.r_[bk.starts, n]))
roll = lambda x, w, fn: getattr(pd.Series(x).rolling(w, min_periods=w), fn)().to_numpy()
fmax20 = np.r_[pd.Series(h[::-1]).rolling(20, min_periods=20).max().to_numpy()[::-1][1:], np.nan]
fmin20 = np.r_[pd.Series(lo_[::-1]).rolling(20, min_periods=20).min().to_numpy()[::-1][1:], np.nan]
S = pd.read_csv(f"{RO}/stitched_seam_audit/seams.csv")
bad = np.zeros(n, bool); bad[S.row[S.cls.isin(["SPLIT_RECORDED", "STITCH", "BASIS_PROBABLE"])].to_numpy()] = True
bad[S.bad_row[(S.cls == "BADPRINT") & (S.bad_row >= 0)].to_numpy()] = True
cb = np.r_[0, np.cumsum(bad)]; badw = (cb[np.minimum(idx + 22, ends)] - cb[np.maximum(idx - 60, sof)]) > 0
base = bk.ok & (idx + 20 < ends) & (idx - 260 >= sof) & ~badw
with np.errstate(invalid="ignore", divide="ignore"):
    up = (fmax20 >= c * 1.25) & (fmax20 - c >= 6 * atr)
    dn = (fmin20 <= c * 0.75) & (c - fmin20 >= 6 * atr)
    a1 = np.r_[np.full(20, np.nan), atr[20:] / atr[:-20]] <= CUT["atr_chg20"]
    a2 = roll(vol, 10, "max") / np.r_[np.full(10, np.nan), av20[:-10]] <= CUT["volmax10_x"]
    a4 = (c / roll(h, 250, "max") - 1) * 100 <= CUT["off_52w_high_%"]
    low11 = c <= roll(c, 11, "min") + 1e-12
ET = pd.read_parquet(f"{RO}/earn_stage0_v1/data/earn_timing.parquet", columns=["ticker_asof_event", "reaction_session", "timing_class"]).dropna(subset=["reaction_session"])
ET = ET[ET.timing_class.isin(["HIGH", "MEDIUM"])]
er = bk.rows_of("sym", ET.ticker_asof_event.to_numpy(), ET.reaction_session.astype(str).str[:10].to_numpy()); er = np.unique(er[er >= 0])
e_ = np.zeros(n, bool); e_[er] = True; ce = np.r_[0, np.cumsum(e_)]
a3 = (ce[idx + 1] - ce[np.maximum(idx - 9, 0)]) == 0
earn_next3 = (ce[np.minimum(idx + 4, n)] - ce[np.minimum(idx + 1, n)]) > 0          # a report reaction in t+1..t+3 (the date is scheduled, knowable)
cnt = a1.astype(int) + a2 + a3 + a4
q = np.searchsorted(bk.qs, bk.atrp)

dcode, days = pd.factorize(pd.Series(D), sort=True); dts = pd.to_datetime(pd.Series(days).astype(str))
year_d = dts.dt.year.to_numpy(); iso = dts.dt.isocalendar(); wk_d = (iso.year.to_numpy().astype(np.int64) * 100 + iso.week.to_numpy()); mo_d = year_d.astype(np.int64) * 100 + dts.dt.month.to_numpy()
year = year_d[dcode]; era = np.where(year <= 2012, 0, np.where(year <= 2021, 1, 2)); ERA = ["2004-12", "2013-21", "2022-26"]
new_tk = np.r_[True, tk[1:] != tk[:-1]]


def period_state(key_d):
    """inside flag / colour / age of the last COMPLETED calendar period, per row (causal)."""
    end_day = np.r_[key_d[1:] != key_d[:-1], False]                       # the market's last day of the period (calendar-known)
    kr = key_d[dcode]
    newg = new_tk | np.r_[True, kr[1:] != kr[:-1]]; gid = np.cumsum(newg) - 1; first = np.flatnonzero(newg); last = np.r_[first[1:] - 1, n - 1]
    O, C = o[first], c[last]; top, bot = np.maximum(O, C), np.minimum(O, C); same = np.r_[False, tk[first[1:]] == tk[first[:-1]]]
    ins = same & np.r_[False, (top[1:] <= top[:-1]) & (bot[1:] >= bot[:-1])]
    green = C > O
    now = (idx == last[gid]) & end_day[dcode]                              # this row completes its own period
    pg = np.maximum(gid - 1, 0); prev_ok = (gid >= 1) & (tk[first[pg]] == tk)
    inside = np.where(now, ins[gid], prev_ok & ins[pg])
    grn = np.where(now, green[gid], green[pg])
    age = np.where(now, 0, np.where(prev_ok, idx - last[pg], -1))
    return inside, grn, age


Wi, Wg, Wage = period_state(wk_d); Mi, Mg, Mage = period_state(mo_d)
log("rows", n, "base", int(base.sum()), "| W inside %", round(100 * float(Wi[base].mean()), 1), "M inside %", round(100 * float(Mi[base].mean()), 1), "both %", round(100 * float((Wi & Mi)[base].mean()), 2))

okm = base & np.isfinite(M2) & np.isfinite(A2)
rng = np.random.default_rng(20261214); ND = len(days)


def expect(lab, strata):
    """rate of `lab` over base rows per stratum -> per-row expectation."""
    s = pd.Series(lab[base].astype(float)).groupby(strata[base]).mean()
    return s.reindex(strata).to_numpy()


s_eq = era * 5 + q; s_eqc = (era * 5 + q) * 5 + cnt
EXP = {"up": expect(up, s_eq), "dn": expect(dn, s_eq), "up_c": expect(up, s_eqc), "dn_c": expect(dn, s_eqc)}


def lift(mask, lab, exp, boot=True):
    m = mask & base
    if m.sum() < 200: return {"n": int(m.sum())}
    a = lab[m].astype(float); e = exp[m]; dd = dcode[m]
    r = {"n": int(m.sum()), "days": int(len(np.unique(dd))), "tickers": int(len(np.unique(tk[m]))), "P_%": round(100 * float(a.mean()), 3), "exp_%": round(100 * float(e.mean()), 3),
         "lift": round(float(a.mean() / e.mean()), 3)}
    if boot:
        sa = np.bincount(dd, weights=a, minlength=ND); se = np.bincount(dd, weights=e, minlength=ND); kk = np.flatnonzero(se > 0); sa, se = sa[kk], se[kk]; bs = []
        for _ in range(1000):
            k = rng.integers(0, len(sa), len(sa)); bs.append(sa[k].sum() / se[k].sum())
        r["lift_CI95"] = [round(float(np.percentile(bs, 2.5)), 3), round(float(np.percentile(bs, 97.5)), 3)]
    r["lift_by_era"] = {ERA[i]: (round(float(a[era[m] == i].mean() / e[era[m] == i].mean()), 3) if (era[m] == i).sum() >= 200 else None) for i in range(3)}
    return r


def trade(mask, v=M2):
    m = mask & okm
    if m.sum() < 200: return {"n": int(m.sum())}
    x = v[m]; dd = dcode[m]; sums = np.bincount(dd, weights=x, minlength=ND); cn = np.bincount(dd, minlength=ND); kk = cn > 0; sums, cn = sums[kk], cn[kk]; bs = []
    for _ in range(1000):
        k = rng.integers(0, len(sums), len(sums)); bs.append(sums[k].sum() / cn[k].sum())
    yy = pd.Series(x).groupby(year[m]).mean()
    return {"n": int(m.sum()), "days": int(len(sums)), "mean": round(float(x.mean()), 3), "median": round(float(np.median(x)), 3), "CI95": [round(float(np.percentile(bs, 2.5)), 3), round(float(np.percentile(bs, 97.5)), 3)],
            "equal_per_day": round(float((sums / cn).mean()), 3), "by_era": {ERA[i]: (round(float(x[era[m] == i].mean()), 3) if (era[m] == i).any() else None) for i in range(3)},
            "years_positive": f"{int((yy > 0).sum())}/{len(yy)}", "win_%": round(100 * float((R2[m] > 0).mean()), 1)}


def tdiff(a, b, v=M2):
    ma, mb = a & okm, b & okm
    sa = np.bincount(dcode[ma], weights=v[ma], minlength=ND); na = np.bincount(dcode[ma], minlength=ND); sb = np.bincount(dcode[mb], weights=v[mb], minlength=ND); nb = np.bincount(dcode[mb], minlength=ND)
    kk = np.flatnonzero((na + nb) > 0); sa, na, sb, nb = sa[kk], na[kk], sb[kk], nb[kk]; bs = []
    for _ in range(1000):
        k = rng.integers(0, len(sa), len(sa))
        if na[k].sum() and nb[k].sum(): bs.append(sa[k].sum() / na[k].sum() - sb[k].sum() / nb[k].sum())
    ya = pd.Series(v[ma]).groupby(year[ma]).mean(); yb = pd.Series(v[mb]).groupby(year[mb]).mean(); dy = (ya - yb).dropna()
    return {"diff": round(float(v[ma].mean() - v[mb].mean()), 3), "CI95": [round(float(np.percentile(bs, 2.5)), 3), round(float(np.percentile(bs, 97.5)), 3)],
            "by_era": {ERA[i]: round(float(v[ma & (era == i)].mean() - v[mb & (era == i)].mean()), 3) for i in range(3)}, "years_positive": f"{int((dy > 0).sum())}/{len(dy)}"}


def cell(mask, boot=True):
    return {"up": lift(mask, up, EXP["up"], boot), "down": lift(mask, dn, EXP["dn"], boot), "trade_M": trade(mask), "trade_A2": trade(mask, A2)}


both = Wi & Mi; none = ~Wi & ~Mi
OUT = {"definition": "inside = body of the last completed calendar week / month inside the previous body (T9 / T10 / Z9 / Z10)",
       "base_rows": int(base.sum()), "base_rates_%": {"up": round(100 * float(up[base].mean()), 3), "down": round(100 * float(dn[base].mean()), 3)},
       "share_%": {"W inside": round(100 * float(Wi[base].mean()), 2), "M inside": round(100 * float(Mi[base].mean()), 2), "both": round(100 * float(both[base].mean()), 2)},
       "states": {"none": cell(none), "W only": cell(Wi & ~Mi), "M only": cell(~Wi & Mi), "both": cell(both)},
       "trade_both_minus_none": {"M": tdiff(both, none), "A2": tdiff(both, none, A2)}}
log("states done")
# does it add to the 🔭 ladder? expectation now includes the axis count
OUT["within_ladder"] = {"both_up": lift(both, up, EXP["up_c"]), "both_down": lift(both, dn, EXP["dn_c"]),
                        "by_count_up": {str(k): lift(both & (cnt == k), up, EXP["up_c"], False) for k in range(5)},
                        "by_count_down": {str(k): lift(both & (cnt == k), dn, EXP["dn_c"], False) for k in range(5)}}
OUT["freshness"] = {"both, week just closed (age 0)": cell(both & (Wage == 0), False), "both, 1-4 days after": cell(both & (Wage >= 1), False),
                    "both, month just closed (0-5 d)": cell(both & (Mage >= 0) & (Mage <= 5), False), "both, month 6+ d old": cell(both & (Mage >= 6), False)}
OUT["colour"] = {f"W {'green' if wg else 'red'} / M {'green' if mg else 'red'}": cell(both & (Wg == wg) & (Mg == mg), False) for wg in (True, False) for mg in (True, False)}
pl = both & a4 & a2
OUT["pltr_like"] = {"both ∧ ≥40 % off high ∧ quiet volume": cell(pl), "… ∧ 11-bar closing low": cell(pl & low11),
                    "same without W/M inside (≥40 % off ∧ quiet volume)": cell(~both & a4 & a2, False),
                    "both ∧ 🔭 ≥ 3": cell(both & (cnt >= 3)), "🔭 ≥ 3 without both": cell(~both & (cnt >= 3), False)}
OUT["earnings_next_3_sessions"] = {"both ∧ report": cell(both & earn_next3), "report without both": cell(~both & earn_next3, False),
                                   "both ∧ 🔭≥3 ∧ report": cell(both & (cnt >= 3) & earn_next3, False), "🔭≥3 ∧ report without both": cell(~both & (cnt >= 3) & earn_next3, False)}
json.dump(OUT, open(f"{H}/RESULT.json", "w"), indent=1, ensure_ascii=False, default=float)
print(json.dumps(OUT, indent=1, ensure_ascii=False, default=float)); log("done")
