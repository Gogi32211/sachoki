"""BIG_MOVE_ANATOMY_V1 step 5 — the "whole picture" ladder (post-hoc: the axes were chosen AFTER reading the pass-2 map).
Five axes, OR inside an axis, COUNT across axes (feedback-whole-picture-method), cuts taken from the look-alikes:
  A1 calming volatility   ATR14 / ATR14 20 bars ago ≤ look-alike 30th pct
  A2 quiet volume         max daily volume of the 10 bars ≤ look-alike 40th pct (× the 20-day average before the window)
  A3 no loud event        none of: earnings reaction (📈E1 ER), VB2 / M4·σ3 / M5·σ3-5 / M6·σ6 volume regimes, selling climax (SC),
                          G3-V gap-range-volume, 🏛 TR BC  — in the 10 bars
  A4 deep below the high  close / 52-week high ≤ look-alike 30th pct
  A5 accumulation range   wyc_phase ACC_TR / ACC-exit BO_LATE / 🏛 TR "B ~↓L" in the 10 bars
Part A (anchors = big-move starts vs matched look-alikes, hindsight anchor): share per count, lift, P(big) with the pool prior.
Part B (REAL TIME, no anchor): every Book21 ok day, outcome = "a big move starts within 20 bars" (the same +25 % & 6 ATR rule from
that day's close) — axes A1, A2, A4 + "no earnings in 10 bars" (marks are not mapped for all 14 M rows here) → P(big) per count.
usage (repo root): taskpolicy -t2 -l2 nice -n 10 backend/.venv/bin/python research_out/big_move_anatomy_v1/ladder.py"""
import os, sys, json
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H)
sys.path.insert(0, f"{RO}/protocol_v2")
import numpy as np, pandas as pd  # noqa: E401
import logging; logging.disable(logging.WARNING)  # noqa: E401,E702

R0 = json.load(open(f"{H}/RESULT.json")); p0 = R0["prior_P_big_%"] / 100
F = pd.read_parquet(f"{H}/data/features.parquet"); M = pd.read_parquet(f"{H}/data/marks_pre10_strong.parquet")
isE = F.isE.to_numpy(); w = F.w.to_numpy(); era = F.era.to_numpy()
wq = lambda col, q: float(np.quantile(F.loc[~isE, col].dropna(), q))
CUT = {"atr_chg20": wq("atr_chg20", 0.3), "volmax10_x": wq("volmax10_x", 0.4), "off_52w_high_%": wq("off_52w_high_%", 0.3)}
LOUD = ["T|📈E1|ER", "T|VOL7|vol7_vb2", "v4:vol7_vb2", "T|VOL7|vol7_label=M4·σ3", "T|VOL7|vol7_label=M5·σ3", "T|VOL7|vol7_label=M5·σ4",
        "T|VOL7|vol7_label=M5·σ5", "T|VOL7|vol7_label=M6·σ6", "sig_sc", "v4:sc", "bar_gap_range:G3-V", "T|🏛 TR|BC", "T|🏛 TR|BC…"]
ACC = ["wyc_phase:ACC_TR", "PHYS:W:ACC-TR", "T|ACC-exit|BO_LATE", "T|🏛 TR|B ~↓L"]
ax = pd.DataFrame({
    "A1_calm_vol": F.atr_chg20.to_numpy() <= CUT["atr_chg20"],
    "A2_quiet_volume": F.volmax10_x.to_numpy() <= CUT["volmax10_x"],
    "A3_no_loud_event": ~M[[m for m in LOUD if m in M]].any(axis=1).to_numpy() & ~F.earn_pre10.to_numpy(),
    "A4_deep_below_high": F["off_52w_high_%"].to_numpy() <= CUT["off_52w_high_%"],
    "A5_accumulation": M[[m for m in ACC if m in M]].any(axis=1).to_numpy(),
})
cnt = ax.sum(axis=1).to_numpy()


def rows_for(mask_count):
    out = {}
    for k in sorted(np.unique(mask_count)):
        m = mask_count == k
        se = w[m & isE].sum() / w[isE].sum(); sc = w[m & ~isE].sum() / w[~isE].sum()
        lift = se / sc if sc > 0 else np.nan
        prec = se * p0 / (se * p0 + sc * (1 - p0))
        r = {"share_big_%": round(100 * se, 2), "share_lookalike_%": round(100 * sc, 2), "lift": round(lift, 2), "P_big_%": round(100 * prec, 2)}
        for e in ("2004-12", "2013-21", "2022-26"):
            me = era == e
            se_ = w[m & isE & me].sum() / w[isE & me].sum(); sc_ = w[m & ~isE & me].sum() / w[~isE & me].sum()
            r[f"lift_{e}"] = round(se_ / sc_, 2) if sc_ > 0 else None
        out[int(k)] = r
    return out


OUT = {"cuts": CUT, "prior_P_big_%": round(100 * p0, 3),
       "axes_alone": {a: {"share_big_%": round(100 * w[ax[a] & isE].sum() / w[isE].sum(), 1), "share_lookalike_%": round(100 * w[ax[a] & ~isE].sum() / w[~isE].sum(), 1),
                          "lift": round((w[ax[a] & isE].sum() / w[isE].sum()) / (w[ax[a] & ~isE].sum() / w[~isE].sum()), 2)} for a in ax},
       "axes_corr_lookalikes": ax[~isE].astype(float).corr().round(2).to_dict(),
       "A_ladder_anchor": rows_for(cnt)}
print(json.dumps({k: v for k, v in OUT.items() if k != "axes_corr_lookalikes"}, indent=1, ensure_ascii=False))

# ---------- Part B: real time, every ok day ----------
from book2 import Book21  # noqa: E402
bk = Book21(first="2004-01-02", last="2026-10-28"); B = bk.B; n = bk.n
c, h, l = bk.c, bk.h, bk.l; atr = B.atr_14.to_numpy(float); vol = B.volume.to_numpy(float); av20 = B.avg_vol_20d.to_numpy(float)
idx = np.arange(n); ends = bk.ends_of; starts_of = np.repeat(bk.starts, np.diff(np.r_[bk.starts, n]))
roll = lambda x, w_, fn: getattr(pd.Series(x).rolling(w_, min_periods=w_), fn)().to_numpy()
fmax20 = np.r_[pd.Series(h[::-1]).rolling(20, min_periods=20).max().to_numpy()[::-1][1:], np.nan]
hmax250 = roll(h, 250, "max"); vmax10 = roll(vol, 10, "max")
S = pd.read_csv(f"{RO}/stitched_seam_audit/seams.csv")
bad = np.zeros(n, bool); bad[S.row[S.cls.isin(["SPLIT_RECORDED", "STITCH", "BASIS_PROBABLE"])].to_numpy()] = True
bad[S.bad_row[(S.cls == "BADPRINT") & (S.bad_row >= 0)].to_numpy()] = True
cb = np.r_[0, np.cumsum(bad)]; badw = (cb[np.minimum(idx + 22, ends)] - cb[np.maximum(idx - 60, starts_of)]) > 0
base = bk.ok & (idx + 20 < ends) & (idx - 260 >= starts_of) & ~badw
with np.errstate(invalid="ignore", divide="ignore"):
    big = (fmax20 >= c * 1.25) & (fmax20 - c >= 6 * atr)
    a1 = np.r_[np.full(20, np.nan), atr[20:] / atr[:-20]] <= CUT["atr_chg20"]
    a2 = vmax10 / np.r_[np.full(10, np.nan), av20[:-10]] <= CUT["volmax10_x"]
    a4 = (c / hmax250 - 1) * 100 <= CUT["off_52w_high_%"]
ET = pd.read_parquet(f"{RO}/earn_stage0_v1/data/earn_timing.parquet", columns=["ticker_asof_event", "reaction_session", "timing_class"]).dropna(subset=["reaction_session"])
ET = ET[ET.timing_class.isin(["HIGH", "MEDIUM"])]
er = bk.rows_of("sym", ET.ticker_asof_event.to_numpy(), ET.reaction_session.astype(str).str[:10].to_numpy()); er = np.unique(er[er >= 0])
e_ = np.zeros(n, bool); e_[er] = True; ce = np.r_[0, np.cumsum(e_)]
a3 = (ce[idx + 1] - ce[np.maximum(idx - 9, 0)]) == 0
cntB = a1.astype(int) + a2 + a3 + a4
dcode, days = pd.factorize(B.d, sort=True); yr = pd.Series(days).astype(str).str[:4].astype(int).to_numpy()[dcode]
eraB = np.select([yr <= 2012, yr <= 2021], ["2004-12", "2013-21"], "2022-26")
m = base
OUT["B_realtime_base_P_big_%"] = round(100 * float(big[m].mean()), 2)
OUT["B_realtime_axes_alone"] = {nm: {"share_days_%": round(100 * float(x[m].mean()), 1), "P_big_%": round(100 * float(big[m & x].mean()), 2),
                                     "P_big_without_%": round(100 * float(big[m & ~x].mean()), 2)} for nm, x in (("A1_calm_vol", a1), ("A2_quiet_volume", a2), ("A3_no_earnings10", a3), ("A4_deep_below_high", a4))}
OUT["B_realtime_ladder"] = {int(k): {"share_days_%": round(100 * float((m & (cntB == k)).sum() / m.sum()), 1),
                                     "P_big_%": round(100 * float(big[m & (cntB == k)].mean()), 2),
                                     **{f"P_big_{e}_%": round(100 * float(big[m & (cntB == k) & (eraB == e)].mean()), 2) for e in ("2004-12", "2013-21", "2022-26")},
                                     **{f"base_{e}_%": round(100 * float(big[m & (eraB == e)].mean()), 2) for e in ("2004-12", "2013-21", "2022-26")}}
                            for k in range(5)}
band = bk.band
OUT["B_realtime_ladder_by_band"] = {b_: {int(k): round(100 * float(big[m & (cntB == k) & (band == bi)].mean()), 2) for k in range(5)}
                                    for bi, b_ in enumerate(["<$21", "$21-89", "≥$89"])}
# ATR control (feedback-atr-match-contrasts): a +25 % / 6-ATR move is easier for volatile names, and "deep below the high" names are volatile
atrq = np.searchsorted(bk.qs, bk.atrp)
OUT["B_realtime_ladder_by_atrq"] = {f"ATR q{q}": {int(k): round(100 * float(big[m & (cntB == k) & (atrq == q)].mean()), 2) for k in range(5)} for q in range(5)}
OUT["B_realtime_share_days_by_atrq"] = {f"ATR q{q}": {int(k): round(100 * float((m & (cntB == k) & (atrq == q)).sum() / max((m & (cntB == k)).sum(), 1)), 1) for k in range(5)} for q in range(5)}
pq_ = np.array([big[m & (atrq == q)].mean() for q in range(5)])
OUT["B_realtime_obs_vs_atr_expected"] = {}
for k in range(5):
    mk = m & (cntB == k); mix = np.array([(mk & (atrq == q)).sum() for q in range(5)]) / mk.sum()
    exp_ = float((mix * pq_).sum()); obs = float(big[mk].mean())
    OUT["B_realtime_obs_vs_atr_expected"][int(k)] = {"obs_%": round(100 * obs, 2), "expected_from_ATR_mix_%": round(100 * exp_, 2), "ratio": round(obs / exp_, 2)}
for nm, x in (("A1_calm_vol", a1), ("A2_quiet_volume", a2), ("A3_no_earnings10", a3), ("A4_deep_below_high", a4)):
    r = []
    for q in range(5):
        mq = m & (atrq == q); r.append(round(float(big[mq & x].mean() / big[mq & ~x].mean()), 2))
    OUT["B_realtime_axes_alone"][nm]["ratio_with_vs_without_by_atrq"] = r
json.dump(OUT, open(f"{H}/LADDER.json", "w"), indent=1, ensure_ascii=False, default=float)
print(json.dumps({k: v for k, v in OUT.items() if k.startswith("B_")}, indent=1, ensure_ascii=False))
