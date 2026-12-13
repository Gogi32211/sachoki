"""STITCHED_SEAM_AUDIT (2026-12-13) — read-only audit of PERSISTENT level shifts in the 20-year stitched 1D frame that Book21 measures on
(/Volumes/QUANT_RESEARCH/source_data/hist_1d/bars_hist_2026_stitched.parquet). Book21's bad-print guard (hbook.py) only catches a
single bar that disagrees with BOTH the previous close and its own close; a jump where open and close move together and STAY
(an unadjusted split, a merger share exchange, a symbol taken over by another company) passes it.
Found while profiling the best breakouts: HTZ 2016-07-01 (+296 %, 1:5 reverse split + Herc spin-off), CZR~1 2020-07-21 (+210 %, old
Caesars → Eldorado), PLD 2011-06-03 (+124 %, ProLogis/AMB exchange).

1. Level-shift bars: same chain, |ln(c/pc)| ≥ ln 1.5 AND |ln(o/pc)| ≥ ln 1.4 (the open is already on the new level). T2 = ≥ 2× / ≤ 0.5×.
2. Classes (first that applies):
   SPLIT_RECORDED   a split in the Massive record (splits_all.parquet, raw symbol) within −5 … +5 calendar days with c/pc ≈ k = from/to
                    (|ln r − ln k| < 0.35·|ln k|, or r within ±25 % of k)
   STITCH           series or raw symbol changes at the jump bar, or > 90 calendar days since the previous bar
   BASIS_PROBABLE   dollar volume does NOT spike: jump-day $vol ≤ 2.0 × the median $vol of the 10 bars before, and the 10-bar median
                    $vol after is within ⅓ … 3 × before — an unrecorded split / merger exchange / spin-off (share count changed, money did not)
   REAL             everything else = a news move (dollar volume spikes); `reverted` = back within 25 % of the old close in 20 bars
3. Exposure: Book21 ok rows (and liquid-500 rows) whose outcome window holds a non-REAL seam at bar t+2 … t+61 (entry is the t+1 open,
   so a seam at t+1 is already in the entry price) — counts by year, and the unconditional M2 / A2 mean with vs without them.
4. Proposals only (nothing applied): guard = treat non-REAL seams like bad prints (exclude windows t … t+61); repair CSV = rebase
   factor per seam (pre-seam prices × factor, volume ÷ factor).
usage (repo root): taskpolicy -t2 -l2 nice -n 10 backend/.venv/bin/python research_out/stitched_seam_audit/audit.py"""
import os, sys, json, time
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H)
sys.path.insert(0, f"{RO}/protocol_v2")
import numpy as np, pandas as pd  # noqa: E401
import logging; logging.disable(logging.WARNING)  # noqa: E401,E702
from book2 import Book21  # noqa: E402

t0 = time.time(); log = lambda *a: print(f"[{time.time() - t0:5.0f}s]", *a, flush=True)
SPLITS = "/Volumes/QUANT_RESEARCH/source_data/massive/splits/splits_all.parquet"
bk = Book21(first="2004-01-02", last="2026-10-28"); B = bk.B; n = bk.n
M2 = bk.market_excess(); A2 = bk.A2
o, c, h, l = bk.o, bk.c, bk.h, bk.l; vol = B.volume.to_numpy(float); av20 = B.avg_vol_20d.to_numpy(float)
tk = bk.tk; D = bk.D; ser = B.series.to_numpy(); sym = B.sym.to_numpy(); ends = bk.ends_of; starts_of = np.repeat(bk.starts, np.diff(np.r_[bk.starts, n]))
log("frame rows", n, "ok", int(bk.ok.sum()))

# 1) level-shift bars
same = np.r_[False, tk[1:] == tk[:-1]]
pc = np.r_[np.nan, c[:-1]]; pc[~same] = np.nan
with np.errstate(divide="ignore", invalid="ignore"):
    lr = np.log(c / pc); lo_ = np.log(o / pc)
cand = same & np.isfinite(lr) & np.isfinite(lo_) & (np.abs(lr) >= np.log(1.5)) & (np.abs(lo_) >= np.log(1.4))
J = np.flatnonzero(cand)
log("level-shift bars (1.5x)", len(J), "of which 2x", int((np.abs(lr[J]) >= np.log(2)).sum()))
dv = c * vol


def med(a, lo, hi):
    a = a[lo:hi]; a = a[np.isfinite(a) & (a > 0)]
    return float(np.median(a)) if len(a) else np.nan


rows = []
Dd = pd.to_datetime(pd.Series(D)).to_numpy()
for j in J:
    s0, e0 = starts_of[j], ends[j]
    dvb = med(dv, max(s0, j - 10), j); dva = med(dv, j + 1, min(e0, j + 11))
    vb = med(vol, max(s0, j - 10), j); va = med(vol, j + 1, min(e0, j + 11))
    k20 = c[j + 1:min(e0, j + 21)]
    rev = bool(len(k20) and np.any(np.abs(np.log(k20 / pc[j])) < np.log(1.25)))
    gap_days = int((Dd[j] - Dd[j - 1]) / np.timedelta64(1, "D"))
    rgb = med((h - l) / c, max(s0, j - 10), j); rng_x = ((h[j] - l[j]) / c[j]) / rgb if rgb else np.nan
    # one-day bad print: the PREVIOUS bar was the outlier and this bar is back at the level before it (j−2), on normal volume at j−1
    bad_prev = bool(j - 2 >= s0 and abs(np.log(c[j] / c[j - 2])) < np.log(1.25) and abs(np.log(c[j - 1] / c[j - 2])) >= np.log(1.5)
                    and vol[j - 1] <= 3 * (med(vol, max(s0, j - 11), j - 1) or np.inf))
    # one-day bad bar: THIS bar is the outlier (open and close) and the next bar is back at the previous close, on normal volume
    bad_self = bool(j + 1 < e0 and abs(np.log(c[j + 1] / pc[j])) < np.log(1.25) and abs(np.log(o[j + 1] / pc[j])) < np.log(1.25)
                    and vol[j] <= 3 * (vb or np.inf))
    rows.append((j, tk[j], ser[j - 1], ser[j], sym[j - 1], sym[j], str(D[j - 1])[:10], str(D[j])[:10], gap_days, pc[j], o[j], c[j],
                 float(np.exp(lr[j])), dv[j] / dvb if dvb else np.nan, dva / dvb if dvb else np.nan, va / vb if vb else np.nan, rev,
                 bool(c[j - 1] >= 8 and c[j - 1] * av20[j - 1] >= 3e6) or bool(c[j] >= 8 and c[j] * av20[j] >= 3e6), rng_x, bad_prev, bad_self))
S = pd.DataFrame(rows, columns=["row", "ticker", "series_prev", "series", "sym_prev", "sym", "d_prev", "d", "gap_days", "prev_close", "open",
                                "close", "ratio", "dv_jump_x", "dv_after_x", "vol_after_x", "reverted20", "liquid",
                                "range_x", "bad_prev", "bad_self"])

# split record (raw symbol, ±5 calendar days)
SP = pd.read_parquet(SPLITS)
SP = SP[(SP.split_from > 0) & (SP.split_to > 0)].copy()
SP["k"] = SP.split_from / SP.split_to; SP["ed"] = pd.to_datetime(SP.execution_date)
SP = SP[np.abs(np.log(SP.k)) >= np.log(1.2)]
bysym = {s: g for s, g in SP.groupby("ticker")}
rec_k, rec_d = [], []
for _, r in S.iterrows():
    best = (np.nan, "")
    for s in {r.sym, r.sym_prev}:
        g = bysym.get(s)
        if g is None:
            continue
        dd = pd.Timestamp(r.d)
        m = g[(g.ed >= dd - pd.Timedelta(days=5)) & (g.ed <= dd + pd.Timedelta(days=5))]
        for _, x in m.iterrows():
            lk, lrr = np.log(x.k), np.log(r.ratio)
            if abs(lrr - lk) < 0.35 * abs(lk) or abs(r.ratio / x.k - 1) <= 0.25:
                best = (float(x.k), str(x.ed.date())); break
    rec_k.append(best[0]); rec_d.append(best[1])
S["rec_k"] = rec_k; S["rec_date"] = rec_d
cls = np.full(len(S), "REAL", dtype=object)
stitch = (S.series != S.series_prev) | (S.sym != S.sym_prev) | (S.gap_days > 90)
# DOWN jumps: money flat AND the day's % range normal (a real crash halves the price on 2-4x volume, so $vol alone looks flat — the
# 2020-03-09 oil crash needed the range test). UP jumps: real news multiplies $vol ≥ 5x (median REAL up-jump 389x), so $vol ≤ 3x and no
# revert within 20 bars is enough; the range test is skipped because the acquirer in a merger seam is often more volatile (CZR~1 2020,
# PLD 2011 — the two known cases — failed it). Rule set after looking at the known cases: it is a CLASSIFIER, not a measured claim.
dvx_ok = (S.dv_after_x >= 1 / 3) & (S.dv_after_x <= 3)
basis = ((S.ratio < 1) & (S.dv_jump_x <= 2.0) & dvx_ok & (S.range_x <= 2.0)) | ((S.ratio > 1) & (S.dv_jump_x <= 3.0) & dvx_ok & ~S.reverted20)
cls[basis.to_numpy()] = "BASIS_PROBABLE"
cls[stitch.to_numpy()] = "STITCH"
cls[(S.bad_prev | S.bad_self).to_numpy()] = "BADPRINT"
cls[np.isfinite(S.rec_k).to_numpy()] = "SPLIT_RECORDED"
S["cls"] = cls
S["t2"] = np.abs(np.log(S.ratio)) >= np.log(2)
S["year"] = S.d.str[:4].astype(int)
S["repair_factor"] = np.where(S.cls == "SPLIT_RECORDED", S.rec_k, np.where(S.cls.isin(["BASIS_PROBABLE", "STITCH"]), S.open / S.prev_close, np.nan))
S["bad_row"] = np.where(S.cls == "BADPRINT", np.where(S.bad_self, S.row, S.row - 1), -1)   # the bar whose price is wrong
S.to_csv(f"{H}/seams.csv", index=False)
log("classes", S.cls.value_counts().to_dict())

# 3) exposure of Book21 rows
LEVEL = ["SPLIT_RECORDED", "STITCH", "BASIS_PROBABLE"]
seam_bar = np.zeros(n, bool); seam_bar[S.row[S.cls.isin(LEVEL)].to_numpy()] = True
bad_bar = np.zeros(n, bool); bad_bar[S.bad_row[S.bad_row >= 0].to_numpy()] = True
cs = np.r_[0, np.cumsum(seam_bar)]; cb = np.r_[0, np.cumsum(bad_bar)]
idx = np.arange(n)
lo_w = np.minimum(idx + 2, ends); hi_w = np.minimum(idx + 62, ends)
cont_lvl = (cs[hi_w] - cs[lo_w]) > 0                           # a level seam at t+2 … t+61 (inside the trade window)
cont_bad = (cb[hi_w] - cb[np.minimum(idx, ends)]) > 0          # a bad print at t … t+61 (same window as the existing guard)
cont = cont_lvl | cont_bad
lo_ref = np.fmin(pc, c); hi_ref = np.fmax(pc, c)
with np.errstate(invalid="ignore"):
    old_bad = same & ((o < 0.5 * lo_ref) | (o > 2 * hi_ref) | (l < 0.5 * lo_ref) | (h > 2 * hi_ref))   # the existing hbook guard
OUT_extra = {"bad_print_bars": int(bad_bar.sum()), "bad_print_bars_caught_by_existing_guard": int((bad_bar & old_bad).sum()),
             "existing_guard_bars": int(old_bad.sum())}
lo_f = np.maximum(idx - 60, starts_of)
feat = (cs[idx + 1] - cs[lo_f + 1]) > 0                       # a seam at t−59 … t (inside 60-bar feature look-backs)
dvr = c * av20
rk = pd.Series(np.where(bk.ok, dvr, np.nan)).groupby(D).rank(ascending=False, method="first").to_numpy()
L5 = bk.ok & (rk <= 500)
yr = pd.Series(D).astype(str).str[:4].astype(int).to_numpy()
OUT = {"frame_rows": int(n), "ok_rows": int(bk.ok.sum()), "liquid500_rows": int(L5.sum()),
       "level_shift_bars_1p5x": int(len(S)), "level_shift_bars_2x": int(S.t2.sum()),
       "classes_all": {k: int(v) for k, v in S.cls.value_counts().items()}, "classes_liquid": {k: int(v) for k, v in S[S.liquid].cls.value_counts().items()},
       "classes_2x": {k: int(v) for k, v in S[S.t2].cls.value_counts().items()}, **OUT_extra}
for nm, U in (("ok", bk.ok), ("liquid500", L5)):
    m = U & np.isfinite(M2); mc = m & cont
    OUT[f"exposure_{nm}"] = {
        "rows": int(m.sum()), "rows_seam_in_trade_window": int(mc.sum()), "share_%": round(100 * mc.mean() / max(m.mean(), 1e-12), 4),
        "rows_seam_in_feature_lookback": int((m & feat).sum()),
        "rows_level_seam": int((m & cont_lvl).sum()), "rows_bad_print": int((m & cont_bad).sum()), "rows_bad_print_ON_signal_bar": int((m & bad_bar).sum()),
        "M2_mean_all": round(float(M2[m].mean()), 4), "M2_mean_clean": round(float(M2[m & ~cont].mean()), 4),
        "M2_mean_contaminated": round(float(M2[mc].mean()), 2) if mc.any() else None,
        "M2_median_contaminated": round(float(np.median(M2[mc])), 2) if mc.any() else None,
        "A2_mean_all": round(float(np.nanmean(A2[m])), 4), "A2_mean_clean": round(float(np.nanmean(A2[m & ~cont])), 4),
        "by_year": {int(y): int((mc & (yr == y)).sum()) for y in range(2004, 2027) if (mc & (yr == y)).any()}}
    # contaminated rows by the direction of the seam they hold
    up_bar = np.zeros(n, bool); up_bar[S.row[S.cls.isin(LEVEL) & (S.ratio > 1)].to_numpy()] = True
    cu = np.r_[0, np.cumsum(up_bar)]; cont_up = (cu[hi_w] - cu[lo_w]) > 0
    for lab, mm in (("level_up_seam", mc & cont_lvl & cont_up), ("level_down_seam", mc & cont_lvl & ~cont_up), ("bad_print", mc & cont_bad & ~cont_lvl)):
        OUT[f"exposure_{nm}"][f"M2_mean_{lab}"] = round(float(M2[mm].mean()), 2) if mm.any() else None
        OUT[f"exposure_{nm}"][f"M2_median_{lab}"] = round(float(np.median(M2[mm])), 2) if mm.any() else None
        OUT[f"exposure_{nm}"][f"n_{lab}"] = int(mm.sum())
# the biggest liquid non-REAL seams, for reading
OUT["bad_print_dates_top"] = {k: int(v) for k, v in S[S.cls == "BADPRINT"].d.value_counts().head(15).items()}
OUT["level_seam_dates_top"] = {k: int(v) for k, v in S[S.cls.isin(LEVEL)].d.value_counts().head(15).items()}
OUT["top_liquid_seams"] = S[S.cls.isin(LEVEL) & S.liquid].assign(a=lambda x: np.abs(np.log(x.ratio))).sort_values("a", ascending=False).head(40)[
    ["ticker", "sym", "d", "ratio", "cls", "rec_k", "dv_jump_x", "dv_after_x", "vol_after_x", "range_x"]].round(3).astype(str).to_dict("records")
OUT["examples_REAL_liquid_2x"] = S[(S.cls == "REAL") & S.liquid & S.t2].head(25)[["ticker", "d", "ratio", "dv_jump_x", "reverted20"]].round(2).astype(str).to_dict("records")
# repair proposal (not applied)
S[S.cls != "REAL"][["ticker", "series", "sym", "d", "cls", "ratio", "rec_k", "repair_factor", "bad_row", "liquid"]].to_csv(f"{H}/repair_proposal.csv", index=False)
json.dump(OUT, open(f"{H}/RESULT.json", "w"), indent=1, ensure_ascii=False, default=str)
print(json.dumps(OUT, indent=1, ensure_ascii=False, default=str))
log("done")
