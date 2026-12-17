"""SPLIT_FILTER_AUDIT (descriptive, 2026-12-17): the liquid filter close ≥ $8 and the price bands (21 / 89) are applied to SPLIT-ADJUSTED
closes in Book21 / the lake. How much does the universe and A2 change if they use the AS-TRADED price (adj close × product of later splits)?
No study is re-sealed here; this only measures the size of the artefact."""
import sys, os, time, json, numpy as np, pandas as pd
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "protocol_v2"))
from book2 import Book21, trail_v2, S_
t0 = time.time(); log = lambda *a: print(f"[{time.time()-t0:6.0f}s]", *a, flush=True)
OUT = os.path.dirname(os.path.abspath(__file__))
bk = Book21(first="2004-01-02", last="2026-10-02")
n = bk.n; D = bk.D; sym = bk.B["sym"].to_numpy(); c = bk.c
log("frame", n, "ok", int(bk.ok.sum()))
# --- split factors: apply split (sym, date) to the chain that carried that sym near that date, only where the frame is ADJUSTED for it
S = pd.read_parquet("/Volumes/QUANT_RESEARCH/source_data/massive/splits/splits_all.parquet")
S = S[(S.split_from > 0) & (S.split_to > 0) & (S.split_from != S.split_to)].copy()
S["r"] = S.split_to / S.split_from                      # 1→4 forward split: r = 4 (old adjusted prices are /4 of traded)
pos = pd.Series(np.arange(n), index=pd.MultiIndex.from_arrays([sym, D])); pos = pos[~pos.index.duplicated()]
days = np.unique(D)
F = np.ones(n); stat = {"applied": 0, "unadjusted_in_frame": 0, "no_row": 0, "ambiguous": 0}
chk = []
for s, ed, r in zip(S.ticker, S.execution_date.astype(str), S.r):
    j = np.searchsorted(days, ed)                       # first session on/after the execution date
    if j >= len(days): continue
    i = pos.get((s, days[j]), None)
    if i is None:
        stat["no_row"] += 1; continue
    if i == 0 or bk.ends_of[i - 1] != bk.ends_of[i]:
        stat["no_row"] += 1; continue                   # split on a series' first bar: nothing before it
    jump = c[i] / c[i - 1]
    if abs(np.log(jump * r)) < abs(np.log(jump)) * 0.5 and abs(np.log(r)) > 0.2:
        stat["unadjusted_in_frame"] += 1; chk.append((s, ed, r, jump)); continue   # frame shows the raw jump: leave as is
    lo = i
    # every earlier row of the same series chain (same ends_of block) gets ×r
    start = np.searchsorted(bk.ends_of, bk.ends_of[i], side="left")  # ends_of is constant inside a series block
    F[start:lo] *= r; stat["applied"] += 1
log("splits", stat)
c_tr = c * F
liq_new = (c_tr >= 8) & (c * bk.B.avg_vol_20d.to_numpy(float) >= 3e6) & np.isfinite(bk.atrp)
ok_new = bk.ok | (liq_new & ~bk.liq & (bk.ok == False))   # placeholder, rebuilt below
# rebuild ok with the same non-price conditions: ok_old = liq_old & REST → REST = ok_old where liq_old; for rows with liq_old False recompute REST
from hbook import russell_recon_days
idx = np.arange(n); gap = len(days) - 1 - np.searchsorted(days, D[bk.ends_of - 1]); ended = gap > 10
recon = np.isin(D, [str(x) for x in russell_recon_days(2003, 2026)])
REST = (D >= "2004-01-02") & (D <= "2026-10-02") & ~recon & ~bk.bad_window & ((idx + 61 < bk.ends_of) | (ended & (idx + 1 < bk.ends_of)))
ok_old = bk.liq & REST; assert (ok_old == bk.ok).all(), "REST does not reproduce Book21.ok"
ok_new = liq_new & REST
band_new = np.where(c_tr >= 89, 2, np.where(c_tr >= 21, 1, 0))
el = np.flatnonzero(ok_new & ~ok_old)
R2 = bk.R2.copy()
if len(el):
    r, _ = trail_v2(bk.o, bk.h, bk.l, bk.c, bk.atrp, el.astype(np.int64), bk.ends_of, S_); R2[el] = r * 100
def a2(ok, band):
    e = np.flatnonzero(ok & np.isfinite(R2)); C = pd.DataFrame({"d": D[e], "b": band[e], "q": bk.aq(e), "r": R2[e]})
    cm = C.groupby(["d", "b", "q"]).r.mean(); A = np.full(n, np.nan)
    A[e] = R2[e] - cm.reindex(pd.MultiIndex.from_arrays([D[e], band[e], bk.aq(e)])).to_numpy(); return A
A_old = bk.A2; A_new = a2(ok_new, band_new)
add = ok_new & ~ok_old; rem = ok_old & ~ok_new; both = ok_old & ok_new
yr = pd.Series(D).str[:4].to_numpy()
rows = []
for y in sorted(set(yr[ok_old | ok_new])):
    m = yr == y
    rows.append({"year": y, "old": int((ok_old & m).sum()), "new": int((ok_new & m).sum()), "added": int((add & m).sum()), "removed": int((rem & m).sum()),
                 "R2_old_univ": np.nanmean(R2[ok_old & m]), "R2_new_univ": np.nanmean(R2[ok_new & m]),
                 "R2_added": np.nanmean(R2[add & m]) if (add & m).any() else np.nan, "R2_removed": np.nanmean(R2[rem & m]) if (rem & m).any() else np.nan,
                 "band_changed_%": 100 * np.mean(bk.band[both & m] != band_new[both & m]),
                 "A2_shift_mean_abs": np.nanmean(np.abs(A_new[both & m] - A_old[both & m]))})
Y = pd.DataFrame(rows); pd.set_option("display.width", 220)
log("\n" + Y.round(2).to_string(index=False))
tot = {"ok_old": int(ok_old.sum()), "ok_new": int(ok_new.sum()), "added": int(add.sum()), "removed": int(rem.sum()),
       "tickers_added": int(len(np.unique(bk.tk[add]))), "tickers_removed": int(len(np.unique(bk.tk[rem]))),
       "R2_added": float(np.nanmean(R2[add])), "R2_removed": float(np.nanmean(R2[rem])), "R2_old": float(np.nanmean(R2[ok_old])), "R2_new": float(np.nanmean(R2[ok_new])),
       "A2_corr_both": float(pd.Series(A_old[both]).corr(pd.Series(A_new[both]))), "A2_shift_mean_abs": float(np.nanmean(np.abs(A_new[both] - A_old[both]))),
       "band_changed_%": float(100 * np.mean(bk.band[both] != band_new[both])), "splits": stat}
# biggest names added / removed
ta = pd.Series(bk.tk[add]).value_counts().head(15).to_dict(); tr_ = pd.Series(bk.tk[rem]).value_counts().head(15).to_dict()
tot["top_added"] = ta; tot["top_removed"] = tr_; tot["unadjusted_examples"] = [list(map(str, x)) for x in chk[:15]]
log(json.dumps(tot, indent=1, default=float))
Y.to_csv(f"{OUT}/by_year.csv", index=False); json.dump(tot, open(f"{OUT}/summary.json", "w"), indent=1, default=float)
np.save(f"{OUT}/F_split_factor.npy", F.astype(np.float32))
