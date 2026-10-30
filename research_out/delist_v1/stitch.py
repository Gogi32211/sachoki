"""DELIST_V1 step 5 — stitch renamed series (user 2026-10-30 "me mgoni unda gadavabat").
Links: series_audit.succ_final (SEC-CIK link or the tuned price-continuity link). A link is stitched only when the successor's first
open is within 10 % of the predecessor's last close (no price-basis jump, e.g. a reverse split at the rename) and the successor has
one predecessor (the closest-priced one wins). Chains (A → B → C) take the ROOT series id as `ticker`; `series` keeps the original id.
atr_14 / rsi_14 / avg_vol_20d are recomputed for stitched chains with build.py's exact formulas (checked on unstitched series first).
Output: /Volumes/QUANT_RESEARCH/source_data/hist_1d/bars_hist_2026_stitched.parquet"""
import os, json, time
import numpy as np, pandas as pd
H = os.path.dirname(os.path.abspath(__file__))
F = "/Volumes/QUANT_RESEARCH/source_data/hist_1d/bars_hist_2026.parquet"; OUT = "/Volumes/QUANT_RESEARCH/source_data/hist_1d/bars_hist_2026_stitched.parquet"
t0 = time.time(); log = lambda *a: print(f"[{time.time()-t0:5.0f}s]", *a, flush=True)
S = pd.read_parquet(f"{H}/data/series_audit.parquet")
L = S[S.succ_final.notna() & (S.end_cat == "rename")][["ticker", "succ_final", "c_last"]].merge(
    S[["ticker", "o_first"]].rename(columns={"ticker": "succ_final", "o_first": "succ_open"}), on="succ_final", how="left")
L["gap"] = (L.succ_open / L.c_last - 1).abs()
n_all = len(L); L = L[L.gap <= 0.10]; n_price = len(L)
L = L.sort_values("gap").drop_duplicates("succ_final")                     # one predecessor per successor
L = L.drop_duplicates("ticker")
pred = dict(zip(L.succ_final, L.ticker))
def root(t):
    seen = set()
    while t in pred and t not in seen: seen.add(t); t = pred[t]
    return t
log("links", n_all, "within 10 %", n_price, "stitched", len(L))

def indicators(B):
    g = B.groupby("ticker", sort=False); pc = g.close.shift(1)
    tr = pd.concat([(B.high - B.low).abs(), (B.high - pc).abs(), (B.low - pc).abs()], axis=1).max(axis=1)
    atr = tr.groupby(B.ticker, sort=False).transform(lambda s: s.ewm(alpha=1 / 14, adjust=False).mean())
    delta = g.close.diff(); up = delta.clip(lower=0); dn = (-delta).clip(lower=0)
    ru = up.groupby(B.ticker, sort=False).transform(lambda s: s.ewm(alpha=1 / 14, adjust=False, min_periods=1).mean())
    rd = dn.groupby(B.ticker, sort=False).transform(lambda s: s.ewm(alpha=1 / 14, adjust=False, min_periods=1).mean())
    rsi = (100 - 100 / (1 + ru / rd.replace(0, 1e-10))).round(1)
    av = g.volume.transform(lambda s: s.rolling(20, min_periods=1).mean())
    return atr.to_numpy(), rsi.to_numpy(), av.to_numpy()

B = pd.read_parquet(F); log("rows", len(B), "series", B.ticker.nunique())
B["series"] = B.ticker
# parity check of the formulas on 300 unstitched series
chk_t = B.ticker.drop_duplicates().sample(300, random_state=1); C = B[B.ticker.isin(chk_t)].sort_values(["ticker", "d"]).reset_index(drop=True)
a, r, v = indicators(C)
par = {"atr_max_rel": float(np.nanmax(np.abs(a / C.atr_14.to_numpy() - 1))), "rsi_max_abs": float(np.nanmax(np.abs(r - C.rsi_14.to_numpy()))),
       "avgvol_max_rel": float(np.nanmax(np.abs(v / C.avg_vol_20d.to_numpy() - 1)))}
log("formula parity", par); assert par["atr_max_rel"] < 1e-6 and par["rsi_max_abs"] < 0.051 and par["avgvol_max_rel"] < 1e-6
members = set(pred) | set(pred.values())
B["ticker"] = B.ticker.map(lambda t: root(t) if t in members else t)
B = B.sort_values(["ticker", "d"]).reset_index(drop=True)
dup = int(B.duplicated(["ticker", "d"]).sum()); log("duplicate (ticker, d) after stitch", dup); assert dup == 0
m = B.ticker.isin({root(t) for t in members}).to_numpy()
Cm = B[m].copy(); a, r, v = indicators(Cm)
B.loc[m, "atr_14"] = a; B.loc[m, "rsi_14"] = r; B.loc[m, "avg_vol_20d"] = v
B.to_parquet(OUT, index=False)
res = {"links_total": n_all, "links_within_10pct": n_price, "stitched_links": int(len(L)), "chains": int(len({root(t) for t in members})),
       "rows_recomputed": int(m.sum()), "series_before": int(B.series.nunique()), "series_after": int(B.ticker.nunique()), "formula_parity": par,
       "FB_chain": B[B.series.isin(["FB", "META~1"])].groupby("series").ticker.first().to_dict()}
json.dump(res, open(f"{H}/STITCH.json", "w"), indent=1, default=str); log(res)
