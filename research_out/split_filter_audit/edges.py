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
A_rm = a2(ok_old & ~(ok_old & ~ok_new), bk.band); A_bd = a2(ok_old, band_new); A_ad = a2(ok_old | (ok_new & ~ok_old), np.where(ok_old, bk.band, band_new))
add = ok_new & ~ok_old; rem = ok_old & ~ok_new; both = ok_old & ok_new

# ---------------- EDGES on both universes ----------------
def setmask(keys, dates):
    i = bk.rows_of("sym", keys, dates); i = i[i >= 0]; m = np.zeros(n, bool); m[i] = True; return m
fires = {}
import glob as _g
H = pd.concat([pd.read_parquet(f"{OUT}/../edge_hist_v1/fires.parquet"), pd.read_parquet(f"{OUT}/../edge_hist_v2/fires.parquet")]
              + ([pd.read_parquet(f, columns=["setup", "ticker", "d"]) for f in sorted(_g.glob(f"{OUT}/../edge_fires_traded/fires_added_v*.parquet"))]
                 if os.environ.get("ADDED_FIRES") == "1" else [])).drop_duplicates()
H["d"] = H.d.astype(str).str[:10]
for nm, g in H.groupby("setup"):
    if len(g) >= 2000: fires["H:" + nm] = setmask(g.ticker.to_numpy(), g.d.to_numpy())
P = pd.read_parquet(f"{OUT}/../../data/brain_edge_fires.parquet"); P["d"] = P.d.astype(str).str[:10]
P = P.assign(code=P.codes.str.split(" ")).explode("code"); P = P[P.code.fillna("") != ""]
for nm, g in P.groupby("code"):
    if len(g) >= 1000: fires["P:" + nm] = setmask(g.ticker.to_numpy(), g.d.to_numpy())
log("setups", len(fires))
out = []
for nm, m in fires.items():
    lo, hi = ("2004-01-02", "2021-09-30") if nm.startswith("H:") else ("2022-01-03", "2026-10-02")
    w = (D >= lo) & (D <= hi)
    mo = m & w & ok_old & np.isfinite(A_old); mn = m & w & ok_new & np.isfinite(A_new)
    out.append({"setup": nm, "n_old": int(mo.sum()), "n_new": int(mn.sum()), "removed_%": 100 * (m & w & rem).sum() / max(mo.sum(), 1),
                "added_%": 100 * (m & w & add).sum() / max(mo.sum(), 1),
                "A2_old": np.nanmean(A_old[mo]), "A2_new": np.nanmean(A_new[mn]),
                "A2_removed": np.nanmean(A_old[m & w & rem]) if (m & w & rem).any() else np.nan,
                "R2_old": np.nanmean(R2[mo]), "R2_new": np.nanmean(R2[mn]),
                "d_removeonly": np.nanmean(A_rm[mo & ~rem]) - np.nanmean(A_old[mo]), "d_bandonly": np.nanmean(A_bd[mo]) - np.nanmean(A_old[mo]), "d_addonly": np.nanmean(A_ad[mo]) - np.nanmean(A_old[mo])})
T = pd.DataFrame(out); T["dA2"] = T.A2_new - T.A2_old
T = T.sort_values("dA2"); pd.set_option("display.width", 250); pd.set_option("display.max_rows", 300)
log("\n" + T.round(2).to_string(index=False))
T.to_csv(f"{OUT}/edges_both" + ("_full" if os.environ.get("ADDED_FIRES") == "1" else "") + ".csv", index=False)
log("MEAN over setups:", T[["dA2","d_removeonly","d_bandonly","d_addonly"]].mean().round(3).to_dict())
log("H only:", T[T.setup.str.startswith("H:")][["dA2","d_removeonly","d_bandonly","d_addonly"]].mean().round(3).to_dict(), "P only:", T[T.setup.str.startswith("P:")][["dA2","d_removeonly","d_bandonly","d_addonly"]].mean().round(3).to_dict())
