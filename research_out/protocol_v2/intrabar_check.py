"""Protocol v2 check 1: the Book trail raises the peak with bar q's HIGH and then tests bar q's LOW against the raised trail
(intrabar order unknown on daily bars). Conservative variant: test the stop against the trail from the peak of bars BEFORE q,
then raise the peak. Measures how much Book.ret / Book.adj move on the edge book and on the controls (2004-21)."""
import os, sys
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H)
sys.path.insert(0, "/Users/sachoki/Desktop/sachoki-desktop/backend"); sys.path.insert(0, os.path.join(RO, "hist_1d_v1"))
import numpy as np, pandas as pd
from numba import njit
from hbook import HBook, S_


@njit(cache=False)
def trail_prev_peak(o, h, l, c, atrp, idx, ends_of, S):
    out = np.full(len(idx), np.nan); amb = np.zeros(len(idx), np.bool_)
    for k in range(len(idx)):
        b = idx[k]; jend = ends_of[b]
        if b + 1 >= jend: continue
        e = o[b + 1] * (1 + S)
        if not (e > 0): continue
        tr = atrp[b] * 12.0
        if not (tr == tr): continue
        tr = min(max(tr, 0.15), 0.60); pk = e; hd = e * 0.85; end = min(b + 61, jend); r = np.nan
        for q in range(b + 1, end):
            if q > b + 1 and o[q] <= hd: r = o[q] / e - 1 - S; break
            if l[q] <= hd: r = -0.15 - S; break
            ts = pk * (1 - tr)                                  # trail from the peak of bars BEFORE q
            if q > b + 1 and o[q] <= ts: r = o[q] / e - 1 - S; break
            if l[q] <= ts: r = ts / e - 1 - S; break
            if l[q] <= max(pk, h[q]) * (1 - tr): amb[k] = True  # the original rule would have stopped here
            pk = max(pk, h[q])
        if r != r: r = c[end - 1] / e - 1 - S
        out[k] = r
    return out, amb


Bk = HBook(seed=20261111, first="2004-01-02", last="2021-09-30")
GF = pd.read_parquet(f"{RO}/phase2_hist_v1/gates_hist.parquet", columns=["setup", "ticker", "d"])
pos = pd.Series(np.arange(Bk.n), index=pd.MultiIndex.from_arrays([Bk.tk, Bk.D]))
GF["i"] = pos.reindex(pd.MultiIndex.from_arrays([GF.ticker, GF.d])).to_numpy(); GF = GF[GF.i.notna()]; GF["i"] = GF.i.astype(np.int64)
U = np.unique(np.r_[GF.i.to_numpy(), Bk.ctrl])
r0 = Bk.ret(U); r1, amb = trail_prev_peak(Bk.o, Bk.h, Bk.l, Bk.c, Bk.atrp, U, Bk.ends_of, S_); r1 = r1 * 100
R0 = pd.Series(r0, index=U); R1 = pd.Series(r1, index=U); AM = pd.Series(amb, index=U)
print(f"all trades: ambiguous bars changed the exit in {AM.mean()*100:.2f} % of trades; mean ret {np.nanmean(r0):+.3f} → {np.nanmean(r1):+.3f}")
# re-fit the control with the new rule and compare adj per setup
def adj(R):
    cc = Bk.ctrl; C = pd.DataFrame({"d": Bk.D[cc], "b": Bk.band[cc], "q": Bk.aq(cc), "r": R.reindex(cc).to_numpy()}).dropna()
    cm = C.groupby(["d", "b", "q"]).r.mean(); i = GF.i.to_numpy()
    return R.reindex(i).to_numpy() - cm.reindex(pd.MultiIndex.from_arrays([Bk.D[i], Bk.band[i], Bk.aq(i)])).to_numpy()
GF["adj0"] = adj(R0); GF["adj1"] = adj(R1)
T = GF.groupby("setup")[["adj0", "adj1"]].mean(); T["n"] = GF.groupby("setup").size(); T["delta"] = T.adj1 - T.adj0
T = T[T.n >= 1000].sort_values("adj0", ascending=False).round(3)
print(f"\nper-setup Book.adj (n ≥ 1000): mean |delta| {T.delta.abs().mean():.3f}, max |delta| {T.delta.abs().max():.3f}, sign flips {int((np.sign(T.adj0) != np.sign(T.adj1)).sum())}/{len(T)}")
print(T.head(12).to_string()); print(T.tail(5).to_string())
# control density: controls per date x band x quintile cell
cc = Bk.ctrl; C = pd.DataFrame({"d": Bk.D[cc], "b": Bk.band[cc], "q": Bk.aq(cc)}); cs = C.groupby(["d", "b", "q"]).size()
print(f"\ncontrols {len(cc):,}; per cell: median {cs.median():.0f}, p10 {cs.quantile(.1):.0f}, share of cells with < 5: {(cs < 5).mean()*100:.1f} %")
