"""POST-HOC DESCRIPTIVE (no verdict): the four-case 💪🏆 shakeout→ignition rule, re-scored the way it would be
traded (user 2026-10-22: "a stop-loss is always in place on a bottom entry, so we exit in time").
Events come from the look-alike census (scratchpad shakeout_events.csv). Two exits vs a matched control:
  BOOK    entry open[t+1], 15 % stop, trail clip(12 x ATR%, 15 %, 60 %), 60 bars
  STRUCT  same trail, stop just under the 10-bar floor (min low t-9..t − 0.5 ATR)
Control: random-phase every-40th liquid $8+ bar, same date x price band x ATR% quintile, same two exits."""
import os, sys, io, contextlib, runpy, numpy as np, pandas as pd
from numba import njit
BB = "/Users/sachoki/Desktop/sachoki-desktop/research_out/base_build_v1"
EV = sys.argv[1]
sys.argv = ["run.py", open(f"{BB}/seal.txt").read().strip()]
with contextlib.redirect_stdout(io.StringIO()):
    g = runpy.run_path(f"{BB}/run.py")
tk, D, c, o, h, l, atr, atrp, n, ends_of, B = (g[k] for k in ("tk", "D", "c", "o", "h", "l", "atr", "atrp", "n", "ends_of", "B"))
trail_ret = g["trail_ret"]
S_ = 0.0015


@njit(cache=True)
def struct_ret(o, h, l, c, atrp, b, jend, stop_px):
    e = o[b + 1] * (1 + S_)
    if not (e > 0) or not (stop_px > 0) or stop_px >= e: return np.nan
    tr = min(max(atrp[b] * 12.0, 0.15), 0.60); pk = e; end = min(b + 61, jend)
    for q in range(b + 1, end):
        if q > b + 1 and o[q] <= stop_px: return o[q] / e - 1 - S_
        if l[q] <= stop_px: return stop_px / e - 1 - S_
        pk = max(pk, h[q]); ts = pk * (1 - tr)
        if q > b + 1 and o[q] <= ts: return o[q] / e - 1 - S_
        if l[q] <= ts: return ts / e - 1 - S_
    return c[end - 1] / e - 1 - S_


E = pd.read_csv(EV)
pos = pd.Series(np.arange(n), index=pd.MultiIndex.from_arrays([tk, D]))
E["i"] = pos.reindex(pd.MultiIndex.from_arrays([E.ticker, E.date])).to_numpy().astype(int)
E = E[E.date <= "2026-07-20"].reset_index(drop=True)
ii = E.i.to_numpy()
lo10 = np.array([l[i - 9:i + 1].min() for i in ii])
E["book"] = [trail_ret(o, h, l, c, atrp, int(i), int(ends_of[i])) * 100 for i in ii]
E["struct"] = [struct_ret(o, h, l, c, atrp, int(i), int(ends_of[i]), float(lo10[k] - 0.5 * atr[i])) * 100 for k, i in enumerate(ii)]
E["risk"] = (o[ii + 1] - (lo10 - 0.5 * atr[ii])) / o[ii + 1] * 100
rng = np.random.default_rng(5)
starts = np.r_[0, np.flatnonzero(tk[1:] != tk[:-1]) + 1]; ends = np.r_[starts[1:], n]
liq = (c >= 8) & (c * B.av.to_numpy(float) >= 3e6) & (D >= "2022-01-01") & (D <= "2026-07-20") & np.isfinite(atrp) & (np.arange(n) + 2 < ends_of)
ctrl = np.concatenate([np.arange(s + rng.integers(40), e, 40) for s, e in zip(starts, ends)]); ctrl = ctrl[liq[ctrl] & (ctrl >= 10)]
band = lambda x: np.where(x >= 89, 2, np.where(x >= 21, 1, 0))
qs = np.quantile(atrp[ctrl], [0.2, 0.4, 0.6, 0.8])
cb = np.array([trail_ret(o, h, l, c, atrp, int(i), int(ends_of[i])) for i in ctrl]) * 100
clo = np.array([l[i - 9:i + 1].min() for i in ctrl])
cs = np.array([struct_ret(o, h, l, c, atrp, int(i), int(ends_of[i]), float(clo[k] - 0.5 * atr[i])) for k, i in enumerate(ctrl)]) * 100
C = pd.DataFrame({"d": D[ctrl], "b": band(c[ctrl]), "q": np.searchsorted(qs, atrp[ctrl]), "book": cb, "struct": cs})
cm = C.groupby(["d", "b", "q"])[["book", "struct"]].mean()
key = pd.MultiIndex.from_arrays([E.date, band(E.price.to_numpy()), np.searchsorted(qs, atrp[ii])])
for col in ("book", "struct"):
    E[col + "_adj"] = E[col] - cm[col].reindex(key).to_numpy()


def stats(x):
    x = np.asarray(x, float); x = x[np.isfinite(x)]; w = x[x > 0].sum(); ls = -x[x < 0].sum()
    return (f"n {len(x):5d} mean {x.mean():+6.2f} med {np.median(x):+6.2f} win {100*(x>0).mean():4.1f}% "
            f"PF {w/ls if ls else np.nan:4.2f} · worst5% {np.percentile(x,5):+6.1f} · best5% {np.percentile(x,95):+6.1f}")


print(f"events with a full 60-bar path: {len(E)} · median structural risk to the stop {E.risk.median():.1f}%")
print("RAW 40-day close (no stop)        :", stats(E.r40))
print("BOOK exit                         :", stats(E.book))
print("   control (same day/band/ATR)    :", stats(C.book))
print("   event − control                :", stats(E.book_adj))
print("STRUCT stop under the floor       :", stats(E.struct))
print("   control                        :", stats(C.struct))
print("   event − control                :", stats(E.struct_adj))
print("\nby year, mean adj (book, struct, n):", {y: (round(gg.book_adj.mean(), 2), round(gg.struct_adj.mean(), 2), len(gg)) for y, gg in E.groupby(E.date.str[:4])})
print("by band ($8-21 / $21-89 / $89+), mean adj:", {["8-21", "21-89", "89+"][b]: (round(gg.book_adj.mean(), 2), round(gg.struct_adj.mean(), 2), len(gg)) for b, gg in E.groupby(band(E.price.to_numpy()))})
print("\nfailures, under the stops:")
for t, d in (("TSLA", "2022-09-14"), ("IRTC", "2022-09-09"), ("SYM", "2023-07-31"), ("KROS", "2024-11-06"), ("BYRN", "2025-02-10"), ("RDW", "2025-07-17"), ("MAZE", "2026-03-12")):
    r = E[(E.ticker == t) & (E.date == d)]
    if len(r): print(f"  {t} {d}: raw40 {r.r40.iloc[0]:+.0f}% → book {r.book.iloc[0]:+.1f}% · struct {r.struct.iloc[0]:+.1f}% (risk {r.risk.iloc[0]:.1f}%)")
print("winners, under the stops:")
for t, d in (("MSTR", "2024-02-08"), ("RGTI", "2025-09-12"), ("VSH", "2026-04-09"), ("INTC", "2026-04-01"), ("QBTS", "2025-09-12"), ("DAVE", "2025-04-09"), ("DOCN", "2026-03-11")):
    r = E[(E.ticker == t) & (E.date == d)]
    if len(r): print(f"  {t} {d}: max40 {r.max40.iloc[0]:+.0f}% → book {r.book.iloc[0]:+.1f}% · struct {r.struct.iloc[0]:+.1f}%")
