"""COMPARE_V4_V5_LS_V1 — descriptive head-to-head of V4, V5 and 🧩LS (k=0). See spec.json."""
import os, sys, json, time, warnings
warnings.filterwarnings("ignore")
import numpy as np, pandas as pd
from numba import njit
R = "/Users/sachoki/Desktop/sachoki-desktop"; sys.path.insert(0, f"{R}/backend")
from studio.paths import db_path; from studio.db import UNIVERSE_PRIORITY_SQL as U
from studio import v4_history_store as V4S
import duckdb
t0 = time.time(); log = lambda *a: print(f"[{time.time()-t0:5.0f}s]", *a, flush=True)
S_ = 0.0015; rng = np.random.default_rng(20261023)


@njit(cache=True)
def trail_ret(o, h, l, c, atrp, b, jend):
    e = o[b + 1] * (1 + S_)
    if not (e > 0): return np.nan
    tr = atrp[b] * 12.0
    if not (tr == tr): return np.nan
    tr = min(max(tr, 0.15), 0.60); pk = e; hd = e * 0.85; end = min(b + 61, jend)
    for q in range(b + 1, end):
        if q > b + 1 and o[q] <= hd: return o[q] / e - 1 - S_
        if l[q] <= hd: return -0.15 - S_
        pk = max(pk, h[q]); ts = pk * (1 - tr)
        if q > b + 1 and o[q] <= ts: return o[q] / e - 1 - S_
        if l[q] <= ts: return ts / e - 1 - S_
    return c[end - 1] / e - 1 - S_


a = duckdb.connect(db_path("studio_analytics.duckdb"), read_only=True)
B = a.execute(f"""SELECT ticker, CAST(date AS VARCHAR)[:10] d, open o, high h, low l, close c, atr_14 atr, avg_vol_20d av FROM bars
    WHERE universe<>'index' AND date >= DATE '2021-06-01'
    QUALIFY row_number() OVER (PARTITION BY ticker, date ORDER BY {U})=1 ORDER BY ticker, date""").fetchdf(); a.close()
n = len(B); tk = B.ticker.to_numpy(); D = B.d.to_numpy()
starts = np.r_[0, np.flatnonzero(tk[1:] != tk[:-1]) + 1]; ends = np.r_[starts[1:], n]; ends_of = np.repeat(ends, ends - starts)
o, h, l, c, atr = (B[x].to_numpy(float) for x in ("o", "h", "l", "c", "atr")); atrp = atr / c
liq = (c >= 8) & (c * B.av.to_numpy(float) >= 3e6) & np.isfinite(atrp)
ok = liq & (D >= "2021-10-01") & (D <= "2026-07-20") & (np.arange(n) + 61 < ends_of)
key = pd.MultiIndex.from_arrays([tk, D])
# scores
V = pd.read_parquet(f"{R}/data/v4_signals.parquet", columns=["ticker", "date", "v4_keys"]); V["date"] = V.date.astype(str).str[:10]
w = V4S.weights(); V["v4"] = [sum(w.get(k, 0) for k in str(s).split()) for s in V.v4_keys.fillna("")]
v4 = V.drop_duplicates(["ticker", "date"]).set_index(["ticker", "date"]).v4.reindex(key).to_numpy(float)
T = pd.read_parquet(f"{R}/data/tc_signals.parquet"); T["date"] = T.date.astype(str).str[:10]
cnt = lambda s: s.fillna("").astype(str).str.split().str.len().fillna(0)
T["v5"] = 5 * (cnt(T.tc_bull) + cnt(T.tc_bull_w) - cnt(T.tc_bear) - cnt(T.tc_bear_w))
v5 = T.groupby(["ticker", "date"]).v5.sum().reindex(key).fillna(0).to_numpy(float)
L = pd.read_parquet(f"{R}/data/layer_score_hist.parquet"); Lx = L.set_index(["ticker", "date"]).reindex(key)
ls = Lx.ls.to_numpy(float); ins = Lx.ins.fillna(True).to_numpy(bool)
log(f"coverage on ok bars: V4 {np.isfinite(v4[ok]).mean():.3f} · V5≠0 {(v5[ok] != 0).mean():.3f} · LS {np.isfinite(ls[ok]).mean():.3f}")
# outcome
band = np.where(c >= 89, "89+", np.where(c >= 21, "21-89", "8-21"))
ctrl = np.concatenate([np.arange(s + rng.integers(40), e, 40) for s, e in zip(starts, ends)]); ctrl = ctrl[ok[ctrl]]
qs = np.quantile(atrp[ctrl], [0.2, 0.4, 0.6, 0.8]); aq = lambda ix: np.searchsorted(qs, atrp[ix])
C = pd.DataFrame({"d": D[ctrl], "b": band[ctrl], "q": aq(ctrl), "r": np.array([trail_ret(o, h, l, c, atrp, int(i), int(ends_of[i])) for i in ctrl]) * 100}).dropna()
cm = C.groupby(["d", "b", "q"]).r.mean()
idx = np.flatnonzero(ok & np.isfinite(v4))
F = pd.DataFrame({"d": D[idx], "band": band[idx], "v4": v4[idx], "v5": v5[idx], "ls": ls[idx], "ins": ins[idx],
                  "ret": np.array([trail_ret(o, h, l, c, atrp, int(i), int(ends_of[i])) for i in idx]) * 100})
F["adj"] = F.ret - cm.reindex(pd.MultiIndex.from_arrays([F.d, F.band, aq(idx)])).to_numpy()
F = F[F.adj.notna()].reset_index(drop=True); log(f"events {len(F)}")
Q = 2.5


def boot_spread(G, col, nb=1000):
    """pooled top-minus-bottom per-date quintile spread + mean daily Spearman IC, day-clustered CI."""
    G = G[np.isfinite(G[col])]
    r = G.groupby("d")[col].rank(pct=True, method="average")
    top = (r > 0.8).to_numpy(); bot = (r <= 0.2).to_numpy()
    days, di = np.unique(G.d.to_numpy(), return_inverse=True); x = G.adj.to_numpy(); nd = len(days)
    st, nt = np.bincount(di, x * top, nd), np.bincount(di, top.astype(float), nd)
    sb, nb_ = np.bincount(di, x * bot, nd), np.bincount(di, bot.astype(float), nd)
    ic = G.assign(rk=r, ra=G.groupby("d").adj.rank(pct=True)).groupby("d").apply(lambda g: g.rk.corr(g.ra)).reindex(days).to_numpy()
    I = rng.integers(0, nd, (nb, nd))
    sp = st[I].sum(1) / nt[I].sum(1) - sb[I].sum(1) / nb_[I].sum(1); icb = np.nanmean(ic[I], 1)
    return (st.sum() / nt.sum() - sb.sum() / nb_.sum(), *np.percentile(sp, [Q, 100 - Q])), (np.nanmean(ic), *np.percentile(icb, [Q, 100 - Q])), nd


def groups_v5(G):
    out = {}
    for name, m in (("+", G.v5 > 0), ("0", G.v5 == 0), ("−", G.v5 < 0)):
        out[name] = (int(m.sum()), round(float(G.adj[m].mean()), 2))
    return out


def fmt(t): return f"{t[0]:+.2f} [{t[1]:+.2f},{t[2]:+.2f}]"


def report(G, title, cols):
    print(f"\n=== {title} · bars {len(G):,} · dates {G.d.nunique()} ===")
    # a) agreement
    pairs = [(x, y) for i, x in enumerate(cols) for y in cols[i + 1:]]
    for x, y in pairs:
        H = G[np.isfinite(G[x]) & np.isfinite(G[y])]
        rho = H.groupby("d").apply(lambda g: g[x].rank().corr(g[y].rank())).median()
        tx = H.groupby("d")[x].rank(pct=True) > 0.8; ty = H.groupby("d")[y].rank(pct=True) > 0.8
        print(f"  agreement {x}~{y}: median daily ρ {rho:+.3f} · top-20% overlap {(tx & ty).sum() / max(tx.sum(), 1):.2f} (random 0.20)")
    # b) ranking
    for col in cols:
        sp, ic, nd = boot_spread(G, col)
        line = f"  {col:3s} spread Q5−Q1 {fmt(sp)} · daily IC {ic[0]:+.4f} [{ic[1]:+.4f},{ic[2]:+.4f}]"
        bb = []
        for b_ in ("8-21", "21-89", "89+"):
            bb.append(f"${b_} {boot_spread(G[G.band == b_], col, 200)[0][0]:+.2f}")
        print(line + " · " + " · ".join(bb))
        if col == "v4" or col == "ls":
            r = G.groupby("d")[col].rank(pct=True); qq = np.minimum(np.ceil(r * 5), 5)
            print(f"      quintiles {col}:", G.groupby(qq).adj.mean().round(2).to_dict())
    print("  V5 groups (n, adj):", groups_v5(G), "· ties: V5 = 0 on", f"{(G.v5 == 0).mean():.0%}", "of bars")


report(F, "W_ALL 2021-10..2026-07-20 (V4, V5)", ["v4", "v5"])
for yr, G in F.groupby(F.d.str[:4]):
    sp4 = boot_spread(G, "v4", 200)[0][0]; sp5 = boot_spread(G, "v5", 200)[0][0]
    print(f"  {yr}: V4 spread {sp4:+.2f} · V5 spread {sp5:+.2f} · V5 groups {groups_v5(G)}")
W = F[(F.d >= "2026-04-23") & ~F.ins & np.isfinite(F.ls)].reset_index(drop=True)
report(W, "W_LS 2026-04-23..2026-07-20 (LS out-of-sample)", ["v4", "v5", "ls"])
# c) addition inside W_LS
print("\n=== c) does one add to another (W_LS) ===")
r = lambda col: W.groupby("d")[col].rank(pct=True)
lsr, v4r = r("ls"), r("v4")
top_ls = lsr > 0.8
print(f"  LS top-20%: all {W.adj[top_ls].mean():+.2f} (n {int(top_ls.sum())}) · V4 top-half {W.adj[top_ls & (v4r > 0.5)].mean():+.2f} · V4 bottom-half {W.adj[top_ls & (v4r <= 0.5)].mean():+.2f}")
print(f"  LS top-20%: V5+ {W.adj[top_ls & (W.v5 > 0)].mean():+.2f} (n {int((top_ls & (W.v5 > 0)).sum())}) · V5 0 {W.adj[top_ls & (W.v5 == 0)].mean():+.2f} · V5− {W.adj[top_ls & (W.v5 < 0)].mean():+.2f} (n {int((top_ls & (W.v5 < 0)).sum())})")
top_v4 = v4r > 0.8
print(f"  V4 top-20%: all {W.adj[top_v4].mean():+.2f} · LS top-half {W.adj[top_v4 & (lsr > 0.5)].mean():+.2f} · LS bottom-half {W.adj[top_v4 & (lsr <= 0.5)].mean():+.2f}")
print(f"  LS bottom-20%: {W.adj[lsr <= 0.2].mean():+.2f} · all bars {W.adj.mean():+.2f}")
# reference: LS in-sample (flagged)
Fi = F[F.ins & np.isfinite(F.ls) & (F.d >= "2024-01-01")]
print(f"\n(reference, IN-SAMPLE — not evidence) LS spread 2024-01..2026-04: {boot_spread(Fi, 'ls', 200)[0][0]:+.2f}")
