"""COIL_SPRING_V1 — features only (no outcome is read). Plan approved 2026-12-16 ("ki, daluqe da gaushvi").
Origin: descriptive look at 16 hand-picked names 2022-26 (AMD 2026-03 base, SOFI, IONQ, …; scratchpad oscacc/) — the rule below
was SEEN on 2022-26, so 2022-26 is in-sample (HOLDOUT descriptive only); MINE 2004-12 decides first.

Per Book21 chain (stitched daily frame), causal at every bar:
  rsiD   Wilder RSI 14 of the daily close.
  ampP   percentile (expanding, own chain history incl. today, min 120 obs) of the 20-bar range (max−min) of rsiD.
  rsiW   weekly RSI 14 (weeks W-FRI from the chain's daily bars) of the LAST COMPLETED week (Mon..Fri of week w use week w−1).
  rsiH1  RSI 14 of the day's last 1H bar, rsiH4 of the day's last 4H bar — intraday stores joined on (raw sym, date):
         ≤ 2021 hist_{1h,4h}.duckdb (read-only), ≥ 2022 bars_from_1m/{1h,4h}/<sym>.parquet.
  tang   max − min of (rsiH1, rsiH4, rsiD, rsiW) (all four required); tangP = its expanding own-history percentile (min 120).
  pos60  (close − min low 60) / (max high 60 − min low 60).
Episode start t:  ampP ≤ 5 & tangP ≤ 30 & pos60 < 0.2, and no such day in the 10 bars before.   [compressed floor]
Control start t:  ampP ≥ 20 & pos60 < 0.2, and no such day in the 10 bars before.               [not compressed floor]
Box = max high / min low of bars t−19..t; ATR = Wilder ATR 14 at t.
Scan t+1..t+40: first close > box top → UP-first (episode ends; event 'up' stamped on that bar, descriptive);
                first close < box bottom on bar b → break. Then the first close back > box bottom on bar r in b+1..b+15 = reclaim.
  depth = (box bottom − min low of bars b..r) / ATR.   Event stamped on bar r (all inputs known at r's close; Book21 enters r+1 open).
  arm  = compressed & reclaim r−b ≤ 2 & depth ≤ 1.0                  (COIL_SPRING)
  late = compressed & reclaimed but r−b > 2 or depth > 1.0           (descriptive)
  ctl  = not-compressed start, same spring rule (r−b ≤ 2 & depth ≤ 1.0)  (H2 control)
Rows kept: event bars that are liquid-500 EVAL rows (up_combo_mine_v1/data/rows.parquet). One row per (chain, bar); a bar that is
both arm and ctl is arm. → data/events.parquet, data/meta.json"""
import os, sys, json, glob, time
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H); ROOT = os.path.dirname(RO)
sys.path.insert(0, f"{RO}/protocol_v2"); sys.path.insert(0, f"{ROOT}/backend")
import numpy as np, pandas as pd, numba, duckdb  # noqa: E401
import logging; logging.disable(logging.WARNING)  # noqa: E401,E702
from book2 import Book21  # noqa: E402
t0 = time.time(); log = lambda *a: print(f"[{time.time() - t0:5.0f}s]", *a, flush=True)
IH = "/Volumes/QUANT_RESEARCH/source_data/hist_1d/intraday"; MB = "/Volumes/QUANT_RESEARCH/source_data/massive/bars_from_1m"
TEST = os.environ.get("CS_TEST")          # comma list of syms → quick run on a few chains

bk = Book21(first="2004-01-02", last="2026-12-31")
LIQ = pd.read_parquet(f"{RO}/up_combo_mine_v1/data/rows.parquet", columns=["row"]).row.to_numpy()
tk = np.asarray(bk.tk).astype(str); sym = bk.B["sym"].to_numpy().astype(str); D = bk.D.astype(str)
keep_tk = np.unique(tk[LIQ])
if TEST: keep_tk = np.unique(tk[np.isin(sym, TEST.split(","))])
rows = np.flatnonzero(np.isin(tk, keep_tk))                     # frame is sorted by (chain, date)
F = pd.DataFrame({"row": rows, "tk": tk[rows], "sym": sym[rows], "d": D[rows], "o": bk.o[rows], "h": bk.h[rows], "l": bk.l[rows], "c": bk.c[rows]})
log("chains", len(keep_tk), "rows", len(F))

# ---- intraday RSI at the day's last bar, joined on (raw sym, date)
syms = sorted(F.sym.unique()); INTRA = {}
for tf in ("1h", "4h"):
    con = duckdb.connect(f"{IH}/hist_{tf}.duckdb", read_only=True); con.execute("SET memory_limit='3GB'; SET threads=4")
    con.register("S", pd.DataFrame({"s": syms}))
    a = con.execute("SELECT ticker AS sym, strftime(CAST(date AS DATE), '%Y-%m-%d') AS d, max_by(rsi_14, date) AS r "
                    "FROM bars WHERE ticker IN (SELECT s FROM S) AND minute(date) = 30 GROUP BY 1, 2").df(); con.close()   # on-grid bins only (review: off-grid 20:00/20:15 UTC bars start after the close)
    parts = []
    for s in syms:
        p = f"{MB}/{tf}/{s}.parquet"
        if os.path.exists(p):
            x = pd.read_parquet(p, columns=["day", "b", "rsi14"]).sort_values(["day", "b"]).groupby("day").rsi14.last()
            parts.append(pd.DataFrame({"sym": s, "d": x.index.astype(str), "r": x.to_numpy()}))
    b_ = pd.concat(parts) if parts else a.iloc[:0]
    b_ = b_[b_.d >= "2022-01-01"]; a = a[a.d < "2022-01-01"]
    INTRA[tf] = pd.concat([a, b_]).drop_duplicates(["sym", "d"]).set_index(["sym", "d"]).r
    log(tf, "hist", len(a), "massive", len(b_))
ix = pd.MultiIndex.from_arrays([F.sym, F.d])
F["rsiH1"] = INTRA["1h"].reindex(ix).to_numpy(); F["rsiH4"] = INTRA["4h"].reindex(ix).to_numpy()

tid = pd.factorize(F.tk, sort=False)[0]; starts = np.r_[0, np.flatnonzero(np.diff(tid)) + 1]; ends = np.r_[starts[1:], len(F)]


@numba.njit(cache=True)
def wilder(c, h, l, starts, ends):
    N = len(c); rsi = np.full(N, np.nan); atr = np.full(N, np.nan)
    for s in range(len(starts)):
        a = starts[s]; e = ends[s]; up = np.nan; dn = np.nan; tr_ = np.nan
        for i in range(a + 1, e):
            ch = c[i] - c[i - 1]; u = max(ch, 0.0); d_ = max(-ch, 0.0)
            tr = max(h[i] - l[i], abs(h[i] - c[i - 1]), abs(l[i] - c[i - 1]))
            if np.isnan(up): up = u; dn = d_; tr_ = tr
            else: up += (u - up) / 14.0; dn += (d_ - dn) / 14.0; tr_ += (tr - tr_) / 14.0
            if i - a >= 14:
                rsi[i] = 100.0 if dn == 0 else 100.0 - 100.0 / (1.0 + up / dn); atr[i] = tr_
    return rsi, atr


F["rsiD"], F["atr"] = wilder(F.c.to_numpy(float), F.h.to_numpy(float), F.l.to_numpy(float), starts, ends)
F["amp"] = F.groupby(tid, sort=False).rsiD.transform(lambda s: s.rolling(20).max() - s.rolling(20).min())
# weekly RSI of the last completed week
F["wk"] = pd.to_datetime(F.d).dt.to_period("W-FRI").astype(str)
Wk = F.groupby([tid, F.wk], sort=False).agg(c=("c", "last"), first=("row", "first")).reset_index().rename(columns={"level_0": "tid"})
Wk = Wk.sort_values("first").reset_index(drop=True)
wt = Wk.tid.to_numpy(); ws = np.r_[0, np.flatnonzero(np.diff(wt)) + 1]; we = np.r_[ws[1:], len(Wk)]
wr, _ = wilder(Wk.c.to_numpy(float), Wk.c.to_numpy(float), Wk.c.to_numpy(float), ws, we)
Wk["rsiW_prev"] = pd.Series(wr).groupby(wt).shift(1).to_numpy()
F["rsiW"] = pd.Series(Wk.set_index(["tid", "wk"]).rsiW_prev).reindex(pd.MultiIndex.from_arrays([tid, F.wk])).to_numpy()
L4 = F[["rsiH1", "rsiH4", "rsiD", "rsiW"]].to_numpy()
ok4 = np.isfinite(L4).all(1)
F["tang"] = np.where(ok4, L4.max(1) - L4.min(1), np.nan)
F["ampP"] = F.groupby(tid, sort=False).amp.transform(lambda s: s.expanding(120).rank(pct=True) * 100)
F["tangP"] = F.tang.groupby(tid).transform(lambda s: s.expanding(120).rank(pct=True) * 100)
g = F.groupby(tid, sort=False); lo60 = g.l.transform(lambda s: s.rolling(60).min()); hi60 = g.h.transform(lambda s: s.rolling(60).max())
F["pos60"] = (F.c - lo60) / (hi60 - lo60)
log("indicators done")
if TEST: F.to_parquet(f"{H}/data/frame_TEST.parquet", index=False)


def onset(x):
    x = x.fillna(False).to_numpy(bool); out = np.zeros(len(x), bool); last = -10**9; prev_t = -1
    for i in range(len(x)):
        if tid[i] != prev_t: last = -10**9; prev_t = tid[i]
        if x[i]:
            if i - last > 10: out[i] = True
            last = i
    return out


comp = (F.ampP <= 5) & (F.tangP <= 30)
F["st_comp"] = onset(comp & (F.pos60 < 0.2))
F["st_ctl"] = onset((F.ampP >= 20) & (F.pos60 < 0.2))


@numba.njit(cache=True)
def scan(st, h, l, c, atr, tidv, N):
    # returns per start: kind (1 up, 2 reclaim, 3 no reclaim, 0 none), event bar, b, depth
    K = len(st); kind = np.zeros(K, np.int8); ev = np.full(K, -1); bb = np.full(K, -1); dep = np.full(K, np.nan); top = np.full(K, np.nan); bot = np.full(K, np.nan)
    for k in range(K):
        t = st[k]
        if t - 19 < 0 or tidv[t - 19] != tidv[t]: continue
        ht = h[t - 19:t + 1].max(); lb = l[t - 19:t + 1].min(); top[k] = ht; bot[k] = lb
        b = -1
        for j in range(t + 1, min(t + 41, N)):
            if tidv[j] != tidv[t]: break
            if c[j] > ht: kind[k] = 1; ev[k] = j; break
            if c[j] < lb: b = j; break
        if b < 0: continue
        bb[k] = b; kind[k] = 3; mn = l[b]
        for j in range(b + 1, min(b + 16, N)):
            if tidv[j] != tidv[t]: break
            mn = min(mn, l[j])
            if c[j] > lb: kind[k] = 2; ev[k] = j; dep[k] = (lb - min(mn, l[b])) / atr[t]; break
    return kind, ev, bb, dep, top, bot


hv, lv, cv, av = (F[x].to_numpy(float) for x in ("h", "l", "c", "atr"))
E = []
for nm in ("comp", "ctl"):
    st = np.flatnonzero(F[f"st_{nm}"].to_numpy()); kind, ev, bb, dep, top, bot = scan(st, hv, lv, cv, av, tid, len(F))
    X = pd.DataFrame({"src": nm, "t": st, "kind": kind, "r": ev, "b": bb, "depth": dep, "box_top": top, "box_bot": bot})
    X["lag"] = np.where(X.kind == 2, X.r - X.b, np.nan)
    E.append(X); log(nm, "starts", len(st), "kinds", np.bincount(kind, minlength=4).tolist())
E = pd.concat(E, ignore_index=True)
spring = (E.kind == 2) & (E.lag <= 2) & (E.depth <= 1.0)
E["arm"] = (E.src == "comp") & spring
E["late"] = (E.src == "comp") & (E.kind == 2) & ~spring
E["ctl"] = (E.src == "ctl") & spring
E["up"] = (E.src == "comp") & (E.kind == 1)
E = E[E.arm | E.late | E.ctl | E.up].copy()
# descriptive context at the event bar / start
ti = E.t.to_numpy(); ri = E.r.to_numpy()
E["rsiD_t"] = F.rsiD.to_numpy()[ti]; E["ampP_t"] = F.ampP.to_numpy()[ti]; E["tangP_t"] = F.tangP.to_numpy()[ti]; E["pos60_t"] = F.pos60.to_numpy()[ti]
box_min_rsi = F.rsiD.groupby(tid).transform(lambda s: s.rolling(20).min()).to_numpy()
E["rsi_newlow"] = [bool(F.rsiD.iat[r_] < box_min_rsi[t_]) if r_ >= 0 else False for t_, r_ in zip(ti, ri)]
E["rsi_min_br"] = [float(F.rsiD.iloc[b_:r_ + 1].min()) if r_ >= 0 and b_ >= 0 else np.nan for b_, r_ in zip(E.b, ri)]
E["rsi_box_min"] = box_min_rsi[ti]
E["prio"] = np.select([E.arm, E.ctl, E.late, E.up], [0, 1, 2, 3])
E["frow"] = F.row.to_numpy()[ri]; E["d"] = F.d.to_numpy()[ri]; E["tk"] = F.tk.to_numpy()[ri]; E["sym"] = F.sym.to_numpy()[ri]
E["t_d"] = F.d.to_numpy()[ti]
E = E.sort_values(["frow", "prio"]).drop_duplicates("frow").reset_index(drop=True)
E = E[np.isin(E.frow.to_numpy(), LIQ)].reset_index(drop=True)
E = E.rename(columns={"frow": "row"}).drop(columns=["t", "r", "b", "prio"])
E.to_parquet(f"{H}/data/events{'_TEST' if TEST else ''}.parquet", index=False)
yr = E.d.str[:4]
cov = pd.DataFrame({"y": F.d.str[:4], "h1": F.rsiH1.notna(), "h4": F.rsiH4.notna(), "all4": ok4}).groupby("y").mean().round(3)
meta = {"chains": int(len(keep_tk)), "frame_rows": int(len(F)), "events": int(len(E)), "dup_tk_d": int(E.duplicated(["tk", "d"]).sum()),
        "counts": {k: int(E[k].sum()) for k in ("arm", "late", "ctl", "up")},
        "arm_by_year": E[E.arm].groupby(yr[E.arm]).size().to_dict(), "ctl_by_year": E[E.ctl].groupby(yr[E.ctl]).size().to_dict(),
        "intraday_coverage_by_year": cov.to_dict(orient="index"), "d_min": E.d.min(), "d_max": E.d.max()}
json.dump(meta, open(f"{H}/data/meta{'_TEST' if TEST else ''}.json", "w"), indent=1, default=str); print(json.dumps(meta, indent=1, default=str)); log("done")
