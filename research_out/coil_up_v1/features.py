"""COIL_UP_V1 — features only (no outcome is read). Plan approved 2026-12-16 ("ki, daluqe da gaushvi").
Origin: post-hoc cell of COIL_SPRING_V1 (seal 3a3b70b78d5d86b8): on LIQUID-500 the 'up' group (compressed floor, first exit UP) read
M +1.06 / +0.99 / +2.34 in MINE / VERIFY / HOLDOUT. Those liquid-500 numbers are SEEN → the decision is taken on the UNSEEN universe:
Book21-eligible bars that are NOT liquid-500 EVAL rows on that day (up_combo_mine_v1/data/rows.parquet).

Indicators — identical to coil_spring_v1/features.py (frozen there), per Book21 chain, causal:
  rsiD Wilder RSI 14 daily · ampP expanding own-history percentile (min 120, incl. today) of the 20-bar rsiD range ·
  rsiW weekly RSI 14 of the LAST COMPLETED week · rsiH1 / rsiH4 RSI 14 of the day's last on-grid 1H / 4H bar (hist_{1h,4h}.duckdb ≤2021,
  minute(date) = 30; bars_from_1m ≥2022), joined on (raw sym, date) · tang = max − min of the four · tangP its expanding percentile ·
  pos60 = (close − min low 60) / (max high 60 − min low 60).
Starts (no such day in the 10 bars before; all four RSIs present on the start bar — for BOTH arms, unlike COIL_SPRING):
  comp  = ampP ≤ 5 & tangP ≤ 30 & pos60 < 0.2          ctl = ampP ≥ 20 & pos60 < 0.2
Box = max high / min low of bars t−19..t. Scan t+1..t+40: the first close above the box top before any close below the box bottom = UP
event, stamped on that bar u (Book21 enters u+1 open).  arm = comp start → UP · ctl = not-compressed start → UP.
Also kept (descriptive): first exit down (no event). One row per (chain, bar); arm wins over ctl.
Columns liq = event bar is a liquid-500 EVAL row. → data/events.parquet, data/meta.json"""
import os, sys, json, time
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H); ROOT = os.path.dirname(RO)
sys.path.insert(0, f"{RO}/protocol_v2"); sys.path.insert(0, f"{ROOT}/backend")
import numpy as np, pandas as pd, numba, duckdb  # noqa: E401
import logging; logging.disable(logging.WARNING)  # noqa: E401,E702
from book2 import Book21  # noqa: E402
t0 = time.time(); log = lambda *a: print(f"[{time.time() - t0:5.0f}s]", *a, flush=True)
IH = "/Volumes/QUANT_RESEARCH/source_data/hist_1d/intraday"; MB = "/Volumes/QUANT_RESEARCH/source_data/massive/bars_from_1m"
TEST = os.environ.get("CS_TEST"); CHUNK = 1500

bk = Book21(first="2004-01-02", last="2026-12-31")
LIQ = np.zeros(bk.n, bool); LIQ[pd.read_parquet(f"{RO}/up_combo_mine_v1/data/rows.parquet", columns=["row"]).row.to_numpy()] = True
tk = np.asarray(bk.tk).astype(str); sym = bk.B["sym"].to_numpy().astype(str); D = bk.D.astype(str)
keep_tk = np.unique(tk[bk.ok])
if TEST: keep_tk = np.unique(tk[np.isin(sym, TEST.split(","))])
log("chains", len(keep_tk))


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


@numba.njit(cache=True)
def onset(x, tid):
    out = np.zeros(len(x), np.bool_); last = -10**9; prev_t = -1
    for i in range(len(x)):
        if tid[i] != prev_t: last = -10**9; prev_t = tid[i]
        if x[i]:
            if i - last > 10: out[i] = True
            last = i
    return out


@numba.njit(cache=True)
def scan(st, h, l, c, tidv, N):
    K = len(st); kind = np.zeros(K, np.int8); ev = np.full(K, -1); top = np.full(K, np.nan); bot = np.full(K, np.nan)
    for k in range(K):
        t = st[k]
        if t - 19 < 0 or tidv[t - 19] != tidv[t]: continue
        ht = h[t - 19:t + 1].max(); lb = l[t - 19:t + 1].min(); top[k] = ht; bot[k] = lb
        for j in range(t + 1, min(t + 41, N)):
            if tidv[j] != tidv[t]: break
            if c[j] > ht: kind[k] = 1; ev[k] = j; break
            if c[j] < lb: kind[k] = 2; break
    return kind, ev, top, bot


def intraday(syms, tf):
    con = duckdb.connect(f"{IH}/hist_{tf}.duckdb", read_only=True); con.execute("SET memory_limit='3GB'; SET threads=4")
    con.register("S", pd.DataFrame({"s": syms}))
    a = con.execute("SELECT ticker AS sym, strftime(CAST(date AS DATE), '%Y-%m-%d') AS d, max_by(rsi_14, date) AS r "
                    "FROM bars WHERE ticker IN (SELECT s FROM S) AND minute(date) = 30 GROUP BY 1, 2").df(); con.close()
    parts = []
    for s in syms:
        p = f"{MB}/{tf}/{s}.parquet"
        if os.path.exists(p):
            x = pd.read_parquet(p, columns=["day", "b", "rsi14"]).sort_values(["day", "b"]).groupby("day").rsi14.last()
            parts.append(pd.DataFrame({"sym": s, "d": x.index.astype(str), "r": x.to_numpy()}))
    b_ = pd.concat(parts) if parts else a.iloc[:0]
    return pd.concat([a[a.d < "2022-01-01"], b_[b_.d >= "2022-01-01"]]).drop_duplicates(["sym", "d"]).set_index(["sym", "d"]).r


def chunk(ctk):
    rows = np.flatnonzero(np.isin(tk, ctk))
    F = pd.DataFrame({"row": rows, "tk": tk[rows], "sym": sym[rows], "d": D[rows], "h": bk.h[rows], "l": bk.l[rows], "c": bk.c[rows]})
    syms = sorted(F.sym.unique()); ix = pd.MultiIndex.from_arrays([F.sym, F.d])
    for tf, col in (("1h", "rsiH1"), ("4h", "rsiH4")): F[col] = intraday(syms, tf).reindex(ix).to_numpy()
    tid = pd.factorize(F.tk, sort=False)[0]; starts = np.r_[0, np.flatnonzero(np.diff(tid)) + 1]; ends = np.r_[starts[1:], len(F)]
    F["rsiD"], _ = wilder(F.c.to_numpy(float), F.h.to_numpy(float), F.l.to_numpy(float), starts, ends)
    g = F.groupby(tid, sort=False)
    F["amp"] = g.rsiD.transform(lambda s: s.rolling(20).max() - s.rolling(20).min())
    F["wk"] = pd.to_datetime(F.d).dt.to_period("W-FRI").astype(str)
    Wk = F.groupby([tid, F.wk], sort=False).agg(c=("c", "last"), first=("row", "first")).reset_index().rename(columns={"level_0": "tid"})
    Wk = Wk.sort_values("first").reset_index(drop=True)
    wt = Wk.tid.to_numpy(); ws = np.r_[0, np.flatnonzero(np.diff(wt)) + 1]; we = np.r_[ws[1:], len(Wk)]
    wr, _ = wilder(Wk.c.to_numpy(float), Wk.c.to_numpy(float), Wk.c.to_numpy(float), ws, we)
    Wk["rsiW_prev"] = pd.Series(wr).groupby(wt).shift(1).to_numpy()
    F["rsiW"] = pd.Series(Wk.set_index(["tid", "wk"]).rsiW_prev).reindex(pd.MultiIndex.from_arrays([tid, F.wk])).to_numpy()
    L4 = F[["rsiH1", "rsiH4", "rsiD", "rsiW"]].to_numpy(); ok4 = np.isfinite(L4).all(1)
    F["tang"] = np.where(ok4, L4.max(1) - L4.min(1), np.nan)
    g = F.groupby(tid, sort=False)
    F["ampP"] = g.amp.transform(lambda s: s.expanding(120).rank(pct=True) * 100)
    F["tangP"] = F.tang.groupby(tid).transform(lambda s: s.expanding(120).rank(pct=True) * 100)
    lo60 = g.l.transform(lambda s: s.rolling(60).min()); hi60 = g.h.transform(lambda s: s.rolling(60).max())
    pos = ((F.c - lo60) / (hi60 - lo60)).to_numpy()
    floor = (pos < 0.2) & ok4
    comp = (F.ampP.to_numpy() <= 5) & (F.tangP.to_numpy() <= 30)
    out = []
    for nm, x in (("comp", comp & floor), ("ctl", (F.ampP.to_numpy() >= 20) & floor)):
        st = np.flatnonzero(onset(np.nan_to_num(x).astype(np.bool_), tid))
        kind, ev, top, bot = scan(st, F.h.to_numpy(float), F.l.to_numpy(float), F.c.to_numpy(float), tid, len(F))
        X = pd.DataFrame({"src": nm, "t": st, "kind": kind, "u": ev, "box_top": top, "box_bot": bot}); out.append(X)
    E = pd.concat(out, ignore_index=True)
    cnt = E.groupby(["src", "kind"]).size().to_dict()
    E = E[E.kind == 1].copy()
    ti = E.t.to_numpy(); ui = E.u.to_numpy()
    E["arm"] = E.src == "comp"; E["ctl"] = E.src == "ctl"
    E["bars_to_up"] = ui - ti; E["rsiD_t"] = F.rsiD.to_numpy()[ti]; E["ampP_t"] = F.ampP.to_numpy()[ti]; E["tangP_t"] = F.tangP.to_numpy()[ti]
    E["pos60_t"] = pos[ti]; E["box_w%"] = 100 * (E.box_top / E.box_bot - 1); E["ext%"] = 100 * (F.c.to_numpy()[ui] / E.box_top.to_numpy() - 1)
    E["row"] = F.row.to_numpy()[ui]; E["d"] = F.d.to_numpy()[ui]; E["tk"] = F.tk.to_numpy()[ui]; E["sym"] = F.sym.to_numpy()[ui]; E["t_d"] = F.d.to_numpy()[ti]
    E["prio"] = np.where(E.arm, 0, 1)
    E = E.sort_values(["row", "prio"]).drop_duplicates("row").drop(columns=["t", "u", "prio", "kind", "src"])
    cov = pd.DataFrame({"y": F.d.str[:4], "all4": ok4}).groupby("y").all4.agg(["sum", "size"])
    return E, cnt, cov


EV = []; CNT = {}; COV = None
parts = [keep_tk[i:i + CHUNK] for i in range(0, len(keep_tk), CHUNK)]
for k, ctk in enumerate(parts):
    E, cnt, cov = chunk(ctk); EV.append(E)
    for kk, v in cnt.items(): CNT[str(kk)] = CNT.get(str(kk), 0) + int(v)
    COV = cov if COV is None else COV.add(cov, fill_value=0)
    log(f"chunk {k + 1}/{len(parts)} events {len(E)}")
E = pd.concat(EV, ignore_index=True).sort_values(["tk", "d"]).reset_index(drop=True)
E["liq"] = LIQ[E.row.to_numpy()]
E.to_parquet(f"{H}/data/events{'_TEST' if TEST else ''}.parquet", index=False)
yr = E.d.str[:4]
meta = {"chains": int(len(keep_tk)), "events": int(len(E)), "dup_tk_d": int(E.duplicated(["tk", "d"]).sum()), "dup_row": int(E.duplicated("row").sum()),
        "counts": {f"{a}_{'liq' if l_ else 'nonliq'}": int((E[a] & (E.liq == l_)).sum()) for a in ("arm", "ctl") for l_ in (True, False)},
        "starts_by_src_kind (1 up, 2 down, 0 none)": CNT,
        "arm_nonliq_by_year": E[E.arm & ~E.liq].groupby(yr[E.arm & ~E.liq]).size().to_dict(),
        "all4_coverage_by_year": (COV["sum"] / COV["size"]).round(3).to_dict(), "d_min": E.d.min(), "d_max": E.d.max()}
json.dump(meta, open(f"{H}/data/meta{'_TEST' if TEST else ''}.json", "w"), indent=1, default=str); print(json.dumps(meta, indent=1, default=str)); log("done")
