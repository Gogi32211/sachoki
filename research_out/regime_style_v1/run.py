"""REGIME_STYLE_V1 — the sealed run (SPEC.md, 0941c17). One run."""
import os, sys, json, time
import numpy as np, pandas as pd, duckdb
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H)
sys.path.insert(0, f"{RO}/protocol_v2")
from book2 import Book21                                                          # noqa: E402
APP = "/Users/sachoki/Desktop/sachoki-desktop/data"
ALPHA = 0.05 / 3
t0 = time.time(); log = lambda *a: print(f"[{time.time()-t0:5.0f}s]", *a, flush=True)
WIN = {"MINE": ("2004-01-02", "2012-12-31"), "VERIFY": ("2013-01-02", "2021-12-31"), "HOLDOUT": ("2022-01-03", "2026-10-28")}
wname = lambda d: "MINE" if d <= "2012-12-31" else ("VERIFY" if d <= "2021-12-31" else "HOLDOUT")

b = Book21(first="2004-01-02", last="2026-10-28"); n = b.n; D = b.D; A2 = b.A2; tk = b.tk; o, h, l, c = b.o, b.h, b.l, b.c
con = duckdb.connect()
con.execute("ATTACH '/Volumes/QUANT_RESEARCH/source_data/hist_1d/studio_analytics_hist.duckdb' AS h (READ_ONLY)")
con.execute(f"ATTACH '{APP}/studio_analytics.duckdb' AS p (READ_ONLY)")
S = con.execute("""SELECT CAST(date AS VARCHAR)[:10] d, close FROM h.bars WHERE ticker='SPY' AND date<='2021-12-31'
                   QUALIFY row_number() OVER (PARTITION BY date ORDER BY universe)=1 ORDER BY d""").fetchdf()
P = con.execute("""SELECT CAST(date AS VARCHAR)[:10] d, close FROM p.bars WHERE ticker='SPY'
                   QUALIFY row_number() OVER (PARTITION BY date ORDER BY universe)=1 ORDER BY d""").fetchdf()
con.close()
ov = S.merge(P, on="d", suffixes=("_h", "_p")); scale = float((ov.close_h / ov.close_p).median())
spy = pd.concat([S.set_index("d").close, (P[P.d >= "2022-01-01"].set_index("d").close * scale)]).sort_index()
# ---- market state per session (from t-1 data)
days = np.unique(D); sp_ = spy.reindex(days).ffill()
ema = sp_.ewm(span=200, adjust=False, min_periods=120).mean()
lr = np.log(sp_).diff(); rv = lr.rolling(20).std() * np.sqrt(252); rvmed = rv.rolling(252, min_periods=200).median()
bull_t = (sp_ > ema).shift(1); hi_t = (rv > rvmed).shift(1); known = (ema.notna() & rvmed.notna()).shift(1, fill_value=False)
ST = pd.DataFrame({"bull": bull_t, "hi": hi_t, "known": known}, index=days)
ST["state"] = np.where(~ST.known.fillna(False).astype(bool), "", np.char.add(np.char.add(np.where(ST.bull.fillna(False).astype(bool), "BULL", "BEAR"), "_"), np.where(ST.hi.fillna(False).astype(bool), "HI", "LO")))
log("states", ST.state.value_counts().to_dict())

# ---- styles
G = pd.Series(tk); ratio = c / pd.Series(D).map(spy).to_numpy(float)
remA = pd.Series(ratio).groupby(G).transform(lambda s: s.ewm(span=200, adjust=False, min_periods=120).mean()).to_numpy()
RS = np.isfinite(remA) & np.isfinite(ratio) & (ratio > remA)
rsi = b.rsi.astype(float); tp = pd.Series((h + l + c) / 3.0)
sma = tp.groupby(G).transform(lambda s: s.rolling(20, min_periods=20).mean())
md = (tp - sma).abs().groupby(G).transform(lambda s: s.rolling(20, min_periods=20).mean())
cci = ((tp - sma) / (0.015 * md.replace(0, 1e-10))).to_numpy()
U = b.ok & np.isfinite(A2)
OS = U & ((rsi < 30) | (cci < -200)); MOM = U & RS & (rsi >= 60)
ema50 = pd.Series(c).groupby(G).transform(lambda s: s.ewm(span=50, adjust=False, min_periods=40).mean()).to_numpy()
st_of = pd.Series(D).map(ST.state).to_numpy().astype(str)
log("OS", int(OS.sum()), "MOM", int(MOM.sum()))

# ---- episodes
def episodes(mask_days):
    m = mask_days.to_numpy(); out = []; i = 0
    while i < len(m):
        if m[i]:
            j = i
            while j + 1 < len(m) and m[j + 1]: j += 1
            out.append((days[i], days[j], j - i + 1)); i = j + 1
        else:
            i += 1
    return out


day_os = pd.DataFrame({"d": D[OS], "a": A2[OS]}).groupby("d").a.agg(["sum", "count"])
day_mo = pd.DataFrame({"d": D[MOM], "a": A2[MOM]}).groupby("d").a.agg(["sum", "count"])


def ep_table(eps):
    rows = []
    for s, e, L in eps:
        if L < 10: continue
        o_ = day_os.loc[s:e]; m_ = day_mo.loc[s:e]
        no, nm = int(o_["count"].sum()), int(m_["count"].sum())
        if no < 50 or nm < 50:
            rows.append({"start": s, "end": e, "len": L, "n_os": no, "n_mom": nm, "s": None, "win": wname(s)}); continue
        so, sm = o_["sum"].sum() / no, m_["sum"].sum() / nm
        rows.append({"start": s, "end": e, "len": L, "n_os": no, "n_mom": nm, "os": round(so, 3), "mom": round(sm, 3), "s": round(so - sm, 3), "win": wname(s)})
    return rows


rng = np.random.default_rng(20261124)


def ep_test(name, rows, side, all_eps):
    T = pd.DataFrame(rows); V = T[T.s.notna()]
    out = {"episodes_total_runs": len(all_eps), "episodes_ge10": int(len(T)), "episodes_usable": int(len(V)), "short_runs": int(sum(1 for x in all_eps if x[2] < 10))}
    for w in ("MINE", "VERIFY", "HOLDOUT"):
        x = V[V.win == w].s.to_numpy()
        out[w] = {"n_ep": int(len(x)), "mean_s": round(float(x.mean()), 3) if len(x) else None, "share_expected": round(float((side * x > 0).mean()), 3) if len(x) else None}
    mine_share = out["MINE"]["share_expected"] or 0
    stop = mine_share < 0.5
    x = V[V.win.isin(["MINE", "VERIFY"])].s.to_numpy()
    bs = np.array([x[rng.integers(0, len(x), len(x))].mean() for _ in range(5000)]) if len(x) else np.array([np.nan])
    bound = float(np.percentile(bs, 100 * ALPHA)) if side > 0 else float(np.percentile(bs, 100 * (1 - ALPHA)))
    share = float((side * x > 0).mean()) if len(x) else 0; mean = float(x.mean()) if len(x) else np.nan
    sup = (not stop) and share >= 0.65 and side * mean >= 0.5 and side * bound > 0 and side * (out["MINE"]["mean_s"] or 0) > 0 and side * (out["VERIFY"]["mean_s"] or 0) > 0
    weak = (not stop) and side * mean >= 0.3 and share >= 0.60
    out.update({"MV_n_ep": int(len(x)), "MV_mean_s": round(mean, 3), "MV_share_expected": round(share, 3), "MV_bound": round(bound, 3), "STOP": bool(stop),
                "verdict": "SUPPORTED" if sup else ("WEAK" if weak else "NULL"), "episodes": rows})
    log(name, out["verdict"], "MV mean", out["MV_mean_s"], "share", out["MV_share_expected"], "bound", out["MV_bound"], "M", out["MINE"], "V", out["VERIFY"], "H", out["HOLDOUT"])
    return out


res = {"spec": "SPEC.md (0941c17)", "protocol": b.protocol, "state_days": ST.state.value_counts().to_dict(), "tests": {}}
bear_days = ST.state.str.startswith("BEAR"); calm_bull = ST.state == "BULL_LO"
e1 = episodes(bear_days); e2 = episodes(calm_bull)
res["tests"]["H1_bear_OS_gt_MOM"] = ep_test("H1", ep_table(e1), +1, e1)
res["tests"]["H2_calm_bull_MOM_gt_OS"] = ep_test("H2", ep_table(e2), -1, e2)


# ---- H3 switch
def contrast(xa, da, xb, db_, alpha, nb=5000, mb=20, seed=20261124, block=True):
    dd = np.unique(np.r_[da, db_]); ia, ib = np.searchsorted(dd, da), np.searchsorted(dd, db_)
    sa, wa = np.bincount(ia, xa, len(dd)), np.bincount(ia, None, len(dd)).astype(float)
    sb, wb = np.bincount(ib, xb, len(dd)), np.bincount(ib, None, len(dd)).astype(float)
    r_ = np.random.default_rng(seed); N = len(dd); out = np.empty(nb)
    for q in range(nb):
        if block:
            ii = np.empty(N, np.int64); i = 0
            while i < N:
                s0 = r_.integers(N); L_ = r_.geometric(1 / mb); kk = min(L_, N - i); ii[i:i + kk] = (s0 + np.arange(kk)) % N; i += kk
        else:
            ii = r_.integers(0, N, N)
        out[q] = sa[ii].sum() / max(wa[ii].sum(), 1e-9) - sb[ii].sum() / max(wb[ii].sum(), 1e-9)
    return float(np.percentile(out, 100 * alpha))


bear_ev = np.char.startswith(st_of, "BEAR"); bull_ev = np.char.startswith(st_of, "BULL")
SW = (OS & bear_ev) | (MOM & bull_ev); AM = MOM & (bear_ev | bull_ev)
idx = np.arange(n); WM = {w: b.in_window(idx, *r) for w, r in WIN.items()}; MV = WM["MINE"] | WM["VERIFY"]
d3 = {w: round(float(A2[SW & M].mean() - A2[AM & M].mean()), 3) for w, M in WM.items()}
a, bb_ = SW & MV, AM & MV
dl = float(A2[a].mean() - A2[bb_].mean()); bound = contrast(A2[a], D[a], A2[bb_], D[bb_], ALPHA); dbound = contrast(A2[a], D[a], A2[bb_], D[bb_], ALPHA, block=False)
stop3 = d3["MINE"] < 0
sup3 = (not stop3) and dl >= 0.3 and bound > 0 and d3["MINE"] > 0 and d3["VERIFY"] > 0
res["tests"]["H3_switch_vs_MOM"] = {"delta_by_window": d3, "delta_MV": round(dl, 3), "block_bound": round(bound, 3), "day_bound": round(dbound, 3), "STOP": bool(stop3),
                                    "n": [int(a.sum()), int(bb_.sum())],
                                    "switch_A2": {w: round(float(A2[SW & M].mean()), 3) for w, M in WM.items()},
                                    "always_MOM_A2": {w: round(float(A2[AM & M].mean()), 3) for w, M in WM.items()},
                                    "always_OS_A2": {w: round(float(A2[OS & (bear_ev | bull_ev) & M].mean()), 3) for w, M in WM.items()},
                                    "verdict": "SUPPORTED" if sup3 else ("WEAK" if ((not stop3) and dl >= 0.15 and dbound > 0) else "NULL")}
log("H3", res["tests"]["H3_switch_vs_MOM"])

# ---- descriptive 4-state table + breadth
tab = {}
above50 = U & np.isfinite(ema50) & (c > ema50); has50 = U & np.isfinite(ema50)
br = pd.DataFrame({"d": D[has50], "a": above50[has50]}).groupby("d").a.mean()
for stt in ("BULL_LO", "BULL_HI", "BEAR_LO", "BEAR_HI"):
    ms = st_of == stt; tab[stt] = {}
    for w, M in WM.items():
        tab[stt][w] = {"days": int(len(np.unique(D[ms & M]))), "OS": round(float(A2[OS & ms & M].mean()), 3) if (OS & ms & M).any() else None,
                       "MOM": round(float(A2[MOM & ms & M].mean()), 3) if (MOM & ms & M).any() else None,
                       "n_OS": int((OS & ms & M).sum()), "n_MOM": int((MOM & ms & M).sum())}
    tab[stt]["breadth_median"] = round(float(br[br.index.isin(ST.index[ST.state == stt])].median()), 3)
res["state_table"] = tab
for k_, v in tab.items(): log(k_, v)
json.dump(res, open(f"{H}/RESULT.json", "w"), indent=1, default=str); log("written RESULT.json")
