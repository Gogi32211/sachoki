"""LARGECAP_HIST_V1 — Edge signals inside a point-in-time top-500 dollar-volume universe, 2004-21 halves + holdout (spec.json).
usage: backend/.venv/bin/python research_out/largecap_hist_v1/run.py <seal16>"""
import os, sys, json, hashlib, time
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H); P2 = f"{RO}/phase2_hist_v1"; MN = f"{RO}/market_neutral_hist_v1"
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]; assert SEAL == sys.argv[1], SEAL
# MARKET_NEUTRAL_HIST_V1's own kernel + helpers (definitions only — its data section is not run)
src = open(f"{MN}/run.py").read(); cut = src.index("# ═════ hist ═════")
sys.argv = [f"{MN}/run.py", "0e7a056bc750033a"]; g = {"__file__": f"{MN}/run.py", "__name__": "market_neutral"}
exec(compile(src[:cut], f"{MN}/run.py", "exec"), g)
np, pd, duckdb, log, HBook, S_, er = (g[k] for k in ("np", "pd", "duckdb", "log", "HBook", "S_", "er"))
spy_frame, prepare, series_stats, run_set, SIG = (g[k] for k in ("spy_frame", "prepare", "series_stats", "run_set", "SIG"))

K = 3; ALPHA = 0.05 / K; rng = np.random.default_rng(20261116)
HALVES = {"A": ("2004-01-02", "2012-12-31"), "B": ("2013-01-01", "2021-09-30")}; OTHER = {"A": "B", "B": "A"}
is_core = lambda s: ("🏆RS" in s) or ("🕐DR" in s) or s == "🧊Coil-Floor"


def day_bound(x, d, nb=2000):
    days, ix = np.unique(d, return_inverse=True); s = np.bincount(ix, x); w = np.bincount(ix).astype(float)
    bb = np.array([(lambda cc: (cc * s).sum() / (cc * w).sum())(np.bincount(rng.integers(0, len(days), len(days)), minlength=len(days)))
                   for _ in range(nb)])
    return float(np.percentile(bb, 100 * ALPHA))


def block_bound(x, nb=5000, mb=20):
    a = x.to_numpy(); n = len(a); out = np.empty(nb)
    for b in range(nb):
        idx = np.empty(n, np.int64); i = 0
        while i < n:
            st = rng.integers(n); L = rng.geometric(1 / mb); k = min(L, n - i); idx[i:i + k] = (st + np.arange(k)) % n; i += k
        out[b] = a[idx].mean()
    return float(np.percentile(out, 100 * ALPHA))


def simulate(Bk, CAND, lo, hi):
    """CORE_ACCOUNT_HIST_V1 account: pullback fill within 5 bars, Book exit from the fill, 10 equal slots, 20 live orders."""
    o, h, l, c, atrp, ends_of, D = Bk.o, Bk.h, Bk.l, Bk.c, Bk.atrp, Bk.ends_of, Bk.D

    def exit_path(q0, b):
        e = c[q0] * (1 + S_); tr = min(max(atrp[b] * 12.0, 0.15), 0.60); pk = e; hd = e * 0.85; end = min(q0 + 61, ends_of[b])
        for q in range(q0 + 1, end):
            if o[q] <= hd: return q, o[q] / e - 1 - S_
            if l[q] <= hd: return q, -0.15 - S_
            pk = max(pk, h[q]); ts = pk * (1 - tr)
            if o[q] <= ts: return q, o[q] / e - 1 - S_
            if l[q] <= ts: return q, ts / e - 1 - S_
        return end - 1, c[end - 1] / e - 1 - S_
    CAL = np.unique(D); CAL = CAL[(CAL >= lo) & (CAL <= hi)]
    cash = 100_000.0; openp = {}; pend = []; eq_curve = []; trades = []
    for t in CAL:
        keep = []
        for tk, b, k in pend:
            if tk in openp or b + k >= ends_of[b]: continue
            q = b + k
            if D[q] != t: keep.append((tk, b, k)); continue
            if l[q] <= l[b] and c[q] > o[q]:
                if len(openp) < 10:
                    eq = cash + sum(p["sh"] * c[p["j"]] for p in openp.values()); val = min(eq / 10, cash); e = c[q] * (1 + S_)
                    if val > 0:
                        xq, r = exit_path(q, b); cash -= val; openp[tk] = {"sh": val / e, "xq": xq, "xd": D[xq], "r": r, "val": val, "j": q}
                continue
            if k < 5: keep.append((tk, b, k + 1))
        pend = keep
        for tk in [k_ for k_, p in openp.items() if p["xd"] == t]:
            p = openp.pop(tk); cash += p["val"] * (1 + p["r"]); trades.append(p["r"] * 100)
        for p in openp.values():
            j = p["j"]
            while j + 1 <= p["xq"] and D[j + 1] <= t: j += 1
            p["j"] = j
        eq_curve.append((t, cash + sum(p["sh"] * c[p["j"]] for p in openp.values())))
        if t in CAND:
            held = set(openp) | {x[0] for x in pend}; room = 20 - len(pend)
            for tk, b in CAND[t]:
                if room <= 0: break
                if tk in held: continue
                pend.append((tk, int(b), 1)); held.add(tk); room -= 1
    s = pd.DataFrame(eq_curve, columns=["d", "eq"]).set_index("d")["eq"]
    return s, np.array(trades)


def cagr(s): return float(((s.iloc[-1] / s.iloc[0]) ** (252 / len(s)) - 1) * 100)


def acct_stats(s, tr, spy, lo, hi):
    sp = spy.c[(spy.index >= lo) & (spy.index <= hi)]; r = s.pct_change().dropna()
    return {"cagr": round(cagr(s), 2), "max_dd": round(float((s / s.cummax() - 1).min() * 100), 2),
            "sharpe": round(float(r.mean() / r.std() * np.sqrt(252)), 3), "n_trades": int(len(tr)),
            "mean_trade": round(float(tr.mean()), 2) if len(tr) else None, "spy_cagr": round(cagr(sp), 2)}


def lc_frame(Bk, F, inU, ctrl):
    """restrict fires to the universe, Book.ret + in-universe control cell (date x ATR quintile) → adj_lc."""
    F = F[inU[F.i.to_numpy()]].copy(); U = np.unique(F.i.to_numpy()); R = np.full(Bk.n, np.nan); R[U] = Bk.ret(U)
    cc = ctrl[inU[ctrl]]; C = pd.DataFrame({"d": Bk.D[cc], "q": Bk.aq(cc), "r": Bk.ret(cc)}).dropna(); cm = C.groupby(["d", "q"]).r.mean()
    F["ret"] = R[F.i.to_numpy()]; F["ctrl"] = cm.reindex(pd.MultiIndex.from_arrays([F.d.to_numpy(), Bk.aq(F.i.to_numpy())])).to_numpy()
    F["adj_lc"] = F.ret - F.ctrl
    return F[np.isfinite(F.adj_lc)], C, len(C)


def readings(Bk, ctx, spy, F, lo, hi, rank_col, tests=False):
    F = F.sort_values(["d", rank_col]).drop_duplicates(["ticker", "d"])
    rec = {"n_fires": len(F), "mean_adj_lc": round(float(F.adj_lc.mean()), 3), "mean_ret": round(float(F.ret.mean()), 3),
           "mean_ctrl": round(float(F.ctrl.mean()), 3)}
    yy = F.groupby(F.d.str[:4]).adj_lc.mean(); rec["years_adj_lc"] = yy.round(2).to_dict()
    hs, rs, spyr, N, trr, trh, _ = run_set(Bk, ctx, F, lo, hi)
    rec["neutral_spy"] = series_stats(hs, spyr); rec["unhedged"] = series_stats(rs, spyr)
    rec["mean_trade_spy_hedged"] = round(float(np.nanmean(trh)), 3); rec["positions_per_day"] = round(float(N.mean()), 1)
    CAND = {d: g_[["ticker", "i"]].to_numpy() for d, g_ in F.groupby("d", sort=False)}
    s, tr = simulate(Bk, CAND, lo, hi); rec["account"] = acct_stats(s, tr, spy, lo, hi)
    if tests:
        rec["T1_bound"] = round(day_bound(F.adj_lc.to_numpy(), F.d.to_numpy()), 3); rec["T2_bound"] = block_bound(hs)
    return rec, F


# ═════ hist ═════
Bk = HBook(seed=20261116, first="2004-01-02", last="2021-09-30")
pos = pd.Series(np.arange(Bk.n), index=pd.MultiIndex.from_arrays([Bk.tk, Bk.D]))
UNI = pd.read_parquet(f"{H}/largecap_universe.parquet"); ui = pos.reindex(pd.MultiIndex.from_arrays([UNI.ticker, UNI.d])).to_numpy()
inU = np.zeros(Bk.n, bool); inU[ui[np.isfinite(ui)].astype(np.int64)] = True; del UNI
GF = pd.read_parquet(f"{P2}/gates_hist.parquet", columns=["setup", "ticker", "d", "G1_sub200", "G3_vol_extreme", "G4_hurst_smooth", "G5_pinned"])
GF["i"] = pos.reindex(pd.MultiIndex.from_arrays([GF.ticker, GF.d])).to_numpy(); GF = GF[GF.i.notna()].copy(); GF["i"] = GF.i.astype(np.int64)
GF, C, nC = lc_frame(Bk, GF, inU, Bk.ctrl); GF["half"] = np.where(GF.d <= HALVES["A"][1], "A", "B")
HM = GF.groupby(["half", "setup"]).adj_lc.agg(["mean", "size"]); FM = GF.groupby("setup").adj_lc.agg(["mean", "size"])
veto = GF.G1_sub200.astype(bool) | GF.G3_vol_extreme.astype(bool) | GF.G4_hurst_smooth.astype(bool) | GF.G5_pinned.astype(bool)
GV = GF[~veto].copy(); log("universe fires", len(GF), "after vetoes", len(GV), "controls in universe", nC)
spy = spy_frame("/Volumes/QUANT_RESEARCH/source_data/hist_1d/studio_analytics_hist.duckdb", "2003-09-01", "2021-12-31"); ctx = prepare(Bk, spy)
# the large-cap base vs SPY: control trade return minus SPY over the same Book path
cs = C.assign(i=0); ci = Bk.ctrl[inU[Bk.ctrl]]; ci = ci[(Bk.D[ci] >= "2004-01-02")]
_, _, _, _, ctr, cth, _ = run_set(Bk, ctx, pd.DataFrame({"ticker": Bk.tk[ci], "d": Bk.D[ci], "i": ci}), "2004-01-02", "2021-09-30")
OUT = {"seal": SEAL, "base": {"control_trades": int(np.isfinite(cth).sum()), "control_mean_ret": round(float(np.nanmean(ctr)), 3),
                              "control_minus_spy": round(float(np.nanmean(cth)), 3)}, "halves": {}}
log("base", OUT["base"])
T1, T2, T3, T1rows = [], [], [], []
for hv, (lo, hi) in HALVES.items():
    G = GV[GV.half == hv].copy(); oth = HM.loc[OTHER[hv]]; sel = set(oth.index[(oth["size"] >= 100) & (oth["mean"] >= 0.30)])
    G["rk"] = -G.setup.map(oth["mean"]).fillna(-99).astype(float); res = {"n_selected": len(sel), "selected": sorted(sel)}
    for name, sub in (("OOS_SEL", G[G.setup.isin(sel)]), ("CORE_NAMED", G[G.setup.map(is_core)]), ("ALL_UNIVERSE", G)):
        rec, F = readings(Bk, ctx, spy, sub, lo, hi, "rk", tests=(name == "OOS_SEL")); res[name] = rec
        if name == "OOS_SEL":
            T1rows.append(F[["d", "adj_lc"]]); T2.append((rec["neutral_spy"]["sharpe"], rec["T2_bound"]))
            T3.append(rec["account"]["cagr"] > rec["account"]["spy_cagr"])
        log(hv, name, {k: v for k, v in rec.items() if k not in ("years_adj_lc",)})
    OUT["halves"][hv] = res
T1F = pd.concat(T1rows); t1m = float(T1F.adj_lc.mean()); t1b = day_bound(T1F.adj_lc.to_numpy(), T1F.d.to_numpy())
t1y = T1F.groupby(T1F.d.str[:4]).adj_lc.mean(); t1n = int((t1y > 0).sum())
OUT["T1_detail"] = {"mean": round(t1m, 3), "bound": round(t1b, 3), "years_pos": f"{t1n}/{len(t1y)}"}
OUT["tests"] = {"T1_trade_vs_control": "PASS" if (t1m >= 0.5 and t1b > 0 and t1n >= 12) else "FAIL",
                "T2_neutral_book": "PASS" if all(s >= 0.5 and b > 0 for s, b in T2) else "FAIL",
                "T3_account": "PASS" if all(T3) else "FAIL"}
log("tests", OUT["tests"], OUT["T1_detail"]); json.dump(OUT, open(f"{H}/RESULT.json", "w"), indent=1, default=str)
del Bk, GF, GV

# ═════ holdout: production 2021-10..2026-07, 'sp500' universe (survivorship-biased, descriptive) ═════
sys.path.insert(0, os.path.join(RO, "udn_confirm_v1")); from common import Book
BkP = Book(seed=20261116)
sp5 = set(duckdb.connect("/Users/sachoki/Desktop/sachoki-desktop/data/studio_analytics.duckdb", read_only=True).execute(
    "SELECT DISTINCT ticker FROM bars WHERE universe='sp500'").fetchdf().ticker)
inUP = np.isin(BkP.tk, list(sp5)) & BkP.ok
st = np.r_[0, np.flatnonzero(BkP.tk[1:] != BkP.tk[:-1]) + 1]; en = np.r_[st[1:], BkP.n]
ctrlP = np.concatenate([np.arange(s + rng.integers(40), e, 40) for s, e in zip(st, en)]); ctrlP = ctrlP[BkP.ok[ctrlP]]
PF = pd.read_parquet(f"{P2}/gates_prod.parquet", columns=["setup", "ticker", "d", "G1_sub200", "G3_vol_extreme", "G4_hurst_smooth", "G5_pinned"])
ip = BkP.index_of(PF.ticker, PF.d); PF = PF[~np.isnan(ip)].copy(); PF["i"] = ip[~np.isnan(ip)].astype(np.int64); PF = PF[BkP.ok[PF.i.to_numpy()]]
PF = PF[~(PF.G1_sub200.astype(bool) | PF.G3_vol_extreme.astype(bool) | PF.G4_hurst_smooth.astype(bool) | PF.G5_pinned.astype(bool))]
PF, _, nCP = lc_frame(BkP, PF, inUP, ctrlP)
selF = set(FM.index[(FM["size"] >= 100) & (FM["mean"] >= 0.30)]); PF["rk"] = -PF.setup.map(FM["mean"]).fillna(-99).astype(float)
spyP = spy_frame("/Users/sachoki/Desktop/sachoki-desktop/data/studio_analytics.duckdb", "2021-06-01", "2026-10-23"); ctxP = prepare(BkP, spyP)
OUT["holdout"] = {"n_selected_full": len(selF), "controls": nCP}
for name, sub in (("SEL_FULL", PF[PF.setup.isin(selF)]), ("CORE_NAMED", PF[PF.setup.map(is_core)]), ("ALL_UNIVERSE", PF)):
    rec, _ = readings(BkP, ctxP, spyP, sub, "2021-10-04", "2026-07-20", "rk"); OUT["holdout"][name] = rec
    log("holdout", name, {k: v for k, v in rec.items() if k != "years_adj_lc"})
json.dump(OUT, open(f"{H}/RESULT.json", "w"), indent=1, default=str); log("done")
