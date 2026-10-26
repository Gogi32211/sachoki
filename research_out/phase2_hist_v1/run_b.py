"""PHASE2_HIST_V1 part B — P2-2 ev_n within setup, P2-4 book_equal account 2004-21, production side of P2-3 (spec.json).
Needs: fires_a.parquet (run_a.py), gates_hist.parquet / gates_prod.parquet (gate_frame.py), hist evidence + MTF REV stores.
usage: backend/.venv/bin/python research_out/phase2_hist_v1/run_b.py <seal16>"""
import os, sys, json, hashlib, time
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H)
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]; assert SEAL == sys.argv[1], SEAL
sys.path.insert(0, "/Users/sachoki/Desktop/sachoki-desktop/backend"); sys.path.insert(0, os.path.join(RO, "hist_1d_v1"))
sys.path.insert(0, os.path.join(RO, "udn_confirm_v1")); sys.path.insert(0, H)
import numpy as np, pandas as pd, duckdb
import logging; logging.disable(logging.WARNING)
import edge_replay as er
from brain import registry, live
from hbook import HBook, S_

t0 = time.time(); log = lambda *a: print(f"[{time.time()-t0:5.0f}s]", *a, flush=True)
K = 5; LV = 100 * 0.05 / K; rng = np.random.default_rng(20261113); OUT = {"seal": SEAL}
HDATA = "/Volumes/QUANT_RESEARCH/source_data/hist_1d/hist_data"
EV = pd.read_parquet(f"{HDATA}/evidence.parquet", columns=["ticker", "date", "ev_n"]); EV["d"] = EV.date.astype(str).str[:10]
evn = pd.Series(EV.ev_n.to_numpy(float), index=pd.MultiIndex.from_arrays([EV.ticker, EV.d])); del EV

# ═════ P2-2 ev_n within (day, setup) — WITHIN_SETUP_V1 ═════
FA = pd.read_parquet(f"{H}/fires_a.parquet")
FA["ev_n"] = evn.reindex(pd.MultiIndex.from_arrays([FA.ticker, FA.d])).to_numpy(); E = FA[FA.ev_n.notna()]
E = E[E.groupby(["d", "setup"]).adj.transform("size") >= 4].copy()
E["med"] = E.groupby(["d", "setup"]).ev_n.transform("median")
E["side"] = np.where(E.ev_n > E.med, 1, np.where(E.ev_n < E.med, 0, -1)); E = E[E.side >= 0]
G = E.groupby(["d", "setup", "side"]).adj.mean().unstack().dropna(); G["x"] = G[1] - G[0]; G = G.reset_index()
est = float(G.x.mean()); days, di = np.unique(G.d.to_numpy(), return_inverse=True); s = np.bincount(di, G.x.to_numpy()); w = np.bincount(di).astype(float)
bb = np.array([(lambda c: (c * s).sum() / (c * w).sum())(np.bincount(rng.integers(0, len(days), len(days)), minlength=len(days))) for _ in range(2000)])
G["y"] = G.d.str[:4]; yg = G.groupby("y").x.agg(["mean", "size"]); yq = yg[yg["size"] >= 50]; ny = int((yq["mean"] > 0).sum())
OUT["P2_2"] = {"statistic": round(est, 3), "bound_corr": round(float(np.percentile(bb, LV)), 3), "bound_95": round(float(np.percentile(bb, 5)), 3),
               "n_groups": len(G), "n_fires_used": len(E), "evn_coverage_of_fires": round(float(FA.ev_n.notna().mean()), 4),
               "years": yg["mean"].round(2).to_dict(), "years_groups": yg["size"].to_dict(), "years_pos": f"{ny}/{len(yq)}",
               "production_2024_26_reference": 0.87}
OUT["P2_2"]["verdict"] = "PASS" if (est >= 0.5 and OUT["P2_2"]["bound_corr"] > 0 and ny >= 12 and len(yq) >= 10) else "FAIL"
log("P2_2", {k: v for k, v in OUT["P2_2"].items() if k not in ("years", "years_groups")})

# ═════ P2-3 production side (2021-10..2026-07, same pullback rule) ═════
from common import Book
from run_a_pull import pullback                                       # noqa: E402  (same njit kernel as run_a.py)
PF = pd.read_parquet(f"{H}/gates_prod.parquet", columns=["setup", "ticker", "d", "adj"])
BkP = Book(seed=20261113); ip = BkP.index_of(PF.ticker, PF.d); PF = PF[~np.isnan(ip)].copy(); PF["i"] = ip[~np.isnan(ip)].astype(np.int64)
UP = np.unique(PF.i.to_numpy()); RP = np.full(BkP.n, np.nan); PBP = np.full(BkP.n, np.nan)
RP[UP] = BkP.ret(UP); pr, _ = pullback(BkP.o, BkP.h, BkP.l, BkP.c, BkP.atrp, UP.astype(np.int64), BkP.ends_of, S_); PBP[UP] = pr * 100
PF["ret"] = RP[PF.i.to_numpy()]; PF["pb"] = PBP[PF.i.to_numpy()]; fl = PF[np.isfinite(PF.pb) & np.isfinite(PF.ret)]
OUT["P2_3_production"] = {"delta_per_filled": round(float((fl.pb - fl.ret).mean()), 3), "fill_rate": round(float(PF.pb.notna().mean()), 4),
                          "years": fl.assign(x=fl.pb - fl.ret).groupby(fl.d.str[:4]).x.mean().round(2).to_dict(),
                          "ret_nextopen_unfilled": round(float(PF.ret[PF.pb.isna()].mean()), 3), "n_filled": len(fl)}
log("P2_3 production", OUT["P2_3_production"]); del BkP, PF, fl

# ═════ P2-4 book_equal account 2004-21 (descriptive) ═════
Bk = HBook(seed=20261113, first="2004-01-02", last="2021-09-30", cols=("avg_vol_20d",))
pos = pd.Series(np.arange(Bk.n), index=pd.MultiIndex.from_arrays([Bk.tk, Bk.D]))
GF = pd.read_parquet(f"{H}/gates_hist.parquet")
lab = {col: nm for nm, col in er.SETUPS}; sig = {}
for e in live.er_registry_cols():
    nm = lab.get(e["col"])
    if nm and nm not in sig: sig[nm] = (0 if e.get("tier") == "core" else 1, -float((e.get("stats") or {}).get("median") or -99))
GF = GF[GF.setup.isin(sig)].copy(); GF["i"] = pos.reindex(pd.MultiIndex.from_arrays([GF.ticker, GF.d])).to_numpy()
GF = GF[GF.i.notna()]; GF["i"] = GF.i.astype(np.int64)
GF["ev_n"] = evn.reindex(pd.MultiIndex.from_arrays([GF.ticker, GF.d])).to_numpy()
M = pd.read_parquet(f"{HDATA}/mtf_rev_signals.parquet"); R15 = pd.read_parquet(f"{HDATA}/rev_15m.parquet"); revset = set(); cov = set()
for df, cols in ((M, ("rev_4h", "rev_1h")), (R15, ("rev_15m",))):
    ds = df.date.astype(str).str[:10].to_numpy(); tk = df.ticker.to_numpy(); cov |= set(tk)
    for col in cols:
        m = df[col].fillna(False).astype(bool).to_numpy(); revset |= set(zip(tk[m], ds[m]))
del M, R15
prevd = pd.Series(Bk.D).groupby(Bk.tk).shift(1).to_numpy(); GF["prev"] = prevd[GF.i.to_numpy()]
GF["echo"] = [((t, d) in revset) or ((t, p) in revset) for t, d, p in zip(GF.ticker, GF.d, GF.prev)]
GF["covered"] = GF.ticker.isin(cov)
veto = (GF.G1_sub200.astype(bool) | GF.G3_vol_extreme.astype(bool) | GF.G4_hurst_smooth.astype(bool) | GF.G5_pinned.astype(bool)
        | (GF.covered & ~GF.echo) | (GF.ev_n <= 1))
OUT["P2_4_candidates"] = {"signal_setups": len(sig), "fires": len(GF), "vetoed_share": round(float(veto.mean()), 4)}
GF = GF[~veto].copy()
GF["mult"] = (np.where(GF.G6_h1_dr.astype(bool), 1.1, 1.0) * np.where(GF.G7_lead_in_lag.astype(bool), 1.15, 1.0)
              * np.where(GF.echo, 1.1, 1.0))
GF["tier"] = GF.setup.map(lambda s: sig[s][0]); GF["negmed"] = GF.setup.map(lambda s: sig[s][1]); GF["negev"] = -GF.ev_n.fillna(0)
GF = GF.sort_values(["d", "tier", "negmed", "negev"]).drop_duplicates(["ticker", "d"])     # one order per ticker-day, its best setup
CAND = {d: g[["ticker", "i", "mult"]].to_numpy() for d, g in GF.groupby("d", sort=False)}
log("candidates after vetoes", len(GF), "days", len(CAND))

o, h, l, c, atrp = Bk.o, Bk.h, Bk.l, Bk.c, Bk.atrp; ends_of = Bk.ends_of; adv = Bk.B.avg_vol_20d.to_numpy(float)


def exit_path(q0, b):
    e = c[q0] * (1 + S_); tr = min(max(atrp[b] * 12.0, 0.15), 0.60); pk = e; hd = e * 0.85; end = min(q0 + 61, ends_of[b])
    for q in range(q0 + 1, end):
        if o[q] <= hd: return q, o[q] / e - 1 - S_
        if l[q] <= hd: return q, -0.15 - S_
        pk = max(pk, h[q]); ts = pk * (1 - tr)
        if o[q] <= ts: return q, o[q] / e - 1 - S_
        if l[q] <= ts: return q, ts / e - 1 - S_
    return end - 1, c[end - 1] / e - 1 - S_


CAL = np.unique(Bk.D[(Bk.D >= "2004-01-02") & (Bk.D <= "2021-12-31")])


def simulate(use_mult=True, live_like=False):
    cash = 100_000.0; peak_eq = cash; openp = {}; pend = []; eq_curve = []; trades = []; last_px = {}
    for t in CAL:
        # 1) fills of pending orders (ranked by placement order), slots bind at fill
        keep = []
        for od in pend:
            tk, b, k, mult, rank = od
            if tk in openp: continue
            if b + k >= ends_of[b]: continue
            q = b + k
            if Bk.D[q] != t: keep.append(od); continue
            if l[q] <= l[b] and c[q] > o[q]:
                if len(openp) < 10:
                    eq = cash + sum(p["sh"] * last_px.get(p["tk"], p["e"]) for p in openp.values())
                    val = eq / 10 * (mult if use_mult else 1.0)
                    if live_like:
                        dd = 1 - eq / peak_eq; val *= 0.25 if dd >= 0.15 else 0.5 if dd >= 0.10 else 0.75 if dd >= 0.05 else 1.0
                        val = min(val, 0.01 * c[q] * adv[q])
                    val = min(val, cash); e = c[q] * (1 + S_)
                    if val > 0:
                        xq, r = exit_path(q, b); sh = val / e; cash -= val
                        openp[tk] = {"tk": tk, "sh": sh, "e": e, "xq": xq, "xd": Bk.D[xq], "r": r, "val": val, "d0": t}
                continue                                           # filled or slot-blocked → order done
            if k < 5: keep.append((tk, b, k + 1, mult, rank))
        pend = keep
        # 2) exits whose exit bar is today
        for tk in [k_ for k_, p in openp.items() if p["xd"] == t]:
            p = openp.pop(tk); cash += p["val"] * (1 + p["r"]); trades.append((p["d0"], t, p["r"] * 100, p["val"]))
        # 3) mark to market (close of today where the ticker traded)
        if t in CLOSE_TODAY:
            ct = CLOSE_TODAY[t]
            for tk in openp:
                if tk in ct: last_px[tk] = ct[tk]
        eq = cash + sum(p["sh"] * last_px.get(p["tk"], p["e"]) for p in openp.values()); peak_eq = max(peak_eq, eq)
        eq_curve.append((t, eq, len(openp)))
        # 4) today's fires become orders for the next 5 bars (MAX_ORDERS live orders)
        if t in CAND and t <= "2021-09-30":
            held = set(openp) | {x[0] for x in pend}; room = 20 - len(pend)
            for tk, b, mult in CAND[t]:
                if room <= 0: break
                if tk in held: continue
                pend.append((tk, int(b), 1, float(mult), 0)); held.add(tk); room -= 1
    return pd.DataFrame(eq_curve, columns=["d", "eq", "n_open"]), pd.DataFrame(trades, columns=["d0", "d1", "ret", "val"])


# closes of held tickers by day: build lazily over the tickers that ever appear as candidates
ctk = set(GF.ticker); mk = np.isin(Bk.tk, list(ctk)) & (Bk.D >= "2004-01-02")
CB = pd.DataFrame({"d": Bk.D[mk], "tk": Bk.tk[mk], "c": c[mk]})
CLOSE_TODAY = {d: dict(zip(g.tk, g.c)) for d, g in CB.groupby("d", sort=False)}; del CB
log("close map ready")

spy = duckdb.connect("/Volumes/QUANT_RESEARCH/source_data/hist_1d/studio_analytics_hist.duckdb", read_only=True).execute(
    "SELECT CAST(date AS VARCHAR)[:10] d, any_value(close) c FROM bars WHERE ticker='SPY' GROUP BY 1 ORDER BY 1").fetchdf()
spy = spy[(spy.d >= "2004-01-02") & (spy.d <= "2021-12-31")].set_index("d").c


def summary(eqc, tr):
    s = eqc.set_index("d").eq; r = s.pct_change().dropna(); yrs = len(s) / 252
    dd = float((s / s.cummax() - 1).min() * 100); cagr = float(((s.iloc[-1] / s.iloc[0]) ** (1 / yrs) - 1) * 100)
    yr = s.groupby(s.index.str[:4]).agg(lambda x: x.iloc[-1]); yr = (yr / yr.shift(1).fillna(s.iloc[0]) - 1) * 100
    sy = spy.groupby(spy.index.str[:4]).agg(lambda x: x.iloc[-1]); sy = (sy / sy.shift(1).fillna(spy.iloc[0]) - 1) * 100
    return {"cagr": round(cagr, 2), "max_dd": round(dd, 2), "sharpe": round(float(r.mean() / r.std() * np.sqrt(252)), 2),
            "final_equity": round(float(s.iloc[-1])), "n_trades": len(tr), "mean_trade_ret": round(float(tr.ret.mean()), 2),
            "win": round(float((tr.ret > 0).mean() * 100), 1), "avg_open_slots": round(float(eqc.n_open.mean()), 2),
            "years": {y: {"book": round(float(yr[y]), 1), "spy_price": round(float(sy.get(y, np.nan)), 1)} for y in yr.index},
            "years_beat_spy": f"{int(sum(yr[y] > sy.get(y, np.inf) for y in yr.index))}/{len(yr)}",
            "spy_cagr_price": round(float(((spy.iloc[-1] / spy.iloc[0]) ** (1 / (len(spy) / 252)) - 1) * 100), 2),
            "spy_max_dd": round(float((spy / spy.cummax() - 1).min() * 100), 2)}


OUT["P2_4"] = {}
for name, um, ll in (("spec_mult", True, False), ("equal_no_mult", False, False), ("live_like_throttle_adv", True, True)):
    eqc, tr = simulate(um, ll); OUT["P2_4"][name] = summary(eqc, tr); eqc.to_parquet(f"{H}/equity_{name}.parquet", index=False)
    log("P2_4", name, {k: v for k, v in OUT["P2_4"][name].items() if k != "years"})
OUT["P2_4"]["note"] = ("spec 'capped at one slot' read as: slot value x multiplier, never more than the free cash; SPY = price "
                       "return (no dividends, ~+1.9 %/yr more with them); variant live_like adds the drawdown throttle and the "
                       "1 % ADV cap of brain/policy.py (not in the spec — reported, not judged)")
json.dump(OUT, open(f"{H}/RESULT_B.json", "w"), indent=1, default=str); log("done")
