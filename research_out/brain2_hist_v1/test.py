"""BRAIN2_HIST_V1 — sealed test (spec.json). usage (repo root):
    taskpolicy -t 2 -l 2 backend/.venv/bin/python research_out/brain2_hist_v1/test.py <seal16> > research_out/brain2_hist_v1/test.out 2>&1"""
import os, sys, json, hashlib, time, gc
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H); ROOT = os.path.dirname(RO)
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]
assert len(sys.argv) > 1 and SEAL == sys.argv[1], f"seal mismatch: spec hashes to {SEAL}"
sys.path[:0] = [f"{ROOT}/backend", f"{RO}/protocol_v2", f"{RO}/hist_1d_v1"]
import numpy as np, pandas as pd, duckdb
import logging; logging.disable(logging.WARNING)
import edge_replay as er
from brain import live
from hbook import HBook, S_
from book2 import Book21, verdict_v3, block_bound, day_demean
from analytics import paths
SPEC = json.load(open(f"{H}/spec.json")); ALPHA = SPEC["tests"]["alpha"]
WIN = {k: tuple(v) for k, v in SPEC["windows"].items() if k in ("MINE", "VERIFY")}
ACC = {"MINE": ("2008-02-01", "2012-12-31"), "VERIFY": ("2013-01-01", "2021-09-30")}
HDATA = "/Volumes/QUANT_RESEARCH/source_data/hist_1d/hist_data"
t0 = time.time(); log = lambda *a: print(f"[{time.time() - t0:6.0f}s]", *a, flush=True)
OUT = {"name": SPEC["name"], "seal": SEAL}

# ── 1. fires + the shared veto layer (CORE_ACCOUNT_HIST_V1, verbatim) ─────────────────────────────────────────────────────────
Bk = HBook(seed=20261113, first="2004-01-02", last="2021-09-30")
pos = pd.Series(np.arange(Bk.n), index=pd.MultiIndex.from_arrays([Bk.tk, Bk.D]))
GCOLS = ["setup", "ticker", "d", "G1_sub200", "G3_vol_extreme", "G4_hurst_smooth", "G5_pinned"]      # no outcome column is read
GF = pd.read_parquet(f"{RO}/phase2_hist_v1/gates_hist.parquet", columns=GCOLS)
GF["i"] = pos.reindex(pd.MultiIndex.from_arrays([GF.ticker, GF.d])).to_numpy(); GF = GF[GF.i.notna()].copy(); GF["i"] = GF.i.astype(np.int64)
EV = pd.read_parquet(f"{HDATA}/evidence.parquet", columns=["ticker", "date", "ev_n"]); EV["d"] = EV.date.astype(str).str[:10]
GF["ev_n"] = pd.Series(EV.ev_n.to_numpy(float), index=pd.MultiIndex.from_arrays([EV.ticker, EV.d])).reindex(
    pd.MultiIndex.from_arrays([GF.ticker, GF.d])).to_numpy(); del EV
M = pd.read_parquet(f"{HDATA}/mtf_rev_signals.parquet"); R15 = pd.read_parquet(f"{HDATA}/rev_15m.parquet"); revset = set(); cov = set()
for df, cols in ((M, ("rev_4h", "rev_1h")), (R15, ("rev_15m",))):
    ds = df.date.astype(str).str[:10].to_numpy(); tk_ = df.ticker.to_numpy(); cov |= set(tk_)
    for col in cols:
        m = df[col].fillna(False).astype(bool).to_numpy(); revset |= set(zip(tk_[m], ds[m]))
del M, R15
prevd = pd.Series(Bk.D).groupby(Bk.tk).shift(1).to_numpy(); GF["prev"] = prevd[GF.i.to_numpy()]
GF["echo"] = [((t, d) in revset) or ((t, p) in revset) for t, d, p in zip(GF.ticker, GF.d, GF.prev)]
GF["covered"] = GF.ticker.isin(cov); del revset
veto = (GF.G1_sub200.astype(bool) | GF.G3_vol_extreme.astype(bool) | GF.G4_hurst_smooth.astype(bool) | GF.G5_pinned.astype(bool)
        | (GF.covered & ~GF.echo) | (GF.ev_n <= 1))
GV = GF[~veto & (GF.d >= "2008-02-01")].copy(); del GF; gc.collect()
log("fires after vetoes from 2008-02", len(GV))

# ── 2. arms ──────────────────────────────────────────────────────────────────────────────────────────────────────────────────
lab = {col: nm for nm, col in er.SETUPS}; sig = {}
for e in live.er_registry_cols():
    nm = lab.get(e["col"])
    if nm and nm not in sig:
        sig[nm] = (0 if e.get("tier") == "core" else 1, -float((e.get("stats") or {}).get("median") or -99))
BL = pd.read_parquet(os.path.join(paths.LAKE, "beliefs.parquet"), columns=["as_of", "signal", "cls", "days", "longrun_idio", "p_level_idio"])
BL = BL[BL.signal.str.startswith("EDGE:")].copy(); BL["as_of"] = BL.as_of.astype(str).str[:10]; BL["label"] = BL.signal.str[5:]
E = set(BL.label); norm = lambda s: s.replace(" 🟡watch", "")
mp = {s: (s if s in E else norm(s)) for s in GV.setup.unique() if (s in E or norm(s) in E)}
TT = pd.read_parquet(os.path.join(paths.LAKE, "tournament.parquet"), columns=["as_of", "signal", "F", "mu", "sd"])
TT = TT[(TT.F == "F6_ensemble") & TT.signal.str.startswith("EDGE:")].copy(); TT["as_of"] = TT.as_of.astype(str).str[:10]
TT["label"] = TT.signal.str[5:]; TT["z"] = TT.mu / TT.sd
snaps = np.sort(BL.as_of.unique())
GV["label"] = GV.setup.map(mp)
GV["S"] = snaps[np.searchsorted(snaps, GV.d.to_numpy(), side="left") - 1]            # latest snapshot strictly before d
assert (GV.S < GV.d).all()
el = BL[(BL.longrun_idio > 0) & (BL.cls == "static") & (BL.days >= 100)]
elset = set(zip(el.as_of, el.label))
GV["b1"] = GV.setup.isin(sig)
GV["b2"] = [(s, l) in elset for s, l in zip(GV.S, GV.label)]
mi = pd.MultiIndex.from_arrays([GV.S.to_numpy(), GV.label.fillna("").to_numpy()])
GV["z"] = TT.set_index(["as_of", "label"]).z.reindex(mi).to_numpy()
GV["pli"] = BL.set_index(["as_of", "label"]).p_level_idio.reindex(mi).to_numpy()
GV["negev"] = -GV.ev_n.fillna(0)
OUT["arms"] = {"B1_setups": sorted(sig), "n_B1_setups": len(sig), "mapped_setups": len(mp),
               "B2_eligible_by_year": {y: sorted(g[g.as_of == g.as_of.max()].label) for y, g in el[el.as_of <= "2021-09-30"].groupby(el.as_of.str[:4])}}
log("B1 setups", len(sig), "| B2 fires", int(GV.b2.sum()), "B1 fires", int(GV.b1.sum()), "| z missing on B2", int((GV.b2 & GV.z.isna()).sum()))

# ── 3. H2 — the account (CORE_ACCOUNT_HIST_V1 engine, verbatim) ─────────────────────────────────────────────────────────────
o, h, l, c, atrp = Bk.o, Bk.h, Bk.l, Bk.c, Bk.atrp; ends_of = Bk.ends_of


def exit_path(q0, b):
    e = c[q0] * (1 + S_); tr = min(max(atrp[b] * 12.0, 0.15), 0.60); pk = e; hd = e * 0.85; end = min(q0 + 61, ends_of[b])
    for q in range(q0 + 1, end):
        if o[q] <= hd: return q, o[q] / e - 1 - S_
        if l[q] <= hd: return q, -0.15 - S_
        pk = max(pk, h[q]); ts = pk * (1 - tr)
        if o[q] <= ts: return q, o[q] / e - 1 - S_
        if l[q] <= ts: return q, ts / e - 1 - S_
    return end - 1, c[end - 1] / e - 1 - S_


CALALL = np.unique(Bk.D[(Bk.D >= "2004-01-02") & (Bk.D <= "2021-09-30")])


def simulate(CAND, lo, hi):
    cash = 100_000.0; openp = {}; pend = []; eq_curve = []; trades = []
    for t in CALALL[(CALALL >= lo) & (CALALL <= hi)]:
        keep = []
        for od in pend:
            tk, b, k = od
            if tk in openp or b + k >= ends_of[b]: continue
            q = b + k
            if Bk.D[q] != t: keep.append(od); continue
            if l[q] <= l[b] and c[q] > o[q]:
                if len(openp) < 10:
                    eq = cash + sum(p["sh"] * c[p["j"]] for p in openp.values()); val = min(eq / 10, cash); e = c[q] * (1 + S_)
                    if val > 0:
                        xq, r = exit_path(q, b); cash -= val
                        openp[tk] = {"sh": val / e, "xq": xq, "xd": Bk.D[xq], "r": r, "val": val, "j": q}
                continue
            if k < 5: keep.append((tk, b, k + 1))
        pend = keep
        for tk in [k_ for k_, p in openp.items() if p["xd"] == t]:
            p = openp.pop(tk); cash += p["val"] * (1 + p["r"]); trades.append(p["r"] * 100)
        for p in openp.values():
            j = p["j"]
            while j + 1 <= p["xq"] and Bk.D[j + 1] <= t: j += 1
            p["j"] = j
        eq_curve.append((t, cash + sum(p["sh"] * c[p["j"]] for p in openp.values()), len(openp)))
        if t in CAND:
            held = set(openp) | {x[0] for x in pend}; room = 20 - len(pend)
            for tk, b in CAND[t]:
                if room <= 0: break
                if tk in held: continue
                pend.append((tk, int(b), 1)); held.add(tk); room -= 1
    return pd.DataFrame(eq_curve, columns=["d", "eq", "n_open"]), np.array(trades)


def cand(sub, keys):
    sub = sub.sort_values(["d", *keys]).drop_duplicates(["ticker", "d"])
    return {d: g[["ticker", "i"]].to_numpy() for d, g in sub.groupby("d", sort=False)}


spy = duckdb.connect("/Volumes/QUANT_RESEARCH/source_data/hist_1d/studio_analytics_hist.duckdb", read_only=True).execute(
    "SELECT CAST(date AS VARCHAR)[:10] d, any_value(close) c FROM bars WHERE ticker='SPY' GROUP BY 1 ORDER BY 1").fetchdf().set_index("d").c
r_spy = spy.pct_change()
w_vt = (0.16 / (r_spy.rolling(20, min_periods=20).std() * np.sqrt(252))).clip(upper=1.0).shift(1)
r_vt = (w_vt * r_spy)
try:
    dv = pd.read_parquet(f"{RO}/e1_account_v1/data/spy_div.parquet").groupby("ex_dividend_date").cash_amount.sum()
    dv.index = dv.index.astype(str).str[:10]; r_tr = (spy + dv.reindex(spy.index).fillna(0.0)) / spy.shift(1) - 1
    w_tr = (0.16 / (r_tr.rolling(20, min_periods=20).std() * np.sqrt(252))).clip(upper=1.0).shift(1); r_vt_tr = w_tr * r_tr
except Exception as ex:
    r_tr = r_vt_tr = None; log("no dividends", ex)


def sharpe(r): r = r.dropna(); return float(r.mean() / r.std() * np.sqrt(252)) if len(r) > 20 and r.std() > 0 else float("nan")
def cagr_r(r): r = r.dropna(); return float(((1 + r).prod() ** (252 / max(len(r), 1)) - 1) * 100)
def maxdd_r(r): v = (1 + r.dropna()).cumprod(); return float((v / v.cummax() - 1).min() * 100)


def summ(eqc, tr):
    s = eqc.set_index("d")["eq"]; r = s.pct_change().dropna()
    yr = s.groupby(s.index.str[:4]).agg(lambda x: x.iloc[-1]); yr = (yr / yr.shift(1).fillna(s.iloc[0]) - 1) * 100
    return {"cagr": round(float(((s.iloc[-1] / s.iloc[0]) ** (252 / len(s)) - 1) * 100), 2), "sharpe": round(sharpe(r), 3),
            "max_dd": round(float((s / s.cummax() - 1).min() * 100), 2), "n_trades": int(len(tr)),
            "mean_trade": round(float(tr.mean()), 2) if len(tr) else None, "win": round(float((tr > 0).mean() * 100), 1) if len(tr) else None,
            "avg_open": round(float(eqc.n_open.mean()), 2), "years": {y: round(float(v), 1) for y, v in yr.items()}}, r


A1 = GV[GV.b1].copy(); A1["tier"] = A1.setup.map(lambda s: sig[s][0]); A1["negmed"] = A1.setup.map(lambda s: sig[s][1])
A2 = GV[GV.b2].copy(); A2["negz"] = (-A2.z).fillna(99.0); A2["negpl"] = (-A2.pli).fillna(99.0)
CB1 = cand(A1, ["tier", "negmed", "negev"]); CB2 = cand(A2, ["negz", "negev"]); CB2K = cand(A2, ["negpl", "negev"])
OUT["H2_windows"] = {}; RS = {}
for w, (lo, hi) in ACC.items():
    res = {}
    for nm, CD in (("B1", CB1), ("B2", CB2), ("B2_KALMAN", CB2K)):
        eqc, tr = simulate(CD, lo, hi); res[nm], RS[(w, nm)] = summ(eqc, tr)
        eqc.to_parquet(f"{H}/equity_{w}_{nm}.parquet", index=False); log("H2", w, nm, {k: v for k, v in res[nm].items() if k != "years"})
    idx = RS[(w, "B1")].index
    sel = lambda r_: r_[(r_.index >= lo) & (r_.index <= hi)]
    res["VOLTGT_SPY"] = {"sharpe": round(sharpe(sel(r_vt)), 3), "cagr": round(cagr_r(sel(r_vt)), 2), "max_dd": round(maxdd_r(sel(r_vt)), 2)}
    res["SPY"] = {"sharpe": round(sharpe(sel(r_spy)), 3), "cagr": round(cagr_r(sel(r_spy)), 2), "max_dd": round(maxdd_r(sel(r_spy)), 2)}
    if r_tr is not None:
        res["VOLTGT_SPY_TR"] = {"sharpe": round(sharpe(sel(r_vt_tr)), 3), "cagr": round(cagr_r(sel(r_vt_tr)), 2)}
        res["SPY_TR"] = {"sharpe": round(sharpe(sel(r_tr)), 3), "cagr": round(cagr_r(sel(r_tr)), 2)}
    yv = sel(r_vt).groupby(sel(r_vt).index.str[:4]).apply(lambda x: (1 + x).prod() - 1) * 100
    ys = sel(r_spy).groupby(sel(r_spy).index.str[:4]).apply(lambda x: (1 + x).prod() - 1) * 100
    res["years_VOLTGT_SPY"] = {y: [round(float(yv[y]), 1), round(float(ys[y]), 1)] for y in yv.index}
    dfr = pd.concat([RS[(w, "B2")], RS[(w, "B1")]], axis=1, keys=["b2", "b1"]).dropna(); diff = (dfr.b2 - dfr.b1).to_numpy()
    lb = block_bound(diff, dfr.index.to_numpy(), ALPHA, side=+1)
    res["diff_daily_mean_bp"] = round(float(diff.mean() * 1e4), 3); res["diff_block_lb_bp"] = round(float(lb * 1e4), 3)
    res["test"] = {"sharpe_B2_gt_B1": res["B2"]["sharpe"] > res["B1"]["sharpe"], "sharpe_B2_gt_VOLTGT": res["B2"]["sharpe"] > res["VOLTGT_SPY"]["sharpe"],
                   "diff_lb_gt_0": lb > 0}
    res["PASS"] = all(res["test"].values())
    if w == "VERIFY":
        pc, ps = [], []
        for sd in range(1, 21):
            A2r = A2.assign(rk=np.random.default_rng(sd).random(len(A2)))
            eqc, tr = simulate(cand(A2r, ["rk"]), lo, hi); s_, _ = summ(eqc, tr); pc.append(s_["cagr"]); ps.append(s_["sharpe"])
        res["B2_placebo"] = {"cagr_p10_med_p90": [round(float(np.percentile(pc, q)), 2) for q in (10, 50, 90)],
                             "sharpe_p10_med_p90": [round(float(np.percentile(ps, q)), 3) for q in (10, 50, 90)]}
        log("H2 placebo", res["B2_placebo"])
    log("H2", w, "VOLTGT", res["VOLTGT_SPY"], "SPY", res["SPY"], "diff bp", res["diff_daily_mean_bp"], "lb", res["diff_block_lb_bp"], "PASS", res["PASS"])
    OUT["H2_windows"][w] = res
json.dump(OUT, open(f"{H}/RESULT.json", "w"), indent=1, ensure_ascii=False, default=str)        # checkpoint

# ── 4. H1 — fire level on the Book21 stitched frame ─────────────────────────────────────────────────────────────────────────
U = GV[GV.b1 | GV.b2].groupby(["ticker", "d"], sort=False).agg(b1=("b1", "any"), b2=("b2", "any")).reset_index()
del Bk, o, h, l, c, atrp, ends_of, A1, A2, CB1, CB2, CB2K, GV, prevd, pos; gc.collect()
bk = Book21(first="2007-06-01", last="2021-12-31")
M2 = bk.market_excess(); R2 = bk.R2
P = pd.Series(np.arange(bk.n), index=pd.MultiIndex.from_arrays([bk.B.series.astype(str).to_numpy(), bk.D.astype(str)])); P = P[~P.index.duplicated()]
rows = P.reindex(pd.MultiIndex.from_arrays([U.ticker.astype(str).to_numpy(), U.d.astype(str).to_numpy()])).to_numpy()
OUT["H1_join"] = round(float(np.isfinite(rows).mean()), 4)
U = U[np.isfinite(rows)].copy(); U["row"] = rows[np.isfinite(rows)].astype(np.int64)
U = U[bk.ok[U.row] & np.isfinite(M2[U.row]) & np.isfinite(R2[U.row])].copy()
U["M2"] = M2[U.row]; U["R2"] = R2[U.row]; U["tk"] = bk.tk[U.row]; U["close"] = bk.B.close.to_numpy(float)[U.row]
U["band"] = np.where(U.close >= 89, "≥89", np.where(U.close >= 21, "21-89", "<21"))
OUT["H1"] = {}
for w, (lo, hi) in WIN.items():
    X = U[bk.in_window(U.row.to_numpy(), lo, hi)].copy()
    X["x"] = day_demean(X.M2.to_numpy(), X.d.to_numpy(), X.b1.to_numpy())
    Y = X[X.b2 & np.isfinite(X.x)]
    v = verdict_v3(Y.x.to_numpy(), Y.x.to_numpy(), Y.d.to_numpy(), Y.tk.to_numpy(), ALPHA, side=+1)
    v.update({"B2_M2": round(float(X.M2[X.b2].mean()), 3), "B2_M2_median": round(float(X.M2[X.b2].median()), 3),
              "B1_M2": round(float(X.M2[X.b1].mean()), 3), "B1_M2_median": round(float(X.M2[X.b1].median()), 3),
              "B2_raw": round(float(X.R2[X.b2].mean()), 3), "B1_raw": round(float(X.R2[X.b1].mean()), 3),
              "B2_only_x": round(float(Y.x[~Y.b1].mean()), 3), "B2_shared_x": round(float(Y.x[Y.b1].mean()), 3),
              "B2_only_share": round(float((~Y.b1).mean()), 3),
              "bands_x": {b: [round(float(g.x.mean()), 3), round(float(g.x.median()), 3), int(len(g))] for b, g in Y.groupby("band")},
              "years_x": {y: round(float(g.x.mean()), 3) for y, g in Y.groupby(Y.d.str[:4])}})
    OUT["H1"][w] = v
    log("H1", w, {k: v.get(k) for k in ("n", "days", "tickers", "mkt_mean", "mkt_median", "block_bound", "day_bound", "years_sign", "verdict",
                                       "B2_M2", "B1_M2", "B2_only_x", "B2_shared_x")})

# ── 5. verdicts ──────────────────────────────────────────────────────────────────────────────────────────────────────────────
ft = OUT["H1"]["VERIFY"].get("mkt_mean")
OUT["first_test"] = {"H1_VERIFY_mean": ft, "threshold": 0.19, "stop": bool(ft is None or ft < 0.19)}
if OUT["first_test"]["stop"]:
    OUT["verdicts"] = {"H1": "NULL (STOPPED by the first test)", "H2": "NULL (STOPPED; descriptive " + ("PASS" if OUT["H2_windows"]["VERIFY"]["PASS"] else "FAIL") + ")"}
else:
    OUT["verdicts"] = {"H1": OUT["H1"]["VERIFY"]["verdict"], "H2": "PASS" if OUT["H2_windows"]["VERIFY"]["PASS"] else "FAIL"}
OUT["BUILD"] = bool(OUT["verdicts"]["H1"].startswith("SUPPORTED") and OUT["verdicts"]["H2"] == "PASS")
OUT["secs"] = round(time.time() - t0)
json.dump(OUT, open(f"{H}/RESULT.json", "w"), indent=1, ensure_ascii=False, default=str)
log("first test", OUT["first_test"]); log("verdicts", OUT["verdicts"], "BUILD", OUT["BUILD"])
