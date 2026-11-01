"""SI_VETO_V1 — the sealed run (SPEC.md, 7640231). One run."""
import os, sys, json, time
import numpy as np, pandas as pd
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H)
sys.path.insert(0, f"{RO}/protocol_v2"); sys.path.insert(0, "/Users/sachoki/Desktop/sachoki-desktop/backend")
import logging; logging.disable(logging.WARNING)
from book2 import Book21, block_bound, day_bound                                  # noqa: E402
import edge_replay as er                                                          # noqa: E402
from brain import registry                                                        # noqa: E402
ALPHA = 0.05 / 3
W = {"MINE": ("2018-01-10", "2021-12-31"), "VERIFY": ("2022-01-03", "2024-12-31"), "HOLDOUT": ("2025-01-02", "2026-10-28")}
t0 = time.time(); log = lambda *a: print(f"[{time.time()-t0:5.0f}s]", *a, flush=True)
rng = np.random.default_rng(20261101)

b = Book21(first="2017-06-01", last="2026-10-28"); n = b.n; D = b.D; R2 = b.R2; tk = b.tk; c = b.c
idx = np.arange(n); E = b.ok & np.isfinite(R2); SYM = b.B["sym"].to_numpy()
dvol = c * b.B.avg_vol_20d.to_numpy(float); el = np.flatnonzero(E)
C = pd.DataFrame({"d": D[el], "v": dvol[el], "b": b.band[el], "q": b.aq(el), "r": R2[el]})
C["vq"] = C.groupby("d").v.rank(pct=True).mul(5).clip(upper=4.999).astype(int)
VQ = np.full(n, -1); VQ[el] = C.vq.to_numpy()
cm = C.groupby(["d", "vq", "b", "q"]).r.mean()
SX = np.full(n, np.nan); SX[el] = R2[el] - cm.reindex(pd.MultiIndex.from_arrays([C.d, C.vq, C.b, C.q])).to_numpy(); del C
log("frame + size-matched control", n, len(el))

# ── short interest: DTC and ΔSI quintiles per settlement date over the frame's tickers ──────────────────────────────
S = pd.read_parquet("/Volumes/QUANT_RESEARCH/source_data/short_interest/si.parquet")
S = S[(S.avg_daily_volume > 0) & (S.days_to_cover < 999) & S.ticker.isin(set(SYM))].copy()
S = S.sort_values(["ticker", "settlement_date"]).reset_index(drop=True)
sd = pd.to_datetime(S.settlement_date)
prev_si = S.groupby("ticker").short_interest.shift(); prev_sd = sd.groupby(S.ticker).shift()
S["dsi"] = np.where((sd - prev_sd).dt.days.le(20) & (prev_si > 0), S.short_interest / prev_si - 1, np.nan)
S["dq"] = S.groupby("settlement_date").days_to_cover.rank(pct=True).mul(5).clip(upper=4.999).astype(int)
S["cq"] = S.groupby("settlement_date").dsi.rank(pct=True).mul(5).clip(upper=4.999)
S["kf"] = pd.to_datetime(S.known_from)
log("SI rows on frame tickers", len(S), "settlements", S.settlement_date.nunique())

# join: newest report with known_from STRICTLY before the bar, ≤ 31 days old
U0 = E & np.isfinite(SX) & (D >= "2018-01-10")
ui = np.flatnonzero(U0)
J = pd.DataFrame({"i": ui, "sym": SYM[ui], "dt": pd.to_datetime(D[ui])}).sort_values("dt")
J = pd.merge_asof(J, S[["ticker", "kf", "dq", "cq", "days_to_cover", "dsi"]].sort_values("kf").rename(columns={"ticker": "sym"}),
                  left_on="dt", right_on="kf", by="sym", allow_exact_matches=False, tolerance=pd.Timedelta(days=31), direction="backward")
J = J[J.kf.notna()]
DQ = np.full(n, -1); DQ[J.i.to_numpy()] = J.dq.to_numpy()
CQ = np.full(n, -1); cqv = J.cq.to_numpy(); okc = np.isfinite(cqv); CQ[J.i.to_numpy()[okc]] = cqv[okc].astype(int)
U = U0 & (DQ >= 0)
log("bars with a usable report", int(U.sum()), "of", int(U0.sum()))

# ── pool ─────────────────────────────────────────────────────────────────────────────────────────────────────────────
lab = {col: nm for nm, col in er.SETUPS}; reg = set()
for e in registry.live_edges(direction="long"):
    col = e.get("col"); med = (e.get("stats") or {}).get("median")
    if col in lab and med is not None:
        reg.add(lab[col])
FH = pd.concat([pd.read_parquet(f"{RO}/{v}/fires.parquet") for v in ("edge_hist_v1", "edge_hist_v2")])
FH = FH[FH.setup.isin(reg) & (FH.d >= "2018-01-10") & (FH.d <= "2021-09-30")][["ticker", "d"]]
FL = pd.read_parquet(f"{RO}/udn_confirm_v1/edge_fires.parquet")[["ticker", "d"]]
FL = FL[FL.d > "2021-09-30"]
FI = pd.concat([FH, FL]).drop_duplicates()
pi = b.rows_of("sym", FI.ticker.to_numpy(), FI.d.astype(str).to_numpy()); pi = pi[pi >= 0]
POOL = np.zeros(n, bool); POOL[pi] = True
P = POOL & U
log("pool bars with SI", int(P.sum()), "hist part", int((P & (D <= "2021-09-30")).sum()))

WIN = {w: b.in_window(idx, *r) for w, r in W.items()}; MV = WIN["MINE"] | WIN["VERIFY"]; Y = D.astype("U4")
mean = lambda m: round(float(np.nanmean(SX[m])), 3) if m.any() else None

# ── T0 ───────────────────────────────────────────────────────────────────────────────────────────────────────────────
m = P & WIN["MINE"]
t0r = {"DTC": {q: mean(m & (DQ == q)) for q in range(5)}, "dSI": {q: mean(m & (CQ == q)) for q in range(5)},
       "n_MINE": int(m.sum())}
t0r["DTC_spread"] = round(t0r["DTC"][4] - t0r["DTC"][0], 3); t0r["dSI_spread"] = round(t0r["dSI"][4] - t0r["dSI"][0], 3)
t0r["STOP"] = bool(abs(t0r["DTC_spread"]) < 0.3 and abs(t0r["dSI_spread"]) < 0.3)
log("T0", t0r)


def judge(mask, sign):
    """sign −1 = veto (needs negative), +1 = booster."""
    a = mask & MV; x, d = SX[a], D[a]
    yy = pd.Series(x).groupby(Y[a]).mean(); ys = pd.Series(x * sign).groupby(Y[a]).sum()
    share = float(ys.clip(lower=0).max() / max(ys.clip(lower=0).sum(), 1e-9)) if len(x) else 1.0
    w = {wn: {"n": int((mask & WIN[wn]).sum()), "SX": mean(mask & WIN[wn])} for wn in W}
    bb = block_bound(x, d, ALPHA, side=sign) if len(x) > 50 else np.nan
    db = day_bound(x, d, ALPHA, side=sign) if len(x) > 50 else np.nan
    yrs = int(((yy * sign) > 0).sum())
    mv = {"n": int(a.sum()), "SX": round(float(x.mean()), 3) if len(x) else None, "bound": round(float(bb), 3), "day_bound": round(float(db), 3),
          "years_right_sign": f"{yrs}/{len(yy)}", "max_year_share": round(share, 3), "days": int(len(np.unique(d))),
          "tickers": int(len(np.unique(tk[a]))), "yearly": yy.round(2).to_dict(),
          "bands": {bl: mean(a & (b.band == bd)) for bd, bl in ((0, "$5-21"), (1, "$21-89"), (2, ">=$89"))},
          "adv_q": {int(q): mean(a & (VQ == q)) for q in range(5)}}
    s = lambda v: (v or 0) * sign
    sup = s(mv["SX"]) >= 0.5 and bb * sign > 0 and s(w["MINE"]["SX"]) > 0 and s(w["VERIFY"]["SX"]) > 0 and yrs >= 5 and share <= 0.35 \
          and mv["days"] >= 200 and mv["tickers"] >= 100 and s(w["HOLDOUT"]["SX"]) > 0
    v = "SUPPORTED" if sup else ("WEAK" if (s(mv["SX"]) >= 0.3 and db * sign > 0) else "NULL")
    return {"windows": w, "MV": mv, "verdict": ("NOT JUDGED (T0 STOP) — " + v) if t0r["STOP"] else v}


res = {"spec": "SPEC.md (7640231)", "data": {"si_rows": int(len(S)), "bars_with_report": int(U.sum()), "pool_bars": int(P.sum())}, "T0": t0r, "tests": {}}
for nm, mk, sg in (("H1_DTC_VETO", DQ == 4, -1), ("H2_RISING_SI_VETO", CQ == 4, -1), ("H3_LOW_DTC_BOOSTER", DQ == 0, +1)):
    r = judge(P & mk, sg)
    ii = np.flatnonzero(P & mk & WIN["MINE"]); pl = []
    for _ in range(200):
        j = np.clip(ii + rng.integers(-250, 251, len(ii)), 0, n - 1); ok = (tk[j] == tk[ii]) & U[j]; pl.append(float(SX[j[ok]].mean()))
    r["placebo_MINE"] = {"mean": round(float(np.mean(pl)), 3), "p05": round(float(np.percentile(pl, 5)), 3), "p95": round(float(np.percentile(pl, 95)), 3)}
    res["tests"][nm] = r
    log(nm, r["verdict"], "M/V/H", r["windows"]["MINE"]["SX"], r["windows"]["VERIFY"]["SX"], r["windows"]["HOLDOUT"]["SX"],
        "MV", r["MV"]["SX"], "bound", r["MV"]["bound"], "yrs", r["MV"]["years_right_sign"], "n", r["MV"]["n"], "placebo", r["placebo_MINE"])

# controls: the same sorts on the whole universe (general short-interest anomaly) and on the pool, by window
res["control_universe"] = {wn: {"DTC": {q: mean(U & WIN[wn] & (DQ == q)) for q in range(5)},
                                "dSI": {q: mean(U & WIN[wn] & (CQ == q)) for q in range(5)}} for wn in W}
res["pool_by_window"] = {wn: {"DTC": {q: mean(P & WIN[wn] & (DQ == q)) for q in range(5)},
                              "dSI": {q: mean(P & WIN[wn] & (CQ == q)) for q in range(5)}} for wn in W}
log("universe", res["control_universe"]); log("pool", res["pool_by_window"])
json.dump(res, open(f"{H}/RESULT.json", "w"), indent=1, default=str); log("written")
