"""INSIDER_HIST_V1 — the sealed run (SPEC.md, ce6e056). One run."""
import os, sys, json, time, re
import numpy as np, pandas as pd
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H)
sys.path.insert(0, f"{RO}/protocol_v2"); sys.path.insert(0, "/Users/sachoki/Desktop/sachoki-desktop/backend")
import logging; logging.disable(logging.WARNING)
from book2 import Book21, block_bound, day_bound                                  # noqa: E402
import edge_replay as er                                                          # noqa: E402
from brain import registry                                                        # noqa: E402
ALPHA = 0.05 / 5
W = {"MINE": ("2006-01-03", "2012-12-31"), "VERIFY": ("2013-01-02", "2021-12-31"), "HOLDOUT": ("2022-01-03", "2026-06-30")}
t0 = time.time(); log = lambda *a: print(f"[{time.time()-t0:5.0f}s]", *a, flush=True)
rng = np.random.default_rng(20261101)

b = Book21(first="2004-01-02", last="2026-10-28"); n = b.n; D = b.D; R2 = b.R2; tk = b.tk; c = b.c
idx = np.arange(n); E = b.ok & np.isfinite(R2)
sp = np.r_[False, tk[1:] == tk[:-1]]; start = np.maximum.accumulate(np.where(~sp, idx, 0)); pos = idx - start
dvol = c * b.B.avg_vol_20d.to_numpy(float); el = np.flatnonzero(E)
C = pd.DataFrame({"d": D[el], "v": dvol[el], "b": b.band[el], "q": b.aq(el), "r": R2[el]})
C["vq"] = C.groupby("d").v.rank(pct=True).mul(5).clip(upper=4.999).astype(int)
VQ = np.full(n, -1); VQ[el] = C.vq.to_numpy()
cm = C.groupby(["d", "vq", "b", "q"]).r.mean()
SX = np.full(n, np.nan); SX[el] = R2[el] - cm.reindex(pd.MultiIndex.from_arrays([C.d, C.vq, C.b, C.q])).to_numpy(); del C
hi252 = np.where(pos >= 251, pd.Series(c).rolling(252).max().to_numpy(), np.nan)
cal = np.unique(D)
log("frame + size-matched control")

F = pd.read_parquet("/Volumes/QUANT_RESEARCH/source_data/sec/form345/form345_ps.parquet")
F = F[F.DOCUMENT_TYPE.isin(["4", "4/A"]) & F.filing_date.notna() & F.ISSUERTRADINGSYMBOL.notna()].copy()
rel = F.RPTOWNER_RELATIONSHIP.fillna("")
F = F[rel.str.contains("Director|Officer", case=False)].copy()
F["sym"] = F.ISSUERTRADINGSYMBOL.str.upper().str.strip().str.replace(r"[^A-Z0-9.]", "", regex=True)
title = F.RPTOWNER_TITLE.fillna("")
F["ceo"] = title.str.contains(r"CEO|Chief Executive|CFO|Chief Financial|President", case=False, regex=True)
def per_filing(df):
    g = df.groupby(["ACCESSION_NUMBER"]).agg(sym=("sym", "first"), fd=("filing_date", "first"), owner=("RPTOWNERCIK", "first"),
                                              ceo=("ceo", "max"), value=("value", "sum"), shares=("TRANS_SHARES", "sum"),
                                              after=("SHRS_OWND_FOLWNG_TRANS", "max")).reset_index()
    return g
P = per_filing(F[(F.TRANS_CODE == "P") & (F.TRANS_ACQUIRED_DISP_CD == "A") & (F.value > 0)])
S = per_filing(F[(F.TRANS_CODE == "S") & (F.value > 0)])
log("purchase filings", len(P), "sale filings", len(S))

def signal_rows(df):
    nxt = cal[np.minimum(np.searchsorted(cal, df.fd.to_numpy(), side="right"), len(cal) - 1)]
    r = b.rows_of("sym", df.sym.to_numpy(), nxt)
    ok = (r >= 0) & (nxt > df.fd.to_numpy())
    return np.where(ok, r, -1)
P["i"] = signal_rows(P); S["i"] = signal_rows(S)
P = P[P.i >= 0].sort_values(["sym", "fd"]).reset_index(drop=True)
log("purchase filings on frame", len(P))

# I1 cluster: ≥2 distinct owners within 30 calendar days, value ≥ $100k; one event per ticker per 30 days
P["fdt"] = pd.to_datetime(P.fd)
ev1 = []
for sym, g in P.groupby("sym", sort=False):
    last_ev = None
    rows = g.to_dict("records")
    for k, r in enumerate(rows):
        win = [x for x in rows[:k + 1] if (r["fdt"] - x["fdt"]).days <= 30]
        if len({x["owner"] for x in win}) >= 2 and sum(x["value"] for x in win) >= 100_000:
            if last_ev is None or (r["fdt"] - last_ev).days > 30:
                ev1.append(r["i"]); last_ev = r["fdt"]
I1 = np.zeros(n, bool); I1[np.array(ev1, dtype=np.int64)] = True
I2 = np.zeros(n, bool); I2[P[P.ceo & (P.value >= 50_000)].i.to_numpy()] = True
pct = P.shares / (P.after - P.shares).where(lambda s: s > 0)
I3 = np.zeros(n, bool); I3[P[(P.value >= 1_000_000) | (pct >= 0.10)].i.to_numpy()] = True
I4 = (I1 | I2) & (c <= 0.8 * hi252)
SELL = np.zeros(n, bool); SELL[S[(S.i >= 0) & (S.value >= 100_000)].i.to_numpy()] = True
SIG = {"I1_CLUSTER": I1, "I2_CEO_CFO": I2, "I3_BIG": I3, "I4_DIP_BUY": I4}
WIN = {w: b.in_window(idx, *r) for w, r in W.items()}; MV = WIN["MINE"] | WIN["VERIFY"]
U = E & np.isfinite(SX); Y = D.astype("U4")
log({k: int((v & U).sum()) for k, v in SIG.items()})

def stats(m):
    a = m & MV; x, d = SX[a], D[a]
    yy = pd.Series(x).groupby(Y[a]).mean(); ys = pd.Series(x).groupby(Y[a]).sum()
    share = float(ys.clip(lower=0).max() / max(ys.clip(lower=0).sum(), 1e-9)) if len(x) else 1.0
    w = {wn: {"n": int((m & WIN[wn]).sum()), "SX": round(float(np.nanmean(SX[m & WIN[wn]])), 3) if (m & WIN[wn]).any() else None,
              "A2": round(float(np.nanmean(b.A2[m & WIN[wn]])), 3) if (m & WIN[wn]).any() else None} for wn in W}
    bb = block_bound(x, d, ALPHA) if len(x) > 50 else np.nan; db = day_bound(x, d, ALPHA) if len(x) > 50 else np.nan
    mv = {"n": int(a.sum()), "SX": round(float(x.mean()), 3) if len(x) else None, "block_bound": round(float(bb), 3), "day_bound": round(float(db), 3),
          "years_pos": f"{int((yy > 0).sum())}/{len(yy)}", "max_year_share": round(share, 3), "days": int(len(np.unique(d))),
          "tickers": int(len(np.unique(tk[a]))), "yearly": yy.round(2).to_dict(),
          "bands": {bl: round(float(np.nanmean(SX[a & (b.band == bd)])), 3) for bd, bl in ((0, "$5-21"), (1, "$21-89"), (2, ">=$89"))},
          "adv_q": {int(q): round(float(np.nanmean(SX[a & (VQ == q)])), 3) for q in range(5) if (a & (VQ == q)).any()}}
    sup = (mv["SX"] or -9) >= 0.5 and bb > 0 and (w["MINE"]["SX"] or -9) > 0 and (w["VERIFY"]["SX"] or -9) > 0 and int(mv["years_pos"].split("/")[0]) >= 11 \
          and share <= 0.25 and mv["days"] >= 200 and mv["tickers"] >= 100
    v = "SUPPORTED" if sup else ("WEAK" if ((mv["SX"] or -9) >= 0.3 and db > 0) else "NULL")
    return w, mv, v

res = {"spec": "SPEC.md (ce6e056)", "data": {"purchase_filings": int(len(P)), "sale_filings": int(len(S))}, "T0": {}, "tests": {}}
for nm, Sg in SIG.items():
    m = Sg & U & WIN["MINE"]
    res["T0"][nm] = {"n": int(m.sum()), "SX": round(float(np.nanmean(SX[m])), 3) if m.any() else None}
res["T0"]["STOP"] = not any((v["SX"] or -9) >= 0.3 for k, v in res["T0"].items() if k != "STOP")
log("T0", res["T0"])
for nm, Sg in SIG.items():
    w, mv, v = stats(Sg & U)
    ii = np.flatnonzero(Sg & U & WIN["MINE"]); pl = []
    for _ in range(200):
        j = np.clip(ii + rng.integers(-250, 251, len(ii)), 0, n - 1); ok = (tk[j] == tk[ii]) & U[j]; pl.append(float(SX[j[ok]].mean()))
    res["tests"][nm] = {"windows": w, "MV": mv, "placebo_MINE": {"mean": round(float(np.mean(pl)), 3), "p95": round(float(np.percentile(pl, 95)), 3)},
                        "verdict": ("NOT JUDGED (T0 STOP) — " + v) if res["T0"]["STOP"] else v}
    log(nm, res["tests"][nm]["verdict"], "M/V/H", w["MINE"]["SX"], w["VERIFY"]["SX"], w["HOLDOUT"]["SX"], "MV", mv["SX"], "bb", mv["block_bound"], "yrs", mv["years_pos"], "n", mv["n"])

# H5 booster inside the RANK_POOL pool (2006-21)
lab = {col: nm for nm, col in er.SETUPS}; reg = {}
for e in registry.live_edges(direction="long"):
    col = e.get("col"); med = (e.get("stats") or {}).get("median")
    if col in lab and med is not None and lab[col] not in reg:
        reg[lab[col]] = 1
FI = pd.concat([pd.read_parquet(f"{RO}/{v}/fires.parquet") for v in ("edge_hist_v1", "edge_hist_v2")]).drop_duplicates()
FI = FI[FI.setup.isin(reg)].drop_duplicates(["ticker", "d"])
FI["i"] = b.rows_of("sym", FI.ticker.to_numpy(), FI.d.to_numpy()); FI = FI[(FI.i >= 0)]
FI = FI[U[FI.i.to_numpy()] & (FI.d >= "2006-01-03")].copy()
CL = P[P.i.isin(ev1)][["sym", "fdt"]]
FI["dt"] = pd.to_datetime(FI.d)
j = pd.merge_asof(FI.sort_values("dt"), CL.rename(columns={"sym": "ticker", "fdt": "cl"}).sort_values("cl"), left_on="dt", right_on="cl", by="ticker", direction="backward")
j["flag"] = j.cl.notna() & ((j.dt - j.cl).dt.days.between(1, 30))
j["SX"] = SX[j.i.to_numpy()]; j["win"] = np.where(b.in_window(j.i.to_numpy(), *W["MINE"]), "MINE", np.where(b.in_window(j.i.to_numpy(), *W["VERIFY"]), "VERIFY", ""))
dd = j[j.win != ""].groupby(["d", "flag"]).SX.mean().unstack()
dd = dd.dropna()
diff = (dd[True] - dd[False]) if len(dd) else pd.Series(dtype=float)
h5 = {"days_with_both": int(len(diff)), "flagged_events": int(j[(j.win != "") & j.flag].shape[0]),
      "MV": round(float(diff.mean()), 3) if len(diff) else None,
      "MINE": round(float(diff[diff.index < "2013"].mean()), 3) if len(diff) else None, "VERIFY": round(float(diff[diff.index >= "2013"].mean()), 3) if len(diff) else None,
      "block_bound": round(block_bound(diff.to_numpy(), diff.index.to_numpy(), ALPHA), 3) if len(diff) > 50 else None}
res["tests"]["H5_BOOSTER"] = {**h5, "verdict": ("NOT JUDGED (T0 STOP)" if res["T0"]["STOP"] else
                               ("SUPPORTED" if (h5["MV"] or -9) >= 0.5 and (h5["block_bound"] or -9) > 0 and (h5["MINE"] or -9) > 0 and (h5["VERIFY"] or -9) > 0 and h5["days_with_both"] >= 200 else
                                ("WEAK" if (h5["MV"] or -9) >= 0.3 else "NULL")))}
log("H5", res["tests"]["H5_BOOSTER"])
ms = SELL & U
res["descriptive_sells"] = {w: round(float(np.nanmean(SX[ms & WIN[w]])), 3) for w in W}
log("sells", res["descriptive_sells"])
json.dump(res, open(f"{H}/RESULT.json", "w"), indent=1, default=str); log("written")
