"""SIZE_VS_TRAP_V1 — the sealed run (SPEC.md, 0e430c0). One run."""
import os, sys, json, time
import numpy as np, pandas as pd
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H)
sys.path.insert(0, f"{RO}/protocol_v2"); sys.path.insert(0, "/Users/sachoki/Desktop/sachoki-desktop/backend")
import logging; logging.disable(logging.WARNING)
from book2 import Book21, block_bound, day_bound                                  # noqa: E402
import edge_replay as er                                                          # noqa: E402
from brain import registry                                                        # noqa: E402
ALPHA = 0.05 / 2
W = {"MINE": ("2004-01-02", "2012-12-31"), "VERIFY": ("2013-01-02", "2021-09-30")}
t0 = time.time(); log = lambda *a: print(f"[{time.time()-t0:5.0f}s]", *a, flush=True)
rng = np.random.default_rng(20261101)

b = Book21(first="2004-01-02", last="2026-10-28"); n = b.n; D = b.D; R2 = b.R2; tk = b.tk
idx = np.arange(n); E = b.ok & np.isfinite(R2)
# size-matched control: date × ADV$ quintile (per day) × price band × ATR quintile
dvol = b.c * b.B.avg_vol_20d.to_numpy(float)
el = np.flatnonzero(E)
C = pd.DataFrame({"d": D[el], "v": dvol[el], "b": b.band[el], "q": b.aq(el), "r": R2[el]})
C["vq"] = C.groupby("d").v.rank(pct=True).mul(5).clip(upper=4.999).astype(int)
VQ = np.full(n, -1); VQ[el] = C.vq.to_numpy()
cm = C.groupby(["d", "vq", "b", "q"]).r.mean()
SX = np.full(n, np.nan)
SX[el] = R2[el] - cm.reindex(pd.MultiIndex.from_arrays([C.d, C.vq, C.b, C.q])).to_numpy()
del C
log("control built", len(el))

lab = {col: nm for nm, col in er.SETUPS}; reg = {}
for e in registry.live_edges(direction="long"):
    col = e.get("col"); med = (e.get("stats") or {}).get("median")
    if col in lab and med is not None and lab[col] not in reg:
        reg[lab[col]] = (float(med), e.get("tier") == "core")
FI = pd.concat([pd.read_parquet(f"{RO}/{v}/fires.parquet") for v in ("edge_hist_v1", "edge_hist_v2")]).drop_duplicates()
FI = FI[FI.setup.isin(reg)].copy()
FI["med"] = FI.setup.map(lambda s: reg[s][0]); FI["core"] = FI.setup.map(lambda s: reg[s][1])
FI = FI.sort_values(["ticker", "d", "med", "core"], ascending=[True, True, False, False]).drop_duplicates(["ticker", "d"]).reset_index(drop=True)
FI["i"] = b.rows_of("sym", FI.ticker.to_numpy(), FI.d.to_numpy()); FI = FI[FI.i >= 0].copy()
FI = FI[E[FI.i.to_numpy()]].copy(); i = FI.i.to_numpy()
FI["SX"] = SX[i]; FI["R2"] = R2[i]; FI["vq"] = VQ[i]; FI["band"] = b.band[i]; FI["y"] = FI.d.str[:4]
FI["win"] = np.where(b.in_window(i, *W["MINE"]), "MINE", np.where(b.in_window(i, *W["VERIFY"]), "VERIFY", ""))
FI = FI[FI.win != ""].copy()
log("pool", len(FI), FI.win.value_counts().to_dict())

res = {"spec": "SPEC.md (0e430c0)", "pool": int(len(FI))}
m = FI[FI.win == "MINE"]
sxm = float(m.SX.mean())
res["T0"] = {"SX_MINE": round(sxm, 3), "n": int(len(m)),
             "STOP": bool(sxm > -0.3), "label": "TRAP continues" if sxm <= -0.3 else ("SIZE" if abs(sxm) < 0.3 else "SIGNALS ADD VALUE")}
log("T0", res["T0"])

# placebo: same tickers on random other eligible days (±250 bars), MINE
def placebo(df, draws=200):
    ii = df.i.to_numpy(); out = []
    for _ in range(draws):
        j = ii + rng.integers(-250, 251, len(ii))
        j = np.clip(j, 0, n - 1); ok = (tk[j] == tk[ii]) & E[j] & np.isfinite(SX[j])
        out.append(float(SX[j[ok]].mean()))
    return round(float(np.mean(out)), 3), round(float(np.percentile(out, 5)), 3), round(float(np.percentile(out, 95)), 3)
res["placebo_MINE"] = dict(zip(("mean", "p05", "p95"), placebo(m)))

MV = FI
x, d = MV.SX.to_numpy(), MV.d.to_numpy()
yy = MV.groupby("y").SX.mean()
h1 = {"SX_MV": round(float(x.mean()), 3), "MINE": round(sxm, 3), "VERIFY": round(float(FI[FI.win == "VERIFY"].SX.mean()), 3),
      "upper_bound": round(block_bound(x, d, ALPHA, side=-1), 3), "years_neg": f"{int((yy < 0).sum())}/{len(yy)}", "yearly": yy.round(2).to_dict()}
h1["verdict"] = "NOT JUDGED (T0 STOP)" if res["T0"]["STOP"] else ("SUPPORTED" if (h1["SX_MV"] <= -0.5 and h1["upper_bound"] < 0 and h1["MINE"] < 0 and h1["VERIFY"] < 0 and int(h1["years_neg"].split("/")[0]) >= 12) else "NULL")
res["H1_TRAP"] = h1
zones = []
for s, g in FI.groupby("setup"):
    gm, gv = g[g.win == "MINE"].SX, g[g.win == "VERIFY"].SX
    zones.append({"setup": s, "n": int(len(g)), "SX_MINE": round(float(gm.mean()), 3) if len(gm) else None,
                  "SX_VERIFY": round(float(gv.mean()), 3) if len(gv) else None, "R2": round(float(g.R2.mean()), 3)})
zones = sorted(zones, key=lambda z: (z["SX_MINE"] or 0) + (z["SX_VERIFY"] or 0))
res["H2_TRAP_ZONES"] = {"zones": [z for z in zones if z["n"] >= 500 and (z["SX_MINE"] or 0) <= -0.5 and (z["SX_VERIFY"] or 0) <= -0.5],
                        "verdict": "NOT JUDGED (T0 STOP)" if res["T0"]["STOP"] else "listed"}
res["descriptive"] = {
    "pool_R2_vs_cell": {"R2": round(float(FI.R2.mean()), 3), "cell_mean": round(float((FI.R2 - FI.SX).mean()), 3)},
    "share_bottom_ADV_quintile": round(float((FI.vq == 0).mean()), 3),
    "share_by_ADV_quintile": FI.vq.value_counts(normalize=True).sort_index().round(3).to_dict(),
    "SX_by_ADV_quintile": FI.groupby("vq").SX.mean().round(3).to_dict(),
    "SX_by_band": FI.groupby("band").SX.mean().round(3).to_dict(),
    "SX_by_window": FI.groupby("win").SX.mean().round(3).to_dict(),
    "setups": zones}
log("H1", h1["verdict"], h1["SX_MV"], h1["MINE"], h1["VERIFY"], "zones", len(res["H2_TRAP_ZONES"]["zones"]), "placebo", res["placebo_MINE"])
log("desc", {k: v for k, v in res["descriptive"].items() if k != "setups"})
json.dump(res, open(f"{H}/RESULT.json", "w"), indent=1, default=str); log("written")
