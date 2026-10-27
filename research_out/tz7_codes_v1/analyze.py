"""TZ7_CODES_V1 — hierarchical tables over data/pivots_7bar.parquet + the liquid-bar base (rebuilt from the same stitched series).
Levels: per-position code · pivot-bar code · left-4 codes (p-3..p, knowable at p) · core-3 (p-1, p, p+1) · within each T/Z order.
Era stability: E1 2003-12 · E2 2013-21 · E3 2022-26 (production = survivors). Descriptive only."""
import os, json, time
import numpy as np, pandas as pd
H = os.path.dirname(os.path.abspath(__file__)); OUT = f"{H}/data"
t0 = time.time(); log = lambda *a: print(f"[{time.time()-t0:5.0f}s]", *a, flush=True)
exec(open(f"{H}/build.py").read().split("# ── 1. every pivot")[0])          # reuse the stitched arrays (W, ok7, liq, swL, swH, era, CODES …)
m = ok7 & liq; Wm = W[:, m]; eraM = era[m]; L = {"LL": swL[m] == "LL", "HL": swL[m] == "HL", "HH": swH[m] == "HH", "LH": swH[m] == "LH"}
NB = int(m.sum()); log("liquid windows", NB)
R = {"n_liquid_bars": NB, "n": {t: int(v.sum()) for t, v in L.items()}, "codes": CODES}

def lift_table(keys, labels, min_n):
    """keys: int array per liquid bar → n_all, n per type, P(type|key) %, P(LL|key) by era."""
    df = pd.DataFrame({"k": keys, **{t: v for t, v in labels.items()}, "era": eraM})
    g = df.groupby("k").agg(n_all=("LL", "size"), **{f"n_{t}": (t, "sum") for t in labels})
    for t in labels: g[f"pct_{t}"] = (g[f"n_{t}"] / g.n_all * 100).round(2)
    e = df.groupby(["k", "era"]).LL.mean().unstack() * 100
    for c_ in ("E1", "E2", "E3"): g[f"pct_LL_{c_}"] = e.get(c_).round(2)
    return g[g.n_all >= min_n]

# A. per position × code
A = []
for j, p in enumerate(POS):
    base = np.bincount(Wm[j], minlength=NC) / NB
    for t, v in L.items():
        sh_ = np.bincount(Wm[j][v], minlength=NC) / v.sum()
        for ci in range(NC): A.append({"type": t, "pos": p, "code": CODES[ci], "share_%": round(sh_[ci]*100, 2), "base_%": round(base[ci]*100, 2), "lift": round(sh_[ci]/base[ci], 2)})
A = pd.DataFrame(A); A.to_csv(f"{OUT}/A_position_code_lift.csv", index=False)
# era stability of position×code lift for LL
AE = []
for e_ in ("E1", "E2", "E3"):
    me = eraM == e_; v = L["LL"] & me
    for j, p in enumerate(POS):
        base = np.bincount(Wm[j][me], minlength=NC) / me.sum(); sh_ = np.bincount(Wm[j][v], minlength=NC) / v.sum()
        for ci in range(NC): AE.append({"era": e_, "pos": p, "code": CODES[ci], "lift": round(sh_[ci]/base[ci], 2)})
AE = pd.DataFrame(AE).pivot_table(index=["pos", "code"], columns="era", values="lift").reset_index(); AE.to_csv(f"{OUT}/A_position_code_lift_LL_by_era.csv", index=False)
log("A done")

# B. left-4 codes (p-3, p-2, p-1, p) — the side that is known at bar p
k4 = ((Wm[0].astype(np.int64) * NC + Wm[1]) * NC + Wm[2]) * NC + Wm[3]
B = lift_table(k4, L, 1).reset_index()
d = B.k.to_numpy(); B.insert(0, "left4", [f"{CODES[a]} {CODES[b]} {CODES[c_]} [{CODES[e]}]" for a, b, c_, e in zip(d // NC**3, d // NC**2 % NC, d // NC % NC, d % NC)])
B = B.drop(columns="k").sort_values("n_all", ascending=False); B.to_csv(f"{OUT}/B_left4_codes.csv.gz", index=False, compression="gzip")
R["left4_distinct"] = int(len(B)); R["left4_n500"] = int((B.n_all >= 500).sum()); R["left4_n500_cover_%"] = round(float(B.n_all[B.n_all >= 500].sum() / NB * 100), 1)
log("B left4", len(B), "n≥500", R["left4_n500"])

# C. core-3 (p-1, p, p+1)
k3 = (Wm[2].astype(np.int64) * NC + Wm[3]) * NC + Wm[4]
Cc = lift_table(k3, L, 1).reset_index(); d = Cc.k.to_numpy()
Cc.insert(0, "core3", [f"{CODES[a]} [{CODES[b]}] {CODES[c_]}" for a, b, c_ in zip(d // NC**2, d // NC % NC, d % NC)]); Cc = Cc.drop(columns="k").sort_values("n_all", ascending=False)
Cc.to_csv(f"{OUT}/C_core3_codes.csv", index=False); log("C core3", len(Cc))

# D. pivot-bar code alone
Dp = lift_table(Wm[3].astype(np.int64), L, 1).reset_index(); Dp.insert(0, "pivot_code", [CODES[x] for x in Dp.k]); Dp = Dp.drop(columns="k")
Dp.to_csv(f"{OUT}/D_pivot_bar_code.csv", index=False)

# E. within each T/Z order: the most common full 7-code variants at LL / HH
tzm = tz7[m]; key7 = key[m]
Eo = []
for t in ("LL", "HH"):
    v = L[t]; s = pd.DataFrame({"tz7": tzm[v], "k": key7[v]}).value_counts().rename("n_type").reset_index()
    base = pd.Series(key7).value_counts(); s["n_all"] = base.reindex(s.k).to_numpy(); s["pct_type"] = (s.n_type / s.n_all * 100).round(1)
    tot = pd.Series(tzm[v]).value_counts(); s["share_in_order_%"] = (s.n_type / tot.reindex(s.tz7).to_numpy() * 100).round(2)
    s = s.sort_values(["tz7", "n_type"], ascending=[True, False]).groupby("tz7").head(15)
    kk = s.k.to_numpy(); dg = np.zeros((7, len(s)), np.int64)
    for j in range(6, -1, -1): dg[j] = kk % NC; kk = kk // NC
    s["seq7"] = seq(dg.astype(np.int16)); s["type"] = t; Eo.append(s.drop(columns="k"))
Eo = pd.concat(Eo); Eo.to_csv(f"{OUT}/E_order_top_variants.csv", index=False); log("E done")

# summary prints
pd.set_option("display.width", 250)
for t in ("LL",):
    a = A[A.type == t].pivot(index="code", columns="pos", values="lift")[POS].reindex(CODES); print(f"\n{t}: lift by position × code\n", a.to_string())
print("\nLL lift stability by era (pos m1, p0, p1):\n", AE[AE.pos.isin(["m1", "p0", "p1"])].to_string(index=False))
print("\npivot-bar code alone:\n", Dp[["pivot_code", "n_all", "pct_LL", "pct_HL", "pct_HH", "pct_LH", "pct_LL_E1", "pct_LL_E2", "pct_LL_E3"]].sort_values("pct_LL", ascending=False).to_string(index=False))
b = B[B.n_all >= 500].sort_values("pct_LL", ascending=False)
print(f"\nleft-4 codes: {len(B):,} distinct of {NC**4:,}; n≥500: {len(b):,}. Top 30 by P(LL):\n", b.head(30)[["left4", "n_all", "n_LL", "pct_LL", "pct_LL_E1", "pct_LL_E2", "pct_LL_E3"]].to_string(index=False))
print("\nbottom 10 by P(LL):\n", b.tail(10)[["left4", "n_all", "n_LL", "pct_LL", "pct_LL_E1", "pct_LL_E2", "pct_LL_E3"]].to_string(index=False))
cc = Cc[Cc.n_all >= 500].sort_values("pct_LL", ascending=False)
print(f"\ncore-3 codes n≥500: {len(cc):,}. Top 20 by P(LL):\n", cc.head(20)[["core3", "n_all", "n_LL", "pct_LL", "pct_LL_E1", "pct_LL_E2", "pct_LL_E3"]].to_string(index=False))
R["era_corr_left4_pctLL"] = {f"{x}-{y}": round(float(b[f"pct_LL_{x}"].corr(b[f"pct_LL_{y}"], method="spearman")), 3) for x, y in (("E1", "E2"), ("E2", "E3"), ("E1", "E3"))}
R["top_left4_LL"] = b.head(30)[["left4", "n_all", "pct_LL"]].to_dict("records")
json.dump(R, open(f"{H}/RESULT.json", "w"), indent=1, default=str); log("era rank-corr of P(LL|left4)", R["era_corr_left4_pctLL"])
