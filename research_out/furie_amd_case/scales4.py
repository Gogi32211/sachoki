"""FURIE 12 · 32 · 64 · 128 on AMD — descriptive (single ticker, not sealed). Reuses amd_bars.parquet from case.py (closes +
next-open outcomes); recomputes all four scales on the same closes. Trend-adjusted lift = f20 − mean f20 of bars whose 128-bar
curve points the same way (the AMD 32×128 case showed ↓↑ was only the 128 trend)."""
import os, sys, json
import numpy as np, pandas as pd
sys.path.insert(0, "/Users/sachoki/Desktop/sachoki-desktop/backend")
from furie import describe, _inter4, SCALES
OUT = os.path.dirname(os.path.abspath(__file__))
df = pd.read_parquet(f"{OUT}/amd_bars.parquet").reset_index(drop=True)
c = df.c.to_numpy(); P = {n: describe(c, n) for n in SCALES}
for n in SCALES:
    df[f"z{n}"] = [d["fu_z"] if d else np.nan for d in P[n]]; df[f"s{n}"] = [d["fu_sl"] if d else np.nan for d in P[n]]
    df[f"r{n}"] = [d["fu_r2"] if d else np.nan for d in P[n]]; df[f"k{n}"] = [d["fu_sk"] if d else np.nan for d in P[n]]
df["x4"] = [_inter4([P[n][i] for n in SCALES]) if all(P[n][i] for n in SCALES) else "" for i in range(len(df))]
df = df[df.x4 != ""].reset_index(drop=True)
df["dir"] = df.x4.str[:4]; df["t128"] = df.x4.str[3]
base = df.f20.mean(); tb = df.groupby("t128").f20.mean()
df["f20t"] = df.f20 - df.t128.map(tb)
def cool(m, k=20):
    keep = np.zeros(len(m), bool); last = -10**9
    for i in np.flatnonzero(m):
        if i - last >= k: keep[i] = True; last = i
    return keep
rng = np.random.default_rng(20261124)
def summ(m):
    m = np.asarray(m, bool); ep = cool(m); e = df[ep]; v = e.f20.dropna().to_numpy(); vt = e.f20t.dropna().to_numpy()
    r = {"bars": int(m.sum()), "ep": int(ep.sum()), "f5": round(e.f5.mean(), 2), "f20": round(v.mean(), 2) if len(v) else None,
         "up20%": round((v > 0).mean() * 100, 1) if len(v) else None, "trend_adj": round(vt.mean(), 2) if len(vt) else None,
         "mae20": round(e.mae20.mean(), 2)}
    if len(vt) >= 8:
        bs = np.array([rng.choice(vt, len(vt)).mean() for _ in range(3000)]); r["trend_adj_CI90"] = [round(np.percentile(bs, 5), 2), round(np.percentile(bs, 95), 2)]
    y = e.d.str[:4]
    r["eras_trend_adj"] = [round(e.f20t[(y >= lo) & (y <= hi)].mean(), 2) if ((y >= lo) & (y <= hi)).sum() >= 3 else None
                           for lo, hi in (("2004", "2012"), ("2013", "2021"), ("2022", "2026"))]
    return r
res = {"n_bars": len(df), "base_f20": round(base, 2), "trend128_f20": tb.round(2).to_dict()}
res["per_scale"] = {}
for n in SCALES:
    z, s = df[f"z{n}"], df[f"s{n}"]
    res["per_scale"][n] = {"R2_med": float(df[f"r{n}"].median()), "beat_unchanged%": round((df[f"k{n}"] > 0).mean() * 100, 1),
                           "z≤−2": summ(z <= -2), "z≥+2": summ(z >= 2), "slope↑": summ(s >= 0.05), "slope↓": summ(s <= -0.05)}
res["patterns"] = {}
pats = {"↑↑↑↑ ყველა ზემოთ": df.dir == "↑↑↑↑", "↓↓↓↓ ყველა ქვემოთ": df.dir == "↓↓↓↓",
        "12↓ 128↑ (მოკლე უკუსვლა ზრდაში)": (df.dir.str[0] == "↓") & (df.t128 == "↑"),
        "12↓32↓ 64↑128↑ (ორი მოკლე ქვემოთ, ორი გრძელი ზემოთ)": df.dir == "↓↓↑↑",
        "12↑ 32↓64↓128↓ (ასხლეტა ვარდნაში)": df.dir == "↑↓↓↓", "12↑32↑ 64↓128↓": df.dir == "↑↑↓↓",
        "⇊2": df.x4.str.endswith("⇊2"), "⇊3+": df.x4.str.contains("⇊3|⇊4"), "⇊ ნებისმიერი": df.x4.str.contains("⇊"),
        "⇊ + 128↑": df.x4.str.contains("⇊") & (df.t128 == "↑"), "⇊ + 128↓": df.x4.str.contains("⇊") & (df.t128 == "↓"),
        "⇈2": df.x4.str.endswith("⇈2"), "⇈3+": df.x4.str.contains("⇈3|⇈4")}
for k, m in pats.items():
    res["patterns"][k] = summ(m)
res["dir_counts"] = df.dir.value_counts().head(16).to_dict(); res["stretch_counts"] = df.x4.str[4:].value_counts().to_dict()
json.dump(res, open(f"{OUT}/RESULT_4scales.json", "w"), ensure_ascii=False, indent=1, default=str)
print(json.dumps(res, ensure_ascii=False, indent=1, default=str))
