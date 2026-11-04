"""FURIE 32×128 on AMD — descriptive case study (single ticker, NOT a sealed test). ⇊ / ↓↑ fires vs every AMD bar.
Entry next open (Book21), outcome A2 = Book exit excess vs date × price band × ATR-quintile set, plus raw 5/10/20/60-bar."""
import os, sys, json
import numpy as np, pandas as pd
R = "/Users/sachoki/Desktop/sachoki-desktop"
sys.path.insert(0, f"{R}/research_out/protocol_v2"); sys.path.insert(0, f"{R}/backend")
from book2 import Book21
from furie import describe, _inter, N, N2
OUT = os.path.dirname(os.path.abspath(__file__))
bk = Book21(first="2004-01-02", last="2026-12-31")
ix = np.flatnonzero(bk.tk == "AMD"); ix = ix[np.argsort(bk.D[ix])]
c, o, h, l, D = bk.c[ix], bk.o[ix], bk.h[ix], bk.l[ix], bk.D[ix]
print("AMD rows", len(ix), D[0], D[-1], flush=True)
s, t = describe(c, N), describe(c, N2)
x = np.array([_inter(a, b) if a and b else "" for a, b in zip(s, t)], object)
z32 = np.array([a["fu_z"] if a else np.nan for a in s]); z128 = np.array([b["fu_z"] if b else np.nan for b in t])
n = len(ix); fw = {}
for hz in (5, 10, 20, 60):
    r = np.full(n, np.nan); j = np.arange(n - hz - 1); r[j] = (c[j + 1 + hz - 1 + 1 - 1] if False else c[j + hz]) / o[j + 1] * 100 - 100; fw[hz] = r
# MAE / MFE over 20 bars from next open
mae = np.full(n, np.nan); mfe = np.full(n, np.nan)
for i in range(n - 21):
    e = o[i + 1]; mae[i] = l[i + 1:i + 21].min() / e * 100 - 100; mfe[i] = h[i + 1:i + 21].max() / e * 100 - 100
df = pd.DataFrame({"d": D, "c": c, "x": x, "z32": z32, "z128": z128, "A2": bk.A2[ix], "R2": bk.R2[ix], "ok": bk.ok[ix],
                   "f5": fw[5], "f10": fw[10], "f20": fw[20], "f60": fw[60], "mae20": mae, "mfe20": mfe})
df = df[df.x != ""].reset_index(drop=True)
df["yr"] = df.d.str[:4]
def cool(m, k=20):
    keep = np.zeros(len(m), bool); last = -10**9
    for i in np.flatnonzero(m):
        if i - last >= k: keep[i] = True; last = i
    return keep
dn2 = df.x.str.contains("⇊"); pb = df.x.str.startswith("↓↑")
G = {"ყველა ბარი": np.ones(len(df), bool), "⇊ (ორმაგი ჩავარდნა)": dn2, "↓↑ (უკუსვლა ზრდაში)": pb,
     "↓↑⇊": pb & dn2, "↓↑ ⇊-ის გარეშე": pb & ~dn2, "⇊ ↓↑-ის გარეშე": dn2 & ~pb, "↓↓⇊": df.x == "↓↓⇊",
     "⇈ (ორმაგი გაჭიმვა, შედარება)": df.x.str.contains("⇈"), "↑↓ (ასხლეტა ვარდნაში)": df.x.str.startswith("↑↓"),
     "↑↑ (კონტროლი)": df.x.str.startswith("↑↑"), "↓↓ (კონტროლი)": df.x.str.startswith("↓↓"),
     "128 ზემოთ (ნებისმიერი 32)": df.x.str[1] == "↑", "128 ქვემოთ (ნებისმიერი 32)": df.x.str[1] == "↓"}
def summ(m):
    g = df[m]; a = g.A2[g.ok & g.A2.notna()]
    rec = {"n": int(m.sum()), "A2": round(a.mean(), 2) if len(a) else None, "A2_med": round(a.median(), 2) if len(a) else None,
           "win%": round((g.R2[g.ok & g.R2.notna()] > 0).mean() * 100, 1) if len(a) else None}
    for k in ("f5", "f10", "f20", "f60"):
        v = g[k].dropna(); rec[k] = round(v.mean(), 2) if len(v) else None
    rec["f20_med"] = round(g.f20.dropna().median(), 2) if g.f20.notna().any() else None
    rec["up20%"] = round((g.f20.dropna() > 0).mean() * 100, 1) if g.f20.notna().any() else None
    rec["mae20"] = round(g.mae20.dropna().mean(), 2) if g.mae20.notna().any() else None
    rec["mfe20"] = round(g.mfe20.dropna().mean(), 2) if g.mfe20.notna().any() else None
    ep = cool(m.to_numpy()); e = df[ep]; ea = e.A2[e.ok & e.A2.notna()]
    rec["episodes"] = int(ep.sum()); rec["ep_A2"] = round(ea.mean(), 2) if len(ea) else None
    rec["ep_f20"] = round(e.f20.dropna().mean(), 2) if e.f20.notna().any() else None
    rec["ep_up20%"] = round((e.f20.dropna() > 0).mean() * 100, 1) if e.f20.notna().any() else None
    # era split on episodes
    rec["eras"] = {lab: (int(((e.yr >= lo) & (e.yr <= hi)).sum()), round(e.f20[(e.yr >= lo) & (e.yr <= hi)].mean(), 2) if ((e.yr >= lo) & (e.yr <= hi) & e.f20.notna()).any() else None)
                   for lab, lo, hi in (("2004-12", "2004", "2012"), ("2013-21", "2013", "2021"), ("2022-26", "2022", "2026"))}
    # bootstrap of the episode f20 mean minus all-bar mean
    v = e.f20.dropna().to_numpy()
    if len(v) >= 5:
        rng = np.random.default_rng(20261124); bm = df.f20.dropna().mean()
        bs = np.array([rng.choice(v, len(v)).mean() for _ in range(4000)]) - bm
        rec["ep_f20_minus_base_CI90"] = [round(np.percentile(bs, 5), 2), round(np.percentile(bs, 95), 2)]
    return rec
df.to_parquet(f"{OUT}/amd_bars.parquet")
res = {k: summ(pd.Series(m)) for k, m in G.items()}
res["tag_counts"] = df.x.value_counts().head(30).to_dict()
ep = cool(dn2.to_numpy())
res["dn2_episodes"] = df[ep][["d", "c", "x", "z32", "z128", "f5", "f20", "f60", "mae20", "mfe20"]].round(2).to_dict("records")
ep = cool((pb & dn2).to_numpy())
res["pb_dn2_episodes"] = df[ep][["d", "c", "x", "z32", "z128", "f5", "f20", "f60", "mae20", "mfe20"]].round(2).to_dict("records")
json.dump(res, open(f"{OUT}/RESULT.json", "w"), ensure_ascii=False, indent=1, default=str)
for k in G: print(k, res[k], flush=True)
print("tags", res["tag_counts"])
