"""EARN_E123_V1 magnitude audit (descriptive, after the sealed run; changes no verdict). Re-executes e123.py's frame/event code
without rewriting RESULT.json, dumps event-level rows and reads: mean vs median, trimmed mean, win %, raw return, top-ticker
removal, AMC vs BMO, cost stress (+50 bp), and the E1 cut neighbourhood (p85 / p95) as a plateau check."""
import os, json, numpy as np, pandas as pd
H = os.path.dirname(os.path.abspath(__file__))
src = open(f"{H}/e123.py").read(); src = src[:src.index("HH = hyp(EH); HM = hyp(EM)")]
exec(compile(src, "e123.py", "exec"))
out = {}; rows = []
HH = hyp(EH)
for name in ("E1", "E3a", "E3b"):
    ix = arms_in(HH[name][0], MINE, VER)[0]
    x = A2[ix]; r2 = bk.R2[ix]; t = pd.Series(tk[ix]); contrib = pd.Series(x).groupby(t.values).sum().sort_values(ascending=False)
    keep = ~np.isin(tk[ix], contrib.index[:10]); keep20 = ~np.isin(tk[ix], contrib.index[:20])
    lo, hi = np.percentile(x, [1, 99])
    rec = {"n": int(len(x)), "mean": round(float(x.mean()), 3), "median": round(float(np.median(x)), 3), "trim1_99": round(float(np.clip(x, lo, hi).mean()), 3),
           "win_A2_pos": round(float((x > 0).mean()), 3), "raw_R2_mean": round(float(r2.mean()), 3), "raw_R2_median": round(float(np.median(r2)), 3),
           "drop_top10_tickers": round(float(x[keep].mean()), 3), "drop_top20_tickers": round(float(x[keep20].mean()), 3),
           "cost_plus50bp": round(float(x.mean() - 0.5), 3), "top10": list(contrib.index[:10])}
    ev = EH.set_index("r").reindex(ix)
    rec["by_session"] = {k: {"n": int(m.sum()), "mean": round(float(x[m].mean()), 3)} for k in ("BMO", "AMC")
                         for m in [ev.timing_rule.fillna("").str.contains(k).to_numpy()] if m.sum() > 30}
    out[name] = rec
    rows.append(pd.DataFrame({"test": name, "r": ix, "ticker": tk[ix], "d": D[ix], "A2": x, "R2": r2}))
pl = {}
for q in (0.80, 0.85, 0.90, 0.95, 0.975):
    cut = float(np.quantile(mineH.ar, q)); ix = arms_in([EH[EH.ar >= cut].r.to_numpy()], MINE, VER)[0]
    yy = pd.Series(A2[ix]).groupby(D[ix].astype("U4")).mean()
    pl[str(q)] = {"cut": round(cut, 2), "n": int(len(ix)), "mean": round(float(A2[ix].mean()), 3), "years_pos": f"{int((yy > 0).sum())}/{len(yy)}"}
out["E1_cut_plateau"] = pl
# reaction size in bands (dose-response), descriptive
ixa = arms_in([EH.r.to_numpy()], MINE, VER)[0]; ar = AR[ixa]
bins = [-np.inf, -3, -1.5, -0.5, 0.5, 1.5, 3, 5, np.inf]; lab = pd.cut(ar, bins)
out["AR_bands_all_HIGH"] = {str(k): {"n": int(g.size), "mean": round(float(g.mean()), 3)} for k, g in pd.Series(A2[ixa]).groupby(lab, observed=True)}
pd.concat(rows).to_parquet(f"{H}/data/events_audit.parquet", index=False)
json.dump(out, open(f"{H}/AUDIT.json", "w"), indent=1); print(json.dumps(out, indent=1))
