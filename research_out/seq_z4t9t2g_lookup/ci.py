"""How unusual is the lookup's mean? Day-clustered bootstrap CI + size-matched placebo from the Z4→T9→T2G pool and from
random L / line5 / RSI-bin combos on the same 3-bar TZ skeleton (descriptive, post-hoc)."""
import os, sys, json
H = os.path.dirname(os.path.abspath(__file__))
exec(open(f"{H}/lookup.py").read().split("def st(g)")[0])           # rebuild E (same frame and joins)
rng = np.random.default_rng(20261124)
F = E[E.full_]; P = E[E.tz3]
d = F.groupby("date").A2.mean(); w = F.groupby("date").size()
bs = [np.average(d.to_numpy()[i], weights=w.to_numpy()[i]) for i in (rng.integers(0, len(d), len(d)) for _ in range(5000))]
res = {"mean_A2": round(float(F.A2.mean()), 2), "ci95_day_boot": [round(float(np.quantile(bs, .025)), 2), round(float(np.quantile(bs, .975)), 2)],
       "share_from_top5_events": round(float(F.A2.nlargest(5).sum() / F.A2.sum()), 2), "mean_without_top5": round(float(F.A2.drop(F.A2.nlargest(5).index).mean()), 2),
       "trimmed_mean_5pct": round(float(F.A2.clip(F.A2.quantile(.05), F.A2.quantile(.95)).mean()), 2)}
pl = np.array([P.A2.to_numpy()[rng.choice(len(P), len(F), replace=False)].mean() for _ in range(5000)])
res["placebo_random_201_from_Z4T9T2G"] = {"p50": round(float(np.median(pl)), 2), "p95": round(float(np.quantile(pl, .95)), 2), "share_ge_obs": round(float((pl >= F.A2.mean()).mean()), 3)}
# other filter combos on the same skeleton: group the pool by (L-2, L-1, line5-2, line5-1) — how many cells of n >= 100 beat +2.36?
q2 = """with b as (select ticker,date,t_sig,z_sig,l_sig,bar_line5,rsi_14 from bars where universe<>'index'
     qualify row_number() over (partition by ticker,date order by universe)=1),
w as (select *, lag(z_sig,2) over p z2, lag(l_sig,2) over p l2, lag(bar_line5,2) over p f2, lag(t_sig,1) over p t1, lag(l_sig,1) over p l1,
      lag(bar_line5,1) over p f1 from b window p as (partition by ticker order by date))
select ticker, date, l2, l1, f2, f1 from w where z2='Z4' and t1='T9' and t_sig='T2G'"""
K = c.execute(q2).df(); K["date"] = K.date.astype(str)
P2 = P.assign(date=P.date.astype(str)).merge(K, on=["ticker", "date"])
cells = P2.groupby(["l2", "l1", "f2", "f1"]).A2.agg(["size", "mean"])
cells = cells[cells["size"] >= 100]
res["filter_cells_n_ge_100"] = {"cells": int(len(cells)), "beat_obs_mean_share": round(float((cells["mean"] >= F.A2.mean()).mean()), 3),
                                "best": cells.sort_values("mean", ascending=False).head(5).round(2).reset_index().to_dict("records"),
                                "your_cell_without_rsi": cells.loc[("L46", "L34", "PS-R2L", "PS-R2X")].round(2).to_dict() if ("L46", "L34", "PS-R2L", "PS-R2X") in cells.index else None}
json.dump(res, open(f"{H}/CI.json", "w"), indent=1, default=str)
print(json.dumps(res, indent=1, default=str))
