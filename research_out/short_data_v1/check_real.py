"""A1 check on the real frame: RS2 / AS2 vs the long side (R2 / A2), carry, HTB share, two known cases."""
import os, sys, json, time, numpy as np, pandas as pd
RO = os.path.dirname(os.path.dirname(os.path.abspath(__file__))); sys.path.insert(0, f"{RO}/protocol_v2")
from book2 import Book21                                                          # noqa: E402
t0 = time.time()
b = Book21(first="2004-01-02", last="2026-10-28").short_book()
el = np.flatnonzero(b.ok & np.isfinite(b.RS2) & np.isfinite(b.R2))
Y = b.D[el].astype("U4")
out = {"eligible": int(len(el)), "secs": round(time.time() - t0),
       "mean_R2_long": round(float(b.R2[el].mean()), 3), "mean_RS2_short": round(float(b.RS2[el].mean()), 3),
       "sum_long_plus_short": round(float((b.R2[el] + b.RS2[el]).mean()), 3),
       "mean_A2": round(float(np.nanmean(b.A2[el])), 4), "mean_AS2": round(float(np.nanmean(b.AS2[el])), 4),
       "corr_A2_AS2": round(float(np.corrcoef(b.A2[el], b.AS2[el])[0, 1]), 3),
       "htb_share": round(float(b.short_htb[el].mean()), 3),
       "short_win_pct": round(float((b.RS2[el] > 0).mean() * 100), 1),
       "short_hard_stop_share": round(float((b.RS2[el] <= -15).mean() * 100), 1),
       "by_era_RS2": pd.Series(b.RS2[el]).groupby(np.where(Y <= "2012", "2004-12", np.where(Y <= "2021", "2013-21", "2022-26"))).mean().round(3).to_dict()}
for tk, d in (("GME", "2021-01-12"), ("LEH", "2008-09-05")):
    i = b.rows_of("sym", np.array([tk]), np.array([d]))[0]
    out[f"case_{tk}_{d}"] = None if i < 0 else {"RS2": round(float(b.RS2[i]), 2) if np.isfinite(b.RS2[i]) else None,
                                               "exit": b.D[b.short_exit[i]] if b.short_exit[i] >= 0 else None, "ok": bool(b.ok[i])}
print(json.dumps(out, indent=1, default=str))
json.dump(out, open(f"{os.path.dirname(os.path.abspath(__file__))}/check_real.json", "w"), indent=1, default=str)
