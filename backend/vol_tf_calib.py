"""Frequency-matched 30m / 1H thresholds for the 💥 cell (MINE 2021-08..2023-12, every 15m ticker-day)."""
import sys, json, numpy as np, duckdb
sys.path.insert(0, "/Users/sachoki/Desktop/sachoki-desktop/backend")
from studio.db import tf_db_path
c = duckdb.connect(tf_db_path("15m"), read_only=True)
def ocm(mins, dp):
    return c.execute(f"""
      WITH b AS (SELECT ticker, CAST(date AS DATE) d, date t, volume v FROM bars
                 WHERE volume > 0 AND date >= '2021-08-02' AND date < '2024-01-01'),
      f AS (SELECT ticker, d, min(t) t0 FROM b GROUP BY 1, 2),
      k AS (SELECT b.ticker, b.d, CAST(floor(date_diff('minute', f.t0, b.t) / {mins}) AS INT) k, sum(b.v) v
            FROM b JOIN f USING (ticker, d) GROUP BY 1, 2, 3),
      g AS (SELECT ticker, d, count(*) n, sum(v) sv, arg_min(v, k) vf, arg_max(v, k) vl, min(k) kf, max(k) kl FROM k GROUP BY 1, 2 HAVING count(*) >= 3),
      mm AS (SELECT k.ticker, k.d, max(k.v) mx FROM k JOIN g USING (ticker, d) WHERE k.k > g.kf AND k.k < g.kl GROUP BY 1, 2)
      SELECT round(vf / ((sv - vf - vl) / (n - 2)), {dp}) o, round(vl / ((sv - vf - vl) / (n - 2)), {dp}) c,
             round(mx / ((sv - vf - vl) / (n - 2)), {dp}) m
      FROM g JOIN mm USING (ticker, d) WHERE sv - vf - vl > 0""").fetchnumpy()
R = {tf: ocm(mn, dp) for tf, mn, dp in (("15m", 15, 1), ("30m", 30, 2), ("1h", 60, 2))}
for tf, r in R.items():
    dp = 1 if tf == "15m" else 2
    r["dl"] = np.round(r["m"] - r["c"], dp); r["dlo"] = np.round(r["o"] - r["m"], dp)
    print(tf, len(r["o"]), "median O/C/M", np.median(r["o"]), np.median(r["c"]), np.median(r["m"]))
def share(x, t, ge=True):
    return (x >= t).mean() if ge else (x <= t).mean()
def match(var, t15, ge=True, absval=False):
    x15 = np.abs(R["15m"][var]) if absval else R["15m"][var]
    p = share(x15, t15, ge)
    out = {}
    for tf in ("30m", "1h"):
        x = np.abs(R[tf][var]) if absval else R[tf][var]
        q = np.quantile(x, 1 - p if ge else p)
        out[tf] = round(float(q), 2)
    return p, out
spec = {"O_blue": ("o", 4.5, True, False), "M_blue": ("m", 3.0, True, False), "C_blue_fallback": ("c", 4.0, False, False),
        "dl_zone": ("dl", 0.3, False, True), "dlo_zone": ("dlo", 0.3, False, True),
        "O_lime": ("o", 3.0, True, False), "M_sky": ("m", 3.3, True, False), "C_amber_fallback": ("c", 5.0, True, False),
        "dl_hot": ("dl", 2.0, True, False), "dl_near": ("dl", 0.5, False, True)}
T = {"15m": {}, "30m": {}, "1h": {}}
for name, (var, t, ge, ab) in spec.items():
    p, o = match(var, t, ge, ab)
    T["15m"][name] = t; T["30m"][name] = o["30m"]; T["1h"][name] = o["1h"]
    print(f"{name:18s} 15m {t:5} (share {p*100:5.1f}%) → 30m {o['30m']:5} · 1h {o['1h']:5}")
# resulting zone frequencies
for tf, r in R.items():
    th = T[tf]
    blue = (r["o"] >= th["O_blue"]) & (r["m"] >= th["M_blue"]) & (r["c"] < th["C_blue_fallback"])
    inD = np.abs(r["dl"]) <= th["dl_zone"]; inDO = np.abs(r["dlo"]) <= th["dlo_zone"]
    print(tf, "🟦(fallback C) %.1f%%  🟧 %.1f%%  🟪 %.1f%%" % (blue.mean()*100, (inD & inDO & ~blue).mean()*100, (inD & ~inDO & ~blue).mean()*100))
json.dump(T, open(__file__.replace("calib.py", "thresholds.json"), "w"), indent=1)
