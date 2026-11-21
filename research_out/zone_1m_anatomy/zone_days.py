"""ZONE_1M_ANATOMY — descriptive, one zone at a time (no edge claim): what does the 1m tape do INSIDE a daily range zone
until the breakout? usage: zone_days.py SYM ZONE_START BREAKOUT_DATE LO HI [PRE_START] [POST_END]
  zone = sessions ZONE_START .. day before BREAKOUT_DATE, box [LO, HI]; PRE = PRE_START..ZONE_START-1, POST = BREAKOUT..POST_END
Per day (regular session 09:30-15:59 ET; slot norm = same-minute mean over the prior 20 sessions):
  pos          close position in the box (0 = LO, 1 = HI)
  rv           day volume / prior-20 mean
  upv%         share of volume on up minutes (c > o) among up+down minutes   — buy/sell pressure proxy
  vwap_pos     (close − VWAP) / VWAP × 100
  rv1m         std of 1m log returns × sqrt(390) × 100 (intraday realised vol, %)
  bot_v%/top_v% share of the day's volume traded in the lowest / highest 20 % of the box
  bot_min      minutes with low <= LO + 15 % of box; their volume ratio vs slot norm (bot_x) and the 30-min return after them (bot_r30)
  top_min      same at the top (high >= HI − 15 %), top_x, top_r30
  spk          minutes >= 20 × slot norm, with where they printed in the box (spk_pos) and their direction
  hl_last      last-hour (15:00-15:59) return %, fh first-hour return %
"""
import sys, os
import numpy as np, pandas as pd
ROOT = "/Volumes/QUANT_RESEARCH/source_data/massive/intraday_1m"
sym, zs, bo, LO, HI = sys.argv[1], sys.argv[2], sys.argv[3], float(sys.argv[4]), float(sys.argv[5])
pre = sys.argv[6] if len(sys.argv) > 6 else None; post = sys.argv[7] if len(sys.argv) > 7 else None
H = os.path.dirname(os.path.abspath(__file__)); BOX = HI - LO


def load():
    y0 = int((pre or zs)[:4]) - 1; y1 = int((post or bo)[:4])
    parts = []
    for y in range(y0, y1 + 1):
        f = f"{ROOT}/{'A' if y <= 2021 else 'B'}/{sym}/{y}.parquet"
        if os.path.exists(f):
            parts.append(pd.read_parquet(f))
    df = pd.concat(parts, ignore_index=True)
    ts = pd.to_datetime(df.t, unit="ms", utc=True).dt.tz_convert("America/New_York")
    df["s"] = (ts.dt.hour * 60 + ts.dt.minute - 570).to_numpy(); df["d"] = ts.dt.strftime("%Y-%m-%d").to_numpy()
    return df[(df.s >= 0) & (df.s < 390)].sort_values("t").reset_index(drop=True)


df = load(); days = np.array(sorted(df.d.unique())); di = {d: i for i, d in enumerate(days)}
V = np.zeros((len(days), 390)); V[df.d.map(di).to_numpy(), df.s.to_numpy()] = df.v.to_numpy(float)
cs = np.vstack([np.zeros((1, 390)), np.cumsum(V, 0)]); k = np.arange(len(days)); npv = np.minimum(k, 20)
NORM = (cs[k] - cs[k - npv]) / np.maximum(npv, 1)[:, None]; NORM[npv < 10] = np.nan
dtot = V.sum(1); dnorm = pd.Series(dtot).rolling(20, min_periods=10).mean().shift(1).to_numpy()
lo_d, hi_d = pre or zs, post or bo
rows = []
for d, g in df.groupby("d"):
    if not (lo_d <= d <= hi_d):
        continue
    i = di[d]; o, h, l, c, v = (g[x].to_numpy(float) for x in "ohlcv"); s = g.s.to_numpy()
    nrm = NORM[i, s]; x = v / nrm
    vw = (g.vw.fillna(g.c).to_numpy(float) * v).sum() / v.sum()
    up = c > o; dn = c < o; px = (h + l + c) / 3
    lr = np.diff(np.log(c)); cl = c[-1]
    def edge(mask):
        if mask.sum() == 0:
            return 0, np.nan, np.nan
        idx = np.flatnonzero(mask); r30 = [(c[min(j + 30, len(c) - 1)] / c[j] - 1) * 100 for j in idx]
        return int(mask.sum()), float(np.nansum(v[mask]) / np.nansum(nrm[mask])), float(np.mean(r30))
    bm, bx, br = edge(l <= LO + 0.15 * BOX); tm, tx, tr = edge(h >= HI - 0.15 * BOX)
    sp = x >= 20
    first = s < 60; last = s >= 330
    rows.append({"d": d, "phase": "PRE" if d < zs else "ZONE" if d < bo else "POST", "close": round(cl, 2),
                 "pos": round((cl - LO) / BOX, 2), "rv": round(dtot[i] / dnorm[i], 2) if dnorm[i] else np.nan,
                 "upv%": round(v[up].sum() / max(v[up | dn].sum(), 1) * 100, 1), "vwap_pos": round((cl / vw - 1) * 100, 2),
                 "rv1m": round(np.std(lr) * np.sqrt(390) * 100, 2),
                 "bot_v%": round(v[px <= LO + 0.2 * BOX].sum() / v.sum() * 100, 1), "top_v%": round(v[px >= HI - 0.2 * BOX].sum() / v.sum() * 100, 1),
                 "bot_min": bm, "bot_x": round(bx, 2), "bot_r30": round(br, 2), "top_min": tm, "top_x": round(tx, 2), "top_r30": round(tr, 2),
                 "spk": int(sp.sum()), "spk_pos": round(float(np.mean((c[sp] - LO) / BOX)), 2) if sp.any() else np.nan,
                 "spk_up": int((sp & up).sum()), "spk_dn": int((sp & dn).sum()),
                 "fh": round((c[first][-1] / o[0] - 1) * 100, 2) if first.any() else np.nan,
                 "hl_last": round((cl / c[~last][-1] - 1) * 100, 2) if (~last).any() and last.any() else np.nan})
T = pd.DataFrame(rows)
out = f"{H}/{sym}_{zs}_{bo}_days.csv"; T.to_csv(out, index=False)
pd.set_option("display.width", 250); pd.set_option("display.max_columns", 40); pd.set_option("display.max_rows", 200)
print(T.to_string(index=False))
# phase summary; ZONE split in thirds
Z = T[T.phase == "ZONE"].copy(); n = len(Z); Z["phase"] = ["ZONE-1"] * (n // 3) + ["ZONE-2"] * (n // 3) + ["ZONE-3"] * (n - 2 * (n // 3))
A = pd.concat([T[T.phase == "PRE"], Z, T[T.phase == "POST"]])
agg = A.groupby("phase", sort=False).agg(days=("d", "size"), first=("d", "first"), last=("d", "last"), rv=("rv", "mean"), upv=("upv%", "mean"),
                                         vwap_pos=("vwap_pos", "mean"), rv1m=("rv1m", "mean"), bot_v=("bot_v%", "mean"), top_v=("top_v%", "mean"),
                                         bot_min=("bot_min", "sum"), bot_x=("bot_x", "mean"), bot_r30=("bot_r30", "mean"),
                                         top_min=("top_min", "sum"), top_x=("top_x", "mean"), top_r30=("top_r30", "mean"),
                                         spk=("spk", "sum"), spk_pos=("spk_pos", "mean"), fh=("fh", "mean"), last_h=("hl_last", "mean")).round(2)
print(); print(agg.to_string()); agg.to_csv(f"{H}/{sym}_{zs}_{bo}_phases.csv")
