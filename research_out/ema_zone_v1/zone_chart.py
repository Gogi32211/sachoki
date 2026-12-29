"""EMA_ZONE_V1 — chart of the zone on any ticker (display only, no verdict).
usage (repo root): backend/.venv/bin/python research_out/ema_zone_v1/zone_chart.py AMD [MU OKLO ...]
→ research_out/ema_zone_v1/charts/<TICKER>.html (self-contained: close + EMA 9/20/50/200, zone days shaded, first zone days marked with the 20 / 60-day result
from the next open). Zone = the sealed EMA_ZONE_V1 definition (features.py): EMA50 − EMA200 >= 1.5 ATR14 · EMA20 > EMA50 · |EMA9 − EMA20| <= 0.7 ATR14 ·
EMA50 <= close <= EMA20; >= 200 bars of history.
Version 2 (EMA200 retest; thresholds read off OKLO 2025-03-28..04-22 prices, display only, never tested): EMA50 − EMA200 >= 1.0 ATR · EMA20 > EMA200 ·
low <= EMA200 + 0.5 ATR · close >= EMA200 − 1.0 ATR.
Version 3 (coil breakout; read off CVX 2025-10..2026-01, display only, never tested): the four EMAs within 1.2 ATR of each other (max − min) on >= 20 of the last
30 bars, and close > the highest EMA + 1.0 ATR; a trigger within 10 bars of the previous one is not shown again. Results are shown only where the 20 / 60 bars have passed (no hindsight on recent days)."""
import os, sys, json
H = os.path.dirname(os.path.abspath(__file__)); ROOT = os.path.dirname(os.path.dirname(H)); sys.path.insert(0, f"{ROOT}/backend")
import numpy as np, pandas as pd  # noqa: E401
from analytics import paths  # noqa: E402

TPL = open(os.path.join(H, "zone_chart_template.html"), encoding="utf-8").read()
for T in [x.upper() for x in sys.argv[1:]] or ["AMD"]:
    B = pd.read_parquet(paths.BARS, columns=["sym", "d", "open", "low", "close", "atr_14"], filters=[("sym", "==", T)]).sort_values("d").reset_index(drop=True)
    if len(B) < 260: print(T, "too few bars", len(B)); continue
    c = B.close; e = {k: c.ewm(span=k, adjust=False).mean() for k in (9, 20, 50, 200)}; a = B.atr_14
    z = ((e[50] - e[200]) >= 1.5 * a) & (e[20] > e[50]) & ((e[9] - e[20]).abs() <= 0.7 * a) & (c >= e[50]) & (c <= e[20]); z[:200] = False
    first = z & ~z.shift(1, fill_value=False)
    z2 = ((e[50] - e[200]) >= 1.0 * a) & (e[20] > e[200]) & (B.low <= e[200] + 0.5 * a) & (c >= e[200] - 1.0 * a); z2[:200] = False
    first2 = z2 & ~z2.shift(1, fill_value=False)
    E = pd.concat(e, axis=1); emax = E.max(axis=1); coil = ((emax - E.min(axis=1)) <= 1.2 * a).astype(int)
    trig3 = (coil.rolling(30, min_periods=30).sum() >= 20) & (c > emax + 1.0 * a); trig3[:200] = False
    first3 = trig3.copy(); last = -99
    for i in np.flatnonzero(trig3.to_numpy()):
        if i - last <= 10: first3.iloc[i] = False
        else: last = i
    o_next = B.open.shift(-1)
    r20 = (c.shift(-20) / o_next - 1) * 100; r60 = (c.shift(-60) / o_next - 1) * 100
    rows = []
    for i in range(200, len(B)):
        rows.append([B.d[i], round(float(c[i]), 2), *[round(float(e[k][i]), 2) for k in (9, 20, 50, 200)], int(z[i]), int(first[i]),
                     None if pd.isna(r20[i]) or not (first[i] or first2[i] or first3[i]) else round(float(r20[i]), 1), None if pd.isna(r60[i]) or not (first[i] or first2[i] or first3[i]) else round(float(r60[i]), 1),
                     int(z2[i]), int(first2[i]), int(first3[i]), int(coil[i])])
    def sm(col):
        fd = [r for r in rows if r[col]]; d20 = [r[8] for r in fd if r[8] is not None]; d60 = [r[9] for r in fd if r[9] is not None]
        return {"first_days": len(fd), "r20": None if not d20 else {"n": len(d20), "up": round(100 * float(np.mean(np.array(d20) > 0))), "median": round(float(np.median(d20)), 1)},
                "r60": None if not d60 else {"n": len(d60), "up": round(100 * float(np.mean(np.array(d60) > 0))), "median": round(float(np.median(d60)), 1)}}
    summ = {"v1": sm(7), "v2": sm(11), "v3": sm(12)}
    html = TPL.replace("__TICKER__", T).replace("__DATA__", json.dumps(rows)).replace("__SUMMARY__", json.dumps(summ))
    out = os.path.join(H, "charts", f"{T}.html"); open(out, "w", encoding="utf-8").write(html); print(T, "→", out, summ)
