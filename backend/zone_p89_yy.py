"""BYY / SYY — zone P89 follow-through chips on the Superchart EDGE row (2026-11-23, user "ori signali davamatot BYY gasvlistvis
zemotken da SYY gasvlistvis qvemotken. EDGE-s zolshi rom davamatot"). DISPLAY ONLY — not a validated Edge setup.

Zone = zones_v2 (research_out/zone_1m_anatomy/spring_zone.py, the zone_pcross store definition): a 20-bar box whose range is
<= 3.5 ATR becomes active on the bar it qualifies (Z0) and stays active until a close beyond the box ± 0.5 ATR (or 120 bars).
P89 = open < EMA89(close) < close (span 89, adjust=False; first 200 bars ignored).
For an in-zone P89 on bar t, scan q = t+1..t+3:
  BYY  on the first q with close[q] > high[t] and no low below low[t] on t+1..q  (the P89 bar held and was taken out upward)
  SYY  on the first q with close[q] < low[t], before any BYY                    (closed back under the P89 bar)
Stamped on bar q = known at q's close (no history rewritten). Computed on the bars the chart fetched (incl. the 600-bar warm-up),
like 🏛 TR, so a zone near the very first fetched bar can differ with the window.

Research (research_out/zone_last_p89/sp50, 50 random current S&P 500 names 2004-26 = survivor list, descriptive):
  BYY 54 % of in-zone P89 · 15 % of them are the zone's last P89 before an UP exit (vs 3-5 % otherwise) · Book60 from BYY +2.37 %.
  SYY 23 % · 39 % are the last P89 before a DOWN exit (vs 6 % for BYY) · but Book60 LONG from SYY +3.36 % (shakeout, not a short).
  Neither entry adds money over the P89 itself; the separation is already in the price by t+3."""
import numpy as np
import pandas as pd


def _zones_v2(h, l, c, atrp):
    n = len(c); zid = np.full(n, -1)
    t = 19
    while t < n:
        if not (atrp[t] == atrp[t]):
            t += 1; continue
        lo = l[t - 19:t + 1].min(); hi = h[t - 19:t + 1].max()
        if (hi - lo) / c[t] > 3.5 * atrp[t]:
            t += 1; continue
        bk = -1; j = t
        while j < n and j < t + 120:
            zid[j] = t
            mg = 0.5 * atrp[j] * c[j]
            if j > t and (c[j] > hi + mg or c[j] < lo - mg):
                bk = j; zid[j] = -1; break
            j += 1
        t = bk + 1 if bk > 0 else j
    return zid


def signals(o, h, l, c):
    o, h, l, c = (np.asarray(x, float) for x in (o, h, l, c))
    n = len(c)
    out = {}
    if n < 220:
        return out
    pc = np.r_[np.nan, c[:-1]]
    tr = np.nanmax(np.vstack([h - l, np.abs(h - pc), np.abs(l - pc)]), axis=0)
    atrp = pd.Series(tr).ewm(alpha=1 / 14, adjust=False).mean().to_numpy() / c
    atrp[:14] = np.nan
    e89 = pd.Series(c).ewm(span=89, adjust=False).mean().to_numpy()
    p89 = (o < e89) & (e89 < c); p89[:200] = False
    zid = _zones_v2(h, l, c, atrp)
    for t in np.flatnonzero(p89 & (zid >= 0)):
        for k in (1, 2, 3):
            q = t + k
            if q >= n:
                break
            if l[q] < l[t] and c[q] > h[t]:                      # outside bar: undercut and take-out on the same bar → neither
                break
            if c[q] > h[t] and not (l[t + 1:q + 1] < l[t]).any():
                out.setdefault(q, []).append(("BYY", k, t)); break
            if c[q] < l[t]:
                out.setdefault(q, []).append(("SYY", k, t)); break
    return out


def attach_bars(result: list) -> None:
    if not result:
        return
    g = lambda k: [float(b.get(k)) if b.get(k) is not None else np.nan for b in result]
    sig = signals(g("open"), g("high"), g("low"), g("close"))
    for q, lst in sig.items():
        b = result[q]
        b["zyy"] = sorted({s for s, _, _ in lst})
        b["zyy_info"] = "; ".join(f"{s}: {k} bar(s) after the in-zone P89 of {str(result[t].get('date'))[:10]}" for s, k, t in lst)
