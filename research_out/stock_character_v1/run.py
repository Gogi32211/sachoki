"""STOCK_CHARACTER_V1 — descriptive: how each of 30 stocks behaves after its own big rallies (AMD = trend, CAR = squeeze, RGTI = hype),
measured on its own app 1D history (Studio DB, last ≤ 2500 bars, read-only). User 2026-12-09 ("am gansxvavebebis codnit davaxarisxot
aqciebi msgavsi qcevis mixedvit … 30 aqcia" → plan → "ki, daiwye am 30-it"). No returns are judged; no seal.

Per ticker:
  big rallies = every pivot low, LL or HL (app 3-3 rule) → the highest high before the next pivot low, ≥ 4 ATR (Wilder 14 on the start bar)
    (AMD 04-2026 and CAR's squeeze started from an HL, not an LL)
    pullback depth = (H1 − next pivot low) / rally (> 1 = the LL broke) · 50 % touched within 2 bars after H1 · rally volume / the 20
    bars before the LL · blow-off at H1 = H1-bar volume ≥ 2.5× its prior 20 and (upper wick ≥ 40 % of the bar or close ≥ 1.5 ATR under
    the high) · the start low held 120 bars after the next pivot's confirmation (censored when < 120 bars remain)
  HL chains = share of LLs whose HL numbering reached HL3+ (app numbering: LL restarts, EQL neutral)
  extension episodes = first bar with high ≥ 6 ATR over EMA50 (40-bar cool-down) → give-back = (10-bar peak − next-40-bar low) / (peak − EMA50)
  spikes = +100 % within 30 bars (first bar, 30-bar cool-down) per year · ATR % median
Scores 0-100 = mean percentile rank across the 30 of each type's ingredients:
  🏗 TREND (AMD)    shallow-pullback share ↑, HL3+ share ↑, extension give-back ↓, rally volume ↓, LL-held share ↑
  💥 SQUEEZE (CAR)  blow-off share ↑, peak rally volume ↑, spikes / yr ↑, extension give-back ↑
  🎢 HYPE (RGTI)    ATR % ↑, collapse share (pullback ≥ 70 %) ↑, fast-50 % share ↑, big rallies / yr ↑
  🏦 QUIET          ATR % ↓, spikes ↓, extension episodes / yr ↓, collapse share ↓
Type = the highest score (ties broken by order above); stability = the same ingredients on ≤ 2023 vs 2024+.
usage (repo root): nice -n 10 backend/.venv/bin/python research_out/stock_character_v1/run.py
"""
import json
import os
import sys
import time

import numpy as np
import pandas as pd

H_ = os.path.dirname(os.path.abspath(__file__)); ROOT = os.path.dirname(os.path.dirname(H_))
sys.path.insert(0, os.path.join(ROOT, "backend"))
from ai_journal.spike_zones import _load  # noqa: E402
from swing_path import wilder_atr  # noqa: E402

TICKERS = ["ASTS", "QBTS", "TSLA", "SYM", "RGTI", "NVTS", "OUST", "IBM", "LUNR", "XYZ", "APLD", "GLW", "AAOI", "CRDO", "MRVL", "WDC", "VRT",
           "COHR", "IREN", "NBIS", "KTOS", "CIFR", "MU", "AVAV", "IONQ", "AVGO", "NNE", "GEV", "AMD", "CAR"]
t0 = time.time(); log = lambda *a: print(f"[{time.time() - t0:5.0f}s]", *a, flush=True)


def ema(x, n):
    a = 2 / (n + 1); out = np.empty(len(x)); m = x[0]
    for i, v in enumerate(x):
        m = v if i == 0 else a * v + (1 - a) * m; out[i] = m
    return out


def low_pivots(h, l):
    """app 3-3 low pivots in confirmation order: (pivot bar, type HL/LL/EQL, HL number n or None)."""
    out = []; pl = -1.0; hl = None
    for cb in range(6, len(l)):
        i = cb - 3
        if l[i] != l[i - 3:i + 4].min():
            continue
        p = float(l[i])
        if pl > 0:
            if p > pl:
                hl = None if hl is None else hl + 1; out.append((i, "HL", hl))
            elif p < pl:
                hl = 0; out.append((i, "LL", None))
            else:
                out.append((i, "EQL", None))
        pl = p
    return out


def measure(g, lo=None, hi=None):
    d = g["date"].astype(str).str[:10].to_numpy()
    o, h, l, c, v = (g[k].to_numpy(float) for k in ("open", "high", "low", "close", "volume"))
    n = len(c); atr = wilder_atr(h, l, c); e50 = ema(c, 50)
    inwin = np.ones(n, bool)
    if lo:
        inwin &= d >= lo
    if hi:
        inwin &= d <= hi
    piv = low_pivots(h, l)
    rallies = []
    nonq = [(i, t, k) for i, t, k in piv if t != "EQL"]
    for j, (p, t, _) in enumerate(nonq):
        if j + 1 >= len(nonq) or p < 20 or not inwin[p] or not (atr[p] > 0):          # every pivot low (LL or HL) can start a big rally
            continue
        q = nonq[j + 1][0]
        if q - p < 2:
            continue
        H = p + 1 + int(np.argmax(h[p + 1:q])); ra = h[H] - l[p]
        if ra / atr[p] < 4:
            continue
        lvl = h[H] - 0.5 * ra
        t50 = next((k - H for k in range(H + 1, min(q + 1, n)) if l[k] <= lvl), 99)
        pv = v[p - 20:p].mean(); vh = v[max(H - 20, 0):H].mean()
        wick = (h[H] - max(o[H], c[H])) / (h[H] - l[H]) if h[H] > l[H] else 0
        blow = vh > 0 and v[H] / vh >= 2.5 and (wick >= 0.4 or (h[H] - c[H]) / atr[H] >= 1.5)
        cq = q + 3; held = None
        if cq + 120 < n:
            held = bool(l[H + 1:cq + 121].min() >= l[p])
        rallies.append({"pb": (h[H] - l[q]) / ra, "fast50": t50 <= 2, "volx": v[p + 1:H + 1].mean() / pv if pv > 0 else np.nan,
                        "blow": bool(blow), "held": held, "atr_x": ra / atr[p], "pct": (h[H] / l[p] - 1) * 100})
    # HL chains: share of LLs whose numbering reached HL3+
    lls = 0; hl3 = 0; cur_ll = False; reached = False
    for i, t, k in piv:
        if not inwin[i]:
            continue
        if t == "LL":
            if cur_ll:
                hl3 += reached
            lls += 1; cur_ll = True; reached = False
        elif t == "HL" and k is not None and k >= 3:
            reached = True
    if cur_ll:
        hl3 += reached
    # extension episodes
    ext = (h - e50) / atr; eps = []; last = -999
    for i in range(60, n - 41):
        if inwin[i] and ext[i] >= 6 and i - last >= 40:
            pk = i + int(np.argmax(h[i:i + 10])); lowafter = l[pk + 1:pk + 41].min()
            span = h[pk] - e50[i]
            if span > 0:
                eps.append((h[pk] - lowafter) / span)
            last = i
    # spikes +100 % within 30 bars
    spikes = 0; last = -999
    for i in range(30, n):
        if inwin[i] and i - last >= 30 and h[i] >= 2 * l[i - 30:i].min():
            spikes += 1; last = i
    years = max(inwin.sum() / 252, 0.25)
    R = pd.DataFrame(rallies)
    atrp = np.nanmedian((atr / c)[inwin]) * 100
    f = {"bars": int(inwin.sum()), "years": round(years, 1), "first": d[inwin][0] if inwin.any() else None, "atr_pct": atrp,
         "big_rallies": len(R), "big_rallies_yr": len(R) / years,
         "pullback_med": float(np.median(R.pb)) * 100 if len(R) else np.nan,
         "shallow_share": float((R.pb < 0.5).mean()) * 100 if len(R) else np.nan,
         "collapse_share": float((R.pb >= 0.7).mean()) * 100 if len(R) else np.nan,
         "fast50_share": float(R.fast50.mean()) * 100 if len(R) else np.nan,
         "rally_vol_med": float(np.nanmedian(R.volx)) if len(R) else np.nan,
         "rally_vol_max": float(np.nanmax(R.volx)) if len(R) else np.nan,
         "blowoff_share": float(R.blow.mean()) * 100 if len(R) else np.nan,
         "ll_held_share": float(R.held.dropna().astype(float).mean()) * 100 if len(R) and R.held.notna().any() else np.nan,
         "biggest_rally_pct": float(R.pct.max()) if len(R) else np.nan,
         "hl3_share": hl3 / lls * 100 if lls else np.nan, "lls": lls,
         "ext_eps": len(eps), "ext_eps_yr": len(eps) / years, "ext_giveback_med": float(np.median(eps)) * 100 if eps else np.nan,
         "spikes_yr": spikes / years}
    return f


def pct_rank(s, up=True):
    r = s.rank(pct=True, na_option="keep") * 100
    return r if up else 100 - r + (100 / s.notna().sum())


def score(F):
    S = pd.DataFrame(index=F.index)
    S["🏗 TREND"] = pd.concat([pct_rank(F.shallow_share), pct_rank(F.hl3_share), pct_rank(F.ext_giveback_med, False),
                              pct_rank(F.rally_vol_med, False), pct_rank(F.ll_held_share)], axis=1).mean(axis=1)
    S["💥 SQUEEZE"] = pd.concat([pct_rank(F.blowoff_share), pct_rank(F.rally_vol_max), pct_rank(F.spikes_yr), pct_rank(F.ext_giveback_med)], axis=1).mean(axis=1)
    S["🎢 HYPE"] = pd.concat([pct_rank(F.atr_pct), pct_rank(F.collapse_share), pct_rank(F.fast50_share), pct_rank(F.big_rallies_yr)], axis=1).mean(axis=1)
    S["🏦 QUIET"] = pd.concat([pct_rank(F.atr_pct, False), pct_rank(F.spikes_yr, False), pct_rank(F.ext_eps_yr, False), pct_rank(F.collapse_share, False)], axis=1).mean(axis=1)
    S = S.round(0)
    S["type"] = S.idxmax(axis=1)
    return S


def main():
    G = _load("1d", None, 2500)
    G = G[G.ticker.isin(TICKERS)].sort_values(["ticker", "date"]).reset_index(drop=True)
    log("loaded", G.ticker.nunique(), "of", len(TICKERS), "tickers; missing:", sorted(set(TICKERS) - set(G.ticker)))
    rows, early, late = {}, {}, {}
    for tk, g in G.groupby("ticker"):
        g = g.reset_index(drop=True)
        if len(g) < 150:
            continue
        rows[tk] = measure(g); early[tk] = measure(g, hi="2023-12-31"); late[tk] = measure(g, lo="2024-01-01")
    F = pd.DataFrame(rows).T.apply(lambda col: pd.to_numeric(col, errors="coerce") if col.name not in ("first",) else col)
    S = score(F)
    Fe = pd.DataFrame(early).T.apply(lambda col: pd.to_numeric(col, errors="coerce") if col.name not in ("first",) else col); Fl = pd.DataFrame(late).T.apply(lambda col: pd.to_numeric(col, errors="coerce") if col.name not in ("first",) else col)
    Se = score(Fe[Fe.big_rallies >= 3]); Sl = score(Fl[Fl.big_rallies >= 3])
    out = F.join(S)
    out["type_≤2023"] = Se["type"].reindex(out.index); out["type_2024+"] = Sl["type"].reindex(out.index)
    out = out.sort_values(["type", "🏗 TREND"], ascending=[True, False])
    cols = ["type", "🏗 TREND", "💥 SQUEEZE", "🎢 HYPE", "🏦 QUIET", "first", "atr_pct", "big_rallies", "pullback_med", "shallow_share", "collapse_share",
            "fast50_share", "rally_vol_med", "rally_vol_max", "blowoff_share", "ll_held_share", "hl3_share", "ext_eps", "ext_giveback_med",
            "spikes_yr", "biggest_rally_pct", "type_≤2023", "type_2024+"]
    pd.set_option("display.width", 320); pd.set_option("display.max_columns", 40)
    show = out[cols].copy()
    for k in cols[6:21]:
        show[k] = pd.to_numeric(show[k], errors="coerce").round(1)
    print(show.to_string())
    out[cols].to_csv(f"{H_}/stock_character.csv")
    json.dump({"tickers": out[cols].reset_index().rename(columns={"index": "ticker"}).to_dict("records"),
               "type_counts": out["type"].value_counts().to_dict()}, open(f"{H_}/RESULT.json", "w"), indent=1, ensure_ascii=False, default=str)
    log("done")


if __name__ == "__main__":
    main()
