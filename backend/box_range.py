"""📦 BOX — wide high base (2026-11-08, user: "BOX-is gansazgvreba app-shi ar gvaqvs … BOX + zone retest"). Display layer.

Definition = the sealed studies' one (research_out/box_lower_v1, wide_box_vol_v1), on the bars of the chart's timeframe:
  box at bar t  = over bars t-39..t: max high / min low − 1 in [15 %, 35 %], close > EMA50 on ≥ 90 % of them and EMA50_t > EMA50_t-40
                  (EMA50 adjust=False, needs > 100 bars of the series first)
  box_pos       = where the close sits in the 40-bar range: 'L' lower third · 'M' middle · 'U' upper third
  box_first     = the first close in the lower third (the BOX_LOWER_V1 entry bar; previous bar not in a box's lower third)
  box_hi / box_lo / box_rng (%) / box_age (consecutive box bars)
What the studies say (1D): lower-third entries +0.65 / +0.85 / +0.69 vs ordinary trend pullbacks ≈ 0 (BOX_LOWER_V1 H1 +0.52,
seen data) but explained by dip depth / momentum (H2 FMB NULL); the up/down-volume signature does not help (WIDE_BOX_VOL_V1 0/2);
Zone-Retest in a box's lower third +1.06 / +0.77 (hist) and +1.33 (prod 2022-26), descriptive; ZRT_BOX_V1 (89b2a80cdc8f3dfc) = WEAK: +0.64 / +0.80 / +1.27 over ZR outside a box but
median −2.5 vs −1.1 and top-20-out +0.14 (tail), FMB b +0.49 t 1.1 NULL — not a forward candidate."""
from __future__ import annotations

import numpy as np

L, LO, HI, ABOVE, WARM = 40, 0.15, 0.35, 0.90, 100


def compute(h, l, c) -> list[dict | None]:
    h, l, c = (np.asarray(x, float) for x in (h, l, c))
    n = len(c); out: list[dict | None] = [None] * n
    if n < WARM + L + 1:
        return out
    e = np.empty(n); e[0] = c[0]; a = 2.0 / 51.0
    for i in range(1, n):
        e[i] = a * c[i] + (1 - a) * e[i - 1] if np.isfinite(c[i]) else e[i - 1]
    age = 0; prev_low = False
    for t in range(WARM + L, n):
        s = t - L + 1; H_ = np.nanmax(h[s:t + 1]); L_ = np.nanmin(l[s:t + 1])
        ok = L_ > 0 and np.isfinite(c[t])
        rng = H_ / L_ - 1 if ok else np.nan
        ctx = ok and np.mean(c[s:t + 1] > e[s:t + 1]) >= ABOVE and e[t] > e[t - L]
        if not (ctx and LO <= rng <= HI):
            age = 0; prev_low = bool(ctx and c[t] <= L_ + (H_ - L_) / 3.0); continue
        age += 1
        f = (c[t] - L_) / (H_ - L_)
        pos = "L" if f <= 1 / 3 else "U" if f >= 2 / 3 else "M"
        out[t] = {"box_pos": pos, "box_hi": round(float(H_), 4), "box_lo": round(float(L_), 4), "box_rng": round(float(rng * 100), 1),
                  "box_age": age, "box_first": bool(pos == "L" and not prev_low)}
        prev_low = pos == "L"
    return out


def attach_bars(result: list, ticker: str | None = None) -> None:
    g = lambda k: [float(b.get(k) or np.nan) for b in result]
    for b, d in zip(result, compute(g("high"), g("low"), g("close"))):
        if d:
            b.update(d)


def last_state(h, l, c) -> dict | None:
    """box state of the last bar (for scanners)."""
    r = compute(h, l, c)
    return r[-1] if r else None
