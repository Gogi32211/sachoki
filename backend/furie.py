"""
backend/furie.py — 〰 FURIE: how well the formulas of Churchill & Brown ("Fourier Series and Boundary Value Problems")
describe the last N bars of price, and how far the last bar sits from that description (user, 2026-11-04).

Each bar t gets the trailing segment of N = 32 closes (bars t-31 .. t, nothing after t), y = 100 · ln(close), s = 0 .. N-1.
Six formula families are fitted by least squares (the non-linear rate / frequency on a fixed grid):
  —  LINE     y = C + B·s                                                          baseline (2 parameters)
  L  LEGENDRE y = Σ cₙ Pₙ(x), n = 0..3, x = 2s/(N−1) − 1   level · slope · curvature · S-shape (4)
  F  FOURIER  y = C + B·s + Σₙ₌₁³ [aₙ cos(2πns/N) + bₙ sin(2πns/N)]          series over the segment (8)
  H  HEAT     y = C + A₁ e^{−k s} + A₂ e^{−4k s}         modes n = 1, 2 of uₜ = k uₓₓ decay as e^{−k n² t} (4)
  W  WAVE     y = C + B·s + e^{−γ s} [A cos ω s + D sin ω s]                damped string mode (6)
  J  BESSEL   y = C + B·s + A J₀(α(s+1)) + D J₁(α(s+1))                    decaying ring after a shock (5)
best = the lowest BIC (N ln(RSS/N) + p ln N), so a formula with more terms has to earn them.
Per bar (32-bar segment; the same for 128 bars as fu2_*, and fu_x = the 32 × 128 interaction, see _inter):
fu = best code, fu_r2 = its R² % (MATCH), fu_rms = typical deviation % (DEVIATION), fu_z = the last bar's
deviation in rms units, fu_sk = out-of-sample skill %: the family chosen on bars t-31..t-5 extrapolated over t-4..t versus
"price unchanged" (> 0 = the formula's continuation beat the flat guess), fu_all = R² % of every family, fu_per / fu_ph =
period (bars) and phase of the oscillation for W / F (crest · falling · trough · rising).
Description only — FOURIER_CYCLES_V1 (2026-10) found cycle-phase entries backwards (trough −0.6, crest +0.3): a fitted cycle
is mostly the filter's own (Slutsky), not a forecast. /api/bar_signals → b["fu*"]; /api/furie/fit → the curves for the chart.
"""
from __future__ import annotations

import numpy as np
from scipy.special import j0, j1

N = 32          # short segment (bars)
N2 = 128        # long segment (user 2026-11-04: "32 da damatebit 128 … mati urtiertqmedebit") — fields fu2_*
N12, N64 = 12, 64   # user 2026-11-04 "modi 12 da 64 ic davamatot" — fields fu12_*, fu64_*
SCALES = {12: "fu12", 32: "fu", 64: "fu64", 128: "fu2"}      # segment length → field prefix (fu / fu2 kept for 32 / 128)
H = 5           # out-of-sample tail: fit on the first n−H bars, extrapolate over the last H
NAMES = {"-": "ხაზი (LINE)", "L": "ლეჟანდრი (LEGENDRE)", "F": "ფურიე (FOURIER)", "H": "სითბო (HEAT)", "W": "ტალღა (WAVE)",
         "J": "ბესელი (BESSEL)"}
PARAMS = {"-": 2, "L": 4, "F": 8, "H": 4, "W": 6, "J": 5}
_K = np.geomspace(0.01, 0.6, 14)
_G = (0.0, 0.03, 0.08, 0.15)
_A = np.geomspace(0.08, 2.0, 14)


def _bases(s: np.ndarray, n_seg: int) -> dict:
    """family → list of (grid params, design matrix len(s) × p). s may run past the segment (extrapolation)."""
    one = np.ones_like(s, float)
    x = 2 * s / (n_seg - 1) - 1
    out = {"-": [((), np.c_[one, s])],
           "L": [((), np.c_[one, x, (3 * x ** 2 - 1) / 2, (5 * x ** 3 - 3 * x) / 2])],
           "F": [((), np.c_[one, s, *[f(2 * np.pi * k * s / n_seg) for k in (1, 2, 3) for f in (np.cos, np.sin)]])],
           "H": [((k,), np.c_[one, np.exp(-k * s), np.exp(-4 * k * s)]) for k in _K],
           "W": [((p, g), np.c_[one, s, np.exp(-g * s) * np.cos(2 * np.pi * s / p), np.exp(-g * s) * np.sin(2 * np.pi * s / p)])
                 for p in np.geomspace(6, 2 * n_seg, 16) for g in _G],
           "J": [((a,), np.c_[one, s, j0(a * (s + 1)), j1(a * (s + 1))]) for a in _A]}
    return out


_SETS: dict = {}


def _sets(n: int) -> tuple[dict, dict, dict]:
    """(full, train, ext) bases for a segment of n bars; ext rows 0..n+H-1 = the segment and H bars beyond it."""
    if n not in _SETS:
        s = np.arange(n, dtype=float)
        _SETS[n] = (_bases(s, n), _bases(s[: n - H], n), _bases(np.arange(n + H, dtype=float), n))
    return _SETS[n]


def _fit(Y: np.ndarray, fams: dict) -> dict:
    """least squares of every window (rows of Y) on every basis → per family: rss, coef, grid index of the best grid point."""
    res = {}
    for f, lst in fams.items():
        best_rss = np.full(len(Y), np.inf); best_g = np.zeros(len(Y), int); best_c = None
        for gi, (_, X) in enumerate(lst):
            P = np.linalg.pinv(X, rcond=1e-10)
            c = Y @ P.T
            rss = ((Y - c @ X.T) ** 2).sum(1)
            better = rss < best_rss
            if best_c is None:
                best_c = np.zeros((len(Y), X.shape[1]))
            best_rss = np.where(better, rss, best_rss); best_g = np.where(better, gi, best_g); best_c[better] = c[better]
        res[f] = (best_rss, best_c, best_g)
    return res


def _bic(rss: np.ndarray, n: int, p: int) -> np.ndarray:
    return n * np.log(np.maximum(rss, 1e-12) / n) + p * np.log(n)


def _allowed(n: int) -> list[str]:
    """families allowed to compete on n bars: parameters ≤ half the bars (12 bars: no Fourier — 8 parameters on a random walk
    gave R² 99 and won 55 % of windows; 7 training bars: line / Legendre / heat only)."""
    return [f for f in PARAMS if PARAMS[f] <= (n + 1) // 2]


def _phase(f: str, coef: np.ndarray, grid: tuple, s_last: float, n_seg: int) -> tuple[float | None, str | None]:
    """period (bars) and phase label of the oscillation at the last bar (W: the mode, F: the largest harmonic)."""
    if f == "W":
        per = grid[0]; a, d = coef[2], coef[3]
    elif f == "F":
        amps = [np.hypot(coef[2 + 2 * i], coef[3 + 2 * i]) for i in range(3)]
        i = int(np.argmax(amps)); per = n_seg / (i + 1); a, d = coef[2 + 2 * i], coef[3 + 2 * i]
    else:
        return None, None
    th = (2 * np.pi * s_last / per - np.arctan2(d, a)) % (2 * np.pi)      # a cos + d sin = R cos(ωs − φ); θ = 0 crest, π trough
    lab = "crest" if th < np.pi / 4 or th >= 7 * np.pi / 4 else "falling" if th < 3 * np.pi / 4 else \
        "trough" if th < 5 * np.pi / 4 else "rising"
    return round(float(per), 1), lab


def describe(close: np.ndarray, N: int = N) -> list[dict | None]:
    """one dict per bar (None for the first N−1 bars or a window with a non-positive close); N = segment length."""
    _FULL, _TRAIN, _EXT = _sets(N)
    c = np.asarray(close, float); n = len(c)
    out: list[dict | None] = [None] * n
    if n < N:
        return out
    W = np.lib.stride_tricks.sliding_window_view(c, N)
    ok = np.isfinite(W).all(1) & (W > 0).all(1)
    if not ok.any():
        return out
    Y = 100 * np.log(W[ok]); idx = np.flatnonzero(ok) + N - 1
    full = _fit(Y, _FULL)
    tss = ((Y - Y.mean(1, keepdims=True)) ** 2).sum(1)
    fams = list(_FULL)
    sel = _allowed(N)                                     # a family competes only with params ≤ n/2 (12 bars: not F)
    bic = np.vstack([_bic(full[f][0], N, PARAMS[f]) for f in sel])
    best = bic.argmin(0)
    # out of sample: family chosen on the first N−H bars, extrapolated over the last H, vs "unchanged since bar N−H−1"
    ftr = _allowed(N - H)
    tr = _fit(Y[:, : N - H], {f: _TRAIN[f] for f in ftr})
    bic_tr = np.vstack([_bic(tr[f][0], N - H, PARAMS[f]) for f in ftr])
    best_tr = bic_tr.argmin(0)
    pred = np.zeros((len(Y), H))
    for fi, f in enumerate(ftr):
        m = best_tr == fi
        if not m.any():
            continue
        _, cf, gi = tr[f]
        for g in np.unique(gi[m]):
            mm = m & (gi == g)
            X = _EXT[f][g][1][N - H: N]
            pred[mm] = cf[mm] @ X.T
    err = np.abs(pred - Y[:, N - H:]).mean(1)
    naive = np.abs(Y[:, N - H:] - Y[:, [N - H - 1]]).mean(1)
    skill = np.where(naive > 1e-9, 1 - err / np.maximum(naive, 1e-9), 0.0)
    for r in range(len(Y)):
        f = sel[best[r]]; rss, cf, gi = full[f]
        X = _FULL[f][gi[r]][1]
        resid = Y[r] - cf[r] @ X.T
        rms = float(np.sqrt(rss[r] / N))
        per, ph = _phase(f, cf[r], _FULL[f][gi[r]][0], N - 1, N)
        fit = cf[r] @ X.T
        out[idx[r]] = {
            "fu_sl": round(float(fit[-1] - fit[-2]), 2),          # slope of the fitted curve at the last bar, % per bar
            "fu_k": round(float(fit[-1] - 2 * fit[-2] + fit[-3]), 3),   # end curvature (> 0 = bending up) — FURIE_PARABOLA / U64
            "fu": f, "fu_r2": int(round(100 * (1 - rss[r] / tss[r]))) if tss[r] > 0 else 0,
            "fu_rms": round(rms, 2), "fu_z": round(float(resid[-1] / rms), 1) if rms > 0 else 0.0,
            "fu_sk": int(round(100 * float(np.clip(skill[r], -9.99, 1)))), "fu_tr": ftr[best_tr[r]],
            "fu_all": {g: int(round(100 * (1 - full[g][0][r] / tss[r]))) if tss[r] > 0 else 0 for g in fams},
            "fu_per": per, "fu_ph": ph,
        }
    return out


def _inter(a: dict, b: dict) -> str:
    """32 × 128 interaction: direction of the two fitted curves at the last bar (short then long: ↑↑ ↓↓ ↓↑ pullback inside a
    rise, ↑↓ bounce inside a fall, → when |slope| < 0.05 %/bar) + where the last bar stands on both (z ≥ 2 = ⇈/⇊ stretched
    on BOTH scales, opposite signs = ⇅ short stretched against the long)."""
    d = lambda x: "→" if abs(x) < 0.05 else ("↑" if x > 0 else "↓")
    tag = d(a["fu_sl"]) + d(b["fu_sl"])
    za, zb = a["fu_z"], b["fu_z"]
    if za >= 2 and zb >= 2:
        tag += "⇈"
    elif za <= -2 and zb <= -2:
        tag += "⇊"
    elif abs(za) >= 2 and za * zb < 0:
        tag += "⇅"
    return tag


def _inter4(ds: list) -> str:
    """12 · 32 · 64 · 128: direction of each fitted curve at the bar (short → long) + ⇊k / ⇈k when k ≥ 2 scales have the bar
    ≤ −2σ / ≥ +2σ from their curve."""
    d = lambda x: "→" if abs(x) < 0.05 else ("↑" if x > 0 else "↓")
    tag = "".join(d(x["fu_sl"]) for x in ds)
    lo = sum(x["fu_z"] <= -2 for x in ds); hi = sum(x["fu_z"] >= 2 for x in ds)
    if lo >= 2:
        tag += f"⇊{lo}"
    elif hi >= 2:
        tag += f"⇈{hi}"
    return tag


def attach_bars(result: list, ticker: str | None = None) -> None:
    """/api/bar_signals: fu12_* / fu* / fu64_* / fu2_* = the 12 / 32 / 64 / 128-bar segments, fu_x = 32 × 128 interaction,
    fu_x4 = the four directions 12·32·64·128 + how many scales see the bar stretched."""
    if len(result) < N12:
        return
    c = np.array([float(b.get("close") or np.nan) for b in result])
    per = {n: (describe(c, n) if len(result) >= n else [None] * len(result)) for n in SCALES}
    for i, b in enumerate(result):
        for n, pre in SCALES.items():
            d = per[n][i]
            if d:
                b.update(d if pre == "fu" else {pre + k[2:]: v for k, v in d.items()})
        d, e = per[N][i], per[N2][i]
        if d and e:
            b["fu_x"] = _inter(d, e)
        ds = [per[n][i] for n in SCALES]
        if all(ds):
            b["fu_x4"] = _inter4(ds)
            # ⚠ U64 + 12↑32↑ (2026-11-07, FURIE_U64_V1 post-hoc, forward-only): the 64-bar curve still falling but bending up while
            # the 12- and 32-bar curves already rise — inside that U-turn A2 was −0.30 / −0.20 / −0.27 (MINE / VERIFY / HOLDOUT).
            # A late-entry WARNING (description), not a tested veto.
            d12, d32, d64 = per[N12][i], per[N][i], per[64][i]
            if d64["fu_sl"] <= -0.05 and d64["fu_k"] > 0.01 and d12["fu_sl"] >= 0.05 and d32["fu_sl"] >= 0.05:
                b["fu_u64w"] = 1


def fit_segment(closes: list[float], ahead: int = H, N: int = N) -> dict:
    """Chart curves for ONE segment (the last N closes given): every family's fitted prices on the segment plus `ahead`
    bars of extrapolation, and the out-of-sample curve (fitted on the first N−H bars, extrapolated to the end + ahead)."""
    _FULL, _TRAIN, _EXT = _sets(N)
    c = np.asarray(closes, float)[-N:]
    if len(c) < N or not (np.isfinite(c).all() and (c > 0).all()):
        return {"error": f"need {N} positive closes"}
    y = 100 * np.log(c)[None, :]
    ext = _bases(np.arange(N + ahead, dtype=float), N)
    ftr = _allowed(N - H)
    full = _fit(y, _FULL); tr = _fit(y[:, : N - H], {f: _TRAIN[f] for f in ftr})
    fams = list(_FULL); sel = _allowed(N)
    bic = [float(_bic(full[f][0], N, PARAMS[f])[0]) if f in sel else np.inf for f in fams]
    bic_tr = [float(_bic(tr[f][0], N - H, PARAMS[f])[0]) for f in ftr]
    tss = float(((y - y.mean()) ** 2).sum())
    to_px = lambda v: [round(float(np.exp(x / 100)), 4) for x in v]
    curves = {}
    for f in fams:
        rss, cf, gi = full[f]; X = ext[f][int(gi[0])][1]
        curves[f] = {"name": NAMES[f], "r2": round(100 * (1 - float(rss[0]) / tss), 1) if tss > 0 else 0.0,
                     "rms": round(float(np.sqrt(rss[0] / N)), 2), "bic": round(bic[fams.index(f)], 1) if np.isfinite(bic[fams.index(f)]) else None,
                     "grid": [round(float(g), 3) for g in _FULL[f][int(gi[0])][0]], "fit": to_px(cf[0] @ X.T)}
    ft = ftr[int(np.argmin(bic_tr))]; _, cf, gi = tr[ft]
    return {"n": N, "h": H, "ahead": ahead, "best": fams[int(np.argmin(bic))], "best_train": ft,
            "oos": to_px(cf[0] @ ext[ft][int(gi[0])][1].T), "curves": curves}
