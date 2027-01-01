"""📶 TC — Webull / Trading Central "Technical Signals", reconstructed from OHLC (DESCRIPTIVE layer, 2026-10-22).

User: "webullidan yvela signali ra parametrebitac iq aris camoigo da analogiurebi avawyot — calke webull
signalebis zoli — da mere shevisvavlot korelacia an divergencia chvens signalebtan". Webull has no API for the
Trading Central panel; the events are rebuilt here from Trading Central's published definitions (same
parameters the panel shows). Everything is point-in-time: an event is stamped on the bar where its condition
becomes true (crosses need the previous bar only; the island / key-reversal / two-bar patterns need the
bars already closed).

TC_EVENTS_V1 (sealed, k=26, 2026-10-22): 0/24 events carry an edge alone, the count ladder is flat, the OOS
model adds −0.002 AUC, and waiting for a TC cluster after an ⚖️≥4 bottom costs −2.4/−3.4 pp. This layer
is a MIRROR of the Webull panel for co-occurrence / divergence study — never a score, edge or veto input.

Groups (bull / bear codes):
  TECHNICAL INDICATOR
    MACD↑/↓   MACD(12,26,9) line crosses its signal line
    MOM↑/↓    Momentum(10) = (close − close[10]) / close crosses 0 (TC)
    CCI↑/↓    CCI(20) rises above +100 (↑) / falls below −100 (↓); CCIx↓ / CCIx↑ = end of that trend (back below +100 / above −100)
    STO↑/↓    Fast Stochastic(14,3) and SST↑/↓ Slow Stochastic(14,3,3): %K and %D both cross back above 20 and %K crosses above %D, all within 5 bars (mirror at 80) — TC rule
    WPR↑/↓    Williams %R(14) crosses −50 after ≤ −80 (↑) / ≥ −20 (↓) within 14 bars
    RSI↑/↓    RSI(14) rises back above 30 (↑) / falls back below 70 (↓) — TC's oversold/overbought exit
    KST↑/↓    Short-term KST (ROC 10/15/20/30, SMA 10/10/10/15, weights 1-4) crosses its 9-SMA signal; MKST↑/↓ medium-term KST (Pring intermediate, daily ≈ weekly ×5)
    MA21/50/200↑/↓  close crosses the SMA (TC "Price Crosses Moving Average"); MAx✓ = TC confirmation: the SMA turns in the cross direction within X bars
    DMA↑/↓    Double MA crossover SMA50 × SMA200; DMA21↑/↓ = SMA21 × SMA50
    TMA↑/↓    Triple MA crossover: SMA9 crosses SMA18 with SMA4 already beyond SMA9 (TC: started 4×9, confirmed 9×18)
    BB↑/↓     close moves more than 2 SD below (↑, over-extension → reversal) / above (↓) the 20-SMA (TC)
    GAP↑/↓    gap up (low > high[1]) / gap down (high < low[1])
  CANDLESTICK
    2BR↑/↓    Two-Bar Reversal: bar1 closes near its low after a decline, bar2 opens near bar1 low and closes near its high (↑); mirror (↓)
    KRB↑/↓    Key Reversal Bar: new 20-bar low and close above the prior close (↑) / new 20-bar high and close below (↓)
    ISL↑/↓    Island Bottom (gap down, ≥1 bar, gap up leaving the island) / Island Top
    EXH↑/↓    Exhaustion Bar: after ≥ 5 bars down, a wide-range (≥ 1.5 ATR) bar with volume ≥ 1.5× avg20 that closes in its upper third (↑) / mirror
    HAM↑ / SS↓  Hammer: lower shadow ≥ 2× body, upper ≤ 0.2× range, after a decline / Shooting Star: mirror after an advance
    IB↑/↓     Inside Bar after a decline (bullish) / after an advance (bearish)
    OB↑/↓     Outside Bar after a downtrend (↑) / uptrend (↓) — TC uses the inbound trend, not the bar colour
    ENG↑/↓    Engulfing Line (TC): real body larger than the previous opposite-colour body, against the inbound trend
    IHM↑ Inverted Hammer · HGM↓ Hanging Man · GRV↑/↓ Gravestone (bullish after a downtrend / bearish after an uptrend)
  CLASSIC PATTERN
    DBT↑qN / DTP↓qN  Double Bottom / Top per the Webull/TC text (research_out/webull_tc/Double_Bottom.md): two 5-5 pivot lows within ±3 %, rise ≥ 10 % between, 15–250 bars apart, preceding downtrend, confirmed by the first close above the highest high between the lows; qN = quality flags met (vol L2<L1 · confirmation volume spike · below SMA50/200 · inbound ≥ 2× pattern)
"""
from __future__ import annotations
import numpy as np
from numba import njit

NEED = 220  # bars of warm-up for SMA200 / KST


@njit(cache=True)
def _run(o, h, l, c, v, bull, bear, ex):
    """bull/bear: int32 bitmasks per bar; ex: extra codes (DOJI family / double top-bottom) bitmask."""
    n = len(c)
    if n < 60:
        return
    ema12 = c[0]; ema26 = c[0]; sig = 0.0
    g = 0.0; ls_ = 0.0
    rsi = np.full(n, np.nan); macdh = np.full(n, np.nan); mom = np.full(n, np.nan); cci = np.full(n, np.nan)
    sk = np.full(n, np.nan); sd = np.full(n, np.nan); wpr = np.full(n, np.nan)
    s4 = np.full(n, np.nan); s9 = np.full(n, np.nan); s18 = np.full(n, np.nan); s21 = np.full(n, np.nan); s50 = np.full(n, np.nan); s200 = np.full(n, np.nan)
    bbl = np.full(n, np.nan); bbh = np.full(n, np.nan); kst = np.full(n, np.nan); ksts = np.full(n, np.nan)
    atr = np.full(n, np.nan); vol20 = np.full(n, np.nan)
    # rolling helpers
    for t in range(n):
        ema12 = c[t] * (2 / 13) + ema12 * (11 / 13); ema26 = c[t] * (2 / 27) + ema26 * (25 / 27)
        m = ema12 - ema26; sig = m if t == 0 else m * 0.2 + sig * 0.8; macdh[t] = m - sig
        if t >= 10: mom[t] = (c[t] - c[t - 10]) / c[t]
        if t >= 3:
            s = 0.0
            for j in range(t - 3, t + 1): s += c[j]
            s4[t] = s / 4
        if t >= 8:
            s = 0.0
            for j in range(t - 8, t + 1): s += c[j]
            s9[t] = s / 9
        if t >= 17:
            s = 0.0
            for j in range(t - 17, t + 1): s += c[j]
            s18[t] = s / 18
        if t >= 20:
            s = 0.0
            for j in range(t - 20, t + 1): s += c[j]
            s21[t] = s / 21
        if t >= 49:
            s = 0.0
            for j in range(t - 49, t + 1): s += c[j]
            s50[t] = s / 50
        if t >= 199:
            s = 0.0
            for j in range(t - 199, t + 1): s += c[j]
            s200[t] = s / 200
        if t >= 19:
            tp = 0.0
            for j in range(t - 19, t + 1): tp += (h[j] + l[j] + c[j]) / 3
            mtp = tp / 20; md = 0.0
            for j in range(t - 19, t + 1): md += abs((h[j] + l[j] + c[j]) / 3 - mtp)
            md /= 20; cci[t] = ((h[t] + l[t] + c[t]) / 3 - mtp) / (0.015 * md) if md > 0 else 0.0
            sm = 0.0
            for j in range(t - 19, t + 1): sm += c[j]
            sm /= 20; ss = 0.0
            for j in range(t - 19, t + 1): ss += (c[j] - sm) ** 2
            sdv = (ss / 20) ** 0.5; bbl[t] = sm - 2 * sdv; bbh[t] = sm + 2 * sdv
            vs = 0.0
            for j in range(t - 19, t + 1): vs += v[j]
            vol20[t] = vs / 20
        if t >= 13:
            hh = h[t]; ll = l[t]
            for j in range(t - 13, t + 1):
                if h[j] > hh: hh = h[j]
                if l[j] < ll: ll = l[j]
            rng = hh - ll
            sk[t] = 100 * (c[t] - ll) / rng if rng > 0 else 50.0
            wpr[t] = -100 * (hh - c[t]) / rng if rng > 0 else -50.0
            if t >= 15: sd[t] = (sk[t] + sk[t - 1] + sk[t - 2]) / 3
        if t == 14:
            g = 0.0; ls_ = 0.0
            for j in range(1, 15):
                d = c[j] - c[j - 1]
                if d > 0: g += d
                else: ls_ -= d
            g /= 14; ls_ /= 14; rsi[t] = 100 - 100 / (1 + g / ls_) if ls_ > 0 else 100.0
        elif t > 14:
            d = c[t] - c[t - 1]
            g = (g * 13 + (d if d > 0 else 0.0)) / 14; ls_ = (ls_ * 13 + (-d if d < 0 else 0.0)) / 14
            rsi[t] = 100 - 100 / (1 + g / ls_) if ls_ > 0 else 100.0
        # ATR14 (simple TR mean)
        if t >= 14:
            s = 0.0
            for j in range(t - 13, t + 1):
                tr = max(h[j] - l[j], abs(h[j] - c[j - 1]), abs(l[j] - c[j - 1])); s += tr
            atr[t] = s / 14
    # KST: ROC(10) sma10 *1 + ROC(15) sma10 *2 + ROC(20) sma10 *3 + ROC(30) sma15 *4 ; signal sma9
    for t in range(45, n):
        tot = 0.0
        for (rl, sl, w) in ((10, 10, 1.0), (15, 10, 2.0), (20, 10, 3.0), (30, 15, 4.0)):
            s = 0.0
            for j in range(t - sl + 1, t + 1): s += (c[j] / c[j - rl] - 1) * 100
            tot += w * s / sl
        kst[t] = tot
    for t in range(54, n):
        s = 0.0
        for j in range(t - 8, t + 1): s += kst[j]
        ksts[t] = s / 9
    # Medium-term KST (Pring's intermediate weekly KST: ROC 10/13/15/20 smoothed 10/13/15/20, signal 9 weeks),
    # on daily bars ×5 (ROC 50/65/75/100, SMA 50/65/75/100, signal 45). TC stamps it at week-end; we stamp the cross bar.
    mkst = np.full(n, np.nan); mksts = np.full(n, np.nan)
    rocs = np.full((4, n), np.nan)
    RL = (50, 65, 75, 100)
    for i in range(4):
        for t in range(RL[i], n): rocs[i, t] = (c[t] / c[t - RL[i]] - 1) * 100
    for t in range(200, n):
        tot = 0.0
        for i in range(4):
            sl = RL[i]; s = 0.0
            for j in range(t - sl + 1, t + 1): s += rocs[i, j]
            tot += (i + 1) * s / sl
        mkst[t] = tot
    for t in range(245, n):
        s = 0.0
        for j in range(t - 44, t + 1): s += mkst[j]
        mksts[t] = s / 45
    # Slow stochastic: %K slow = SMA3(%K fast), %D slow = SMA3(%K slow)
    ssk = np.full(n, np.nan); ssd = np.full(n, np.nan)
    for t in range(15, n): ssk[t] = (sk[t] + sk[t - 1] + sk[t - 2]) / 3
    for t in range(17, n): ssd[t] = (ssk[t] + ssk[t - 1] + ssk[t - 2]) / 3
    # TC stochastic event: %K and %D both cross back above 20 and %K crosses above %D, all three within 5 bars (mirror at 80)
    stb = np.zeros(n, np.bool_); sts = np.zeros(n, np.bool_); slb = np.zeros(n, np.bool_); sls = np.zeros(n, np.bool_)
    for pass_ in range(2):
        K = sk if pass_ == 0 else ssk; D = sd if pass_ == 0 else ssd
        ku = np.zeros(n, np.bool_); du = np.zeros(n, np.bool_); kdu = np.zeros(n, np.bool_)
        kd_ = np.zeros(n, np.bool_); dd_ = np.zeros(n, np.bool_); kdd = np.zeros(n, np.bool_)
        for t in range(1, n):
            if K[t] == K[t] and K[t - 1] == K[t - 1] and D[t] == D[t] and D[t - 1] == D[t - 1]:
                ku[t] = K[t] > 20 and K[t - 1] <= 20; du[t] = D[t] > 20 and D[t - 1] <= 20; kdu[t] = K[t] > D[t] and K[t - 1] <= D[t - 1]
                kd_[t] = K[t] < 80 and K[t - 1] >= 80; dd_[t] = D[t] < 80 and D[t - 1] >= 80; kdd[t] = K[t] < D[t] and K[t - 1] >= D[t - 1]
        for t in range(6, n):
            a1 = False; a2 = False; a3 = False; b1 = False; b2 = False; b3 = False
            p1 = False; p2 = False; p3 = False; q1 = False; q2 = False; q3 = False
            for j in range(t - 4, t + 1):
                a1 = a1 or ku[j]; a2 = a2 or du[j]; a3 = a3 or kdu[j]; b1 = b1 or kd_[j]; b2 = b2 or dd_[j]; b3 = b3 or kdd[j]
            for j in range(t - 5, t):
                p1 = p1 or ku[j]; p2 = p2 or du[j]; p3 = p3 or kdu[j]; q1 = q1 or kd_[j]; q2 = q2 or dd_[j]; q3 = q3 or kdd[j]
            bull_now = a1 and a2 and a3 and not (p1 and p2 and p3)
            bear_now = b1 and b2 and b3 and not (q1 and q2 and q3)
            if pass_ == 0:
                stb[t] = bull_now; sts[t] = bear_now
            else:
                slb[t] = bull_now; sls[t] = bear_now
    # Price-crosses-MA confirmation (TC: confirmed when the MA turns in the cross direction within X bars, X = MA period)
    pend_dir = np.zeros(3, np.int64); pend_until = np.zeros(3, np.int64)
    # pivots for double top / bottom (5-5, confirmed at t+5)
    for t in range(1, n):
        b = 0; r = 0; e = 0
        def_ = 0
        # ---- technical indicator crosses ----
        if macdh[t] == macdh[t] and macdh[t - 1] == macdh[t - 1]:
            if macdh[t] > 0 and macdh[t - 1] <= 0: b |= 1 << 0
            if macdh[t] < 0 and macdh[t - 1] >= 0: r |= 1 << 0
        if mom[t] == mom[t] and mom[t - 1] == mom[t - 1]:
            if mom[t] > 0 and mom[t - 1] <= 0: b |= 1 << 1
            if mom[t] < 0 and mom[t - 1] >= 0: r |= 1 << 1
        if cci[t] == cci[t] and cci[t - 1] == cci[t - 1]:
            # TC: either ±100 line crossed upward = bullish (CRL 10-20 fired with CCI 334), downward = bearish
            # TC: bullish when CCI rises above +100; end of that bullish trend when it falls back below +100;
            # bearish when it falls below −100; end of that bearish trend when it rises back above −100.
            if cci[t] > 100 and cci[t - 1] <= 100: b |= 1 << 2
            if cci[t] < -100 and cci[t - 1] >= -100: r |= 1 << 2
            if cci[t] > -100 and cci[t - 1] <= -100: b |= 1 << 23       # CCIx↑ — end of the bearish trend
            if cci[t] < 100 and cci[t - 1] >= 100: r |= 1 << 23         # CCIx↓ — end of the bullish trend
        if sd[t] == sd[t] and sd[t - 1] == sd[t - 1]:
            pass
        if stb[t]: b |= 1 << 3
        if sts[t]: r |= 1 << 3
        if slb[t]: b |= 1 << 22
        if sls[t]: r |= 1 << 22
        if mksts[t] == mksts[t] and mksts[t - 1] == mksts[t - 1]:
            if mkst[t] > mksts[t] and mkst[t - 1] <= mksts[t - 1]: b |= 1 << 24
            if mkst[t] < mksts[t] and mkst[t - 1] >= mksts[t - 1]: r |= 1 << 24
        if wpr[t] == wpr[t] and wpr[t - 1] == wpr[t - 1] and t >= 14:
            mn = 0.0; mx = -100.0
            for j in range(t - 13, t + 1):
                if wpr[j] < mn: mn = wpr[j]
                if wpr[j] > mx: mx = wpr[j]
            if wpr[t] > -50 and wpr[t - 1] <= -50 and mn <= -80: b |= 1 << 4
            if wpr[t] < -50 and wpr[t - 1] >= -50 and mx >= -20: r |= 1 << 4
        if rsi[t] == rsi[t] and rsi[t - 1] == rsi[t - 1]:
            # TC RSI event = leaving the oversold / overbought zone (RGTI 10-21 fired at RSI 33 rising from 28)
            if rsi[t] > 30 and rsi[t - 1] <= 30: b |= 1 << 5
            if rsi[t] < 70 and rsi[t - 1] >= 70: r |= 1 << 5
        if ksts[t] == ksts[t] and ksts[t - 1] == ksts[t - 1]:
            if kst[t] > ksts[t] and kst[t - 1] <= ksts[t - 1]: b |= 1 << 6
            if kst[t] < ksts[t] and kst[t - 1] >= ksts[t - 1]: r |= 1 << 6
        mi = 0
        for (arr, bit, per) in ((s21, 7, 21), (s50, 8, 50), (s200, 9, 200)):
            if arr[t] == arr[t] and arr[t - 1] == arr[t - 1]:
                if c[t] > arr[t] and c[t - 1] <= arr[t - 1]:
                    b |= 1 << bit; pend_dir[mi] = 1; pend_until[mi] = t + per
                if c[t] < arr[t] and c[t - 1] >= arr[t - 1]:
                    r |= 1 << bit; pend_dir[mi] = -1; pend_until[mi] = t + per
                # confirmation: the MA turns in the cross direction within X bars (first such bar)
                if pend_dir[mi] != 0 and t <= pend_until[mi] and t >= 2 and arr[t - 2] == arr[t - 2]:
                    slope = arr[t] - arr[t - 1]
                    if pend_dir[mi] == 1 and slope > 0:
                        b |= 1 << (25 + mi); pend_dir[mi] = 0
                    elif pend_dir[mi] == -1 and slope < 0:
                        r |= 1 << (25 + mi); pend_dir[mi] = 0
                if t > pend_until[mi]: pend_dir[mi] = 0
            mi += 1
        if s200[t] == s200[t] and s200[t - 1] == s200[t - 1]:
            if s50[t] > s200[t] and s50[t - 1] <= s200[t - 1]: b |= 1 << 10
            if s50[t] < s200[t] and s50[t - 1] >= s200[t - 1]: r |= 1 << 10
        if s50[t] == s50[t] and s50[t - 1] == s50[t - 1]:
            if s21[t] > s50[t] and s21[t - 1] <= s50[t - 1]: b |= 1 << 28     # DMA21↑ (21 × 50, shorter-term)
            if s21[t] < s50[t] and s21[t - 1] >= s50[t - 1]: r |= 1 << 28
        if s18[t] == s18[t] and s18[t - 1] == s18[t - 1]:
            # TC: started when 4 crosses 9, CONFIRMED when 9 crosses 18 in the same direction (event = confirmation)
            if s9[t] > s18[t] and s9[t - 1] <= s18[t - 1] and s4[t] > s9[t]: b |= 1 << 11
            if s9[t] < s18[t] and s9[t - 1] >= s18[t - 1] and s4[t] < s9[t]: r |= 1 << 11
        if bbl[t] == bbl[t] and bbl[t - 1] == bbl[t - 1]:
            # TC: bullish when the price CLOSES more than 2 SD below the 20-SMA, bearish when more than 2 SD above
            # + Farley's over-extension that TC implements: more than 50 % of the bar lies beyond the band
            rg = h[t] - l[t]
            if rg > 0 and c[t] < bbl[t] and (bbl[t] - l[t]) / rg > 0.5 and not (c[t - 1] < bbl[t - 1]): b |= 1 << 12
            if rg > 0 and c[t] > bbh[t] and (h[t] - bbh[t]) / rg > 0.5 and not (c[t - 1] > bbh[t - 1]): r |= 1 << 12
        if l[t] > h[t - 1]: b |= 1 << 13
        if h[t] < l[t - 1]: r |= 1 << 13
        # ---- candlesticks ----
        rng_t = h[t] - l[t]; body = abs(c[t] - o[t]); up_sh = h[t] - max(o[t], c[t]); lo_sh = min(o[t], c[t]) - l[t]
        decl = t >= 5 and c[t - 1] < c[t - 5]; adv = t >= 5 and c[t - 1] > c[t - 5]
        rng_p = h[t - 1] - l[t - 1]
        # average range of the 10 bars before t (TC: "wide relative to the previous bars")
        ar10 = 0.0
        if t >= 11:
            for j in range(t - 10, t): ar10 += h[j] - l[j]
            ar10 /= 10
        down5 = t >= 7 and c[t - 1] < c[t - 6]; up5_ = t >= 7 and c[t - 1] > c[t - 6]
        # Two Bar Reversal (TC): after a persistent inbound trend, bar 1 continues it dramatically (opens near one
        # extreme, closes near the other); bar 2 completely negates it — opens near bar 1's close, closes near bar 1's
        # open, again with open/close near its extremes. Wide ranges on both bars = more climactic (not required).
        ar10p = 0.0
        if t >= 12:
            for j in range(t - 11, t - 1): ar10p += h[j] - l[j]
            ar10p /= 10
        wide2 = ar10p > 0 and rng_p >= 1.25 * ar10p and rng_t >= 1.25 * ar10p
        if rng_p > 0 and rng_t > 0 and t >= 12 and wide2:
            if (down5 and c[t - 1] < o[t - 1] and (c[t - 1] - l[t - 1]) / rng_p <= 0.3 and (h[t - 1] - o[t - 1]) / rng_p <= 0.3
                    and o[t] <= c[t - 1] + 0.3 * rng_p and o[t] >= c[t - 1] - 0.6 * rng_p and c[t] >= o[t - 1] - 0.3 * rng_p and c[t] > o[t]
                    and (o[t] - l[t]) / rng_t <= 0.3 and (h[t] - c[t]) / rng_t <= 0.3):
                b |= 1 << 14
            if (up5_ and c[t - 1] > o[t - 1] and (h[t - 1] - c[t - 1]) / rng_p <= 0.3 and (o[t - 1] - l[t - 1]) / rng_p <= 0.3
                    and o[t] >= c[t - 1] - 0.3 * rng_p and o[t] <= c[t - 1] + 0.6 * rng_p and c[t] <= o[t - 1] + 0.3 * rng_p and c[t] < o[t]
                    and (h[t] - o[t]) / rng_t <= 0.3 and (c[t] - l[t]) / rng_t <= 0.3):
                r |= 1 << 14
        # Key Reversal Bar (TC): after a prolonged reaction the bar opens strongly in the trend direction, its range is
        # very wide relative to the preceding bars, and it closes near or above the previous close (mirror in uptrends).
        if t >= 11 and ar10 > 0 and rng_t > 0:
            lo10 = l[t - 1]; hi10 = h[t - 1]
            for j in range(t - 10, t):
                if l[j] < lo10: lo10 = l[j]
                if h[j] > hi10: hi10 = h[j]
            if (c[t - 1] < c[t - 11] and o[t] < l[t - 1] - 0.5 * ar10 and l[t] < lo10 and rng_t >= 1.5 * ar10
                    and c[t] >= c[t - 1] - 0.1 * rng_t and vol20[t] == vol20[t] and v[t] >= 1.5 * vol20[t]):
                b |= 1 << 15
            if (c[t - 1] > c[t - 11] and o[t] > h[t - 1] + 0.5 * ar10 and h[t] > hi10 and rng_t >= 1.5 * ar10
                    and c[t] <= c[t - 1] + 0.1 * rng_t and vol20[t] == vol20[t] and v[t] >= 1.5 * vol20[t]):
                r |= 1 << 15
        # island bottom: gap DOWN into the island at t-k (h[t-k] < l[t-k-1]), island bars t-k..t-1 all below both gap edges,
        # gap UP out of it today (l[t] > h[t-1]); island top = mirror. 1..10 island bars.
        if t >= 3 and l[t] > h[t - 1]:
            for k in range(1, 11):
                if t - k - 1 < 0: break
                if h[t - k] < l[t - k - 1]:
                    mx = h[t - k]
                    for j in range(t - k, t): 
                        if h[j] > mx: mx = h[j]
                    if mx < l[t - k - 1] and mx < l[t] and l[t] > l[t - k - 1]: b |= 1 << 16
                    break
        if t >= 3 and h[t] < l[t - 1]:
            for k in range(1, 11):
                if t - k - 1 < 0: break
                if l[t - k] > h[t - k - 1]:
                    mn = l[t - k]
                    for j in range(t - k, t):
                        if l[j] < mn: mn = l[j]
                    if mn > h[t - k - 1] and mn > h[t] and h[t] < h[t - k - 1]: r |= 1 << 16
                    break
        # Exhaustion Bar (TC): after a rapid move the bar opens with a large gap in the trend direction, is extremely
        # wide relative to the previous bars, opens in the lower half (downtrend) and closes above the open in the top
        # half, and completes with the gap to the left still in place (mirror for the bearish bar). Heavy volume supports.
        if t >= 11 and ar10 > 0 and rng_t > 0:
            if (down5 and o[t] < l[t - 1] and h[t] < l[t - 1] and rng_t >= 1.5 * ar10
                    and (o[t] - l[t]) / rng_t <= 0.5 and c[t] > o[t] and (c[t] - l[t]) / rng_t >= 0.5):
                b |= 1 << 17
            if (up5_ and o[t] > h[t - 1] and l[t] > h[t - 1] and rng_t >= 1.5 * ar10
                    and (h[t] - o[t]) / rng_t <= 0.5 and c[t] < o[t] and (h[t] - c[t]) / rng_t >= 0.5):
                r |= 1 << 17
        # Hammer (TC): after a downtrend, a small real body near the TOP of the range (white preferable, black allowed),
        # a long lower shadow and an upper shadow that is very small or non-existent.
        # Shooting Star (no TC text pasted): the mirror shape after an uptrend — kept as before.
        if rng_t > 0:
            if down5 and body <= 0.35 * rng_t and lo_sh >= 2 * max(body, 1e-9) and up_sh <= 0.1 * rng_t: b |= 1 << 18
            if up5_ and body > 0 and up_sh >= 2 * body and lo_sh <= 0.2 * rng_t: r |= 1 << 18
            # Inverted Hammer (TC): after a downtrend, upper shadow LONGER than the real body, lower shadow small or
            # non-existent (≤ 10 % of the range); body gap-away from the previous body and a long upper shadow support it.
            if down5 and up_sh > body and up_sh >= 0.5 * rng_t and lo_sh <= 0.1 * rng_t: b |= 1 << 29
            # Hanging Man (TC): after an uptrend, small real body near the top, lower shadow ≥ 2 × body, upper shadow very
            # small or non-existent (black body preferable, white allowed).
            if up5_ and body <= 0.35 * rng_t and lo_sh >= 2 * max(body, 1e-9) and up_sh <= 0.1 * rng_t: r |= 1 << 29
            # Gravestone (TC, bullish after a downtrend / bearish after an uptrend): long upper shadow, no (or a small)
            # real body and no (or a small) lower shadow.
            if body <= 0.1 * rng_t and up_sh >= 0.7 * rng_t and lo_sh <= 0.1 * rng_t:
                if down5: b |= 1 << 30
                if up5_: r |= 1 << 30
        # Inside Bar (TC): a bar totally within the previous bar's range; bullish after a downtrend, bearish after an uptrend
        if h[t] < h[t - 1] and l[t] > l[t - 1]:
            if decl: b |= 1 << 19
            if adv: r |= 1 << 19
        # Outside Bar (TC): range fully encompasses the previous bar; bullish after a DOWNtrend, bearish after an UPtrend
        # (direction from the inbound trend, not from the bar's colour)
        if h[t] > h[t - 1] and l[t] < l[t - 1]:
            if decl: b |= 1 << 20
            if adv: r |= 1 << 20
        # Engulfing Line (TC): the real body is LARGER than the previous real body, previous black + current white
        # (bullish, reversal of a downtrend) / previous white + current black (bearish, after an uptrend)
        if c[t] > o[t] and c[t - 1] < o[t - 1] and (c[t] - o[t]) > (o[t - 1] - c[t - 1]) and decl: b |= 1 << 21
        if c[t] < o[t] and c[t - 1] > o[t - 1] and (o[t] - c[t]) > (c[t - 1] - o[t - 1]) and adv: r |= 1 << 21
        bull[t] = b; bear[t] = r; ex[t] = e
    # ── Double Bottom / Double Top per the Webull/TC description (research_out/webull_tc/Double_Bottom.md) ──
    # CORE: two confirmed 5-5 pivot lows within ±3 %, rise ≥ 10 % between them, 15..250 bars apart, preceding
    # downtrend (close at L1 < close 20 bars earlier), confirmation = first close above the highest high between
    # the lows within 60 bars of L2. QUALITY (ex bits 32/64/128/256 = count 1..4): vol L2 < vol L1 · confirmation
    # volume ≥ 1.5× pattern average · lows below SMA50 (≤40-bar pattern) / SMA200 · inbound decline ≥ 2× pattern.
    piv_hi = np.zeros(n, np.bool_); piv_lo = np.zeros(n, np.bool_)
    for t in range(5, n - 5):
        ph = True; pl = True
        for j in range(t - 5, t + 6):
            if j != t:
                if h[j] >= h[t]: ph = False
                if l[j] <= l[t]: pl = False
        piv_hi[t] = ph; piv_lo[t] = pl
    # bottoms
    last_lo = -1; prev_lo = -1; armed_lo = False; conf_lvl = 0.0; q_lo = 0
    last_hi = -1; prev_hi = -1; armed_hi = False; conf_lvl_h = 0.0; q_hi = 0
    for t in range(10, n):
        p = t - 5
        if piv_lo[p]:
            prev_lo = last_lo; last_lo = p; armed_lo = False
            if prev_lo >= 0 and 15 <= last_lo - prev_lo <= 250 and abs(l[last_lo] - l[prev_lo]) / l[prev_lo] <= 0.03 and prev_lo >= 20 and c[prev_lo] < c[prev_lo - 20]:
                mid = h[prev_lo]
                for j in range(prev_lo, last_lo + 1):
                    if h[j] > mid: mid = h[j]
                if mid / l[prev_lo] - 1 >= 0.10:
                    armed_lo = True; conf_lvl = mid
                    # quality flags that are known at L2
                    q_lo = 0
                    if v[last_lo] < v[prev_lo]: q_lo += 1
                    span = last_lo - prev_lo
                    ma = s50[last_lo] if span <= 40 else s200[last_lo]
                    if ma == ma and l[last_lo] < ma and l[prev_lo] < ma: q_lo += 1
                    # inbound decline length before L1: bars since the last close above c[prev_lo]*1.10 going back
                    k = 0
                    while prev_lo - k - 1 >= 0 and k < 3 * span and c[prev_lo - k - 1] >= c[prev_lo]: k += 1
                    if k >= 2 * span: q_lo += 1
        if armed_lo and t - last_lo <= 60 and c[t] > conf_lvl and c[t - 1] <= conf_lvl:
            q = q_lo
            vs = 0.0
            for j in range(prev_lo, last_lo + 1): vs += v[j]
            if v[t] >= 1.5 * vs / (last_lo - prev_lo + 1): q += 1
            ex[t] |= 8; ex[t] |= (32 << min(q, 4) - 1) if q > 0 else 0
            armed_lo = False
        if armed_lo and t - last_lo > 60: armed_lo = False
        # tops (mirror)
        if piv_hi[p]:
            prev_hi = last_hi; last_hi = p; armed_hi = False
            if prev_hi >= 0 and 15 <= last_hi - prev_hi <= 250 and abs(h[last_hi] - h[prev_hi]) / h[prev_hi] <= 0.03 and prev_hi >= 20 and c[prev_hi] > c[prev_hi - 20]:
                mid = l[prev_hi]
                for j in range(prev_hi, last_hi + 1):
                    if l[j] < mid: mid = l[j]
                if 1 - mid / h[prev_hi] >= 0.10:
                    armed_hi = True; conf_lvl_h = mid
                    q_hi = 0
                    if v[last_hi] < v[prev_hi]: q_hi += 1
                    span = last_hi - prev_hi
                    ma = s50[last_hi] if span <= 40 else s200[last_hi]
                    if ma == ma and h[last_hi] > ma and h[prev_hi] > ma: q_hi += 1
                    k = 0
                    while prev_hi - k - 1 >= 0 and k < 3 * span and c[prev_hi - k - 1] <= c[prev_hi]: k += 1
                    if k >= 2 * span: q_hi += 1
        if armed_hi and t - last_hi <= 60 and c[t] < conf_lvl_h and c[t - 1] >= conf_lvl_h:
            q = q_hi
            vs = 0.0
            for j in range(prev_hi, last_hi + 1): vs += v[j]
            if v[t] >= 1.5 * vs / (last_hi - prev_hi + 1): q += 1
            ex[t] |= 16; ex[t] |= (512 << min(q, 4) - 1) if q > 0 else 0
            armed_hi = False
        if armed_hi and t - last_hi > 60: armed_hi = False

    # ── Triple Bottom / Triple Top per the Webull/TC text (research_out/webull_tc/Triple_Bottom.md) ──
    # three 5-5 pivot lows within ±3 % of the first, gaps ≥ 10 bars, span 20..300, gap ratio in [0.5, 2],
    # preceding downtrend, confirmation = first close above the highest high L1..L3 within 60 bars of L3.
    # quality (ex bits 1<<15..18): v3<v2<v1 · confirmation volume ≥ 1.5× pattern avg · below SMA50/200 · inbound ≥ 2× span.
    lows3 = np.full(3, -1, np.int64); highs3 = np.full(3, -1, np.int64)
    armed_tb = False; conf_tb = 0.0; q_tb = 0; l1 = -1; l3 = -1
    armed_tt = False; conf_tt = 0.0; q_tt = 0; h1 = -1; h3 = -1
    for t in range(10, n):
        p = t - 5
        if piv_lo[p]:
            lows3[0] = lows3[1]; lows3[1] = lows3[2]; lows3[2] = p; armed_tb = False
            a = lows3[0]; b_ = lows3[1]; cc = lows3[2]
            if a >= 20:
                g1 = b_ - a; g2 = cc - b_; span = cc - a
                if g1 >= 10 and g2 >= 10 and 20 <= span <= 300 and 0.5 <= g1 / g2 <= 2.0 and abs(l[b_] - l[a]) / l[a] <= 0.03 and abs(l[cc] - l[a]) / l[a] <= 0.03 and c[a] < c[a - 20]:
                    mid = h[a]
                    for j in range(a, cc + 1):
                        if h[j] > mid: mid = h[j]
                    armed_tb = True; conf_tb = mid; l1 = a; l3 = cc; q_tb = 0
                    if v[cc] < v[b_] and v[b_] < v[a]: q_tb += 1
                    ma = s50[cc] if span <= 40 else s200[cc]
                    if ma == ma and l[a] < ma and l[b_] < ma and l[cc] < ma: q_tb += 1
                    k = 0
                    while a - k - 1 >= 0 and k < 3 * span and c[a - k - 1] >= c[a]: k += 1
                    if k >= 2 * span: q_tb += 1
        if armed_tb and t - l3 <= 60 and c[t] > conf_tb and c[t - 1] <= conf_tb:
            q = q_tb; vs = 0.0
            for j in range(l1, l3 + 1): vs += v[j]
            if v[t] >= 1.5 * vs / (l3 - l1 + 1): q += 1
            ex[t] |= 1 << 14; ex[t] |= ((1 << 15) << (min(q, 4) - 1)) if q > 0 else 0
            armed_tb = False
        if armed_tb and t - l3 > 60: armed_tb = False
        if piv_hi[p]:
            highs3[0] = highs3[1]; highs3[1] = highs3[2]; highs3[2] = p; armed_tt = False
            a = highs3[0]; b_ = highs3[1]; cc = highs3[2]
            if a >= 20:
                g1 = b_ - a; g2 = cc - b_; span = cc - a
                # TC Triple Top: the three highs do NOT need to be equally spaced — no gap-ratio test here
                if g1 >= 10 and g2 >= 10 and 20 <= span <= 300 and abs(h[b_] - h[a]) / h[a] <= 0.03 and abs(h[cc] - h[a]) / h[a] <= 0.03 and c[a] > c[a - 20]:
                    mid = l[a]
                    for j in range(a, cc + 1):
                        if l[j] < mid: mid = l[j]
                    armed_tt = True; conf_tt = mid; h1 = a; h3 = cc; q_tt = 0
                    if v[cc] < v[b_] and v[b_] < v[a]: q_tt += 1
                    ma = s50[cc] if span <= 40 else s200[cc]
                    if ma == ma and h[a] > ma and h[b_] > ma and h[cc] > ma: q_tt += 1
                    k = 0
                    while a - k - 1 >= 0 and k < 3 * span and c[a - k - 1] <= c[a]: k += 1
                    if k >= 2 * span: q_tt += 1
        if armed_tt and t - h3 <= 60 and c[t] < conf_tt and c[t - 1] >= conf_tt:
            q = q_tt; vs = 0.0
            for j in range(h1, h3 + 1): vs += v[j]
            if v[t] >= 1.5 * vs / (h3 - h1 + 1): q += 1
            ex[t] |= 1 << 19; ex[t] |= ((1 << 20) << (min(q, 4) - 1)) if q > 0 else 0
            armed_tt = False
        if armed_tt and t - h3 > 60: armed_tt = False

    # ── Head & Shoulders Bottom / Top per the Webull/TC text (research_out/webull_tc/Head_and_Shoulders_*.md) ──
    # HSB (ex bit 24, quality 25..28): pivot lows LS, H, RS with H lowest, shoulders within ±8 %, gaps ≥ 5 bars with ratio
    # in [0.5, 2], span 20..300, downtrend before LS (close < close 40 bars earlier), neckline through the two highs,
    # confirmation = first close above the neckline within 60 bars of RS. HST (bit 29, quality 30..33) = mirror.
    hs_lo = np.full(3, -1, np.int64); hs_hi = np.full(3, -1, np.int64)
    armed_hb = False; nb_x1 = 0; nb_y1 = 0.0; nb_sl = 0.0; q_hb = 0; hb_a = -1; hb_c = -1
    armed_ht = False; nt_x1 = 0; nt_y1 = 0.0; nt_sl = 0.0; q_ht = 0; ht_a = -1; ht_c = -1
    for t in range(10, n):
        p = t - 5
        if piv_lo[p]:
            hs_lo[0] = hs_lo[1]; hs_lo[1] = hs_lo[2]; hs_lo[2] = p; armed_hb = False
            a = hs_lo[0]; b_ = hs_lo[1]; cc = hs_lo[2]
            if a >= 40:
                g1 = b_ - a; g2 = cc - b_; span = cc - a
                if g1 >= 5 and g2 >= 5 and 20 <= span <= 300 and 0.5 <= g1 / g2 <= 2.0 and l[b_] < l[a] and l[b_] < l[cc] and abs(l[cc] - l[a]) / l[a] <= 0.08 and c[a] < c[a - 40]:
                    n1 = a; n2 = b_
                    for j in range(a, b_ + 1):
                        if h[j] > h[n1]: n1 = j
                    for j in range(b_, cc + 1):
                        if h[j] > h[n2]: n2 = j
                    if n2 > n1:
                        armed_hb = True; nb_x1 = n1; nb_y1 = h[n1]; nb_sl = (h[n2] - h[n1]) / (n2 - n1); hb_a = a; hb_c = cc; q_hb = 0
                        if v[a] > v[cc]: q_hb += 1
                        ma = s50[cc] if span <= 40 else s200[cc]
                        if ma == ma and l[a] < ma and l[b_] < ma and l[cc] < ma: q_hb += 1
                        k = 0
                        while a - k - 1 >= 0 and k < 3 * span and c[a - k - 1] >= c[a]: k += 1
                        if k >= 2 * span: q_hb += 1
        if armed_hb and t - hb_c <= 60:
            neck = nb_y1 + nb_sl * (t - nb_x1); neck_p = nb_y1 + nb_sl * (t - 1 - nb_x1)
            if c[t] > neck and c[t - 1] <= neck_p:
                q = q_hb; vs = 0.0
                for j in range(hb_a, hb_c + 1): vs += v[j]
                if v[t] >= 1.5 * vs / (hb_c - hb_a + 1): q += 1
                ex[t] |= 1 << 24; ex[t] |= ((1 << 25) << (min(q, 4) - 1)) if q > 0 else 0
                armed_hb = False
        elif armed_hb: armed_hb = False
        if piv_hi[p]:
            hs_hi[0] = hs_hi[1]; hs_hi[1] = hs_hi[2]; hs_hi[2] = p; armed_ht = False
            a = hs_hi[0]; b_ = hs_hi[1]; cc = hs_hi[2]
            if a >= 40:
                g1 = b_ - a; g2 = cc - b_; span = cc - a
                if g1 >= 5 and g2 >= 5 and 20 <= span <= 300 and 0.5 <= g1 / g2 <= 2.0 and h[b_] > h[a] and h[b_] > h[cc] and abs(h[cc] - h[a]) / h[a] <= 0.08 and c[a] > c[a - 40]:
                    n1 = a; n2 = b_
                    for j in range(a, b_ + 1):
                        if l[j] < l[n1]: n1 = j
                    for j in range(b_, cc + 1):
                        if l[j] < l[n2]: n2 = j
                    if n2 > n1:
                        armed_ht = True; nt_x1 = n1; nt_y1 = l[n1]; nt_sl = (l[n2] - l[n1]) / (n2 - n1); ht_a = a; ht_c = cc; q_ht = 0
                        if v[a] > v[cc]: q_ht += 1
                        ma = s50[cc] if span <= 40 else s200[cc]
                        if ma == ma and h[a] > ma and h[b_] > ma and h[cc] > ma: q_ht += 1
                        k = 0
                        while a - k - 1 >= 0 and k < 3 * span and c[a - k - 1] <= c[a]: k += 1
                        if k >= 2 * span: q_ht += 1
        if armed_ht and t - ht_c <= 60:
            neck = nt_y1 + nt_sl * (t - nt_x1); neck_p = nt_y1 + nt_sl * (t - 1 - nt_x1)
            if c[t] < neck and c[t - 1] >= neck_p:
                q = q_ht; vs = 0.0
                for j in range(ht_a, ht_c + 1): vs += v[j]
                if v[t] >= 1.5 * vs / (ht_c - ht_a + 1): q += 1
                ex[t] |= 1 << 29; ex[t] |= ((1 << 30) << (min(q, 4) - 1)) if q > 0 else 0
                armed_ht = False
        elif armed_ht: armed_ht = False
    # ── Ascending / Descending Continuation Triangle per the Webull/TC text ──
    # ACT (bit 34, q 35..38): in the last 65 bars ≥ 2 pivot highs within ±2 % (flat R) and ≥ 2 rising pivot lows (last ≥ first×1.02),
    # lows below R, uptrend before the start (close > close 40 bars earlier), confirmation = first close above R before 80 % of the
    # way to the apex. DCT (bit 39, q 40..43) = mirror. Quality: 2nd-half volume < 1st half · confirmation ≥ 1.5× avg ·
    # close within 3 % of SMA200 · inbound ≥ 2× span.
    at_armed = False; at_R = 0.0; at_start = 0; at_apex = 0.0; at_q = 0
    dt_armed = False; dt_S = 0.0; dt_start = 0; dt_apex = 0.0; dt_q = 0
    for t in range(70, n):
        p = t - 5
        if piv_hi[p] or piv_lo[p]:
            # collect pivots in the window [t-65, p]
            hi_idx = np.empty(16, np.int64); lo_idx = np.empty(16, np.int64); nh = 0; nl = 0
            for j in range(max(5, t - 65), p + 1):
                if piv_hi[j] and nh < 16: hi_idx[nh] = j; nh += 1
                if piv_lo[j] and nl < 16: lo_idx[nl] = j; nl += 1
            if nh >= 2 and nl >= 2:
                # ascending: last two+ highs flat, lows rising
                hmax = h[hi_idx[0]]; hmin = h[hi_idx[0]]
                for j in range(nh):
                    if h[hi_idx[j]] > hmax: hmax = h[hi_idx[j]]
                    if h[hi_idx[j]] < hmin: hmin = h[hi_idx[j]]
                R = (hmax + hmin) / 2
                first_lo = lo_idx[0]; last_lo = lo_idx[nl - 1]
                rising = l[last_lo] >= l[first_lo] * 1.02 and last_lo > first_lo
                for j in range(1, nl):
                    if l[lo_idx[j]] < l[lo_idx[j - 1]] * 0.99: rising = False
                start = min(hi_idx[0], first_lo); span = p - start
                if (hmax - hmin) / R <= 0.02 and rising and l[last_lo] < R and span >= 20 and start >= 40 and c[start] > c[start - 40]:
                    slope = (l[last_lo] - l[first_lo]) / (last_lo - first_lo)
                    apex = first_lo + (R - l[first_lo]) / slope if slope > 0 else p + 1000
                    at_armed = True; at_R = R; at_start = start; at_apex = apex; at_q = 0
                    v1 = 0.0; v2 = 0.0; mid = (start + p) // 2
                    for j in range(start, mid + 1): v1 += v[j]
                    for j in range(mid + 1, p + 1): v2 += v[j]
                    if v2 / max(p - mid, 1) < v1 / max(mid - start + 1, 1): at_q += 1
                    k = 0
                    while start - k - 1 >= 0 and k < 3 * span and c[start - k - 1] <= c[start]: k += 1
                    if k >= 2 * span: at_q += 1
                # descending: lows flat, highs falling
                lmax = l[lo_idx[0]]; lmin = l[lo_idx[0]]
                for j in range(nl):
                    if l[lo_idx[j]] > lmax: lmax = l[lo_idx[j]]
                    if l[lo_idx[j]] < lmin: lmin = l[lo_idx[j]]
                S = (lmax + lmin) / 2
                first_hi = hi_idx[0]; last_hi = hi_idx[nh - 1]
                falling = h[last_hi] <= h[first_hi] * 0.98 and last_hi > first_hi
                for j in range(1, nh):
                    if h[hi_idx[j]] > h[hi_idx[j - 1]] * 1.01: falling = False
                start2 = min(lo_idx[0], first_hi); span2 = p - start2
                if (lmax - lmin) / S <= 0.02 and falling and h[last_hi] > S and span2 >= 20 and start2 >= 40 and c[start2] < c[start2 - 40]:
                    slope = (h[last_hi] - h[first_hi]) / (last_hi - first_hi)
                    apex = first_hi + (S - h[first_hi]) / slope if slope < 0 else p + 1000
                    dt_armed = True; dt_S = S; dt_start = start2; dt_apex = apex; dt_q = 0
                    v1 = 0.0; v2 = 0.0; mid = (start2 + p) // 2
                    for j in range(start2, mid + 1): v1 += v[j]
                    for j in range(mid + 1, p + 1): v2 += v[j]
                    if v2 / max(p - mid, 1) < v1 / max(mid - start2 + 1, 1): dt_q += 1
                    k = 0
                    while start2 - k - 1 >= 0 and k < 3 * span2 and c[start2 - k - 1] >= c[start2]: k += 1
                    if k >= 2 * span2: dt_q += 1
        if at_armed:
            if t > at_apex or t - at_start > 90: at_armed = False
            elif c[t] > at_R and c[t - 1] <= at_R:
                if (t - at_start) <= 0.8 * (at_apex - at_start):
                    q = at_q; vs = 0.0
                    for j in range(at_start, t): vs += v[j]
                    if v[t] >= 1.5 * vs / max(t - at_start, 1): q += 1
                    if s200[t] == s200[t] and abs(c[t] - s200[t]) / c[t] <= 0.03: q += 1
                    ex[t] |= 1 << 34; ex[t] |= ((1 << 35) << (min(q, 4) - 1)) if q > 0 else 0
                at_armed = False
        if dt_armed:
            if t > dt_apex or t - dt_start > 90: dt_armed = False
            elif c[t] < dt_S and c[t - 1] >= dt_S:
                if (t - dt_start) <= 0.8 * (dt_apex - dt_start):
                    q = dt_q; vs = 0.0
                    for j in range(dt_start, t): vs += v[j]
                    if v[t] >= 1.5 * vs / max(t - dt_start, 1): q += 1
                    if s200[t] == s200[t] and abs(c[t] - s200[t]) / c[t] <= 0.03: q += 1
                    ex[t] |= 1 << 39; ex[t] |= ((1 << 40) << (min(q, 4) - 1)) if q > 0 else 0
                dt_armed = False


BULL_CODES = ["MACD↑", "MOM↑", "CCI↑", "STO↑", "WPR↑", "RSI↑", "KST↑", "MA21↑", "MA50↑", "MA200↑", "DMA↑", "TMA↑", "BB↑", "GAP↑",
              "2BR↑", "KRB↑", "ISL↑", "EXH↑", "HAM↑", "IB↑", "OB↑", "ENG↑",
              "SST↑", "CCIx↑", "MKST↑", "MA21✓↑", "MA50✓↑", "MA200✓↑", "DMA21↑", "IHM↑", "GRV↑"]
BEAR_CODES = ["MACD↓", "MOM↓", "CCI↓", "STO↓", "WPR↓", "RSI↓", "KST↓", "MA21↓", "MA50↓", "MA200↓", "DMA↓", "TMA↓", "BB↓", "GAP↓",
              "2BR↓", "KRB↓", "ISL↓", "EXH↓", "SS↓", "IB↓", "OB↓", "ENG↓",
              "SST↓", "CCIx↓", "MKST↓", "MA21✓↓", "MA50✓↓", "MA200✓↓", "DMA21↓", "HGM↓", "GRV↓"]
# ══ second pass: Rounded Bottom/Top, Up/Down-side Breakout, Symmetrical Triangle, Megaphone, Continuation Wedge ══
# ex2 layout: pattern k (0..9) → base bit 4k, quality count (0..4) in bits 4k+1..4k+3. Definitions: research_out/webull_tc/*.md
EX2_CODES = [("RBT↑", True), ("RTP↓", False), ("UBO↑", True), ("DBO↓", False), ("SCT↑", True), ("SCT↓", False),
             ("MGB↑", True), ("MGT↓", False), ("CWB↑", True), ("CWS↓", False)]


@njit(cache=True)
def _mark(ex2, t, k, q):
    if q > 4: q = 4
    ex2[t] |= (np.int64(1) << (4 * k)) | (np.int64(q) << (4 * k + 1))


@njit(cache=True)
def _sma(c, w):
    n = len(c); out = np.full(n, np.nan); s = 0.0
    for t in range(n):
        s += c[t]
        if t >= w: s -= c[t - w]
        if t >= w - 1: out[t] = s / w
    return out


@njit(cache=True)
def _vavg(v, a, b):
    s = 0.0
    for j in range(a, b + 1): s += v[j]
    return s / max(b - a + 1, 1)


@njit(cache=True)
def _bowl(c, s, e, up):
    """quadratic fit of c[s..e] vs x in [0,1]; returns (curvature a, R²)."""
    W = e - s
    S0 = 0.0; S1 = 0.0; S2 = 0.0; S3 = 0.0; S4 = 0.0; Y = 0.0; XY = 0.0; X2Y = 0.0
    for j in range(s, e + 1):
        x = (j - s) / W; y = c[j]
        S0 += 1; S1 += x; S2 += x * x; S3 += x ** 3; S4 += x ** 4; Y += y; XY += x * y; X2Y += x * x * y
    # normal equations for y = a x² + b x + d
    m00 = S4; m01 = S3; m02 = S2; m10 = S3; m11 = S2; m12 = S1; m20 = S2; m21 = S1; m22 = S0
    det = m00 * (m11 * m22 - m12 * m21) - m01 * (m10 * m22 - m12 * m20) + m02 * (m10 * m21 - m11 * m20)
    if det == 0: return 0.0, 0.0
    da = X2Y * (m11 * m22 - m12 * m21) - m01 * (XY * m22 - m12 * Y) + m02 * (XY * m21 - m11 * Y)
    db = m00 * (XY * m22 - m12 * Y) - X2Y * (m10 * m22 - m12 * m20) + m02 * (m10 * Y - XY * m20)
    dd = m00 * (m11 * Y - XY * m21) - m01 * (m10 * Y - XY * m20) + X2Y * (m10 * m21 - m11 * m20)
    a = da / det; b = db / det; d = dd / det
    mean = Y / S0; sse = 0.0; sst = 0.0
    for j in range(s, e + 1):
        x = (j - s) / W; f = a * x * x + b * x + d
        sse += (c[j] - f) ** 2; sst += (c[j] - mean) ** 2
    return a, (1 - sse / sst if sst > 0 else 0.0)


@njit(cache=True)
def _run2(o, h, l, c, v, ex2):
    n = len(c)
    if n < 80: return
    s50 = _sma(c, 50); s200 = _sma(c, 200)
    piv_hi = np.zeros(n, np.bool_); piv_lo = np.zeros(n, np.bool_)
    for t in range(5, n - 5):
        ph = True; pl = True
        for j in range(t - 5, t + 6):
            if j != t:
                if h[j] >= h[t]: ph = False
                if l[j] <= l[t]: pl = False
        piv_hi[t] = ph; piv_lo[t] = pl
    WS = np.array([20, 40, 60, 90, 120, 180, 250])
    last_ubo = -1000; last_dbo = -1000; last_rbt = -1000; last_rtp = -1000
    # alternating pivot list (chronological) for megaphones: type +1 high / -1 low
    alt_i = np.full(8, -1, np.int64); alt_t = np.zeros(8, np.int64); na = 0
    mgb_arm = False; mgb_lvl = 0.0; mgb_end = 0; mgb_s = 0
    mgt_arm = False; mgt_lvl = 0.0; mgt_end = 0; mgt_s = 0
    sct_b_arm = False; sct_s_arm = False; sb_x = 0; sb_y = 0.0; sb_sl = 0.0; sb_start = 0; sb_apex = 0.0; sb_q = 0
    ss_x = 0; ss_y = 0.0; ss_sl = 0.0; ss_start = 0; ss_apex = 0.0; ss_q = 0
    cwb_arm = False; cw_x = 0; cw_y = 0.0; cw_sl = 0.0; cw_start = 0; cw_last = 0; cw_q = 0
    cws_arm = False; cs_x = 0; cs_y = 0.0; cs_sl = 0.0; cs_start = 0; cs_last = 0; cs_q = 0
    for t in range(60, n):
        # ── rounded bottom / top (on the MA cross bar) ──
        for wi in range(len(WS)):
            W = WS[wi]
            if t - W < 1: break
            ma = s50 if W <= 60 else s200
            if not (ma[t] == ma[t] and ma[t - 1] == ma[t - 1]): continue
            up = c[t] > ma[t] and c[t - 1] <= ma[t - 1] and t - last_rbt >= 20; dn = c[t] < ma[t] and c[t - 1] >= ma[t - 1] and t - last_rtp >= 20
            if not (up or dn): continue
            s = t - W
            imin = s; imax = s; mad = 0.0
            for j in range(s, t + 1):
                if c[j] < c[imin]: imin = j
                if c[j] > c[imax]: imax = j
                if j > s: mad += abs(c[j] - c[j - 1])
            mad /= W
            spike = False
            for j in range(s + 1, t + 1):
                if abs(c[j] - c[j - 1]) > 4 * mad: spike = True
            if spike: continue
            a, r2 = _bowl(c, s, t, up)
            if up:
                fr = (imin - s) / W
                if 0.25 <= fr <= 0.75 and a > 0 and r2 >= 0.6 and c[s] >= c[imin] * 1.10:
                    cnt = 0
                    for j in range(s, t + 1):
                        if c[j] <= c[imin] * 1.10: cnt += 1
                    if cnt >= max(5, W // 6):
                        q = 0; t1 = s + W // 3; t2 = s + 2 * W // 3
                        vm = _vavg(v, t1, t2)
                        if vm < _vavg(v, s, t1): q += 1
                        if _vavg(v, t2, t) > vm: q += 1
                        if v[t] >= 1.5 * _vavg(v, s, t - 1): q += 1
                        if W >= 60: q += 1
                        _mark(ex2, t, 0, q); last_rbt = t; break
            if dn:
                fr = (imax - s) / W
                if 0.25 <= fr <= 0.75 and a < 0 and r2 >= 0.6 and c[s] <= c[imax] * 0.90:
                    cnt = 0
                    for j in range(s, t + 1):
                        if c[j] >= c[imax] * 0.90: cnt += 1
                    if cnt >= max(5, W // 6):
                        q = 0; t1 = s + W // 3; t2 = s + 2 * W // 3
                        vm = _vavg(v, t1, t2)
                        if vm < _vavg(v, s, t1): q += 1
                        if _vavg(v, t2, t) > vm: q += 1
                        if v[t] >= 1.5 * _vavg(v, s, t - 1): q += 1
                        if W >= 60: q += 1
                        _mark(ex2, t, 1, q); last_rtp = t; break
        # ── upside / downside breakout from a trading range ──
        for N in (120, 90, 60, 40, 25, 15):
            if t - N < 0: continue
            hi = h[t - N]; lo = l[t - N]
            for j in range(t - N, t):
                if h[j] > hi: hi = h[j]
                if l[j] < lo: lo = l[j]
            width = (hi - lo) / lo
            if width > 0.15: continue
            if c[t] > hi and t - last_ubo >= 10:
                q = 0
                if N >= 40: q += 1
                if width <= 0.08: q += 1
                if v[t] >= 1.5 * _vavg(v, t - N, t - 1): q += 1
                if _vavg(v, t - N // 2, t - 1) < _vavg(v, t - N, t - N // 2 - 1): q += 1
                _mark(ex2, t, 2, q); last_ubo = t; break
            if c[t] < lo and t - last_dbo >= 10:
                q = 0
                if N >= 40: q += 1
                if width <= 0.08: q += 1
                if v[t] >= 1.5 * _vavg(v, t - N, t - 1): q += 1
                if _vavg(v, t - N // 2, t - 1) < _vavg(v, t - N, t - N // 2 - 1): q += 1
                _mark(ex2, t, 3, q); last_dbo = t; break
        p = t - 5
        newpiv = piv_hi[p] or piv_lo[p]
        # ── alternating pivots for megaphones ──
        if newpiv:
            for typ in (1, -1):
                if (typ == 1 and piv_hi[p]) or (typ == -1 and piv_lo[p]):
                    if na > 0 and alt_t[na - 1] == typ:
                        j0 = alt_i[na - 1]
                        if (typ == 1 and h[p] > h[j0]) or (typ == -1 and l[p] < l[j0]): alt_i[na - 1] = p
                    else:
                        if na == 8:
                            for k in range(7): alt_i[k] = alt_i[k + 1]; alt_t[k] = alt_t[k + 1]
                            na = 7
                        alt_i[na] = p; alt_t[na] = typ; na += 1
            if na >= 5:
                i1 = alt_i[na - 5]; i2 = alt_i[na - 4]; i3 = alt_i[na - 3]; i4 = alt_i[na - 2]; i5 = alt_i[na - 1]
                if alt_t[na - 1] == -1 and i5 - i1 <= 160 and i1 >= 40:
                    if l[i1] > l[i3] and l[i3] > l[i5] and h[i2] < h[i4] and c[i1] < c[i1 - 40]:
                        mgb_arm = True; mgb_lvl = h[i4]; mgb_end = i5; mgb_s = i1
                if alt_t[na - 1] == 1 and i5 - i1 <= 160 and i1 >= 40:
                    if h[i1] < h[i3] and h[i3] < h[i5] and l[i2] > l[i4] and c[i1] > c[i1 - 40]:
                        mgt_arm = True; mgt_lvl = l[i4]; mgt_end = i5; mgt_s = i1
        if mgb_arm:
            if t - mgb_end > 40: mgb_arm = False
            elif c[t] > mgb_lvl and c[t - 1] <= mgb_lvl:
                q = 0
                if v[t] >= 1.5 * _vavg(v, mgb_s, t - 1): q += 1
                if mgb_s >= 40 and _vavg(v, mgb_s, mgb_end) >= _vavg(v, mgb_s - 40, mgb_s - 1): q += 1
                _mark(ex2, t, 6, q); mgb_arm = False
        if mgt_arm:
            if t - mgt_end > 40: mgt_arm = False
            elif c[t] < mgt_lvl and c[t - 1] >= mgt_lvl:
                q = 0
                if v[t] >= 1.5 * _vavg(v, mgt_s, t - 1): q += 1
                if mgt_s >= 40 and _vavg(v, mgt_s, mgt_end) >= _vavg(v, mgt_s - 40, mgt_s - 1): q += 1
                _mark(ex2, t, 7, q); mgt_arm = False
        # ── symmetrical triangle + continuation wedge (re-evaluated at each new pivot) ──
        if newpiv:
            for win in (65, 90):
                hi_idx = np.empty(16, np.int64); lo_idx = np.empty(16, np.int64); nh = 0; nl = 0
                for j in range(max(5, t - win), p + 1):
                    if piv_hi[j] and nh < 16: hi_idx[nh] = j; nh += 1
                    if piv_lo[j] and nl < 16: lo_idx[nl] = j; nl += 1
                if nh < 2 or nl < 2: continue
                fh = hi_idx[0]; lh = hi_idx[nh - 1]; fl = lo_idx[0]; ll = lo_idx[nl - 1]
                if lh == fh or ll == fl: continue
                su = (h[lh] - h[fh]) / (lh - fh); sl_ = (l[ll] - l[fl]) / (ll - fl)
                start = min(fh, fl); span = p - start
                if span < 20 or start < 60: continue
                ub = h[fh] + su * (p - fh); lb_ = l[fl] + sl_ * (p - fl)
                if ub <= lb_: continue
                vdecl = _vavg(v, (start + p) // 2 + 1, p) < _vavg(v, start, (start + p) // 2)
                if win == 65 and su < 0 and sl_ > 0:
                    apex = fh + (l[fl] + sl_ * (fh - fl) - h[fh]) / (su - sl_)
                    k = 0
                    if c[start] > c[start - 40]:
                        while start - k - 1 >= 0 and k < 3 * span and c[start - k - 1] <= c[start]: k += 1
                        sct_b_arm = True; sb_x = fh; sb_y = h[fh]; sb_sl = su; sb_start = start; sb_apex = apex
                        sb_q = (1 if vdecl else 0) + (1 if k >= 2 * span else 0)
                    elif c[start] < c[start - 40]:
                        while start - k - 1 >= 0 and k < 3 * span and c[start - k - 1] >= c[start]: k += 1
                        sct_s_arm = True; ss_x = fl; ss_y = l[fl]; ss_sl = sl_; ss_start = start; ss_apex = apex
                        ss_q = (1 if vdecl else 0) + (1 if k >= 2 * span else 0)
                if win == 90:
                    k = 0
                    if su < 0 and sl_ < 0 and su < sl_ and c[start] > c[start - 60]:
                        while start - k - 1 >= 0 and k < 3 * span and c[start - k - 1] <= c[start]: k += 1
                        cwb_arm = True; cw_x = fh; cw_y = h[fh]; cw_sl = su; cw_start = start; cw_last = p
                        cw_q = (1 if vdecl else 0) + (1 if k >= 2 * span else 0)
                    if su > 0 and sl_ > 0 and sl_ > su and c[start] < c[start - 60]:
                        while start - k - 1 >= 0 and k < 3 * span and c[start - k - 1] >= c[start]: k += 1
                        cws_arm = True; cs_x = fl; cs_y = l[fl]; cs_sl = sl_; cs_start = start; cs_last = p
                        cs_q = (1 if vdecl else 0) + (1 if k >= 2 * span else 0)
        if sct_b_arm:
            line = sb_y + sb_sl * (t - sb_x); linep = sb_y + sb_sl * (t - 1 - sb_x)
            if t > sb_apex or t - sb_start > 90: sct_b_arm = False
            elif c[t] > line and c[t - 1] <= linep:
                if (t - sb_start) <= 0.8 * (sb_apex - sb_start):
                    q = sb_q + (1 if v[t] >= 1.5 * _vavg(v, sb_start, t - 1) else 0) + (1 if s200[t] == s200[t] and c[t] > s200[t] else 0)
                    _mark(ex2, t, 4, q)
                sct_b_arm = False
        if sct_s_arm:
            line = ss_y + ss_sl * (t - ss_x); linep = ss_y + ss_sl * (t - 1 - ss_x)
            if t > ss_apex or t - ss_start > 90: sct_s_arm = False
            elif c[t] < line and c[t - 1] >= linep:
                if (t - ss_start) <= 0.8 * (ss_apex - ss_start):
                    q = ss_q + (1 if v[t] >= 1.5 * _vavg(v, ss_start, t - 1) else 0) + (1 if s200[t] == s200[t] and c[t] < s200[t] else 0)
                    _mark(ex2, t, 5, q)
                sct_s_arm = False
        if cwb_arm:
            line = cw_y + cw_sl * (t - cw_x); linep = cw_y + cw_sl * (t - 1 - cw_x)
            if t - cw_last > 60: cwb_arm = False
            elif c[t] > line and c[t - 1] <= linep:
                q = cw_q + (1 if v[t] >= 1.5 * _vavg(v, cw_start, t - 1) else 0) + (1 if s200[t] == s200[t] and c[t] > s200[t] else 0)
                _mark(ex2, t, 8, q); cwb_arm = False
        if cws_arm:
            line = cs_y + cs_sl * (t - cs_x); linep = cs_y + cs_sl * (t - 1 - cs_x)
            if t - cs_last > 60: cws_arm = False
            elif c[t] < line and c[t - 1] >= linep:
                q = cs_q + (1 if v[t] >= 1.5 * _vavg(v, cs_start, t - 1) else 0) + (1 if s200[t] == s200[t] and c[t] < s200[t] else 0)
                _mark(ex2, t, 9, q); cws_arm = False


# ══ third pass: Flags, Pennants, Diamonds (reversal + continuation), Bottom/Top Triangle-Wedge ══
EX3_CODES = [("FLG↑", True), ("FLG↓", False), ("PNT↑", True), ("PNT↓", False), ("DMB↑", True), ("DMT↓", False),
             ("CDM↑", True), ("CDM↓", False), ("BTW↑", True), ("TTW↓", False)]


@njit(cache=True)
def _linreg(y, s, e):
    """least squares y = a + b (x - s) over s..e; returns (a, b)."""
    m = e - s + 1
    if m < 2: return y[s], 0.0
    sx = 0.0; sy = 0.0; sxx = 0.0; sxy = 0.0
    for j in range(s, e + 1):
        x = j - s; sx += x; sy += y[j]; sxx += x * x; sxy += x * y[j]
    den = m * sxx - sx * sx
    b = (m * sxy - sx * sy) / den if den != 0 else 0.0
    return (sy - b * sx) / m, b


@njit(cache=True)
def _run3(o, h, l, c, v, ex3):
    n = len(c)
    if n < 80: return
    s50 = _sma(c, 50); s200 = _sma(c, 200)
    piv_hi = np.zeros(n, np.bool_); piv_lo = np.zeros(n, np.bool_)
    for t in range(5, n - 5):
        ph = True; pl = True
        for j in range(t - 5, t + 6):
            if j != t:
                if h[j] >= h[t]: ph = False
                if l[j] <= l[t]: pl = False
        piv_hi[t] = ph; piv_lo[t] = pl
    last_fb = -1000; last_fs = -1000; last_pb = -1000; last_ps = -1000
    alt_i = np.full(8, -1, np.int64); alt_t = np.zeros(8, np.int64); na = 0
    dm_arm = False; dm_ux = 0; dm_uy = 0.0; dm_us = 0.0; dm_lx = 0; dm_ly = 0.0; dm_ls = 0.0; dm_end = 0; dm_s = 0; dm_prior = 0; dm_q = 0
    bt_arm = False; bt_x = 0; bt_y = 0.0; bt_sl = 0.0; bt_start = 0; bt_apex = 0.0; bt_q = 0
    tt_arm = False; tt_x = 0; tt_y = 0.0; tt_sl = 0.0; tt_start = 0; tt_apex = 0.0; tt_q = 0
    for t in range(60, n):
        # ── flags & pennants: mast ending at m = t - L, consolidation m+1..t-1 ──
        done_b = False; done_s = False
        for L in range(5, 26):
            m = t - L
            if m - 10 < 0: break
            fs = m + 1; fe = t - 1
            if fe - fs < 3: continue
            fhi = h[fs]; flo = l[fs]
            for j in range(fs, fe + 1):
                if h[j] > fhi: fhi = h[j]
                if l[j] < flo: flo = l[j]
            au, bu = _linreg(h, fs, fe); al, bl = _linreg(l, fs, fe)
            nbu = bu / c[m]; nbl = bl / c[m]
            up_line = au + bu * (t - fs); up_line_p = au + bu * (t - 1 - fs)
            lo_line = al + bl * (t - fs); lo_line_p = al + bl * (t - 1 - fs)
            vflag = _vavg(v, fs, fe)
            vdecl = _vavg(v, (fs + fe) // 2 + 1, fe) < _vavg(v, fs, (fs + fe) // 2)
            for k in range(3, 11):
                s = m - k
                # bullish mast
                if not done_b and c[m] / c[s] - 1 >= 0.10:
                    half = c[s] + 0.5 * (c[m] - c[s])
                    if fhi <= h[m] * 1.02 and flo > half and c[t] > up_line and c[t - 1] <= up_line_p:
                        vmast = _vavg(v, s + 1, m)
                        if abs(nbu - nbl) <= 0.002 and nbu <= 0.002 and t - last_fb >= 10:
                            q = (1 if vdecl else 0) + (1 if vflag < vmast else 0) + (1 if v[t] >= 1.5 * vflag else 0) + (1 if L - 1 <= 20 else 0)
                            _mark(ex3, t, 0, q); last_fb = t; done_b = True
                        elif nbu < 0 and nbl > 0 and abs(nbu + nbl) / 2 <= 0.002 and L - 1 <= 20 and t - last_pb >= 10:
                            q = (1 if vdecl else 0) + (1 if vflag < vmast else 0) + (1 if v[t] >= 1.5 * vflag else 0) + (1 if L - 1 <= 15 else 0)
                            _mark(ex3, t, 2, q); last_pb = t; done_b = True
                # bearish mast
                if not done_s and 1 - c[m] / c[s] >= 0.10:
                    half = c[s] - 0.5 * (c[s] - c[m])
                    if flo >= l[m] * 0.98 and fhi < half and c[t] < lo_line and c[t - 1] >= lo_line_p:
                        vmast = _vavg(v, s + 1, m)
                        if abs(nbu - nbl) <= 0.002 and nbl >= -0.002 and t - last_fs >= 10:
                            q = (1 if vdecl else 0) + (1 if vflag < vmast else 0) + (1 if v[t] >= 1.5 * vflag else 0) + (1 if L - 1 <= 20 else 0)
                            _mark(ex3, t, 1, q); last_fs = t; done_s = True
                        elif nbu < 0 and nbl > 0 and abs(nbu + nbl) / 2 <= 0.002 and L - 1 <= 20 and t - last_ps >= 10:
                            q = (1 if vdecl else 0) + (1 if vflag < vmast else 0) + (1 if v[t] >= 1.5 * vflag else 0) + (1 if L - 1 <= 15 else 0)
                            _mark(ex3, t, 3, q); last_ps = t; done_s = True
            if done_b and done_s: break
        p = t - 5
        newpiv = piv_hi[p] or piv_lo[p]
        # ── diamonds on alternating pivots ──
        if newpiv:
            for typ in (1, -1):
                if (typ == 1 and piv_hi[p]) or (typ == -1 and piv_lo[p]):
                    if na > 0 and alt_t[na - 1] == typ:
                        j0 = alt_i[na - 1]
                        if (typ == 1 and h[p] > h[j0]) or (typ == -1 and l[p] < l[j0]): alt_i[na - 1] = p
                    else:
                        if na == 8:
                            for k in range(7): alt_i[k] = alt_i[k + 1]; alt_t[k] = alt_t[k + 1]
                            na = 7
                        alt_i[na] = p; alt_t[na] = typ; na += 1
            if na >= 6:
                hs = np.empty(3, np.int64); ls = np.empty(3, np.int64); nh = 0; nl = 0
                for k in range(na - 6, na):
                    if alt_t[k] == 1: hs[nh] = alt_i[k]; nh += 1
                    else: ls[nl] = alt_i[k]; nl += 1
                first = alt_i[na - 6]; lastp = alt_i[na - 1]; span = lastp - first
                if nh == 3 and nl == 3 and 30 <= span <= 200 and first >= 40:
                    if h[hs[1]] > h[hs[0]] and h[hs[1]] > h[hs[2]] and l[ls[1]] < l[ls[0]] and l[ls[1]] < l[ls[2]]:
                        dm_arm = True; dm_ux = hs[1]; dm_uy = h[hs[1]]; dm_us = (h[hs[2]] - h[hs[1]]) / (hs[2] - hs[1])
                        dm_lx = ls[1]; dm_ly = l[ls[1]]; dm_ls = (l[ls[2]] - l[ls[1]]) / (ls[2] - ls[1])
                        dm_end = lastp; dm_s = first; dm_prior = 1 if c[first] > c[first - 40] else -1
                        q = 1 if _vavg(v, first, lastp) >= _vavg(v, first - 40, first - 1) else 0
                        k = 0
                        if dm_prior == 1:
                            while first - k - 1 >= 0 and k < 3 * span and c[first - k - 1] <= c[first]: k += 1
                        else:
                            while first - k - 1 >= 0 and k < 3 * span and c[first - k - 1] >= c[first]: k += 1
                        dm_q = q + (1 if k >= 2 * span else 0)
        if dm_arm:
            if t - dm_end > 40: dm_arm = False
            else:
                ul = dm_uy + dm_us * (t - dm_ux); ulp = dm_uy + dm_us * (t - 1 - dm_ux)
                ll_ = dm_ly + dm_ls * (t - dm_lx); llp = dm_ly + dm_ls * (t - 1 - dm_lx)
                if c[t] > ul and c[t - 1] <= ulp:
                    q = dm_q
                    if dm_prior == -1:
                        crossed = False
                        for j in range(max(dm_s, 1), t + 1):
                            if s200[j] == s200[j] and s50[j] > s200[j] and s50[j - 1] <= s200[j - 1]: crossed = True
                        if crossed: q += 1
                    _mark(ex3, t, 4 if dm_prior == -1 else 6, q); dm_arm = False
                elif c[t] < ll_ and c[t - 1] >= llp:
                    q = dm_q
                    if dm_prior == 1:
                        crossed = False
                        for j in range(max(dm_s, 1), t + 1):
                            if s200[j] == s200[j] and s50[j] < s200[j] and s50[j - 1] >= s200[j - 1]: crossed = True
                        if crossed: q += 1
                    _mark(ex3, t, 5 if dm_prior == 1 else 7, q); dm_arm = False
        # ── bottom / top triangle-wedge (reversal) ──
        if newpiv:
            hi_idx = np.empty(16, np.int64); lo_idx = np.empty(16, np.int64); nh = 0; nl = 0
            for j in range(max(5, t - 65), p + 1):
                if piv_hi[j] and nh < 16: hi_idx[nh] = j; nh += 1
                if piv_lo[j] and nl < 16: lo_idx[nl] = j; nl += 1
            if nh >= 2 and nl >= 2:
                fh = hi_idx[0]; lh = hi_idx[nh - 1]; fl = lo_idx[0]; ll = lo_idx[nl - 1]
                if lh != fh and ll != fl:
                    su = (h[lh] - h[fh]) / (lh - fh); sl_ = (l[ll] - l[fl]) / (ll - fl)
                    start = min(fh, fl); span = p - start
                    ub = h[fh] + su * (p - fh); lb_ = l[fl] + sl_ * (p - fl)
                    if span >= 20 and start >= 40 and su < sl_ and ub > lb_:
                        apex = fh + (l[fl] + sl_ * (fh - fl) - h[fh]) / (su - sl_)
                        vdecl = _vavg(v, (start + p) // 2 + 1, p) < _vavg(v, start, (start + p) // 2)
                        k = 0
                        if c[start] < c[start - 40]:
                            while start - k - 1 >= 0 and k < 3 * span and c[start - k - 1] >= c[start]: k += 1
                            bt_arm = True; bt_x = fh; bt_y = h[fh]; bt_sl = su; bt_start = start; bt_apex = apex
                            bt_q = (1 if vdecl else 0) + (1 if k >= 2 * span else 0)
                        elif c[start] > c[start - 40]:
                            while start - k - 1 >= 0 and k < 3 * span and c[start - k - 1] <= c[start]: k += 1
                            tt_arm = True; tt_x = fl; tt_y = l[fl]; tt_sl = sl_; tt_start = start; tt_apex = apex
                            tt_q = (1 if vdecl else 0) + (1 if k >= 2 * span else 0)
        if bt_arm:
            line = bt_y + bt_sl * (t - bt_x); linep = bt_y + bt_sl * (t - 1 - bt_x)
            if t > bt_apex or t - bt_start > 90: bt_arm = False
            elif c[t] > line and c[t - 1] <= linep:
                if (t - bt_start) <= 0.8 * (bt_apex - bt_start):
                    q = bt_q + (1 if v[t] >= 1.5 * _vavg(v, bt_start, t - 1) else 0) + (1 if s200[t] == s200[t] and c[t] > s200[t] else 0)
                    _mark(ex3, t, 8, q)
                bt_arm = False
        if tt_arm:
            line = tt_y + tt_sl * (t - tt_x); linep = tt_y + tt_sl * (t - 1 - tt_x)
            if t > tt_apex or t - tt_start > 90: tt_arm = False
            elif c[t] < line and c[t - 1] >= linep:
                if (t - tt_start) <= 0.8 * (tt_apex - tt_start):
                    q = tt_q + (1 if v[t] >= 1.5 * _vavg(v, tt_start, t - 1) else 0) + (1 if s200[t] == s200[t] and c[t] < s200[t] else 0)
                    _mark(ex3, t, 9, q)
                tt_arm = False


EX_CODES = [(1, "DOJI"), (2, "DJG"), (4, "DJD")]
# classic patterns with a quality count: (base bit, first quality bit, code, bullish?)
EX_Q = [(8, 32, "DBT↑", True), (16, 512, "DTP↓", False), (1 << 14, 1 << 15, "TBT↑", True), (1 << 19, 1 << 20, "TTP↓", False),
        (1 << 24, 1 << 25, "HSB↑", True), (1 << 29, 1 << 30, "HST↓", False), (1 << 34, 1 << 35, "ACT↑", True), (1 << 39, 1 << 40, "DCT↓", False)]
GROUP = {**{k: "indicator" for k in BULL_CODES[:14] + BEAR_CODES[:14] + BULL_CODES[22:29] + BEAR_CODES[22:29]}, **{k: "candle" for k in BULL_CODES[14:22] + BEAR_CODES[14:22] + BULL_CODES[29:] + BEAR_CODES[29:]},
         **{c: "classic" for _, _, c, _ in EX_Q}, **{c: "classic" for c, _ in EX2_CODES}, **{c: "classic" for c, _ in EX3_CODES}}


def compute(o, h, l, c, v):
    n = len(c); bull = np.zeros(n, np.int32); bear = np.zeros(n, np.int32); ex = np.zeros(n, np.int64)
    o_, h_, l_, c_, v_ = (np.asarray(x, float) for x in (o, h, l, c, v))
    _run(o_, h_, l_, c_, v_, bull, bear, ex)
    ex2 = np.zeros(n, np.int64)
    _run2(o_, h_, l_, c_, v_, ex2)
    ex3 = np.zeros(n, np.int64)
    _run3(o_, h_, l_, c_, v_, ex3)
    return bull, bear, ex, ex2, ex3


def obib_quality(o, h, l, c, v):
    """TC 'Criteria that Support' counts for Outside / Inside Bars (2026-10-22, user: "OB da IB-s xarisxi").
    Returns q arrays (ints): ob_b / ob_r (0-5) and ib_b / ib_r (0-4); direction-specific only through the close.
      OB: (1) wider second bar: range >= 1.5 x previous range · (2) sharper inbound trend: |close[t-1]/close[t-6]-1| >= 2 x ATR%
          · (3) more bars encompassed: also covers bar t-2 · (4) higher volume than the previous bar
          · (5) close near the extreme AWAY from the prior trend: bullish close in the top third, bearish in the bottom third
      IB: (1) sharper inbound trend (as OB 2) · (2) wide first bar: previous range >= 1.5 x ATR · (3) small second bar:
          range <= 50 % of the previous range · (4) lower volume on the inside bar than on the previous bar"""
    o, h, l, c, v = (np.asarray(x, float) for x in (o, h, l, c, v))
    n = len(c)
    pc = np.r_[np.nan, c[:-1]]
    tr = np.nanmax(np.vstack([h - l, np.abs(h - pc), np.abs(l - pc)]), axis=0)
    atr = np.full(n, np.nan)
    if n >= 15:
        atr[14] = np.nanmean(tr[1:15])
        for t in range(15, n):
            atr[t] = (atr[t - 1] * 13 + tr[t]) / 14
    rng = h - l
    prev = lambda x, k=1: np.r_[np.full(k, np.nan), x[:-k]]
    rng1 = prev(rng); h2 = prev(h, 2); l2 = prev(l, 2); v1 = prev(v); atr1 = prev(atr)
    c1 = prev(c); c6 = prev(c, 6)
    with np.errstate(invalid="ignore", divide="ignore"):
        sharp = np.abs(c1 / c6 - 1) >= 2 * (atr1 / c1)
        cp = (c - l) / rng
    wider = rng >= 1.5 * rng1
    more = (h > h2) & (l < l2)
    volup = v > v1
    ob_base = wider.astype(int) + sharp.astype(int) + more.astype(int) + volup.astype(int)
    ob_b = ob_base + (cp >= 2 / 3).astype(int)
    ob_r = ob_base + (cp <= 1 / 3).astype(int)
    ib = sharp.astype(int) + (rng1 >= 1.5 * atr1).astype(int) + (rng <= 0.5 * rng1).astype(int) + (v < v1).astype(int)
    return {"ob_b": ob_b, "ob_r": ob_r, "ib_b": ib, "ib_r": ib}


def labels(bull, bear, ex, ex2=None, ex3=None, qual=None):
    """qual (optional, from obib_quality): OB/IB tokens get the TC support count, e.g. OB↑q3 / IB↓q2."""
    out_b, out_r = [], []
    if ex2 is None: ex2 = np.zeros(len(bull), np.int64)
    if ex3 is None: ex3 = np.zeros(len(bull), np.int64)
    for t, (b, r, e, e2, e3) in enumerate(zip(bull, bear, ex, ex2, ex3)):
        e = int(e); e2 = int(e2); e3 = int(e3)
        lb = [code for i, code in enumerate(BULL_CODES) if b & (1 << i)]
        lr = [code for i, code in enumerate(BEAR_CODES) if r & (1 << i)]
        if qual is not None:
            lb = [f"{x}q{int(qual['ob_b'][t])}" if x == "OB↑" else f"{x}q{int(qual['ib_b'][t])}" if x == "IB↑" else x for x in lb]
            lr = [f"{x}q{int(qual['ob_r'][t])}" if x == "OB↓" else f"{x}q{int(qual['ib_r'][t])}" if x == "IB↓" else x for x in lr]
        for base, qb, code, isbull in EX_Q:
            if e & base:
                q = sum(1 for i in range(4) if e & (qb << i))
                (lb if isbull else lr).append(f"{code}q{q}")
        for arr_e, table in ((e2, EX2_CODES), (e3, EX3_CODES)):
            for k, (code, isbull) in enumerate(table):
                if arr_e & (1 << (4 * k)):
                    q = (arr_e >> (4 * k + 1)) & 7
                    (lb if isbull else lr).append(f"{code}q{q}")
        out_b.append(lb); out_r.append(lr)
    return out_b, out_r


def weekly_bars(dates, o, h, l, c, v):
    """Daily → weekly (ISO week): o first, h max, l min, c last, v sum; stamped on the week's LAST trading date.
    The final week is dropped unless it reached its last NYSE session (an unfinished week would repaint its events)."""
    import pandas as pd
    from nyse_periods import period_over
    d = pd.to_datetime(pd.Series([str(x)[:10] for x in dates]))
    iso = d.dt.isocalendar(); key = (iso["year"].astype(int) * 100 + iso["week"].astype(int)).to_numpy()
    df = pd.DataFrame({"k": key, "d": d.dt.strftime("%Y-%m-%d"), "o": o, "h": h, "l": l, "c": c, "v": v})
    g = df.groupby("k", sort=True)
    w = pd.DataFrame({"d": g.d.last(), "o": g.o.first(), "h": g.h.max(), "l": g.l.min(), "c": g.c.last(), "v": g.v.sum()})
    if len(w) and not period_over(w.d.iloc[-1]):
        w = w.iloc[:-1]
    return w.reset_index(drop=True)


def events_frame(dates, o, h, l, c, v):
    """{date: (bull list, bear list, weekly bull list, weekly bear list)} for one ticker's full daily history."""
    o, h, l, c, v = (np.asarray(x, float) for x in (o, h, l, c, v))
    out = {}
    if len(c) >= 60:
        lb, lr = labels(*compute(o, h, l, c, v), qual=obib_quality(o, h, l, c, v))
        for d, a, b in zip(dates, lb, lr):
            if a or b:
                out[str(d)[:10]] = [a, b, [], []]
    w = weekly_bars(dates, o, h, l, c, v)
    if len(w) >= 60:
        _wa = (w.o.to_numpy(), w.h.to_numpy(), w.l.to_numpy(), w.c.to_numpy(), w.v.to_numpy())
        wb, wr = labels(*compute(*_wa), qual=obib_quality(*_wa))
        for d, a, b in zip(w.d, wb, wr):
            if a or b:
                r = out.setdefault(str(d)[:10], [[], [], [], []]); r[2] = a; r[3] = b
    return out


STORE = None   # data/tc_signals.parquet (nightly, backend/tc_build.py)


def _store_rows(ticker: str):
    """Rows of the nightly store for one ticker if the store is at least as fresh as the ticker's last bar."""
    import os, json, duckdb
    data = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "data")
    pq = os.path.join(data, "tc_signals.parquet"); meta = os.path.join(data, "tc_signals.meta.json")
    if not (os.path.exists(pq) and os.path.exists(meta)):
        return None, None
    as_of = json.load(open(meta)).get("as_of")
    con = duckdb.connect()
    try:
        rows = con.execute("SELECT date, tc_bull, tc_bear, tc_bull_w, tc_bear_w FROM read_parquet(?) WHERE ticker = ?", [pq, ticker.upper()]).fetchall()
    finally:
        con.close()
    return as_of, rows


def attach_bars(result: list, ticker: str) -> None:
    """tc_bull / tc_bear (daily events) and tc_bull_w / tc_bear_w (WEEKLY events, on the week's last trading day)
    per bar dict of api_bar_signals (1d). Reads the nightly store when it covers the ticker's last bar, else computes live."""
    import os, duckdb
    if not result:
        return
    last_bar = max(str(b.get("date"))[:10] for b in result)
    from studio.fill_paths import has_fill
    m = None
    try:
        as_of, rows = _store_rows(ticker)
        if as_of and rows is not None and as_of >= last_bar and not has_fill(ticker):   # filled days are not in the store → live
            m = {str(d)[:10]: [(a or "").split(), (b or "").split(), (cw or "").split(), (dw or "").split()] for d, a, b, cw, dw in rows}
    except Exception:
        m = None
    if m is None:
        db = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "data", "studio_analytics.duckdb")
        con = duckdb.connect(db, read_only=True)
        try:
            from studio.fill_paths import bars_con; con = bars_con(con, ticker)
            df = con.execute("""WITH r AS (SELECT date, open, high, low, close, volume, row_number() OVER (PARTITION BY ticker, date ORDER BY universe) rn
                FROM bars WHERE ticker = ?) SELECT date, open, high, low, close, volume FROM r WHERE rn = 1 ORDER BY date""", [ticker.upper()]).fetchdf()
        finally:
            con.close()
        if len(df) < 60:
            return
        m = events_frame(df.date.to_numpy(), df.open.to_numpy(), df.high.to_numpy(), df.low.to_numpy(), df.close.to_numpy(), df.volume.to_numpy())
    for bar in result:
        r = m.get(str(bar.get("date"))[:10])
        if not r:
            continue
        for key, val in zip(("tc_bull", "tc_bear", "tc_bull_w", "tc_bear_w"), r):
            if val:
                bar[key] = val
