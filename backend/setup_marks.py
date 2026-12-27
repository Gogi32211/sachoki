"""Named chart setups on the Superchart EDGE row (2026-12-25, user: "ubralod minda chartze vxedavde am adgilebs da EDGE-s zolSi
damimate, Sesabamisi saxelebit"): Oliver Kell's price cycle, the Qullamaggie breakout, Minervini's VCP,
the tight flag after a heavy-volume run, the sweep reversal and the 25 % line of the previous candle.

DISPLAY ONLY — not validated Edge setups. Own field b["setup_marks"] (NOT b["edges"]), so Edge filters, the Brain, scores and the
convergence row never see them. Every mark is stamped on the bar whose close completes it and never moves (tests/test_setup_marks.py).

Kell (EMA10 / EMA20; ATR14; volume = x the average of the 20 bars before):
  BnB↑    Base 'n Break: EMA10 > EMA20 rising, the previous 10 bars span <= 3.5 ATR after a rise, close above their high, volume >= 1.5x
  W-Pop   Wedge Pop: >= 10 of the last 15 closes under EMA20, first close back above both EMAs and the last 5 highs, volume >= 1.5x
  X-Back↑ EMA Crossback: 3-15 bars after a W-Pop, no close under EMA20 since, the low touches EMA10 / EMA20, green close above both
  Exh     Exhaustion Extension: first close >= EMA10 + 3 ATR (re-arms when a close is back within 1 ATR of EMA10)
  BnB↓ / W-Drop / X-Back↓ / RevExt = the mirror images (Reversal Extension = first close <= EMA10 - 3 ATR)
QM (1D only; the wide daily rules of research_out/qm_breakout_v1): leader (+30 % in 21, 63 or 126 bars), ADR >= 4 %, a tight pause on the
  10 / 20-day averages, then a close above the pause's 5-bar high. The original buys inside the day; here it is the day's close.
VCP: causal zigzag (reversal >= 1.5 ATR and a floor per timeframe); the last three pullbacks shrink (d1 > d2 > d3, d3 <= d1 / 2) after a prior
  rally, tops within 10 % of the first one, close above the last top and EMA50.
"Focus on one setup" = VOL-IN -> RUN↑ -> TIGHT -> FLAG (2026-12-25; TIGHT rewritten 2026-12-26, user "pauza giweria zalian dagvianebuli, egeti pauzebi
  manamdc iyo bevri": the old rule wanted a +25 % move on two 3x bars first, so it skipped the early pauses and even the pause of the picture itself).
  Strictly in this order inside one up-move (2026-12-26, user "1,2,3 tanmimdevroba gvqondes aucileblad, ara pirdapir 3"), each on its own bar.
  VOL-IN: volume >= 3x the 50 bars before, close above the 20 closes before and in the upper half of the bar (or up >= 1 ATR). The chain ends with a
    close under the close before VOL-IN (the whole volume day given back). "biggest of the last K bars" in the detail from K = 250 up ("+" = of all loaded bars).
  RUN↑: 1-15 bars after VOL-IN a bar closes above VOL-IN's close and the up-move that holds VOL-IN is complete: >= 10 % (1D, 1W; 7 % 4H, 5 % 1H) and >= 3 ATR in <= 15 bars.
  TIGHT: every bar that ends a pause of 3-15 bars that began on RUN↑ or later: candle bodies within 0.83 ATR (3 bars) to 1.65 ATR (8+), at most 15 bars after the
    top, in the upper 55 % of the move, EMA10 > EMA20, close on EMA10, volume <= 70 % of the move's peak. The move = from the low before VOL-IN to the highest
    high since VOL-IN. (2026-12-27, user "1,2 irtveba, 3,4 naklebad an 4 sul arasdros": before, the bodies had to fit 0.55-1.1 ATR and the move had to fit 15 bars.)
    Line = top of the bodies, stop = low of the pause; n = which pause of this advance (counted until EMA10 < EMA20 or a close under EMA50).
  FLAG: first close above the line, up to 5 bars after the last TIGHT, no close under the stop in between. After that a new TIGHT needs a new VOL-IN.
    Under 1.3x the pause volume it is a weak break (volx in the levels; hollow ④ on the chart): marked once per pause, and the chain stays open for a full one.
  VOL-FAIL↓ (2026-12-27, user "magali moculobis donis Senarchuneba ver moxerxda … Semotrialebis dasawyisi"): after step 1, or 1 and 2, and before any TIGHT,
    a close under the low of the volume bar by >= 0.25 ATR, at most 15 bars after it. A later bar of the move with even more volume and a higher close takes the
    place of the first one. Once per volume bar. VOL-FAIL↑ = the mirror: heavy selling whose bar was closed above. The arrow = where the price goes now.
    Half of all stocks 2004-26 ($8+, $10M+, raw, 20 days after the mark's close): every third step 1 ends so. ↓ -0.75 % (n 6,401; any day +0.27), below the
    average of its year in 14 of 24 years; ↑ -0.22 % (n 6,869): neither tells the direction. SHOCK_FAILURE_REPLICATION_V1 (a failed shock) was 0/3 before.
  Measured 2004-26 ($8+, $10M+, stop = pause low, out under EMA20, 0.3 % cost, raw %, not vs market), an order at the line from the first TIGHT bar on:
    -0.35 [-0.50, -0.20], win 27 %, n 16,877 (the rule before 2026-12-27 measured the same way: -0.35, win 25 %, n 14,010); full FLAG, next open: -0.64, win 32 %.
    Not measured again with this rule: the mirror (short), -0.63 / -0.66 before. Chains that reach TIGHT 59 % (was 49), a break of the line 36 % (was 17).
    An earlier +0.30 was wrong: it took only the LAST bar of each pause, which is not known in time (fills on days the pause went on: -0.78).
  The test test_the_picture_itself holds the picture's own candles.
PB20-50 ("Different ways to trade pullbacks", point 1): EMA20 > EMA50, EMA50 rising, five closes in a row between the two averages, those five
  bars <= 2.5 ATR wide, after a high >= EMA20 + 2 ATR in the 26 bars before. PB-GO = the next close back above EMA20, higher than the last one.
SWEEP↑: the previous bar is red, this low goes under its low, the close is back inside its range, and the lower wick is >= half of this bar.
25%✓: the low never went under the previous bar's high - 25 % of its range. Measured 2004-26: both say nothing about the next days.
R→S (points 2 and 3 of "Different ways to trade pullbacks", 2026-12-25): an old pivot high, broken, retested from above with a green hammer.
VTURN↑ / VCONF↑ / VBASE↑ (2026-12-25, user "romel dges moxda es gadasvla da shemdeg dadastureba", from AMD Feb-Apr 2026): who trades more inside a
  base. The ratio = volume of the bars that closed up / volume of those that closed down. Base = 25 bars <= 4 ATR wide, >= 15 % (1D) under an older high.
  VTURN↑ the 10-bar ratio crosses 1 in the lower half of the base while the 20-bar one is still under 1; VCONF↑ within 20 bars, no close under the floor:
  the 20-bar ratio >= 1 and the close above EMA20, two bars in a row; VBASE↑ within 20 more bars: a close above the base. Each only after the one before.
POC↗ / POC↘ (1D only, user "tu POC nelnela zemot iwevs"): the medians of four consecutive 5-day blocks of the daily POC all rise / fall, <= 2 ATR in total;
  on the first day of such a run. The newest day's POC comes from 15m bars until the nightly brings 1m, so a mark on it can still change.
  Measured 2004-26: none of the four predicts the next 20 days (59 % of VTURN↑ lose the floor before the top breaks).
FIB61: a bullish engulfing at the low of a 50-66 % pullback of a leg >= 6 ATR. S→R / FIB61↓ = the same on negative prices (exact mirror).
QM↓ / VCP↓ / FLAG↓ / SWEEP↓ / 25%✓↓ (2026-12-25, user "amati shebrunebuli signalebic minda yvela"): the bearish mirrors. The same code reads the
  reciprocal price 1/p, so a rise of 30 % becomes a fall of 23 % (1 - 1/1.3), a break above becomes a break below, supports become resistances;
  the price and dollar-volume floors of QM stay on the real price. Not measured against returns."""
import numpy as np
import pandas as pd

TFS = ("1d", "1w", "4h", "1h")
_VCP = {"1d": (.025, .25), "1w": (.04, .25), "4h": (.015, .18), "1h": (.01, .125)}      # zigzag floor, prior rally
STRONG = 1.3                                                                              # volume of a full FLAG, x the volume of its pause
# how strict the pullback rules are, in ATR: STRICT = the EDGE-row marks (R→S, FIB61), LOOSE = P2 / P3 of the FOCUS·PB row (backend/step_row.py)
STRICT = dict(brk=10, away=1.5, near=.25, wick=.5, up=.25, leg=6, lo=.5, hi=.66, lag=1, eng=.1)
LOOSE = dict(brk=5, away=1.0, near=.35, wick=.45, up=.3, leg=5, lo=.47, hi=.70, lag=2, eng=.25)
_GAP = 5                                                                                  # bars before the same BnB / QM may print again


def _ema(c, n):
    return pd.Series(c).ewm(span=n, adjust=False).mean().to_numpy()


def _atr(h, l, c):
    pc = np.r_[c[0], c[:-1]]
    return pd.Series(np.maximum.reduce([h - l, np.abs(h - pc), np.abs(l - pc)])).ewm(alpha=1 / 14, adjust=False).mean().to_numpy()


def _kell(o, h, l, c, v, atr, put):
    n = len(c)
    e1, e2 = _ema(c, 10), _ema(c, 20)
    av = pd.Series(v).rolling(20, min_periods=20).mean().to_numpy()
    last = {}
    armed = {1: True, -1: True}
    for i in range(60, n):
        a = atr[i - 1]
        if not a > 0:
            continue
        vr = v[i] / av[i - 1] if av[i - 1] > 0 else 0.0
        for s in (1, -1):                                                     # s = -1 reads the mirrored price
            ci, e1i, e2i = s * c[i], s * e1[i], s * e2[i]
            top = h if s > 0 else -l                                          # the side a break has to clear
            bot = l if s > 0 else -h
            ext = (ci - e1i) / a
            if ext >= 3 and armed[s]:
                armed[s] = False
                put(i, "Exh" if s > 0 else "RevExt", f"დახურვა EMA10-დან {ext:.1f} ATR-ით {'ზემოთ' if s > 0 else 'ქვემოთ'}")
            elif ext <= 1:
                armed[s] = True
            if not (ci > e1i and ci > e2i):
                continue
            H, L = top[i - 10:i].max(), bot[i - 10:i].min()
            if (e1i > e2i and e2i > s * e2[i - 5] and vr >= 1.5 and ci > H and H - L <= 3.5 * a and s * c[i - 10] > s * c[i - 30]):
                if i - last.get(("b", s), -99) > _GAP:
                    lo, hi = sorted((abs(H), abs(L)))
                    put(i, "BnB↑" if s > 0 else "BnB↓", f"ბაზა 10 ბარი {lo:.2f}–{hi:.2f}, მოცულობა {vr:.1f}×")
                    last[("b", s)] = i
                continue
            under = int((s * c[i - 15:i] < s * e2[i - 15:i]).sum())
            first = s * c[i - 1] <= s * e2[i - 1] or s * c[i - 1] <= s * e1[i - 1]
            if under >= 10 and first and ci > top[i - 5:i].max() and vr >= 1.5:
                put(i, "W-Pop" if s > 0 else "W-Drop", f"წინა 15 დახურვიდან {under} EMA20-ის {'ქვემოთ' if s > 0 else 'ზემოთ'}, მოცულობა {vr:.1f}×")
                last[("w", s)] = i
                continue
            w = last.get(("w", s))
            if w is not None and 3 <= i - w <= 15 and (s * c[w:i + 1] >= s * e2[w:i + 1]).all() \
                    and bot[i] <= max(e1i, e2i) and ci > s * o[i]:
                put(i, "X-Back↑" if s > 0 else "X-Back↓", f"{'W-Pop' if s > 0 else 'W-Drop'}-იდან {i - w} ბარში შეეხო EMA10/20-ს")
                last[("w", s)] = None


def _qm(h, l, c, v, liquid, s, put):
    n = len(c)
    if n < 131:
        return
    C, H, L = pd.Series(c), pd.Series(h), pd.Series(l)
    lead = pd.concat([C / C.shift(k) - 1 for k in (21, 63, 126)], axis=1).max(axis=1)
    rng = H / L - 1
    adr, adr5 = rng.rolling(20).mean(), rng.rolling(5).mean()
    s10, s20, s50 = (C.rolling(k).mean() for k in (10, 20, 50))
    h40, lo5, lvl = H.rolling(40).max(), L.rolling(5).min(), H.rolling(5).max().to_numpy()
    since = H.rolling(40).apply(lambda x: 39 - int(np.argmax(x)), raw=True)
    ok = (liquid & (lead >= .30) & (adr >= .04) & (since >= 5) & (C >= .75 * h40)
          & (adr5 <= .75 * adr) & (lo5 > lo5.shift(5)) & ((C / s10 - 1).abs() <= adr) & (s20 >= s50) & (C >= .98 * s20)
          & (s10 >= .99 * s20)).to_numpy()
    last = -99
    for i in range(131, n):
        if ok[i - 1] and c[i] > lvl[i - 1] and i - last > _GAP:
            last = i
            up = lead.iat[i - 1]
            put(i, "QM", f"ლიდერი +{100 * up:.0f} %, პაუზის ზედა ზღვარი {lvl[i - 1]:.2f}") if s > 0 else \
                put(i, "QM↓", f"ვარდნა −{100 * (1 - 1 / (1 + up)):.0f} %, პაუზის ქვედა ზღვარი {1 / lvl[i - 1]:.2f}")


def _vcp(h, l, c, atr, floor, rally, s, put):
    n = len(c)
    e50 = _ema(c, 50)
    piv = []                                                                  # confirmed tops: [top, index, lowest low since]
    up, hi, hii, lo, fired = True, h[0], 0, 0.0, True
    for i in range(1, n):
        th = max(floor, 1.5 * atr[i - 1] / c[i - 1]) if atr[i - 1] > 0 else floor
        if up:
            if h[i] > hi:
                hi, hii = h[i], i
            elif l[i] <= hi * (1 - th):
                piv = piv[-2:] + [[hi, hii, l[i]]]
                up, lo, fired = False, l[i], False
        elif l[i] < lo:
            lo = piv[-1][2] = l[i]
        elif h[i] >= lo * (1 + th):
            up, hi, hii = True, h[i], i
        if fired or len(piv) < 3 or c[i] <= piv[-1][0]:
            continue
        fired = True
        (H1, i1, L1), (H2, _, L2), (H3, _, L3) = piv
        d1, d2, d3 = 1 - L1 / H1, 1 - L2 / H2, 1 - L3 / H3
        if (i >= 60 and d1 > d2 > d3 and d3 <= .5 * d1 and H1 / l[max(0, i1 - 60):i1 + 1].min() - 1 >= rally
                and H2 >= .9 * H1 and .9 * H1 <= H3 <= 1.1 * H1 and c[i] > e50[i]):
            if s > 0:
                put(i, "VCP", f"ვარდნები {100 * d1:.0f} % → {100 * d2:.0f} % → {100 * d3:.0f} %, წინააღმდეგობა {H3:.2f}")
            else:
                u1, u2, u3 = (100 * d / (1 - d) for d in (d1, d2, d3))                    # rallies of the real price
                put(i, "VCP↓", f"აწევები {u1:.0f} % → {u2:.0f} % → {u3:.0f} %, საყრდენი {1 / H3:.2f}")


def _risk(entry, stop, s):
    """entry line, stop at the other side of the pause, and the distance; s < 0: the arguments are 1 / price"""
    e, x = (entry, stop) if s > 0 else (1 / entry, 1 / stop)
    return f"ხაზი {e:.2f}, სტოპი {x:.2f}, რისკი {100 * abs(1 - x / e):.1f} %"


def _lv(line, stop, mv, s):
    """the same numbers as in the text, for the chart lines and the daily list (backend/focus_setup.py)"""
    return dict(line=line, stop=stop, move=100 * mv) if s > 0 else dict(line=1 / line, stop=1 / stop, move=-100 * mv / (1 + mv))


def _leg(h, l, c, v, av, atr, p, move):
    """the up-move that tops on bar p: (its low, size) when it is >= move and >= 3 ATR with a rising bar on >= 2x volume, else None"""
    a = max(0, p - 15)
    q = a + int(np.argmin(l[a:p + 1]))
    if q >= p or not av[q] > 0 or h[p] / l[q] - 1 < move or h[p] - l[q] < 3 * atr[q]:
        return None
    x = np.arange(max(q, 1), p + 1)
    return (q, h[p] / l[q] - 1) if ((v[x] >= 2 * av[q]) & (c[x] > c[x - 1])).any() else None


def _chain(o, h, l, c, v, atr, move, s, put):
    """VOL-IN -> RUN↑ -> TIGHT -> FLAG strictly in this order (rules in the module docstring): each step needs the one before in the same
    up-move, and after the pause is over (broken, lost, or 5 bars old) the next one needs a new VOL-IN."""
    n = len(c)
    e1, e2, e5 = _ema(c, 10), _ema(c, 20), _ema(c, 50)
    av = pd.Series(v).rolling(50).mean().to_numpy()
    bt, bb = np.maximum(o, c), np.minimum(o, c)
    adv = np.cumsum((e1 < e2) | (c < e5))                                     # changes when the advance ends: the pause count starts again
    B3 = (pd.Series(bt).rolling(3).max() - pd.Series(bb).rolling(3).min()).to_numpy()
    H3 = (pd.Series(h).rolling(3).max() / pd.Series(l).rolling(3).min() - 1).to_numpy()
    maybe = (H3 >= .1 * move) & (c >= .99 * e1) & (e1 > e2) & (B3 <= 1.65 * pd.Series(atr).rolling(4).max().to_numpy())
    pc, pav, pat = np.r_[c[0], c[:-1]], np.r_[0, av[:-1]], np.r_[atr[0], atr[:-1]]
    top = pd.Series(c).rolling(20).max().shift(1).to_numpy()
    heavy = (np.nan_to_num(pav) > 0) & (v >= 3 * pav) & (c > top) & ((c >= (h + l) / 2) | (c - pc >= pat))
    one, two, three, four = ("VOL-IN", "RUN↑", "TIGHT", "FLAG") if s > 0 else ("VOL-IN↓", "RUN↓", "TIGHT↓", "FLAG↓")
    a = r = live = None                                                       # bar of step 1, bar of step 2, (line, stop, pause volume, n, size, bar)
    num, last, soft = 0, -99, None
    big = one1 = None                                                         # the volume bar whose level must hold, and the step 1 it belongs to
    for i in range(61, n):
        if a is not None and (c[i] < pc[a] or (live and (c[i] < live[1] or i - live[5] > 5)) or (r is None and i - a > 15) or (not live and i - a > 30)):
            a = r = live = None
        if big is not None and i > big:
            if i - big > 15:
                big = None
            elif c[i] < l[big] - .25 * atr[i]:
                put(i, "VOL-FAIL↓" if s > 0 else "VOL-FAIL↑", _fail_text(l[big], i - big, v[big] / pav[big], s), dict(level=l[big] if s > 0 else 1 / l[big], w=i - big, one=one1, big=big))
                big = None
            elif v[i] >= v[big] and c[i] > c[big]:
                big = i
        if live and c[i] > live[0] and (v[i] >= STRONG * live[2] or soft != live[3]):
            hi, lo, pv, k, mv, _ = live
            x = v[i] / max(pv, 1e-9)
            weak = "" if x >= STRONG else f" (სუსტი გარღვევა, {STRONG}×-ზე ნაკლები)"
            put(i, four, f"ნაბიჯი 4/4: {_size(mv, s)}, მე-{k} პაუზა ამ მოძრაობაში. მოცულობა პაუზის {x:.1f}×{weak}. {_risk(hi, lo, s)}", dict(_lv(hi, lo, mv, s), n=k, one=a, two=r, volx=x))
            soft = k                                                          # one weak break per pause; it leaves the chain open for a full one
            if x < STRONG:
                continue
            a = r = live = None
        if a is None and heavy[i]:
            a, soft = i, None
            big = one1 = i
            more = np.flatnonzero(v[:i] >= v[i])                              # bars since a bigger one; "+" = none in the loaded bars
            k, plus = (i - more[-1] - 1, "") if len(more) else (i, "+")
            hv = f" · ყველაზე დიდი ბოლო {k}{plus} ბარში" if k >= 250 else ""
            put(i, one, f"ნაბიჯი 1/4: მოცულობა 50 ბარის საშუალოს {v[i] / pav[i]:.1f}×{hv}", dict(volx=v[i] / pav[i], hv=int(k), hve=not len(more) and i >= 250))
        if a is None:
            continue
        if r is None:
            leg = _leg(h, l, c, v, av, atr, i, move) if i > a and c[i] > c[a] else None      # the price goes on after the volume bar
            if leg and leg[0] <= a:
                r = i
                put(i, two, f"ნაბიჯი 2/4: {_size(leg[1], s)} {i - leg[0]} ბარში, დიდი მოცულობით", dict(move=100 * leg[1] if s > 0 else -100 * leg[1] / (1 + leg[1]), one=a, two=i))
            continue
        if not maybe[i]:
            continue
        got, q = None, max(0, a - 15) + int(np.argmin(l[max(0, a - 15):a + 1]))      # the move starts at the low before step 1
        for m in range(3, min(15, i - r + 1) + 1):                            # the bar of step 2 may be the first of the pause
            j = i - m + 1
            t, hi, blo, lo = atr[j - 1], bt[j:i + 1].max(), bb[j:i + 1].min(), l[j:i + 1].min()      # ATR as it was before the pause
            if hi - blo > 1.65 * t:
                break
            wide = h[j:i + 1].max() - lo
            if np.median(h[j:i + 1] - l[j:i + 1]) < .08 * move * lo:              # bars under 0.8 % on 1D: pinned to a deal price
                continue
            if hi - blo > min(.83 + .18 * (m - 3), 1.65) * t or not .15 * move * lo <= wide <= 3.15 * t:      # < 1.5 % on 1D (or 3 bars < 1 %) = pinned to a deal price
                continue
            p = a + int(np.argmax(h[a:j]))                                    # top of the move since step 1, at most 15 bars before the pause
            mv = h[p] / l[q] - 1
            if j - p > 15 or mv < move or h[p] - l[q] < 3 * atr[q]:
                continue
            pv = v[j:i + 1].mean()
            if blo >= h[p] - .45 * (h[p] - l[q]) and lo >= .97 * e2[i] and pv <= .7 * v[q:p + 1].max():
                got = hi, lo, pv, mv, m
        if got:
            hi, lo, pv, mv, m = got
            if i - last > 5 or adv[i] != adv[last]:
                num = num + 1 if last > 0 and adv[i] == adv[last] else 1
            last, live = i, (hi, lo, pv, num, mv, i)
            big = None                                                        # the pause holds the level
            put(i, three, f"ნაბიჯი 3/4: {_size(mv, s)}, მე-{num} პაუზა ამ მოძრაობაში, {m} ბარი. გარღვევა: დახურვა ხაზის {'ზემოთ' if s > 0 else 'ქვემოთ'}. {_risk(hi, lo, s)}",
                dict(_lv(hi, lo, mv, s), n=num, w=m, one=a, two=r))


def _fail_text(level, bars, x, s):
    who, side, lv = ("ყიდვის", "მინიმუმის", level) if s > 0 else ("გაყიდვის", "მაქსიმუმის", 1 / level)
    return f"დიდი {who} ბარი ({x:.1f}× მოცულობა) {bars} ბარის წინ, დონე {lv:.2f}: დახურვა მისი {side} {'ქვემოთ' if s > 0 else 'ზემოთ'}"


def _size(mv, s):
    return f"ზრდა +{100 * mv:.0f} %" if s > 0 else f"ვარდნა −{100 * mv / (1 + mv):.0f} %"


def _pull(h, l, c, atr, s, put):
    """PB20-50 on every bar that ends a quiet 5-bar stay between EMA20 and EMA50 in an uptrend; PB-GO on the first close back above EMA20"""
    n = len(c)
    e2, e5 = _ema(c, 20), _ema(c, 50)
    H5, L5 = pd.Series(h).rolling(5).max().to_numpy(), pd.Series(l).rolling(5).min().to_numpy()
    inside = (c <= e2) & (c >= e5)
    run, prev = 0, False
    name = "" if s > 0 else "↓"
    px = (lambda x: x) if s > 0 else (lambda x: 1 / x)
    for i in range(80, n):
        if prev and c[i] > e2[i] and c[i] > c[i - 1]:
            put(i, "PB-GO" + name, f"{run} ბარი EMA20-სა და EMA50-ს შორის, დახურვა ისევ EMA20-ის ({px(e2[i]):.2f}) {'ზემოთ' if s > 0 else 'ქვემოთ'}")
        ok = bool(inside[i - 4:i + 1].all() and e2[i] > e5[i] > e5[i - 10] and H5[i] - L5[i] <= 2.5 * atr[i]
                  and h[i - 30:i - 4].max() >= e2[i] + 2 * atr[i])
        run = (run + 1 if prev else 5) if ok else 0
        prev = ok
        if ok:
            put(i, "PB20-50" + name, f"მე-{run} ბარი EMA20-სა ({px(e2[i]):.2f}) და EMA50-ს ({px(e5[i]):.2f}) შორის")


def _retest(o, h, l, c, atr, s, put, P=STRICT):
    """R→S: a pivot high (highest of 5 bars each side) was closed above >= 10 bars later, price moved >= 1.5 ATR away, came back to it within
    60 bars and left a green hammer that closed above the level. For the mirror the caller passes negative prices."""
    n = len(c)
    top = pd.Series(h).rolling(11).max().to_numpy()                          # at i: the max of i-10..i, so the pivot i-5 is known at i
    lv = []                                                                   # [level, pivot bar, break bar or None, moved away]
    for i in range(20, n):
        if h[i - 5] == top[i]:
            lv.append([h[i - 5], i - 5, None, False])
        keep, hit = [], None
        for x in lv:
            y, j, k, away = x
            if k is None:
                if i - j > 120 or (c[i] > y and i - j < P["brk"]):
                    continue
                if c[i] > y:
                    x[2] = i
                keep.append(x)
                continue
            if c[i] < y - .25 * atr[i] or i - k > 60:
                continue                                                      # lost again, or too old
            if away and l[i] <= y + P["near"] * atr[i]:
                r = h[i] - l[i]
                if (r >= .5 * atr[i] and c[i] >= max(o[i], y) and min(o[i], c[i]) - l[i] >= P["wick"] * r and h[i] - c[i] <= P["up"] * r):
                    hit = x
                    continue
            x[3] = away or h[i] >= y + P["away"] * atr[i]
            keep.append(x)
        lv = keep
        if hit and i >= 60:                                                   # same warm-up as every other mark
            y, j, k, _ = hit
            put(i, "R→S" if s > 0 else "S→R", f"დონე {s * y:.2f}: {'წინააღმდეგობა' if s > 0 else 'საყრდენი'} {i - j} ბარის წინ, გარღვევა {i - k} ბარის წინ", dict(at=[s * y], back=i - j))


def _fib(o, h, l, c, atr, s, put, P=STRICT):
    """FIB61: a leg >= 6 ATR, its pullback low sits in the last two bars at 50-66 % of the leg, and those two bars are a bullish engulfing"""
    for i in range(61, len(c)):
        if not (c[i - 1] < o[i - 1] and c[i] > o[i] and o[i] <= c[i - 1] + P["eng"] * atr[i] and c[i] >= o[i - 1]):
            continue
        p = i - 40 + int(np.argmax(h[i - 40:i + 1]))                          # top of the leg
        a = max(p - 60, 0)
        q = a + int(np.argmin(l[a:p + 1]))                                    # its start
        leg = h[p] - l[q]
        if i - p < 3 or p - q < 3 or leg < P["leg"] * atr[p] or h[q:p + 1].max() > h[p] or p + int(np.argmin(l[p:i + 1])) < i - P["lag"]:
            continue
        back = (h[p] - l[p:i + 1].min()) / leg
        if P["lo"] <= back <= P["hi"]:
            put(i, "FIB61" + ("" if s > 0 else "↓"), f"ტალღა {s * l[q]:.2f} → {s * h[p]:.2f}, უკუსვლა {100 * back:.0f} %, 61.8 % = {s * (h[p] - .618 * leg):.2f}",
                dict(at=[s * (h[p] - .5 * leg), s * (h[p] - .618 * leg)], back=i - p))


def _hand(h, l, c, v, atr, deep, s, put):
    """VTURN↑ -> VCONF↑ -> VBASE↑: volume passes from the falling to the rising bars inside a base, then the base breaks"""
    n = len(c)
    pc = np.r_[np.nan, c[:-1]]
    roll = lambda x, k, f, **q: getattr(pd.Series(x).rolling(k, **q), f)().to_numpy()
    ratio = lambda k: (roll(np.where(c > pc, v, 0.), k, "sum") + 1) / (roll(np.where(c < pc, v, 0.), k, "sum") + 1)
    u10, u20, e20 = ratio(10), ratio(20), _ema(c, 20)
    top, bot = roll(h, 25, "max"), roll(l, 25, "min")
    old = np.r_[np.full(25, np.nan), roll(h, 80, "max", min_periods=1)[:-25]]              # the high before the base
    turn = (top - bot <= 4 * atr) & (old >= (1 + deep) * top) & (u10 >= 1) & (np.r_[np.nan, u10[:-1]] < 1) & (u20 < 1) & (c - bot <= .5 * (top - bot))
    d = "↑" if s > 0 else "↓"
    who = "ზრდის ბარების მოცულობა / ვარდნის ბარების მოცულობა =" if s > 0 else "ვარდნის ბარების მოცულობა / ზრდის ბარების მოცულობა ="
    span = lambda a, b: f"{a:.2f}–{b:.2f}" if s > 0 else f"{1 / b:.2f}–{1 / a:.2f}"
    skip = -1
    for i in np.flatnonzero(turn):
        if i < 60 or i <= skip:
            continue
        skip = i + 20
        put(i, "VTURN" + d, f"ბოლო 10 ბარი: {who} {u10[i]:.2f}, ბაზა {span(bot[i], top[i])}")
        for k in range(i + 1, min(n, i + 21)):
            if c[k] < bot[i]:
                break
            if min(u20[k], u20[k - 1]) >= 1 and c[k] > e20[k] and c[k - 1] > e20[k - 1]:
                put(k, "VCONF" + d, f"ბოლო 20 ბარი: {who} {u20[k]:.2f}, VTURN{d}-იდან {k - i} ბარი, ბაზა {span(bot[k], top[k])}")
                for m in range(k + 1, min(n, k + 21)):
                    if c[m] < bot[i]:
                        break
                    if c[m] > top[k]:
                        put(m, "VBASE" + d, f"დახურვა ბაზის ({span(bot[k], top[k])}) {'ზემოთ' if s > 0 else 'ქვემოთ'}, VCONF{d}-იდან {m - k} ბარი")
                        break
                skip = max(skip, k)
                break


def _poc_creep(poc, atr, put):
    """POC↗ / POC↘: four consecutive 5-day POC medians all rise / fall, <= 2 ATR in total; the first day of the run"""
    m = pd.Series(poc).rolling(5, min_periods=4).median().to_numpy()
    b = [np.r_[np.full(k, np.nan), m[:len(m) - k]] for k in (15, 10, 5, 0)]                  # oldest block first
    for s, name in ((1, "POC↗"), (-1, "POC↘")):
        run = np.logical_and.reduce([s * (y - x) > 0 for x, y in zip(b, b[1:])])
        for i in np.flatnonzero(run & ~np.r_[False, run[:-1]]):
            if i >= 60 and abs(b[3][i] - b[0][i]) <= 2 * atr[i]:
                put(i, name, "5-დღიანი შუა POC: " + " → ".join(f"{x[i]:.2f}" for x in b))


def _sweep(o, h, l, c, put):
    for i in range(1, len(c)):
        ph, pl = h[i - 1], l[i - 1]
        rng = h[i] - l[i]
        if c[i - 1] < o[i - 1] and l[i] < pl < c[i] < ph and min(o[i], c[i]) - l[i] >= .5 * rng:
            put(i, "SWEEP↑", f"წინა მინიმუმი {pl:.2f}, ჩავიდა {l[i]:.2f}-მდე, დაიხურა {c[i]:.2f}-ზე")
        if c[i - 1] > o[i - 1] and h[i] > ph > c[i] > pl and h[i] - max(o[i], c[i]) >= .5 * rng:
            put(i, "SWEEP↓", f"წინა მაქსიმუმი {ph:.2f}, ავიდა {h[i]:.2f}-მდე, დაიხურა {c[i]:.2f}-ზე")
        line, low_line = ph - .25 * (ph - pl), pl + .25 * (ph - pl)
        if ph > pl and l[i] >= line:
            put(i, "25%✓", f"ხაზი {line:.2f}, ამ ბარის მინიმუმი {l[i]:.2f}")
        if ph > pl and h[i] <= low_line:
            put(i, "25%✓↓", f"ხაზი {low_line:.2f}, ამ ბარის მაქსიმუმი {h[i]:.2f}")


def focus(o, h, l, c, v, tf, put) -> None:
    """the "Focus on one setup" chain only (VOL-IN, RUN, TIGHT, FLAG and mirrors); put(bar, name, detail, levels)"""
    for s, O, H, L, C in ((1, o, h, l, c), (-1, 1 / o, 1 / l, 1 / h, 1 / c)):
        _chain(O, H, L, C, v, _atr(H, L, C), .4 * _VCP[tf][1], s, put)        # size of the move: 10 % on 1D / 1W, 7 % on 4H, 5 % on 1H


def signals(o, h, l, c, v, tf="1d", poc=None, levels=None) -> dict:
    """{bar index: [(name, detail)]}; poc = the daily POC prices (backend/day_poc.py), NaN where a day has none;
    levels = a dict to fill with {bar index: {name: numbers}} for the "Focus on one setup" chain"""
    o, h, l, c, v = (np.asarray(x, float) for x in (o, h, l, c, v))
    out = {}
    if len(c) < 61 or tf not in TFS or not (np.isfinite(np.r_[o, h, l, c]).all() and (l > 0).all()):
        return out
    v = np.nan_to_num(v)

    def put(i, name, info, lv=None):
        out.setdefault(i, []).append((name, info))
        if lv and levels is not None:
            levels.setdefault(i, {})[name] = lv
    _kell(o, h, l, c, v, _atr(h, l, c), put)
    liquid = (c >= 8) & (pd.Series(c * v).rolling(20).mean().to_numpy() >= 1e7) if tf == "1d" else None
    for s, H, L, C in ((1, h, l, c), (-1, 1 / l, 1 / h, 1 / c)):                          # -1: the bearish mirror on 1 / price
        atr = _atr(H, L, C)
        if tf == "1d":
            _qm(H, L, C, v, liquid, s, put)
        _vcp(H, L, C, atr, *_VCP[tf], s, put)
        _pull(H, L, C, atr, s, put)
        _hand(H, L, C, v, atr, .6 * _VCP[tf][1], s, put)
    focus(o, h, l, c, v, tf, put)
    _sweep(o, h, l, c, put)
    atr = _atr(h, l, c)
    for s, x in ((1, (o, h, l, c)), (-1, (-o, -l, -h, -c))):                  # linear levels: the mirror is the negative price
        _retest(*x, atr, s, put)
        _fib(*x, atr, s, put)
    if tf == "1d" and poc is not None:
        _poc_creep(np.asarray(poc, float), atr, put)
    return out


def attach_bars(result: list, tf: str = "1d") -> None:
    if not result or tf not in TFS:
        return
    g = lambda k: [float(b[k]) if b.get(k) is not None else np.nan for b in result]
    lv = {}
    for i, lst in signals(g("open"), g("high"), g("low"), g("close"), g("volume"), tf, g("poc"), lv).items():
        result[i]["setup_marks"] = [s for s, _ in lst]
        result[i]["setup_marks_info"] = {s: t for s, t in lst}
        lines = {k: {"line": round(x["line"], 4), "stop": round(x["stop"], 4), "n": x["n"], "w": x.get("w", 0), **({"volx": round(x["volx"], 2)} if "volx" in x else {})} for k, x in lv.get(i, {}).items() if "line" in x}
        lines.update({k: {"level": round(x["level"], 4), "w": x["w"]} for k, x in lv.get(i, {}).items() if "level" in x})
        if lines:                                                              # entry line and stop of TIGHT / FLAG, drawn on the chart; the lost level of VOL-FAIL
            result[i]["setup_lv"] = lines
