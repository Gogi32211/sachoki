"""User Pine 261026_BCR_V3 (Bar Compression Release v3) ported 1:1 with its default inputs. One pass per ticker (numba).
Outputs per bar: bcz_start, bcr, bcr_out / bcr_brk / bcr_eng, setup_score, body_out (raw), brk_raw, bcz_raw, bull_ctx, and the
score components. Known at the bar's close → entry next open. Pivots (len 3) are used only from their confirmation bar."""
import numpy as np
from numba import njit


@njit(cache=False)
def bcr(o, h, l, c, starts, ends):
    n = len(o); OUT = np.zeros((n, 12), np.float64)       # cols: bcz_start bcr out brk eng score body_out brk_raw bcz_raw bullctx sc_noncompress compress_any
    a20, a50, aatr = 2.0 / 21, 2.0 / 51, 1.0 / 14
    for s, e in zip(starts, ends):
        ef = c[s]; es = c[s]; atr = np.nan; trsum = 0.0
        lastPH = np.nan; prevPH = np.nan; lastHH = -10**9; lastPL = np.nan; prevPL = np.nan
        active = False; printed = False; start = -1; lastBCZ = -10**9; sscore = np.nan; prevraw = False
        for i in range(s, e):
            if i > s:
                ef = ef + a20 * (c[i] - ef); es = es + a50 * (c[i] - es)
                tr = max(h[i] - l[i], abs(h[i] - c[i - 1]), abs(l[i] - c[i - 1]))
            else:
                tr = h[i] - l[i]
            k = i - s
            if k < 14:
                trsum += tr
                if k == 13: atr = trsum / 14
            else:
                atr = atr + aatr * (tr - atr)
            bull = (c[i] > es) and (ef > es)
            # pivots confirmed at i for bar j = i-3
            j = i - 3
            if j - 3 >= s:
                ph = True; pl = True
                for q in range(j - 3, j + 4):
                    if q == j: continue
                    if h[q] >= h[j]: ph = False
                    if l[q] <= l[j]: pl = False
                if ph:
                    prevPH = lastPH; lastPH = h[j]
                    if prevPH == prevPH and h[j] > prevPH: lastHH = j
                if pl:
                    prevPL = lastPL; lastPL = l[j]
            recentHH = (i - lastHH) <= 60
            lhhl = (lastPH == lastPH and prevPH == prevPH and lastPH < prevPH) and (lastPL == lastPL and prevPL == prevPL and lastPL > prevPL)
            ok6 = k >= 5 and atr == atr and atr > 0
            rngc = False; barc = False; insideok = False; chi = np.nan
            if ok6:
                hh = h[i]; ll = l[i]; sr = 0.0
                for q in range(i - 5, i + 1):
                    hh = max(hh, h[q]); ll = min(ll, l[q]); sr += h[q] - l[q]
                chi = hh; rngc = (hh - ll) / atr <= 2.5; barc = (sr / 6) / atr <= 0.85
            if k >= 5:
                cnt = 0
                for q in range(i - 4, i + 1):
                    if h[q] <= h[q - 1] and l[q] >= l[q - 1]: cnt += 1
                insideok = cnt >= 2
            score = (20 if bull else 0) + (15 if recentHH else 0) + (20 if lhhl else 0) + (15 if rngc else 0) + (10 if barc else 0) + (20 if insideok else 0)
            raw = (score >= 55) and bull and k >= 60
            startev = raw and not prevraw; prevraw = raw
            if startev:
                active = True; printed = False; start = i; lastBCZ = i; sscore = score
            if active and raw:
                lastBCZ = i; sscore = max(sscore, score)
            memok = active and (i - lastBCZ) <= 6; expired = active and (i - lastBCZ) > 6; after = active and i > start
            bodyout = False; brk = False; eng = False
            if k >= 1:
                pT = max(o[i - 1], c[i - 1]); pB = min(o[i - 1], c[i - 1]); cT = max(o[i], c[i]); cB = min(o[i], c[i])
                pb = abs(c[i - 1] - o[i - 1]); cb = abs(c[i] - o[i])
                expok = cb >= pb if pb > 0 else cb > 0
                bodyout = (c[i] > o[i]) and cT > pT and cB < pB and expok
                eng = (c[i] > o[i]) and cT > pT and cB <= pB
            if k >= 5:
                ph5 = h[i - 5]
                for q in range(i - 4, i): ph5 = max(ph5, h[q])
                brk = c[i] > ph5
            ev = memok and after and (not printed) and (bodyout or brk or eng) and c[i] > o[i]
            if ev:
                printed = True; active = False
            if expired:
                active = False
            OUT[i, 0] = startev; OUT[i, 1] = ev; OUT[i, 2] = ev and bodyout; OUT[i, 3] = ev and brk; OUT[i, 4] = ev and eng and not bodyout
            OUT[i, 5] = sscore if ev else np.nan; OUT[i, 6] = bodyout; OUT[i, 7] = brk; OUT[i, 8] = raw; OUT[i, 9] = bull
            OUT[i, 10] = (20 if bull else 0) + (15 if recentHH else 0) + (20 if lhhl else 0); OUT[i, 11] = rngc or barc or insideok
    return OUT
