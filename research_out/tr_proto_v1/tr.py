"""🏛 TR prototype (2026-11-08, user: "rame universaluri gvinda wyckofffivit" → "daiwye prototipi RGTI-ze da AXTI-ze").
Symmetric Wyckoff trading range on any bar series. Causal: every event is stamped on the bar where it becomes knowable.

anchor   impulse ≥ IMP ATR within ≤ 5 bars that makes a new 40-bar extreme: UP (BC / launch) or DOWN (SC)
AR       after the anchor, the first reaction that retraces ≥ AR_MIN ATR from the running extreme and then holds CONF bars
         (no new reaction extreme) → box = [AR low, anchor high] (UP) or [anchor low, AR high] (DOWN); valid if width 1.5-10 ATR
phase B  for PHB = 15 bars after the AR is confirmed, a new low (UP-anchored) / high (DOWN-anchored) extends the AR side
         of the box (ST(B) / UT(B)); the anchor side (BC high / SC low) stays fixed
events   ST_lo / ST_hi   low (high) within TOL ATR of the box edge, close inside
         SPRING          low < box low − 0.1 ATR, close back ≥ box low within ≤ 3 bars (stamped on the reclaim bar)
         UT              high > box high + 0.1 ATR, close back ≤ box high within ≤ 3 bars
         LPS / LPSY      confirmed swing low (high) in the box that is higher (lower) than the previous one
exit     SOS: close > hi + 1 ATR, or 2 closes > hi + 0.5 ATR   ·   SOW: mirror at the low   ·   NEW: a fresh impulse inside
         the range starts the next one   ·   TIMEOUT after 250 bars
label    context at the anchor: UP → 'after rise (RA or D)' · DOWN → 'after fall (A or RD)'; the final name (RA / D / A / RD) only
         when the range exits — shown as hindsight, never a signal."""
import numpy as np, pandas as pd

IMP, AR_MIN, CONF, TOL, MAXAGE, PHB = 3.0, 1.5, 3, 0.5, 250, 15


def atr(h, l, c, n=14):
    pc = np.r_[c[0], c[:-1]]; tr = np.maximum.reduce([h - l, np.abs(h - pc), np.abs(l - pc)])
    out = np.empty_like(tr); out[0] = tr[0]
    for i in range(1, len(tr)):
        out[i] = out[i - 1] + (tr[i] - out[i - 1]) / n
    return out


def run(df):
    o, h, l, c = (df[k].to_numpy(float) for k in ("open", "high", "low", "close")); d = df.date.astype(str).str[:10].to_numpy()
    a = atr(h, l, c); n = len(c); TRs = []; st = 0; cur = None
    for t in range(45, n):
        A = a[t - 1]
        if st == 0:
            lo5, hi5 = l[t - 4:t + 1].min(), h[t - 4:t + 1].max()
            if c[t] - lo5 >= IMP * A and h[t] >= h[t - 40:t].max():
                cur = {"dir": "UP", "anchor": d[t], "ext": h[t], "ext_d": d[t], "events": []}; st = 1; rx = None
            elif hi5 - c[t] >= IMP * A and l[t] <= l[t - 40:t].min():
                cur = {"dir": "DOWN", "anchor": d[t], "ext": l[t], "ext_d": d[t], "events": []}; st = 1; rx = None
            continue
        if st == 1:                                   # running extreme → AR
            up = cur["dir"] == "UP"
            if (up and h[t] > cur["ext"]) or (not up and l[t] < cur["ext"]):
                cur["ext"] = h[t] if up else l[t]; cur["ext_d"] = d[t]; rx = None; continue
            r = l[t] if up else h[t]
            if rx is None or (up and r < rx[0]) or (not up and r > rx[0]):
                rx = (r, t)
            if abs(cur["ext"] - rx[0]) >= AR_MIN * A and t - rx[1] >= CONF:
                lo, hi = (rx[0], cur["ext"]) if up else (cur["ext"], rx[0])
                w = (hi - lo) / A
                if not (1.5 <= w <= 10):
                    st = 0; cur = None; continue
                cur.update({"ar": d[rx[1]], "ar_conf": d[t], "lo": round(lo, 3), "hi": round(hi, 3), "w_atr": round(w, 1), "start_i": t})
                st = 2; pend_dn = pend_up = None; swl = []; swh = []; above2 = below2 = 0
            continue
        # st == 2: inside the range
        lo, hi = cur["lo"], cur["hi"]; ev = cur["events"]
        if c[t] > hi + A or (c[t] > hi + 0.5 * A and c[t - 1] > hi + 0.5 * a[t - 2]):
            ev.append((d[t], "SOS")); cur["exit"] = d[t]; cur["exit_dir"] = "UP"; TRs.append(cur); st = 0; cur = None; continue
        if c[t] < lo - A or (c[t] < lo - 0.5 * A and c[t - 1] < lo - 0.5 * a[t - 2]):
            ev.append((d[t], "SOW")); cur["exit"] = d[t]; cur["exit_dir"] = "DOWN"; TRs.append(cur); st = 0; cur = None; continue
        lo5, hi5 = l[t - 4:t + 1].min(), h[t - 4:t + 1].max()          # a fresh impulse inside the range starts a new one
        imp_up = c[t] - lo5 >= IMP * A and h[t] >= h[t - 40:t].max()
        imp_dn = hi5 - c[t] >= IMP * A and l[t] <= l[t - 40:t].min()
        if imp_up or imp_dn:
            xd = "UP" if c[t] > hi else "DOWN" if c[t] < lo else "NEW"
            if xd != "NEW":
                ev.append((d[t], "SOS" if xd == "UP" else "SOW"))
            cur["exit"] = d[t]; cur["exit_dir"] = xd; TRs.append(cur)
            cur = {"dir": "UP" if imp_up else "DOWN", "anchor": d[t], "ext": h[t] if imp_up else l[t], "ext_d": d[t], "events": []}
            st = 1; rx = None; continue
        if t - cur["start_i"] <= PHB:                  # phase B: the AR side may still be tested beyond (ST / UT in phase B)
            if cur["dir"] == "UP" and l[t] < lo:
                cur["lo"] = lo = round(l[t], 3); ev.append((d[t], "ST(B)")); continue
            if cur["dir"] == "DOWN" and h[t] > hi:
                cur["hi"] = hi = round(h[t], 3); ev.append((d[t], "UT(B)")); continue
        if t - cur["start_i"] > MAXAGE:
            cur["exit"] = d[t]; cur["exit_dir"] = "TIMEOUT"; TRs.append(cur); st = 0; cur = None; continue
        if l[t] < lo - 0.1 * A and pend_dn is None:
            pend_dn = t
        if pend_dn is not None:
            if c[t] >= lo:
                ev.append((d[t], "SPRING")); pend_dn = None
            elif t - pend_dn >= 3:
                pend_dn = None
        if h[t] > hi + 0.1 * A and pend_up is None:
            pend_up = t
        if pend_up is not None:
            if c[t] <= hi:
                ev.append((d[t], "UT")); pend_up = None
            elif t - pend_up >= 3:
                pend_up = None
        if lo - 0.1 * A <= l[t] <= lo + TOL * A and c[t] > lo and pend_dn is None:
            ev.append((d[t], "ST_lo"))
        if hi - TOL * A <= h[t] <= hi + 0.1 * A and c[t] < hi and pend_up is None:
            ev.append((d[t], "ST_hi"))
        k = t - CONF                                 # swing confirmed CONF bars later (causal stamp at t)
        if k - CONF >= cur["start_i"]:
            if l[k] == l[k - CONF:t + 1].min():
                if swl and l[k] > swl[-1] and l[k] < (lo + hi) / 2:
                    ev.append((d[t], f"LPS({d[k][5:]})"))
                swl.append(l[k])
            if h[k] == h[k - CONF:t + 1].max():
                if swh and h[k] < swh[-1] and h[k] > (lo + hi) / 2:
                    ev.append((d[t], f"LPSY({d[k][5:]})"))
                swh.append(h[k])
    if cur and st == 2:
        cur["exit"] = None; cur["exit_dir"] = "OPEN"; TRs.append(cur)
    for r in TRs:
        r["context"] = "ზრდის შემდეგ (RA ან D)" if r["dir"] == "UP" else "ვარდნის შემდეგ (A ან RD)"
        r["hindsight"] = {("UP", "UP"): "RA", ("UP", "DOWN"): "D", ("DOWN", "UP"): "A", ("DOWN", "DOWN"): "RD"}.get((r["dir"], r["exit_dir"]), "— (" + r["exit_dir"].lower() + ")")
    return TRs, a
