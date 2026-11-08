"""🏛 TR prototype v2 (2026-11-08, user: "rame universaluri gvinda wyckofffivit" → RGTI/AXTI → "ki, a gaakete: AMD, CAR, MXL").
Symmetric Wyckoff trading range on any bar series. Causal: every event is stamped on the bar where it becomes knowable.

IMPULSE TR  anchor = move ≥ IMP ATR within ≤ 5 bars that makes a new 40-bar extreme: UP (BC / launch) or DOWN (SC).
            AR = the first reaction ≥ AR_MIN ATR from the running extreme that holds CONF bars → box [AR low, BC high] (UP) or
            [SC low, AR high] (DOWN), valid when 1.5-7 ATR and ≤ 80 % wide (a parabolic spike is not a range).
            phase B: for PHB bars after the AR is confirmed a new low (UP) / high (DOWN) widens the AR side (ST(B) / UT(B));
            the anchor side stays fixed.
DRIFT TR    (v2) no climax: when idle (and the window starts after the last exit), the last DRIFT_N bars fit in DRIFT_LO..DRIFT_HI ATR → box = their low..high. Context from
            where price came from: close DRIFT_N+30 bars earlier above the box → after fall, below → after rise, inside → flat.
TOUCH EDGE  (v2) ≥ 3 confirmed swing highs (lows) within ±0.5 ATR of each other, inside the box edge → that cluster is
            the real ceiling (floor): CEIL×n / FLOOR×n; exits and UT / Spring then use it instead of the one-off spike.
events      ST_lo / ST_hi (edge within TOL ATR, close inside) · SPRING (low < floor − 0.1 ATR, close back ≥ floor within ≤ 3 bars) ·
            UT (mirror) · LPS / LPSY (higher swing low in the lower half / lower swing high in the upper half)
attack      (v2) an impulse that closes INSIDE a range ≤ 8 ATR wide is an ATTACK↑/↓ (a test), the range lives on
exit        SOS: close > ceiling + 1 ATR or 2 closes > ceiling + 0.5 ATR · SOW mirror · a fresh impulse inside starts the next TR
            (exit UP / DOWN when it closes beyond the box, else NEW) · TIMEOUT after MAXAGE bars
name        context at the start: ↑ after rise (RA or D) · ↓ after fall (A or RD) · → flat; RA / D / A / RD only after the exit
            (hindsight, never a signal)."""
import numpy as np

IMP, AR_MIN, CONF, TOL, MAXAGE, PHB = 3.0, 1.5, 3, 0.5, 250, 15
DRIFT_N, DRIFT_LO, DRIFT_HI = 30, 2.0, 5.0


def atr(h, l, c, n=14):
    pc = np.r_[c[0], c[:-1]]; tr = np.maximum.reduce([h - l, np.abs(h - pc), np.abs(l - pc)])
    out = np.empty_like(tr); out[0] = tr[0]
    for i in range(1, len(tr)):
        out[i] = out[i - 1] + (tr[i] - out[i - 1]) / n
    return out


def run(df):
    h, l, c = (df[k].to_numpy(float) for k in ("high", "low", "close")); d = df.date.astype(str).str[:10].to_numpy()
    a = atr(h, l, c); n = len(c); TRs = []; st = 0; cur = None; rx = None; last_exit = -1

    def start_box(t, lo, hi, box_start):
        nonlocal st
        cur.update({"lo": round(lo, 3), "hi": round(hi, 3), "w_atr": round((hi - lo) / a[t - 1], 1), "start_i": t, "box_start": box_start,
                    "ceil": None, "floor": None, "swl": [], "swh": [], "pend_dn": None, "pend_up": None})
        st = 2

    def impulse(t):
        A = a[t - 1]; lo5, hi5 = l[t - 4:t + 1].min(), h[t - 4:t + 1].max()
        if c[t] - lo5 >= IMP * A and h[t] >= h[t - 40:t].max():
            return "UP"
        if hi5 - c[t] >= IMP * A and l[t] <= l[t - 40:t].min():
            return "DOWN"
        return None

    for t in range(DRIFT_N + 40, n):
        A = a[t - 1]
        if st == 0:
            imp = impulse(t)
            if imp:
                cur = {"kind": "IMPULSE", "dir": imp, "anchor": d[t], "ext": h[t] if imp == "UP" else l[t], "ext_d": d[t], "events": []}
                st = 1; rx = None; continue
            s = t - DRIFT_N + 1; H_, L_ = h[s:t + 1].max(), l[s:t + 1].min(); w = (H_ - L_) / A
            if DRIFT_LO <= w <= DRIFT_HI and s > last_exit:
                p = c[s - 30]; dr = "DOWN" if p > H_ else "UP" if p < L_ else "FLAT"
                cur = {"kind": "DRIFT", "dir": dr, "anchor": d[s], "ext": None, "ext_d": None, "ar": "—", "events": []}
                start_box(t, L_, H_, d[s])
            continue
        if st == 1:
            up = cur["dir"] == "UP"
            if (up and h[t] > cur["ext"]) or (not up and l[t] < cur["ext"]):
                cur["ext"] = h[t] if up else l[t]; cur["ext_d"] = d[t]; rx = None; continue
            r = l[t] if up else h[t]
            if rx is None or (up and r < rx[0]) or (not up and r > rx[0]):
                rx = (r, t)
            if abs(cur["ext"] - rx[0]) >= AR_MIN * A and t - rx[1] >= CONF:
                lo, hi = (rx[0], cur["ext"]) if up else (cur["ext"], rx[0])
                if not (1.5 <= (hi - lo) / A <= 7 and hi / lo - 1 <= 0.8):
                    st = 0; cur = None; continue
                cur["ar"] = d[rx[1]]; start_box(t, lo, hi, d[rx[1]])
            continue
        # ── st == 2: inside the range ──
        lo, hi, ev = cur["lo"], cur["hi"], cur["events"]
        ceil = cur["ceil"] or hi; floor = cur["floor"] or lo
        if c[t] > ceil + A or (c[t] > ceil + 0.5 * A and c[t - 1] > ceil + 0.5 * a[t - 2]):
            ev.append((d[t], "SOS")); cur.update(exit=d[t], exit_dir="UP"); TRs.append(cur); st = 0; cur = None; last_exit = t; continue
        if c[t] < floor - A or (c[t] < floor - 0.5 * A and c[t - 1] < floor - 0.5 * a[t - 2]):
            ev.append((d[t], "SOW")); cur.update(exit=d[t], exit_dir="DOWN"); TRs.append(cur); st = 0; cur = None; last_exit = t; continue
        imp = impulse(t)
        if imp and ceil >= c[t] >= floor and (cur["hi"] - cur["lo"]) / A <= 8:
            ev.append((d[t], "ATTACK↑" if imp == "UP" else "ATTACK↓")); imp = None    # a thrust that closes inside = a test, the range lives
        if imp:
            xd = "UP" if c[t] > ceil else "DOWN" if c[t] < floor else "NEW"
            if xd != "NEW":
                ev.append((d[t], "SOS" if xd == "UP" else "SOW"))
            cur.update(exit=d[t], exit_dir=xd); TRs.append(cur)
            cur = {"kind": "IMPULSE", "dir": imp, "anchor": d[t], "ext": h[t] if imp == "UP" else l[t], "ext_d": d[t], "events": []}
            st = 1; rx = None; continue
        if cur["kind"] == "IMPULSE" and t - cur["start_i"] <= PHB:
            if cur["dir"] == "UP" and l[t] < lo:
                cur["lo"] = round(l[t], 3); ev.append((d[t], "ST(B)")); continue
            if cur["dir"] == "DOWN" and h[t] > hi:
                cur["hi"] = round(h[t], 3); ev.append((d[t], "UT(B)")); continue
        if t - cur["start_i"] > MAXAGE:
            cur.update(exit=d[t], exit_dir="TIMEOUT"); TRs.append(cur); st = 0; cur = None; last_exit = t; continue
        if l[t] < floor - 0.1 * A and cur["pend_dn"] is None:
            cur["pend_dn"] = t
        if cur["pend_dn"] is not None:
            if c[t] >= floor:
                ev.append((d[t], "SPRING")); cur["pend_dn"] = None
            elif t - cur["pend_dn"] >= 3:
                cur["pend_dn"] = None
        if h[t] > ceil + 0.1 * A and cur["pend_up"] is None:
            cur["pend_up"] = t
        if cur["pend_up"] is not None:
            if c[t] <= ceil:
                ev.append((d[t], "UT")); cur["pend_up"] = None
            elif t - cur["pend_up"] >= 3:
                cur["pend_up"] = None
        if floor - 0.1 * A <= l[t] <= floor + TOL * A and c[t] > floor and cur["pend_dn"] is None:
            ev.append((d[t], "ST_lo"))
        if ceil - TOL * A <= h[t] <= ceil + 0.1 * A and c[t] < ceil and cur["pend_up"] is None:
            ev.append((d[t], "ST_hi"))
        k = t - CONF
        if k - CONF >= cur["start_i"] - (DRIFT_N if cur["kind"] == "DRIFT" else 0):
            mid = (cur["lo"] + cur["hi"]) / 2
            if l[k] == l[k - CONF:t + 1].min():
                if cur["swl"] and l[k] > cur["swl"][-1] and l[k] < mid:
                    ev.append((d[t], f"LPS({d[k][5:]})"))
                cur["swl"].append(l[k])
                cl = [p for p in cur["swl"] if abs(p - l[k]) <= 0.5 * A]
                if len(cl) >= 3 and min(cl) > cur["lo"] and (cur["floor"] is None or min(cl) > cur["floor"]):
                    cur["floor"] = round(min(cl), 3); ev.append((d[t], f"FLOOR×{len(cl)}"))
            if h[k] == h[k - CONF:t + 1].max():
                if cur["swh"] and h[k] < cur["swh"][-1] and h[k] > mid:
                    ev.append((d[t], f"LPSY({d[k][5:]})"))
                cur["swh"].append(h[k])
                cl = [p for p in cur["swh"] if abs(p - h[k]) <= 0.5 * A]
                if len(cl) >= 3 and max(cl) < cur["hi"] and (cur["ceil"] is None or max(cl) < cur["ceil"]):
                    cur["ceil"] = round(max(cl), 3); ev.append((d[t], f"CEIL×{len(cl)}"))
    if cur and st == 2:
        cur.update(exit=None, exit_dir="OPEN"); TRs.append(cur)
    names = {("UP", "UP"): "RA", ("UP", "DOWN"): "D", ("DOWN", "UP"): "A", ("DOWN", "DOWN"): "RD", ("FLAT", "UP"): "BASE→↑", ("FLAT", "DOWN"): "BASE→↓"}
    for r in TRs:
        r["context"] = {"UP": "ზრდის შემდეგ (RA ან D)", "DOWN": "ვარდნის შემდეგ (A ან RD)", "FLAT": "გვერდითი"}[r["dir"]]
        r["hindsight"] = names.get((r["dir"], r["exit_dir"]), "— (" + r["exit_dir"].lower() + ")")
    return TRs, a
