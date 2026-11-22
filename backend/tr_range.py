"""🏛 TR — symmetric Wyckoff trading range (2026-11-08, user: "rame universaluri gvinda wyckofffivit" → prototype on RGTI / AXTI /
AMD / CAR / MXL in research_out/tr_proto_v1 → "ki, a gaakete"). Display layer. TR_SPRING_V1 (ef97f9f9062cc975) 0/3 NULL: SPRING ≈ Zone-Retest (+0.2, medians −1.7), ↑-vs-↓
context only 2013+ (era), SOS −0.30 / −0.18, SOW +0.32 / +0.14 — the fade-strength law. Every field is the state KNOWN at that
bar (causal): a range appears on the bar its AR is confirmed, its name (RA / D / A / RD) only on the exit bar.

IMPULSE TR  anchor = move ≥ 3 ATR within ≤ 5 bars that makes a new 40-bar extreme: UP (BC / launch) or DOWN (SC); AR = the first
            reaction ≥ 1.5 ATR that holds 3 bars → box [AR low, BC high] / [SC low, AR high], 1.5-7 ATR and ≤ 80 % wide.
            Phase B (15 bars after the AR): a new low (UP) / high (DOWN) widens the AR side (ST(B) / UT(B)); the anchor side is fixed.
DRIFT TR    no climax: idle and the last 30 bars fit in 2-5 ATR → box = their low..high; context from where price came from.
TOUCH EDGE  ≥ 3 swing highs (lows) within ±0.5 ATR inside the box → CEIL×n / FLOOR×n, used for exits / UT / Spring.
events      SPRING · UT · ST(B) · UT(B) · LPS · LPSY · ATTACK↑/↓ (thrust that closes inside) · SOS / SOW (exit, with the name) ·
            CEIL×n / FLOOR×n · BC / SC (anchor) · AR (box confirmed)
fields      tr_dir (UP after rise · DOWN after fall · FLAT), tr_kind (IMPULSE / DRIFT), tr_lo, tr_hi, tr_ceil, tr_floor, tr_pos
            (L / M / U third of lo..hi), tr_age (bars since the box was confirmed), tr_id, tr_ev (events on this bar), tr_wait
            (anchor seen, AR not yet: 'BC' / 'SC'), tr_phase (Wyckoff A-E) and tr_type (A / RA / D / RD + schematic '#1' trap /
            '#2' no trap; '?' while live, confirmed on the exit bar) — see _phases() below; tr_final = HINDSIGHT label (_final, forward)."""
from __future__ import annotations

import numpy as np

IMP, AR_MIN, CONF, TOL, MAXAGE, PHB = 3.0, 1.5, 3, 0.5, 250, 15
DRIFT_N, DRIFT_LO, DRIFT_HI = 30, 2.0, 5.0
NAMES = {("UP", "UP"): "RA", ("UP", "DOWN"): "D", ("DOWN", "UP"): "A", ("DOWN", "DOWN"): "RD", ("FLAT", "UP"): "BASE↑", ("FLAT", "DOWN"): "BASE↓"}


def _atr(h, l, c, n=14):
    pc = np.r_[c[0], c[:-1]]; tr = np.maximum.reduce([h - l, np.abs(h - pc), np.abs(l - pc)])
    out = np.empty_like(tr); out[0] = tr[0]
    for i in range(1, len(tr)):
        out[i] = out[i - 1] + (tr[i] - out[i - 1]) / n if np.isfinite(tr[i]) else out[i - 1]
    return out


def compute(h, l, c) -> list[dict | None]:
    h, l, c = (np.asarray(x, float) for x in (h, l, c))
    n = len(c); out: list[dict | None] = [None] * n
    if n < DRIFT_N + 45:
        return out
    a = _atr(h, l, c); bar_ev = [[] for _ in range(n)]
    st = 0; cur = None; rx = None; last_exit = -1; tid = 0

    def emit(t, e):
        bar_ev[t].append(e)

    def impulse(t):
        A = a[t - 1]; lo5, hi5 = l[t - 4:t + 1].min(), h[t - 4:t + 1].max()
        if c[t] - lo5 >= IMP * A and h[t] >= h[t - 40:t].max():
            return "UP"
        if hi5 - c[t] >= IMP * A and l[t] <= l[t - 40:t].min():
            return "DOWN"
        return None

    def open_box(t, kind, dr, lo, hi):
        nonlocal st, cur, tid
        tid += 1
        base = cur if (cur and kind == "IMPULSE") else {}
        cur = {**base, "kind": kind, "dir": dr, "lo": lo, "hi": hi, "start": t, "ceil": None, "floor": None, "swl": [], "swh": [],
               "pend_dn": None, "pend_up": None, "id": tid}
        st = 2

    def close(t, xd):
        nonlocal st, cur, last_exit
        if xd in ("UP", "DOWN"):
            emit(t, ("SOS" if xd == "UP" else "SOW") + "→" + NAMES.get((cur["dir"], xd), "?"))
        st = 0; cur = None; last_exit = t

    for t in range(DRIFT_N + 40, n):
        if not np.isfinite(c[t]) or not np.isfinite(a[t - 1]) or a[t - 1] <= 0:
            continue
        A = a[t - 1]
        try:
            if st == 0:
                imp = impulse(t)
                if imp:
                    cur = {"dir": imp, "ext": h[t] if imp == "UP" else l[t]}; st = 1; rx = None; emit(t, "BC" if imp == "UP" else "SC"); continue
                s = t - DRIFT_N + 1; H_, L_ = h[s:t + 1].max(), l[s:t + 1].min()
                if DRIFT_LO <= (H_ - L_) / A <= DRIFT_HI and s > last_exit:
                    p = c[s - 30]; open_box(t, "DRIFT", "DOWN" if p > H_ else "UP" if p < L_ else "FLAT", L_, H_)
                continue
            if st == 1:
                up = cur["dir"] == "UP"
                if (up and h[t] > cur["ext"]) or (not up and l[t] < cur["ext"]):
                    cur["ext"] = h[t] if up else l[t]; rx = None; continue
                r = l[t] if up else h[t]
                if rx is None or (up and r < rx[0]) or (not up and r > rx[0]):
                    rx = (r, t)
                if abs(cur["ext"] - rx[0]) >= AR_MIN * A and t - rx[1] >= CONF:
                    lo, hi = (rx[0], cur["ext"]) if up else (cur["ext"], rx[0])
                    if not (1.5 <= (hi - lo) / A <= 7 and hi / lo - 1 <= 0.8):
                        st = 0; cur = None; continue
                    open_box(t, "IMPULSE", cur["dir"], lo, hi); emit(t, "AR")
                continue
            lo, hi = cur["lo"], cur["hi"]; ceil = cur["ceil"] or hi; floor = cur["floor"] or lo
            if c[t] > ceil + A or (c[t] > ceil + 0.5 * A and c[t - 1] > ceil + 0.5 * a[t - 2]):
                close(t, "UP"); continue
            if c[t] < floor - A or (c[t] < floor - 0.5 * A and c[t - 1] < floor - 0.5 * a[t - 2]):
                close(t, "DOWN"); continue
            imp = impulse(t)
            if imp and ceil >= c[t] >= floor and (hi - lo) / A <= 8:
                emit(t, "ATTACK↑" if imp == "UP" else "ATTACK↓"); imp = None
            if imp:
                xd = "UP" if c[t] > ceil else "DOWN" if c[t] < floor else "NEW"
                close(t, xd)
                cur = {"dir": imp, "ext": h[t] if imp == "UP" else l[t]}; st = 1; rx = None; emit(t, "BC" if imp == "UP" else "SC"); continue
            if cur["kind"] == "IMPULSE" and t - cur["start"] <= PHB:
                if cur["dir"] == "UP" and l[t] < lo:
                    cur["lo"] = l[t]; emit(t, "ST(B)"); continue
                if cur["dir"] == "DOWN" and h[t] > hi:
                    cur["hi"] = h[t]; emit(t, "UT(B)"); continue
            if t - cur["start"] > MAXAGE:
                close(t, "TIMEOUT"); continue
            if l[t] < floor - 0.1 * A and cur["pend_dn"] is None:
                cur["pend_dn"] = t
            if cur["pend_dn"] is not None:
                if c[t] >= floor:
                    emit(t, "SPRING"); cur["pend_dn"] = None
                elif t - cur["pend_dn"] >= 3:
                    cur["pend_dn"] = None
            if h[t] > ceil + 0.1 * A and cur["pend_up"] is None:
                cur["pend_up"] = t
            if cur["pend_up"] is not None:
                if c[t] <= ceil:
                    emit(t, "UT"); cur["pend_up"] = None
                elif t - cur["pend_up"] >= 3:
                    cur["pend_up"] = None
            k = t - CONF
            if k - CONF >= cur["start"] - (DRIFT_N if cur["kind"] == "DRIFT" else 0):
                mid = (cur["lo"] + cur["hi"]) / 2
                if l[k] == np.nanmin(l[k - CONF:t + 1]):
                    if cur["swl"] and l[k] > cur["swl"][-1] and l[k] < mid:
                        emit(t, "LPS")
                    cur["swl"].append(l[k]); cl = [p for p in cur["swl"] if abs(p - l[k]) <= 0.5 * A]
                    if len(cl) >= 3 and min(cl) > cur["lo"] and (cur["floor"] is None or min(cl) > cur["floor"]):
                        cur["floor"] = min(cl); emit(t, f"FLOOR×{len(cl)}")
                if h[k] == np.nanmax(h[k - CONF:t + 1]):
                    if cur["swh"] and h[k] < cur["swh"][-1] and h[k] > mid:
                        emit(t, "LPSY")
                    cur["swh"].append(h[k]); cl = [p for p in cur["swh"] if abs(p - h[k]) <= 0.5 * A]
                    if len(cl) >= 3 and max(cl) < cur["hi"] and (cur["ceil"] is None or max(cl) < cur["ceil"]):
                        cur["ceil"] = max(cl); emit(t, f"CEIL×{len(cl)}")
        finally:
            d: dict = {}
            if st == 2 and cur:
                lo, hi = cur["lo"], cur["hi"]; f = (c[t] - lo) / (hi - lo) if hi > lo else 0.5
                d = {"tr_id": cur["id"], "tr_dir": cur["dir"], "tr_kind": cur["kind"], "tr_lo": round(float(lo), 4), "tr_hi": round(float(hi), 4),
                     "tr_ceil": round(float(cur["ceil"]), 4) if cur["ceil"] else None, "tr_floor": round(float(cur["floor"]), 4) if cur["floor"] else None,
                     "tr_pos": "L" if f <= 1 / 3 else "U" if f >= 2 / 3 else "M", "tr_age": int(t - cur["start"])}
            elif st == 1 and cur:
                d = {"tr_wait": "BC" if cur["dir"] == "UP" else "SC"}
            if bar_ev[t]:
                d["tr_ev"] = list(dict.fromkeys(bar_ev[t]))
            out[t] = d or None
    _phases(out, c)
    return out


# ── Wyckoff phase A-E + schematic type (2026-11-23, user "minda vicode romeli tipis Wyckoff akumulacia an distribuciaa") ─────
# Derived from the TR events above, no new detection, causal (each bar uses only its own and earlier bars):
#   A  anchor seen (BC / SC, waiting for AR) and the AR bar          B  inside the box, no phase-C test yet
#   C  the first test ≥ PHB bars after the AR: SPRING / UT (trap, schematic #1) or LPS / LPSY (no trap, #2); stays C until D
#   D  after C: price reaches the far third (U after a SPRING / LPS, L after a UT / LPSY) or the box exits (SOS / SOW bar)
#   E  bars after the exit while the close stays beyond the old box edge (≤ 40 bars, until a new anchor / box)
# tr_type while the box is live = the hypothesis from context + the C test (A? RA? D? RD?, '#1' trap / '#2' no trap), e.g. 'A#1?';
# on the exit bar and through E = the confirmed name NAMES[(dir, exit side)] + '#1' if the C test was the trap on the exit side
# (SPRING → SOS, UT → SOW), '#2' if it was the LPS / LPSY or there was no test, '✗' if the test pointed the other way.
def _phases(out: list, c) -> None:
    box = None; post = None
    for t, d in enumerate(out):
        ev = (d or {}).get("tr_ev") or []
        ex = next((e for e in ev if e.startswith("SOS→") or e.startswith("SOW→")), None)
        if d and (d.get("tr_wait") or "AR" in ev) and not ex:
            post = None
            if "AR" in ev and d.get("tr_id"):
                box = {"id": d["tr_id"], "dir": d["tr_dir"], "c": None, "d": False}
            d["tr_phase"] = "A"; continue
        if ex and box is not None:
            side = "UP" if ex.startswith("SOS") else "DOWN"; name = NAMES.get((box["dir"], side), "?")
            trap = "SPRING" if side == "UP" else "UT"; mine = ("SPRING", "LPS") if side == "UP" else ("UT", "LPSY")
            sch = "#1" if box["c"] == trap else "#2" if box["c"] in (None, *mine) else "✗"
            prev = out[t - 1] or {}
            post = {"type": name + sch, "side": side, "edge": prev.get("tr_hi") if side == "UP" else prev.get("tr_lo"), "t": t}
            d = d or {}; out[t] = d; d["tr_phase"] = "D"; d["tr_type"] = post["type"]; box = None; continue
        if d and d.get("tr_id"):
            if box is None or box["id"] != d["tr_id"]:
                box = {"id": d["tr_id"], "dir": d["tr_dir"], "c": None, "d": False}
            post = None
            if box["c"] is None and (d.get("tr_age") or 0) >= PHB:          # a test inside the first PHB bars is still phase B
                hit = next((e for e in ("SPRING", "UT", "LPS", "LPSY") if e in ev), None)
                if hit:
                    box["c"] = hit
            if box["c"] and not box["d"]:
                up_side = box["c"] in ("SPRING", "LPS")
                if (up_side and d.get("tr_pos") == "U") or (not up_side and d.get("tr_pos") == "L"):
                    box["d"] = True
            d["tr_phase"] = "D" if box["d"] else "C" if box["c"] else "B"
            if box["dir"] == "FLAT":
                d["tr_type"] = "BASE?"
            elif box["c"] is None:
                d["tr_type"] = "A/RD?" if box["dir"] == "DOWN" else "RA/D?"
            else:
                up_side = box["c"] in ("SPRING", "LPS"); nm = NAMES[(box["dir"], "UP" if up_side else "DOWN")]
                d["tr_type"] = nm + ("#1" if box["c"] in ("SPRING", "UT") else "#2") + "?"
            continue
        if post and t - post["t"] <= 40 and post["edge"] is not None and np.isfinite(c[t]) and \
                ((post["side"] == "UP" and c[t] > post["edge"]) or (post["side"] == "DOWN" and c[t] < post["edge"])):
            d = d or {}; out[t] = d; d["tr_phase"] = "E"; d["tr_type"] = post["type"]
        else:
            post = None
            if not (d and d.get("tr_id")):
                box = None
    _final(out)


# tr_final (2026-11-23, user "istoriashic minda rom chandes tableshi"): HINDSIGHT display label — on every bar of a range that
# later exited (anchor / A bars, the box, the exit bar and its E bars) the type it was finally confirmed as. NOT known on that bar
# (it looks ahead to the exit) → sources.BAR_FORBIDDEN forward label; never a study input. Ranges that never exited get none.
def _final(out: list) -> None:
    xit = lambda d: bool(d) and any(e.startswith(("SOS→", "SOW→")) for e in (d.get("tr_ev") or []))
    for t, d in enumerate(out):
        if t == 0 or not d or not d.get("tr_type") or not xit(d):
            continue
        fin = d["tr_type"]; d["tr_final"] = fin
        rid = (out[t - 1] or {}).get("tr_id"); j = t - 1
        while rid is not None and j >= 0 and out[j] and out[j].get("tr_id") == rid and not xit(out[j]):
            out[j]["tr_final"] = fin; j -= 1
        while j >= 0 and out[j] and out[j].get("tr_wait") and not xit(out[j]):   # an exit bar that is also the next anchor keeps its own
            out[j]["tr_final"] = fin; j -= 1
        k = t + 1
        while k < len(out) and out[k] and out[k].get("tr_phase") == "E" and out[k].get("tr_type") == fin:
            out[k]["tr_final"] = fin; k += 1


def attach_bars(result: list, ticker: str | None = None) -> None:
    g = lambda k: [float(b.get(k) or np.nan) for b in result]
    for b, d in zip(result, compute(g("high"), g("low"), g("close"))):
        if d:
            b.update(d)
