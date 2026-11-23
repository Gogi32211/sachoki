"""🤝 Convergence of independent signal systems (2026-11-10, user: "rodesac gansxvavebuli logikebi ert azramde midian, ertmanetisgan
damoukideblad" → "yvela signalma unda miiRos amaSi monawileoba").

Every Superchart signal row is a candidate voter. Its chips are atoms (row:token). Each atom has a SIDE, set by where it fires
relative to the shared state: bottom = ≥ 1.5× its base rate in the oversold-and-drawn-down zone (RSI decile ≤ 2 and 40-bar
drawdown decile ≤ 2); top = ≥ 1.5× in the extended zone (RSI ≥ 7 and drawdown ≥ 7). Rows that still co-fire after the state is
removed (lift within RSI × drawdown strata ≥ 1.8, average linkage) are ONE voter: same logic, different names.

On a bar: K = voters with a fired side atom; EXP = Σ voter rate in the bar's RSI × drawdown stratum; SUR = K − EXP (agreement beyond
what the state alone predicts). Description, outcome-free; the map (convergence_map.json) is built by
research_out/convergence_v1/build_map.py from bar_signals of a ticker sample. Causal: RSI, drawdown and every atom use bars ≤ t.
2026-11-23: the SWING voter (swing_type) was removed — it is stamped on the PIVOT bar, i.e. 3 bars before it is known (Superchart
audit, user: only what is known at the bar's close). Swing chips still vote through 523 (wy523 carries them on pivot + 3); map rebuilt.
"""
import json, os
import numpy as np

H = os.path.dirname(os.path.abspath(__file__))
MAP_PATH = os.path.join(H, "convergence_map.json")
ROWF = {
    "TZ": ["tz"], "L": ["l", "l_sig"], "G": ["g"], "B": ["b"], "F": ["f"], "COMBO": ["combo"], "VABS": ["vabs"], "WICK": ["wick"],
    "W2": ["wk2"], "ULTRA": ["ultra"], "SETUP": ["setup"], "CTX": ["context"], "WYCK": ["wyck"], "523": ["wy523"], "⭐": ["fav"],
    "EDGE": ["edges", "fly"], "TR": ["tr_ev"], "UDN": ["u_sig", "dn_sig"], "LINE5": ["bar_line5"],
    "GAP": ["bar_gap_range"], "BODY": ["bar_body_wick"], "SFX": ["tz_wlnbb_full_suffix"], "ANAT": ["anat_v"], "RTB": ["rtb_phase"],
    "VBZ": ["vbz_state"], "FURIE": ["fu_x4"], "VOL": ["vol_bucket"], "GOG": ["gog_tier"]}
DR_ABS = {"ABS", "LOAD", "SQ", "BEST★", "CLM", "SC"}


def acts(B):
    """🎬 turn acts per bar — same rules as SuperchartPanel withDrama (commit ec6befa)."""
    n = len(B); out = [set() for _ in range(n)]
    if n < 45:
        return out
    v = np.array([float(b.get("volume") or 0) for b in B]); lo = np.array([float(b.get("low") or np.nan) for b in B])
    hi = np.array([float(b.get("high") or np.nan) for b in B])
    lastExh, spr = -99, None
    for t in range(41, n):
        vs = v[t - 20:t].mean(); rv = v[t] / vs if vs > 0 else 0
        hh = np.nanmax(hi[t - 40:t + 1]); m20 = np.nanmin(lo[t - 20:t]); m10 = np.nanmin(lo[t - 10:t])
        c = float(B[t].get("close") or np.nan); l, h = lo[t], hi[t]
        slide = hh / l - 1 >= 0.10 if l > 0 else False
        isS = slide and l < m10 and c > m10 and h > l and (c - l) / (h - l) >= 0.5
        if spr and t - spr[0] <= 5:
            if l < spr[1]:
                if not isS:
                    out[t].add("✗")
                spr = None
            elif rv >= 1.8 and not spr[2]:
                out[t].add("4"); spr = (spr[0], spr[1], True)
        else:
            spr = None
        prev = lastExh
        if slide and l <= m20 * 1.03 and (set(B[t].get("vabs") or []) & DR_ABS or rv >= 1.8):
            out[t].add("2"); lastExh = t
        if isS:
            out[t].add("3★" if prev >= t - 5 else "3"); spr = (t, l, False)
    return out


def atoms_of(b, act=()):
    a = set()
    for row, fs in ROWF.items():
        for f in fs:
            v = b.get(f)
            if v in (None, "", [], {}, False, 0):
                continue
            for t in (v if isinstance(v, list) else [v]):
                if isinstance(t, (str, int)) and str(t) not in ("", "0", "None"):
                    a.add(f"{row}:{t}")
    if b.get("anat_rs") is True:
        a.add("RS:on")
    tp = b.get("turn_pct")
    if tp is not None and tp >= 70:
        a.add("🔄:≥70")
    if b.get("ev_n") is not None:
        a.add(f"⚖️:{min(int(b['ev_n']), 6)}")
    if b.get("ls_pct") is not None:
        a.add(f"LS:q{min(int(b['ls_pct']) // 20, 4)}")
    for x in act:
        a.add(f"🎬:{x[0] if x.startswith('3') else x}")
    sc = b.get("seq_ctx") or {}
    if sc.get("dir") in ("up", "down"):
        a.add("SEQ:⤴" if sc["dir"] == "up" else "SEQ:⤵")
    se = b.get("seq_ens") or {}
    if se.get("dir") in ("up", "down"):
        a.add("ENS:⤴" if se["dir"] == "up" else "ENS:⤵")
    cf = b.get("conf") if b.get("conf") is not None else b.get("conf_ext")
    if cf is not None and np.isfinite(cf):
        a.add(f"CONF:q{int(min(max((cf + 30) // 12, 0), 4))}")
    return a


def state(B):
    """(rsi, 40-bar drawdown) per bar, causal."""
    hi = np.array([float(b.get("high") or np.nan) for b in B]); c = np.array([float(b.get("close") or np.nan) for b in B])
    dd = np.full(len(B), np.nan)
    for t in range(19, len(B)):
        dd[t] = c[t] / np.nanmax(hi[max(0, t - 39):t + 1]) - 1
    rsi = np.array([float(b["rsi"]) if b.get("rsi") is not None else np.nan for b in B])
    return rsi, dd


_MAP = {}


def _load():
    m = os.path.getmtime(MAP_PATH)
    if _MAP.get("m") != m:                       # reload when the map file changes (no process-lifetime cache)
        _MAP.clear(); _MAP.update(json.load(open(MAP_PATH))); _MAP["m"] = m
    return _MAP


def attach_bars(result, ticker=None):
    if not os.path.exists(MAP_PATH) or len(result) < 45:
        return
    M = _load()
    A = acts(result); rsi, dd = state(result)
    rq = np.digitize(rsi, M["rsi_cuts"]); dq = np.digitize(dd, M["dd_cuts"])
    for t, b in enumerate(result):
        if not (np.isfinite(rsi[t]) and np.isfinite(dd[t])):
            continue
        at = atoms_of(b, A[t]); s = int(rq[t]) * 10 + int(dq[t])
        for side, key in (("bottom", "cv_up"), ("top", "cv_dn")):
            S = M[side]; on = [v["name"] for v in S["voters"] if at & set(v["atoms"])]
            exp = float(sum(v["rate"][s] for v in S["voters"]))
            if on:
                sur = len(on) - exp; pc = S.get("sur_pct", {})
                tier = 2 if sur >= pc.get("p95", 9) else 1 if sur >= pc.get("p80", 9) else 0
                b[key] = {"k": len(on), "of": len(S["voters"]), "exp": round(exp, 1), "sur": round(sur, 1), "tier": tier, "v": on,
                          "rows": {v["name"]: v["rows"] for v in S["voters"] if v["name"] in on}}
