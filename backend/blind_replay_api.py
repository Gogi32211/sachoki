"""🙈 Blind Replay — measure the user's own chart reading on hidden-future historical charts (user 2026-12-10).

Design (user-approved):
  • a random liquid-500 bar from 2004-01 … 2021-11 (data/blind_replay/pool.parquet, blind_replay_pool.py); stratum 50/50:
    any bar · a bar with a hist Edge fire;
  • view arm 50/50: A = clean chart (candles, volume, EMA 9/20/50/89/200) · B = the same + the Superchart's main rows (T/Z · P/D ·
    L · VABS/ULT · U/DN · GOG/combo · B/F · ▽△/Wyckoff · RITA · Edge, bullish and bearish; Edge fires also as arrows on the candles);
  • ticker, dates and price level hidden (prices rebased so the last close = 100, volume relative to its window median);
  • the FUTURE NEVER LEAVES THE SERVER before the decision is stored; a chart within ±60 bars of an earlier one on the same
    ticker is never shown again;
  • decision LONG / SHORT / SKIP + confidence 50-100 + reasons; outcome fixed in advance: entry = next open, exit = close of the
    20th session (h20); also h5 / h10, MFE / MAE over the 20 sessions and the lake's market-adjusted A_h20.
Files: data/blind_replay/state.json (shown + pending) · decisions.jsonl (one line per locked decision)."""
import json, os, secrets, threading, time
import numpy as np, pandas as pd, pyarrow.parquet as pq
from fastapi import APIRouter, HTTPException
from pydantic import BaseModel

HERE = os.path.dirname(os.path.abspath(__file__))
DIR = os.path.join(HERE, "..", "data", "blind_replay")
POOL, STATE, DEC, ZDEC = (os.path.join(DIR, f) for f in ("pool.parquet", "state.json", "decisions.jsonl", "zone_decisions.jsonl"))
ZPOOL = os.path.join(HERE, "..", "research_out", "fake_break_v1", "data", "exits_real.parquet")   # app ▭ box exits (FAKE_BREAK_V1)
ZFAKE = 5
VIEW, WARM, FWD, GAP = 150, 260, 20, 60
EMAS = (9, 20, 50, 89, 200)
REASONS = ["Signal sequence", "Volume behavior", "Seller exhaustion", "Support / Resistance", "Trend structure",
           "Volatility compression", "Failed breakdown", "Price reaction", "Other / Intuition"]
_LOCK = threading.Lock()
_C: dict = {}


def _marks_spec(names):
    """(atom, label, row) for arm B — the Superchart's main rows, bullish and bearish alike.
    rows: 0 T/Z · 1 P/D · 2 L (+FRI) · 3 VABS / ULT · 4 U/DN · 5 GOG / combo · 6 B/F · 7 ▽△ / Wyckoff · 8 RITA · 9 Edge"""
    L_LAB = {"PRE_PUMP": "PUMP", "CCI_READY": "CCI", "CCI_0_RETEST_OK": "CCI0", "FUCHSIA_RH": "FRH", "FUCHSIA_RL": "FRL",
             "BO_UP": "BO↑", "BO_DN": "BO↓", "BE_UP": "BE↑", "BE_DN": "BE↓", "BX_UP": "BX↑", "BX_DN": "BX↓"}
    VABS = {"sig_best": "BEST", "sig_strong": "STR", "sig_abs": "ABS", "sig_clm": "CLM", "sig_ns_vabs": "NS", "sig_nd_vabs": "ND",
            "sig_sc": "SC", "sig_bc": "BC"}
    COMBO_SKIP = {"combo_sig:CONSO", "combo_sig:UM"}                    # on a third / a tenth of all bars — noise in a row
    WYC = {"wyc_phase:SPRING": "SPRING", "wyc_phase:SOS": "SOS", "wyc_phase:UTAD": "UTAD", "wyc_phase:ACC_TR": "ACC", "wyc_phase:DIST_TR": "DIST"}
    TRI = {"T|▽△|v=rev": "rev", "T|▽△|v=shake": "shake", "T|▽△|HL💪🏆 <10%": "HL💪", "T|▽△|HL💪🏆 +10%+": "HL💪",
           "T|▽△|LL💪🏆 >−10%": "LL💪", "T|▽△|LL💪🏆 −10%-": "LL💪"}
    fam = (("Coil-Floor", "CF"), ("Washout", "WSH"), ("Zone-Retest", "ZRT"), ("ZRT", "ZRT"), ("QZ-Capit", "QZC"), ("RTB-Base", "RTB"),
           ("Parabola", "PAR"), ("Atomic", "ATM"), ("G3", "G3"), ("P55", "P55"), ("D+L1", "DL1"), ("Spring", "SPR"), ("L43", "L43"),
           ("Cluster", "CLU"), ("Confluence", "CNF"), ("DualReclaim", "DR"), ("RSI-Div", "DIV"), ("StopVol", "SVC"), ("H1-bottom", "H1B"),
           ("HighBase", "HB15"), ("Engulf", "ENG"), ("FailedBear", "FBT"), ("Z11-T11", "Z11"), ("T1-CapBounce", "CAP"))
    out = []
    for nm in names:
        tail = nm[5:]
        if nm[:5] in ("sig_t", "sig_z") and tail.rstrip("g").isdigit():
            out.append((nm, nm[4:].upper(), 0))
        elif nm[:5] in ("sig_p", "sig_d") and tail.isdigit():
            out.append((nm, nm[4:].upper(), 1))
        elif nm.startswith("l_sig:"):
            out.append((nm, L_LAB.get(nm[6:], nm[6:]), 2))
        elif nm in ("sig_fri34", "sig_fri43", "sig_fri64"):
            out.append((nm, "F" + nm[-2:], 2))
        elif nm in VABS:
            out.append((nm, VABS[nm], 3))
        elif nm.startswith("ult_sig:"):
            out.append((nm, nm[8:], 3))
        elif nm.startswith("U/DN:"):
            out.append((nm, nm[5:], 4))
        elif nm.startswith("GOG:") or (nm.startswith("combo_sig:") and nm not in COMBO_SKIP):
            out.append((nm, nm.split(":", 1)[1], 5))
        elif nm[:5] in ("sig_b", "sig_f") and tail.isdigit():
            out.append((nm, nm[4:].upper(), 6))
        elif nm in TRI:
            out.append((nm, TRI[nm], 7))
        elif nm in WYC:
            out.append((nm, WYC[nm], 7))
        elif nm.startswith("RITA:"):
            out.append((nm, nm[5:], 8))
        elif nm.startswith("EDGE:"):
            out.append((nm, "E·" + next((s for k, s in fam if k in nm), nm[5:9]), 9))
    return out


def _env():
    """lake handles, re-read when the lake is rebuilt (row indices change nightly)."""
    from analytics import paths
    from analytics.engine import Store
    st = Store.get()
    if _C.get("built") != st.built:
        pf = pq.ParquetFile(paths.BARS)
        sizes = [pf.metadata.row_group(i).num_rows for i in range(pf.metadata.num_row_groups)]
        tkc = pq.read_table(paths.BARS, columns=["ticker"]).column("ticker").to_pandas().astype("category")
        code = tkc.cat.codes.to_numpy(); n = len(code)
        starts = np.r_[0, np.flatnonzero(code[1:] != code[:-1]) + 1]; ends = np.r_[starts[1:], n]
        rng = {t: (int(s), int(e)) for t, s, e in zip(tkc.cat.categories[code[starts]], starts, ends)}
        spec = [(a, l, o) for a, l, o in _marks_spec(st.meta["names"]) if a in st.idx]
        _C.update(built=st.built, st=st, pf=pf, off=np.r_[0, np.cumsum(sizes)], rng=rng, spec=spec, rows={})
    return _C


def _pool():
    if "pool" not in _C:
        P = pd.read_parquet(POOL)
        _C["pool"] = P; _C["strata"] = {True: np.flatnonzero(P.fire.to_numpy()), False: np.arange(len(P))}
    return _C["pool"]


def _zpool():
    """▭ box exits 2004-01 … 2021-11 on liquid-500 days; k = sessions until the close is back inside the box (99 = not within 20)."""
    if "zpool" not in _C:
        Z = pd.read_parquet(ZPOOL, columns=["tk", "d", "up", "floor", "ceil", "blen", "k", "dist", "hpct"])
        _C["zpool"] = Z[(Z.d >= "2004-01-02") & (Z.d <= "2021-11-30")].reset_index(drop=True)
    return _C["zpool"]


def _fresh(S, tk, d):
    for t_, d_ in S["shown"]:
        if t_ == tk and abs((pd.Timestamp(d_) - pd.Timestamp(d)).days) <= GAP * 1.5:
            return False
    return True


def _zpick(S):
    Z = _zpool(); rng = np.random.default_rng()
    for _ in range(200):
        i = int(rng.integers(len(Z))); row = Z.iloc[i]
        if _fresh(S, row.tk, row.d):
            return row
    raise HTTPException(500, "no fresh zone exit found")


def _read(env, a, b):
    """lake bars rows a … b−1."""
    off = env["off"]; g0 = int(np.searchsorted(off, a, side="right") - 1); g1 = int(np.searchsorted(off, b - 1, side="right") - 1)
    T = env["pf"].read_row_groups(list(range(g0, g1 + 1)), columns=["ticker", "d", "open", "high", "low", "close", "volume"]).to_pandas()
    return T.iloc[a - off[g0]: b - off[g0]].reset_index(drop=True)


def _locate(env, ticker, d):
    s, e = env["rng"][ticker]
    B = _read(env, s, e); k = np.flatnonzero(B.d.astype(str).to_numpy() == d)
    if len(k) != 1: raise HTTPException(500, f"bar not found in the lake: {ticker} {d}")
    return s, e, int(k[0]), B


def _load_state():
    if os.path.exists(STATE):
        return json.load(open(STATE))
    return {"shown": [], "pending": {}}


def _save_state(S):
    tmp = STATE + ".tmp"; json.dump(S, open(tmp, "w")); os.replace(tmp, STATE)


def _ema(x, span):
    return pd.Series(x).ewm(span=span, adjust=False).mean().to_numpy()


def _labels(env, s, t0, t1):
    """{bar offset from t0: [labels]} for lake rows s+t0 … s+t1 (inclusive)."""
    out: dict = {}
    for atom, lab, order in env["spec"]:
        r = env["st"].atom_rows(atom); a = np.searchsorted(r, s + t0); b = np.searchsorted(r, s + t1, side="right")
        for x in r[a:b]:
            out.setdefault(int(x - s - t0), []).append((order, lab))
    return {k: sorted(set(v)) for k, v in out.items()}                  # [(row, label)] — rows as in _marks_spec


def _pick(S):
    P = _pool(); rng = np.random.default_rng(); fire = bool(rng.random() < 0.5)
    idx = _C["strata"][fire]
    shown = {}
    for tk, d in S["shown"]:
        shown.setdefault(tk, []).append(d)
    for _ in range(200):
        i = int(idx[rng.integers(len(idx))]); tk, d = P.ticker.iat[i], P.d.iat[i]
        if tk in shown:
            ds = pd.to_datetime(pd.Series(shown[tk])); gap = (ds - pd.Timestamp(d)).abs().dt.days.min()
            if gap <= GAP * 1.5:                       # ±60 sessions ≈ ±90 calendar days
                continue
        return tk, d, fire
    raise HTTPException(500, "no fresh chart found")


def build_router():
    r = APIRouter()

    @r.get("/api/blind_replay/next")
    def nxt(mode: str = "general"):
        env = _env(); zone = mode == "zone"; zr = None
        with _LOCK:
            S = _load_state(); sid = secrets.token_hex(8); arm = "B" if secrets.randbits(1) else "A"
            if zone:
                zr = _zpick(S); tk, d = zr.tk, zr.d
                p = {"mode": "zone", "ticker": tk, "d": d, "arm": arm, "up": bool(zr.up), "floor": float(zr.floor), "ceil": float(zr.ceil),
                     "blen": int(zr.blen), "k": int(zr.k), "dist": float(zr.dist), "hpct": float(zr.hpct), "t_shown": time.time()}
            else:
                tk, d, stratum = _pick(S)
                p = {"mode": "general", "ticker": tk, "d": d, "stratum": "fire" if stratum else "random", "arm": arm, "t_shown": time.time()}
            S["shown"].append([tk, d]); S["pending"][sid] = p
            _save_state(S)
        s, e, k, B = _locate(env, tk, d)
        view = min(320, max(VIEW, int(zr.blen) + 30)) if zone else VIEW
        a = max(0, k - WARM - view + 1)
        W = B.iloc[a:k + 1].reset_index(drop=True)              # bars up to t only — the future is not read into the payload
        c = W.close.to_numpy(float); base = c[-1]
        em = {str(sp): (_ema(c, sp) / base * 100)[-view:].round(3).tolist() for sp in EMAS}
        V = W.iloc[-view:]; vmed = float(np.nanmedian(V.volume.to_numpy(float))) or 1.0
        bars = [{"i": int(j - len(V) + 1), "o": round(o / base * 100, 3), "h": round(h / base * 100, 3), "l": round(l / base * 100, 3),
                 "c": round(cc / base * 100, 3), "v": round(v / vmed, 3)}
                for j, (o, h, l, cc, v) in enumerate(zip(V.open, V.high, V.low, V.close, V.volume))]
        marks = []
        if arm == "B":
            lab = _labels(env, s, k - len(V) + 1, k)
            for j, v in sorted(lab.items()):
                rows: dict = {}
                for o_, l_ in v:
                    rows.setdefault(str(o_), []).append(l_)
                marks.append({"i": int(j - len(V) + 1), "rows": rows})
        out = {"id": sid, "arm": arm, "mode": "zone" if zone else "general", "bars": bars, "ema": em, "marks": marks, "reasons": REASONS, "horizon": FWD}
        if zone:                                                    # the box only — never k (the outcome)
            out["box"] = {"lo": round(zr.floor / base * 100, 3), "hi": round(zr.ceil / base * 100, 3), "from": int(max(-int(zr.blen), -(len(V) - 1))),
                          "dir": "up" if zr.up else "down", "fake_within": ZFAKE}
        return out

    class Decision(BaseModel):
        id: str
        decision: str
        confidence: int | None = None
        reasons: list[str] = []
        ms: int | None = None

    @r.post("/api/blind_replay/decide")
    def decide(x: Decision):
        if x.decision not in ("LONG", "SHORT", "SKIP", "REAL", "FAKE"):
            raise HTTPException(400, "decision must be LONG / SHORT / REAL / FAKE / SKIP")
        env = _env()
        with _LOCK:
            S = _load_state(); p = S["pending"].get(x.id)
            if p is None:
                raise HTTPException(409, "unknown or already decided chart")
            zone = p.get("mode") == "zone"
            if (zone and x.decision in ("LONG", "SHORT")) or (not zone and x.decision in ("REAL", "FAKE")):
                raise HTTPException(400, "decision does not fit this chart's mode")
            S["pending"].pop(x.id); _save_state(S)
        s, e, k, B = _locate(env, p["ticker"], p["d"])
        c0 = float(B.close.iat[k]); F = B.iloc[k + 1:k + 1 + FWD]
        ent = float(F.open.iat[0]); cl = F.close.to_numpy(float)
        h = {f"h{n}": round((cl[n - 1] / ent - 1) * 100, 3) for n in (5, 10, 20)}
        mfe = round((float(F.high.max()) / ent - 1) * 100, 3); mae = round((float(F.low.min()) / ent - 1) * 100, 3)
        a20 = float(env["st"].Akind["h20"][s + k]); a20 = round(a20, 3) if np.isfinite(a20) else None
        lab = _labels(env, s, k - 4, k)
        lab = {i: [l_ for _, l_ in v] for i, v in lab.items()}
        fire_t = any(l.startswith("E·") for l in lab.get(4, []))
        if zone:
            fake = p["k"] <= ZFAKE; sgn = 1.0 if p["up"] else -1.0
            correct = None if x.decision == "SKIP" else (fake if x.decision == "FAKE" else not fake)
            h_dir = {f"{k_}_dir": round(sgn * v_, 3) for k_, v_ in h.items()}
        else:
            correct = None if x.decision == "SKIP" else bool(h["h20"] > 0) if x.decision == "LONG" else bool(h["h20"] < 0)
            h_dir = {}
        rec = {"id": x.id, "mode": p.get("mode", "general"), "ts": time.strftime("%Y-%m-%dT%H:%M:%S"), "ticker": p["ticker"], "d": p["d"],
               "arm": p["arm"], "stratum": p.get("stratum"), **({k_: p[k_] for k_ in ("up", "floor", "ceil", "blen", "k", "dist", "hpct")} if zone else {}), **h_dir,
               "decision": x.decision, "confidence": x.confidence if x.decision != "SKIP" else None, "reasons": x.reasons,
               "ms": x.ms, "sec_on_screen": round(time.time() - p["t_shown"], 1), **h, "mfe": mfe, "mae": mae, "a20": a20,
               "correct": correct, "edge_fire_t": fire_t, "marks_t": lab.get(4, []), "marks_t4_t": {str(i - 4): v for i, v in lab.items()},
               "lake_built": env["built"]}
        with _LOCK:
            with open(ZDEC if zone else DEC, "a") as f:
                f.write(json.dumps(rec, ensure_ascii=False) + "\n")
        fut = [{"i": j + 1, "o": round(o / c0 * 100, 3), "h": round(hh / c0 * 100, 3), "l": round(l / c0 * 100, 3), "c": round(cc / c0 * 100, 3)}
               for j, (o, hh, l, cc) in enumerate(zip(F.open, F.high, F.low, F.close))]
        return {"ticker": p["ticker"], "date": p["d"], "stratum": p.get("stratum"), "arm": p["arm"], "mode": p.get("mode", "general"),
                "entry": round(ent / c0 * 100, 3), "future": fut, "outcome": {**h, **h_dir, "mfe": mfe, "mae": mae, "a20": a20},
                "correct": correct, "edge_fire_t": fire_t, "k": p.get("k"), "fake": (p["k"] <= ZFAKE) if zone else None}

    @r.get("/api/blind_replay/stats")
    def stats(mode: str = "general"):
        if mode == "zone":
            return _zstats()
        if not os.path.exists(DEC):
            return {"n": 0}
        D = pd.DataFrame([json.loads(l) for l in open(DEC) if l.strip()])
        out = {"n": int(len(D))}
        def block(X):
            L = X[X.decision == "LONG"]; Sh = X[X.decision == "SHORT"]
            base_up = float((X.h20 > 0).mean() * 100) if len(X) else None
            res = {"shown": int(len(X)), "long": int(len(L)), "short": int(len(Sh)), "skip": int((X.decision == "SKIP").sum()),
                   "coverage_%": round(float((X.decision != "SKIP").mean() * 100), 1) if len(X) else None,
                   "base_up_%": round(base_up, 1) if base_up is not None else None,
                   "long_win_%": round(float((L.h20 > 0).mean() * 100), 1) if len(L) else None,
                   "short_win_%": round(float((Sh.h20 < 0).mean() * 100), 1) if len(Sh) else None,
                   "long_h20": round(float(L.h20.mean()), 2) if len(L) else None, "all_h20": round(float(X.h20.mean()), 2) if len(X) else None,
                   "long_a20": round(float(L.a20.dropna().mean()), 2) if L.a20.notna().any() else None}
            if res["long_win_%"] is not None and base_up is not None:
                res["long_lift_pp"] = round(res["long_win_%"] - base_up, 1)
            if len(Sh) and base_up is not None:
                res["short_lift_pp"] = round(res["short_win_%"] - (100 - base_up), 1)
            return res
        out["all"] = block(D)
        out["by_arm"] = {a: block(D[D.arm == a]) for a in ("A", "B")}
        out["by_stratum"] = {s_: block(D[D.stratum == s_]) for s_ in ("random", "fire")}
        F = D[D.edge_fire_t]; out["signal_only"] = {"n": int(len(F)), "up_%": round(float((F.h20 > 0).mean() * 100), 1) if len(F) else None,
                                                     "h20": round(float(F.h20.mean()), 2) if len(F) else None}
        N = D[D.decision != "SKIP"].copy()
        if len(N):
            N["bucket"] = pd.cut(N.confidence.astype(float), [49, 59, 69, 79, 89, 100], labels=["50-59", "60-69", "70-79", "80-89", "90-100"])
            out["calibration"] = {str(b): {"n": int(len(g)), "win_%": round(float(g.correct.mean() * 100), 1)} for b, g in N.groupby("bucket", observed=True)}
            R = N.explode("reasons"); out["by_reason"] = {str(k): {"n": int(len(g)), "win_%": round(float(g.correct.mean() * 100), 1)} for k, g in R.groupby("reasons")}
        out["learning"] = {"first_300": block(D.iloc[:300]), "after_300": block(D.iloc[300:])} if len(D) > 300 else None
        return out

    return r


def _zstats():
    if not os.path.exists(ZDEC):
        return {"n": 0}
    D = pd.DataFrame([json.loads(l) for l in open(ZDEC) if l.strip()])
    D["fake"] = D.k <= ZFAKE

    def block(X):
        if not len(X):
            return None
        R = X[X.decision == "REAL"]; F_ = X[X.decision == "FAKE"]; N = X[X.decision != "SKIP"]
        base = float(X.fake.mean() * 100)
        pF = float((N.decision == "FAKE").mean()) if len(N) else 0.0
        null = (pF * N.fake.mean() + (1 - pF) * (1 - N.fake.mean())) * 100 if len(N) else None
        return {"shown": int(len(X)), "real": int(len(R)), "fake_calls": int(len(F_)), "skip": int((X.decision == "SKIP").sum()),
                "base_fake_%": round(base, 1),
                "real_held_%": round(float((~R.fake).mean() * 100), 1) if len(R) else None,
                "fake_right_%": round(float(F_.fake.mean() * 100), 1) if len(F_) else None,
                "accuracy_%": round(float(N.correct.mean() * 100), 1) if len(N) else None,
                "null_%": round(null, 1) if null is not None else None,
                "real_h20_dir": round(float(R.h20_dir.mean()), 2) if len(R) else None,
                "fake_h20_dir": round(float(F_.h20_dir.mean()), 2) if len(F_) else None}
    out = {"n": int(len(D)), "all": block(D), "by_arm": {a: block(D[D.arm == a]) for a in ("A", "B")},
           "by_dir": {"up": block(D[D.up]), "down": block(D[~D.up])}}
    N = D[D.decision != "SKIP"].copy()
    if len(N):
        N["bucket"] = pd.cut(N.confidence.astype(float), [49, 59, 69, 79, 89, 100], labels=["50-59", "60-69", "70-79", "80-89", "90-100"])
        out["calibration"] = {str(b): {"n": int(len(g)), "win_%": round(float(g.correct.mean() * 100), 1)} for b, g in N.groupby("bucket", observed=True)}
    return out
