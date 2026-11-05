"""Readers for the belief layer (N5.1 / N5.3) and the date diff (📅): what the center believed on a date, and what changed."""
import os, json
import numpy as np, pandas as pd
from . import paths

_C = {}


def _load():
    p = os.path.join(paths.LAKE, "beliefs.parquet"); mt = os.path.getmtime(p)
    if _C.get("mt") != mt:
        _C["B"] = pd.read_parquet(p); _C["mt"] = mt
        _C["dates"] = np.sort(_C["B"].as_of.unique())
    return _C["B"], _C["dates"]


def snapshot_date(d):
    B, dates = _load(); i = np.searchsorted(dates, d, side="right") - 1
    return dates[max(i, 0)]


def table(as_of=None, family=None, q="", sort="p_next6_cal", limit=300):
    B, dates = _load(); a = snapshot_date(as_of) if as_of else dates[-1]
    t = B[B.as_of == a]
    if family:
        t = t[t.family == family]
    if q:
        t = t[t.signal.str.contains(q, case=False, regex=False)]
    t = t.sort_values(sort, ascending=False).head(int(limit)).copy()
    # history flag: marks without 2004-21 history and prod Edge codes exist only 2021-07 → today, the period most app features were
    # designed on — their level is in-sample (selection-inflated) until a forward period confirms it
    meta = json.load(open(os.path.join(paths.LAKE, "atoms", "atoms.json"))); cov = meta.get("coverage") or {}
    kind = dict(zip(meta["names"], meta["kind"]))
    t["hist20"] = [bool((cov.get(s_) or {}).get("hist")) or (s_.startswith("EDGE:")) for s_ in t.signal]
    t["stale"] = t.signal.str.startswith("EDGE:")        # the historical Edge book ends 2021-09 — use the EDGEP: prod code for today
    cols = ["signal", "family", "m", "v", "p_level", "p_next6", "p_next6_cal", "m_idio", "p_level_idio", "q", "cls", "days", "events",
            "p_win", "longrun", "longrun_idio", "hist20", "stale"]
    return {"as_of": a, "snapshots": [str(dates[0]), str(dates[-1])], "families": sorted(B[B.as_of == a].family.unique().tolist()),
            "rows": t[cols].round(4).to_dict("records")}


def history(signal):
    B, _ = _load(); t = B[B.signal == signal].sort_values("as_of")
    return {"signal": signal, "rows": t[["as_of", "m", "v", "p_level", "p_next6_cal", "m_idio", "q", "cls", "next6"]].round(4).replace({np.nan: None}).to_dict("records")}


def diff(a, b, top=25):
    """beliefs on date a vs date b: biggest moves of the calibrated next-6-months probability and of the level, with the reason."""
    B, _ = _load(); da, db = snapshot_date(a), snapshot_date(b)
    x = B[B.as_of == da].set_index("signal"); y = B[B.as_of == db].set_index("signal")
    j = x.join(y, lsuffix="_a", rsuffix="_b", how="inner")
    j["dp"] = j.p_next6_cal_b - j.p_next6_cal_a; j["dm"] = j.m_b - j.m_a; j["ddays"] = j.days_b - j.days_a
    j["d_idio"] = j.m_idio_b - j.m_idio_a
    def why(r):
        parts = [f"+{int(r.ddays)} ახალი დასრულებული fire-დღე"]
        if abs(r.dm) > 0.05:
            parts.append(f"დონე {r.m_a:+.2f} → {r.m_b:+.2f}")
        if abs(r.dm) > 0.1 and abs(r.d_idio) < 0.5 * abs(r.dm):
            parts.append("ცვლილების უმეტესობა ფაქტორიდან მოდის (idio თითქმის უცვლელია)")
        if r.cls_a != r.cls_b:
            parts.append(f"კლასი {r.cls_a} → {r.cls_b}")
        return " · ".join(parts)
    j = j.reindex(j.dp.abs().sort_values(ascending=False).index).head(int(top))
    rows = [{"signal": s, "family": r.family_a, "p_a": round(r.p_next6_cal_a, 3), "p_b": round(r.p_next6_cal_b, 3), "dp": round(r.dp, 3),
             "m_a": round(r.m_a, 3), "m_b": round(r.m_b, 3), "m_idio_a": round(r.m_idio_a, 3), "m_idio_b": round(r.m_idio_b, 3),
             "why": why(r)} for s, r in j.iterrows()]
    F = pd.read_parquet(os.path.join(paths.LAKE, "factors.parquet")); F = F[F.kind == "book60"]
    def fw(d):
        f = F[F.d <= d].tail(60)
        return {c: round(float(f[c].mean()), 3) for c in ("rs", "mom", "rev", "dd", "size")} if len(f) else {}
    up = int((x.join(y, lsuffix="_a", rsuffix="_b", how="inner").eval("p_next6_cal_b - p_next6_cal_a") > 0).sum())
    return {"a": da, "b": db, "signals": int(len(x.index.intersection(y.index))), "up": up, "rows": rows,
            "factors_a": fw(da), "factors_b": fw(db)}


def factors(kind="book60", window=60):
    F = pd.read_parquet(os.path.join(paths.LAKE, "factors.parquet")); F = F[F.kind == kind].sort_values("d")
    R = F[["rs", "mom", "rev", "dd", "size"]].rolling(window, min_periods=20).mean()
    out = pd.concat([F[["d"]], R], axis=1).iloc[::5]
    return {"kind": kind, "window": window, "rows": out.round(3).replace({np.nan: None}).to_dict("records"),
            "last": {c: round(float(R[c].iloc[-1]), 3) for c in R.columns},
            "pct": {c: round(float((R[c].dropna() <= R[c].iloc[-1]).mean() * 100), 1) for c in R.columns}}


def calibration():
    return json.load(open(os.path.join(paths.LAKE, "calibration.json")))
