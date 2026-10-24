"""brain/drift.py — BRAIN_DRIFT_V1: per-setup DECAY detector (replaces the logic of brain.learn.revalidate) — 2026-10-24.

revalidate() compared calendar 2025-26 against ALL history — the window being judged sits inside its own baseline, so
it cannot flag decay. Here each setup's fires AFTER its registry date (the day it was established) are compared with
its own pre-registration distribution, on the research Book exit against ATR-matched random-phase controls
(research_out/udn_confirm_v1/common.py approach), day-clustered.

The rules are written down BEFORE running, in research_out/brain_drift_v1/spec.json, sealed by
research_out/brain_drift_v1/seal.txt = sha256(spec.json)[:16]. This module FAILS CLOSED if the spec no longer matches
its seal (a changed rule must be a new, re-sealed version, not a silent edit). Thresholds are read from the spec.

Status (spec.status_rules_in_order):
  ⚫ no_fires      no display-code mapping, or < min_days reference fire-days
  ⚪ insufficient  pooled post-anchor sample < min_days distinct fire-days
  🔴 broken        >= 2 consecutive post-anchor calendar quarters, each >= min_days fire-days, each 95% CI upper < 0
  🟡 weakening     pooled post mean < ref_q25, or pooled post CI upper < 0, or latest eligible post quarter CI upper < 0
  🟢 healthy       otherwise
Metric: adj_H = Book exit truncated at H bars minus same date x price-band x ATR%-quintile control mean. H=20 sets the
status (it matures within a quarter); H=60 (= the research Book exactly) is reported where mature.

CLI (from backend/):  .venv/bin/python -m brain.drift      -> reports/brain_daily/drift.json (+ research_out/brain_drift_v1/RESULT.json)
"""
from __future__ import annotations

import datetime as dt
import hashlib
import json
import os
import sys

import numpy as np

from . import expectation as X

ROOT = X.ROOT
SPEC_DIR = os.path.join(ROOT, "research_out", "brain_drift_v1")
SPEC = os.path.join(SPEC_DIR, "spec.json")
SEAL = os.path.join(SPEC_DIR, "seal.txt")
OUT = os.path.join(ROOT, "reports", "brain_daily", "drift.json")
RESULT = os.path.join(SPEC_DIR, "RESULT.json")
FALLBACK_ANCHOR = "2026-07-20"
SEED = 20261024
H_STATUS, H_LONG = 20, 60
ICON = {"no_fires": "⚫", "insufficient": "⚪", "broken": "🔴", "weakening": "🟡", "healthy": "🟢"}


def load_spec() -> tuple[dict, str]:
    raw = open(SPEC, "rb").read()
    h = hashlib.sha256(raw).hexdigest()[:16]
    want = open(SEAL).read().strip()
    if h != want:
        raise RuntimeError(f"BRAIN_DRIFT spec does not match its seal ({h} != {want}) — refuse to run")
    return json.loads(raw), h


def quarter(d: str) -> str:
    return f"{d[:4]}Q{(int(d[5:7]) - 1) // 3 + 1}"


def next_quarter(q: str) -> str:
    y, n = int(q[:4]), int(q[5])
    return f"{y + 1}Q1" if n == 4 else f"{y}Q{n + 1}"


def ci_mean(rng, x, d, lvl=95, nb=2000):
    """common.ci_mean: day-clustered bootstrap of the fire-weighted mean."""
    x = np.asarray(x, float); m = np.isfinite(x); x, d = x[m], np.asarray(d)[m]
    if len(x) < 2:
        return [round(float(x.mean()), 3) if len(x) else None, None, None]
    days, ix = np.unique(d, return_inverse=True); s = np.bincount(ix, x); w = np.bincount(ix)
    I = rng.integers(0, len(days), (nb, len(days))); a = (100 - lvl) / 2
    return [round(float(x.mean()), 3), *[round(float(v), 3) for v in np.percentile(s[I].sum(1) / w[I].sum(1), [a, 100 - a])]]


def status_from(*, has_codes: bool, ref_days: int, ref_q25, post: dict, quarters: list, min_days: int = 10) -> tuple[str, str]:
    """Pure rule evaluation (spec.status_rules_in_order). post = {days, mean, hi}; quarters = [{q, days, mean, hi}] for
    post-anchor calendar quarters in time order. Returns (status, reason)."""
    if not has_codes or ref_days < min_days:
        return "no_fires", f"no mapping or reference fire-days {ref_days} < {min_days}"
    if (post.get("days") or 0) < min_days:
        return "insufficient", f"post-anchor fire-days {post.get('days') or 0} < {min_days}"
    elig = [q for q in quarters if (q.get("days") or 0) >= min_days and q.get("hi") is not None]
    by_q = {q["q"]: q for q in elig}
    for q in elig:
        nq = by_q.get(next_quarter(q["q"]))
        if nq is not None and q["hi"] < 0 and nq["hi"] < 0:
            return "broken", f"{q['q']} and {nq['q']} both have 95% CI upper < 0"
    why = []
    if ref_q25 is not None and post.get("mean") is not None and post["mean"] < ref_q25:
        why.append(f"post mean {post['mean']:+.2f} < validated q25 {ref_q25:+.2f}")
    if post.get("hi") is not None and post["hi"] < 0:
        why.append(f"post CI upper {post['hi']:+.2f} < 0")
    if elig and elig[-1]["hi"] < 0:
        why.append(f"latest quarter {elig[-1]['q']} CI upper {elig[-1]['hi']:+.2f} < 0")
    if why:
        return "weakening", "; ".join(why)
    return "healthy", f"post mean {post.get('mean'):+.2f} ≥ q25 {ref_q25:+.2f}" if ref_q25 is not None else "no rule tripped"


class Harness:
    """Liquid Book universe + ATR-matched control means at horizon H (common.Book, horizon generalised)."""

    def __init__(self, Bk: X.Bars, H: int, phase):
        from qlib_lab.combo_lab.search_v2 import russell_recon_days
        self.Bk, self.H = Bk, H
        n = Bk.n
        recon = np.isin(Bk.D, [str(x) for x in russell_recon_days(2021, 2027)])
        liq = (Bk.c >= 8) & (Bk.c * Bk.av >= 3e6) & np.isfinite(Bk.atrp)
        self.ok = liq & (Bk.D >= X.FIRST) & (np.arange(n) + H + 1 < Bk.ends_of) & ~recon
        ctrl = np.concatenate([np.arange(s + p, e, 40) for s, e, p in zip(Bk.starts, Bk.ends, phase)])
        ctrl = ctrl[self.ok[ctrl]]
        self.qs = np.quantile(Bk.atrp[ctrl], [0.2, 0.4, 0.6, 0.8])
        import pandas as pd
        C = pd.DataFrame({"d": Bk.D[ctrl], "b": Bk.band[ctrl], "q": self.aq(ctrl), "r": self.ret(ctrl)}).dropna()
        self.cm = C.groupby(["d", "b", "q"]).r.mean()
        self.n_ctrl = len(C)

    def aq(self, ix):
        return np.searchsorted(self.qs, self.Bk.atrp[ix])

    def ret(self, ix):
        B = self.Bk
        return X.book_ret(B.o, B.h, B.l, B.c, B.atrp, np.asarray(ix, np.int64), B.ends_of, self.H)

    def adj(self, ix):
        import pandas as pd
        ix = np.asarray(ix, np.int64); B = self.Bk
        cm = self.cm.reindex(pd.MultiIndex.from_arrays([B.D[ix], B.band[ix], self.aq(ix)])).to_numpy()
        return self.ret(ix) - cm, self.ret(ix)


def _block(rng, adj, d):
    m, lo, hi = ci_mean(rng, adj, d)
    fin = np.isfinite(adj)
    return {"n": int(fin.sum()), "days": int(len(np.unique(np.asarray(d)[fin]))), "mean": m, "lo": lo, "hi": hi}


def run(write: bool = True) -> dict:
    spec, seal = load_spec()
    MIN = int(spec["min_days"])
    rng = np.random.default_rng(SEED)
    Bk = X.Bars(); X.log("bars", Bk.n, "max", Bk.max_date)
    phase = np.random.default_rng(SEED).integers(40, size=len(Bk.starts))
    HS = {H: Harness(Bk, H, phase) for H in (H_STATUS, H_LONG)}
    X.log("controls", {H: h.n_ctrl for H, h in HS.items()})
    F, fsrc = X.fires(db_max=Bk.max_date); SC = X.setup_codes()
    rows, detail = [], {}
    for sid, meta in SC.items():
        anchor = str(meta.get("date") or "")[:10]
        try:
            dt.date.fromisoformat(anchor); asrc = "registry.date"
        except Exception:
            anchor, asrc = FALLBACK_ANCHOR, "fallback"
        tks, ds = X.fire_index(F, meta["codes"])
        ix = Bk.index_of(tks, ds); ix = np.unique(ix[ix >= 0])
        res = {"setup": sid, "title": meta.get("title"), "tier": meta.get("tier"), "codes": " ".join(meta["codes"]),
               "anchor": anchor, "anchor_src": asrc}
        per_h = {}
        for H, hz in HS.items():
            j = ix[hz.ok[ix]] if len(ix) else ix
            adj, raw = hz.adj(j) if len(j) else (np.array([]), np.array([]))
            d = Bk.D[j] if len(j) else np.array([], dtype="U10")
            pre, post = d < anchor, d >= anchor
            qa = np.array([quarter(x) for x in d], dtype="U6")
            ref = _block(rng, adj[pre], d[pre])
            qref = []
            for q in sorted(set(qa[pre])):
                mq = pre & (qa == q)
                nd = len(np.unique(d[mq & np.isfinite(adj)]))
                if nd >= MIN:
                    qref.append(float(np.nanmean(adj[mq])))
            if len(qref) >= 4:
                q25, q25src = round(float(np.percentile(qref, 25)), 3), f"p25 of {len(qref)} reference quarters"
            else:
                q25, q25src = ref["lo"], "reference pooled CI low (< 4 eligible quarters)"
            pb = _block(rng, adj[post], d[post])
            pb["raw_mean"] = round(float(np.nanmean(raw[post])), 3) if post.any() and np.isfinite(raw[post]).any() else None
            qs = []
            for q in sorted(set(qa[post])):
                mq = post & (qa == q)
                qs.append({"q": q, **_block(rng, adj[mq], d[mq])})
            per_h[H] = {"ref": ref, "ref_q25": q25, "ref_q25_src": q25src, "n_ref_quarters": len(qref), "post": pb, "quarters": qs}
        p20 = per_h[H_STATUS]
        st, why = status_from(has_codes=bool(meta["codes"]), ref_days=p20["ref"]["days"], ref_q25=p20["ref_q25"],
                              post=p20["post"], quarters=p20["quarters"], min_days=MIN)
        r, po, p60 = p20["ref"], p20["post"], per_h[H_LONG]
        res.update({"status": f"{ICON[st]} {st}", "status_code": st, "reason": why,
                    "ref_n": r["n"], "ref_days": r["days"], "ref_mean": r["mean"], "ref_lo": r["lo"], "ref_hi": r["hi"],
                    "ref_positive": bool(r["lo"] is not None and r["lo"] > 0),
                    "ref_q25": p20["ref_q25"], "ref_q25_src": p20["ref_q25_src"],
                    "post_n": po["n"], "post_days": po["days"], "post_mean": po["mean"], "post_lo": po["lo"], "post_hi": po["hi"],
                    "post_raw_mean": po.get("raw_mean"),
                    "post_quarters": " · ".join(f"{q['q']} {q['mean']:+.2f} [{q['lo']}, {q['hi']}] {q['days']}d"
                                                if q["mean"] is not None else f"{q['q']} n={q['n']}" for q in p20["quarters"]) or "—",
                    "h60_ref_mean": p60["ref"]["mean"], "h60_post_n": p60["post"]["n"], "h60_post_days": p60["post"]["days"],
                    "h60_post_mean": p60["post"]["mean"], "h60_post_lo": p60["post"]["lo"], "h60_post_hi": p60["post"]["hi"],
                    "seal": seal, "built": dt.date.today().isoformat(), "bars_max_date": Bk.max_date})
        rows.append(res); detail[sid] = {"meta": res, "H": {str(k): v for k, v in per_h.items()}}
        X.log(f"{sid:28s} {res['status']:16s} ref {r['mean']} ({r['days']}d)  post {po['mean']} [{po['lo']},{po['hi']}] {po['days']}d  {why}")
    order = {"broken": 0, "weakening": 1, "healthy": 2, "insufficient": 3, "no_fires": 4}
    rows.sort(key=lambda x: (order[x["status_code"]], x["setup"]))
    for i, r in enumerate(rows):
        r["id"] = f"dr{i + 1}"
    counts = {k: sum(1 for r in rows if r["status_code"] == k) for k in order}
    doc = {"study": spec["study"], "seal": seal, "built": dt.datetime.now().isoformat(timespec="seconds"),
           "bars_max_date": Bk.max_date, "fires_source": os.path.relpath(fsrc, ROOT), "fires_max_date": str(F.d.max()),
           "counts": counts, "setups": detail}
    if write:
        for path, obj in ((OUT, rows), (RESULT, doc)):
            os.makedirs(os.path.dirname(path), exist_ok=True)
            tmp = path + ".tmp"
            with open(tmp, "w") as f:
                json.dump(obj, f, indent=1, ensure_ascii=False, default=str)
            os.replace(tmp, path)
    return {"counts": counts, "rows": rows}


if __name__ == "__main__":
    os.chdir(os.path.join(ROOT, "backend")); sys.path.insert(0, os.path.join(ROOT, "backend"))
    out = run()
    print(json.dumps(out["counts"], ensure_ascii=False))
