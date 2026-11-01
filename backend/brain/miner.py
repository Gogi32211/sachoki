"""brain/miner.py — the SELF-DISCOVERY loop. The brain automatically searches for new signal
COMBINATIONS (a base edge ∧ a conditioner state), path-sims each honestly, and only promotes the
ones that survive a strict out-of-sample gate — then writes them into its own detectors so the
spine starts firing them. This is 'analyse the signals, find which combos actually work, update the
brain' done WITHOUT the multiple-testing trap that manufactures fake edges.

The gate (a combo must clear ALL of these to be promoted):
  • n ≥ MIN_N real trades AND ≥ MIN_DAYS distinct signal days
  • no single day carries > MAX_DAY_SHARE of the combo's summed return
  • lift: beats its OWN base edge's day-clustered mean (mean of per-day means) by ≥ MIN_LIFT
  • walk-forward: day-clustered mean > 0 in BOTH the train era (≤2023) AND the verify era (≥2024)
  • worst calendar year ≥ WORST_TOL (survives the bad year)
  • positive-year fraction ≥ POS_FRAC
  • DSR ≥ DSR_MIN, deflated against the WHOLE family of combos tried (honest about the search)
  • family PBO ≤ PBO_MAX — if the whole search looks overfit, promote NOTHING this run

Survivors → brain/mined_combos.json (edge_replay builds their masks) + registry (tier=watch, so the
spine sizes them at half until real trades prove them) + a lesson in the learning log. Everything is
isolated to brain/ files. Dry-run by default; apply=True commits.
"""
from __future__ import annotations
import json
import os
from datetime import date as _date

from . import registry

_DIR = os.path.dirname(os.path.abspath(__file__))
_MINED = os.path.join(_DIR, "mined_combos.json")

# gate thresholds
MIN_N = 40
MIN_DAYS = 30           # distinct signal days (MINED_COMBO_AUDIT_V1: 557 of 877 fires were one day)
MAX_DAY_SHARE = 0.25    # best single day's share of the combo's summed return
MIN_LIFT = 0.4          # combo day-clustered mean must beat the base's by ≥0.4pp
WORST_TOL = -0.5        # worst year tolerance (pp)
POS_FRAC = 0.6          # ≥60% of years positive
DSR_MIN = 0.5
PBO_MAX = 0.5
TRAIN_MAX_YEAR = 2023   # ≤2023 = train era, ≥2024 = verify era

# conditioner state columns on the edge_replay frame (must be boolean) + display suffix.
# Curated to the most MOTIVATED states (each is a validated concept from the memory), not every
# boolean — fewer, better hypotheses = less multiple-testing + a tractable weekly search.
CONDITIONERS = [
    ("rs_intact", "🏆RS"), ("ob_retest", "🧱OB"), ("key_level", "🔑KEY"),
    ("bos_up", "🏛️BOS"), ("dip_in_trend", "📉DIP"), ("spring", "SPRING"),
    ("wtevr", "EVR"), ("w2sc", "SC"), ("freshlow15", "FL15"), ("conf_anyfam", "CONF"),
    ("nonvb", "nonVB"), ("m15_zdom", "15mZ"),
]

# (base_col, cond_col) pairs already shipped as hand-built variants — skip to avoid duplicates
KNOWN_PAIRS = {
    ("E_qzcapit", "rs_intact"), ("E_g3abs", "rs_intact"), ("E_confluence", "rs_intact"),
    ("E_rtb_base", "rs_intact"), ("E_z11t11", "rs_intact"), ("E_washout", "rs_intact"),
    ("E_dl1", "rs_intact"), ("E_spring", "rs_intact"), ("E_engulfabs", "rs_intact"),
    ("E_l43triple", "rs_intact"),
    ("E_qzcapit", "ob_retest"), ("E_confluence", "ob_retest"), ("E_dl1", "ob_retest"),
    ("E_rtb_base", "ob_retest"), ("E_g3g3rl", "ob_retest"),
    ("E_spring", "key_level"), ("E_qzcapit", "key_level"), ("E_dl1", "key_level"),
    ("E_qzcapit", "tls_bar"), ("E_g3abs", "tls_bar"), ("E_qzcapit", "bos_up"),
}


def _base_edges() -> list:
    """Registry base signal-edges that map to a real edge_replay mask (the search's LHS).
    EXCLUDES already-mined combos (id 'M_*') — otherwise the miner would treat its own outputs as
    bases and stack a 2nd conditioner (M_M_*), exploding combinatorially onto ever-smaller samples
    (overfitting). Depth is capped at 1: base ∧ one conditioner."""
    import edge_replay as er
    cols = {c for _, c in er.SETUPS}
    return [(e["id"], e["col"]) for e in registry.live_edges()
            if e.get("action") == "signal" and e.get("col") in cols
            and not e["id"].startswith("M_")]


def _days(tr) -> dict:
    """Day-clustered view of one trade frame: a mass-fire day counts once, not once per ticker.
    {n_days, day_mean, train_mean, verify_mean, top_day, top_day_share} — means are means of
    per-day mean returns; top_day_share = best day's summed return ÷ the combo's summed return."""
    if tr is None or len(tr) == 0:
        return {"n_days": 0, "day_mean": None, "train_mean": None, "verify_mean": None,
                "top_day": None, "top_day_share": None}
    d = tr["date_in"].astype(str).str[:10]
    per_day = tr.groupby(d)["ret"].agg(["mean", "sum"])
    yr = per_day.index.str[:4].astype(int)
    tr_m, ve_m = per_day["mean"][yr <= TRAIN_MAX_YEAR], per_day["mean"][yr > TRAIN_MAX_YEAR]
    total = float(per_day["sum"].sum())
    top = per_day["sum"].idxmax()
    return {"n_days": int(len(per_day)), "day_mean": float(per_day["mean"].mean()),
            "train_mean": float(tr_m.mean()) if len(tr_m) else None,
            "verify_mean": float(ve_m.mean()) if len(ve_m) else None,
            "top_day": top,
            # summed return ≤ 0 → no positive edge to concentrate; treat as fully concentrated (reject)
            "top_day_share": float(per_day["sum"].max() / total) if total > 0 else 1.0}


def _gate_reasons(c: dict, base_day_mean: float | None) -> list:
    """Every gate the candidate fails, as short reasons (empty list = survivor)."""
    st, dy = c["stats"], c["days"]
    pos = (st.get("pos_years", 0) / st["total_years"]) if st.get("total_years") else 0
    r = []
    if st.get("n", 0) < MIN_N:
        r.append(f"n {st.get('n', 0)} < {MIN_N}")
    if dy["n_days"] < MIN_DAYS:
        r.append(f"{dy['n_days']} signal days < {MIN_DAYS}")
    if dy["top_day_share"] is not None and dy["top_day_share"] > MAX_DAY_SHARE:
        r.append(f"best day {dy['top_day']} = {dy['top_day_share']:.0%} of summed return > {MAX_DAY_SHARE:.0%}")
    lift = (dy["day_mean"] or 0) - (base_day_mean or 0)
    if lift < MIN_LIFT:
        r.append(f"day-clustered lift {lift:+.2f} < {MIN_LIFT}")
    tm, vm = dy["train_mean"], dy["verify_mean"]
    if tm is None or vm is None or tm <= 0 or vm <= 0:
        r.append(f"day-clustered train/verify {tm if tm is None else round(tm, 2)}/"
                 f"{vm if vm is None else round(vm, 2)} not both > 0")
    if st.get("worst_year") is None or st["worst_year"] < WORST_TOL:
        r.append(f"worst year {st.get('worst_year')} < {WORST_TOL}")
    if pos < POS_FRAC:
        r.append(f"positive years {pos:.0%} < {POS_FRAC:.0%}")
    if c["dsr"] < DSR_MIN:
        r.append(f"DSR {c['dsr']} < {DSR_MIN}")
    return r


def _monthly(tr) -> dict:
    """{ 'YYYY-MM': mean_ret } for one candidate's trade frame — for the family PBO matrix."""
    if tr is None or len(tr) == 0:
        return {}
    m = tr.copy()
    m["ym"] = m["date_in"].astype(str).str[:7]
    return m.groupby("ym")["ret"].mean().to_dict()


def mine(apply: bool = False, months: int = 64, dv_floor: float = 3_000_000,
         date: str | None = None, sample: int = None, only: list | None = None) -> dict:
    """Run the discovery search. Returns a summary; apply=True promotes survivors.
    sample: cap the number of (base,conditioner) candidates — for a fast smoke test only.
    only: restrict the search to these combo ids (M_<base>_<cond>) — a dry-run audit of named combos;
    DSR/PBO are then deflated against that small family only, so never apply with it."""
    if only and apply:
        return {"error": "only= is a dry-run audit; refusing apply=True"}
    import numpy as np
    import edge_replay as er
    import overfit_stats as ov
    if date is None:
        date = _date.today().isoformat()

    grp, as_of = er._frame(int(months), float(dv_floor))
    bases = _base_edges()
    TMP = "__MINE_TMP__"

    def _sim(build_mask):
        """build_mask(g)->bool Series per group; returns (_stats row, per-trade df)."""
        for g in grp.values():
            try:
                g[TMP] = build_mask(g)
            except Exception:
                pass
        tr = er._pathsim(grp, TMP, "trail", 0.10, 0.25, 0.25, 60)
        for g in grp.values():
            if TMP in g.columns:
                del g[TMP]
        if tr is None or len(tr) == 0:
            return {"n": 0, "median": 0, "per_year": {}, "total_years": 0}, tr
        return er._stats("x", tr), tr

    pairs = [(bid, bcol, cond, suff) for bid, bcol in bases for cond, suff in CONDITIONERS
             if (bcol, cond) not in KNOWN_PAIRS]
    if only:
        want = {i.lower() for i in only}
        pairs = [p for p in pairs if f"M_{p[0]}_{p[2]}".lower() in want]
    if sample:
        pairs = pairs[:int(sample)]

    # base medians (denominator for lift) — only for bases that appear in the search
    base_med, base_day, base_cols = {}, {}, {b: c for b, c, _, _ in pairs}
    for bid, bcol in base_cols.items():
        st, btr = _sim(lambda g, c=bcol: g[c].fillna(False).astype(bool) if c in g else False)
        base_med[bid] = st.get("median", 0)
        base_day[bid] = _days(btr)["day_mean"]

    # every candidate combo
    cands = []
    for bid, bcol, cond, suff in pairs:
        st, tr = _sim(lambda g, b=bcol, c=cond: (
            (g[b].fillna(False).astype(bool) & g[c].fillna(False).astype(bool))
            if (b in g and c in g) else False))
        if st.get("n", 0) < MIN_N:
            continue
        rets = tr["ret"].to_numpy(float)
        sr = ov.sharpe(rets)
        cands.append({"base": bid, "base_col": bcol, "cond": cond, "suffix": suff,
                      "id": f"M_{bid}_{cond}", "display": f"{bid}·{suff}",
                      "stats": st, "rets": rets, "sr": sr, "monthly": _monthly(tr), "days": _days(tr)})

    if not cands:
        return {"applied": apply, "summary": "no candidates cleared min-n", "tested": 0, "promoted": []}

    # family-aware DSR: deflate each candidate against the Sharpes of the WHOLE search
    trial_srs = [c["sr"] for c in cands]
    n_trials = len(cands)
    for c in cands:
        c["dsr"] = ov.dsr(c["rets"], trial_srs, n_trials=n_trials)["dsr"]

    # family PBO across all candidates (months × candidates matrix of monthly means)
    months_all = sorted({m for c in cands for m in c["monthly"]})
    pbo = None
    if len(months_all) >= 8 and len(cands) >= 2:
        M = np.array([[c["monthly"].get(m, 0.0) for c in cands] for m in months_all], float)
        pbo = ov.pbo_cscv(M, S=8).get("pbo")

    # gate
    survivors, rejected = [], []
    for c in cands:
        st, dy = c["stats"], c["days"]
        reasons = _gate_reasons(c, base_day.get(c["base"]))
        if reasons:
            rejected.append({"id": c["id"], "n": st.get("n"), "n_days": dy["n_days"], "reasons": reasons})
            continue
        survivors.append({**c, "median": round(st.get("median", 0), 2),
                          "lift": round(dy["day_mean"] - (base_day.get(c["base"]) or 0), 2),
                          "train_mean": round(dy["train_mean"], 2), "verify_mean": round(dy["verify_mean"], 2),
                          "n_days": dy["n_days"], "top_day_share": round(dy["top_day_share"], 3),
                          "worst_year": st.get("worst_year"), "pos": f"{st.get('pos_years')}/{st['total_years']}"})

    family_overfit = pbo is not None and pbo > PBO_MAX
    promoted = []
    if apply and survivors and not family_overfit:
        existing = json.load(open(_MINED)) if os.path.exists(_MINED) else []
        by_id = {m["id"]: m for m in existing}
        for s in survivors:
            # never re-promote a combo the user/brain RETIRED (2026-10-23: the four single-event combos of
            # MINED_COMBO_AUDIT_V1 kept re-passing every Saturday because the gate counts trades, not days)
            _prev = registry.get(s["id"])
            if _prev and _prev.get("status") == "retired":
                continue
            rec = {"id": s["id"], "display": s["display"], "base_col": s["base_col"],
                   "cond_col": s["cond"], "base": s["base"], "promoted": date,
                   "stats": {"median": s["median"], "lift": s["lift"], "win": s["stats"].get("win"),
                             "pf": s["stats"].get("pf"), "n": s["stats"].get("n"),
                             "pos_years": s["pos"], "worst_year": s["worst_year"],
                             "train_mean": s["train_mean"], "verify_mean": s["verify_mean"],
                             "n_days": s["n_days"], "top_day_share": s["top_day_share"],
                             "dsr": s["dsr"]}}
            if s["id"] in by_id:
                continue                                  # already live
            # 2026-11-01 (user "promotion only with my ✅"): a new tradable combo INCREASES risk → proposal, not auto-add
            from .loopclose import queue_proposal
            queue_proposal({"id": f"mined_{s['id']}", "kind": "miner_add", "setup": s["id"], "mult": None, "source": "miner",
                            "ka": f"⛏ miner-მა იპოვა: {s['base']} · {s['suffix']} (lift {s['lift']:+.2f}pp, {s['n_days']} დღე, DSR {s['dsr']}) — "
                                  f"დავამატოთ watch-ად (ნახევარი ზომა)?",
                            "evidence": f"train {s['train_mean']:+.2f} / verify {s['verify_mean']:+.2f}, top day share {s['top_day_share']}, worst year {s['worst_year']}",
                            "rec": rec,
                            "record": {"id": s["id"], "type": "edge", "title": f"Mined: {s['base']} · {s['suffix']}",
                                       "definition": f"{s['base']} ∧ {s['cond']} — auto-discovered combo (lift {s['lift']:+.2f}pp, "
                                                     f"DSR {s['dsr']}, train {s['train_mean']:+.2f}/verify {s['verify_mean']:+.2f})",
                                       "layer": 3, "direction": "long", "action": "signal", "tier": "watch", "status": "live",
                                       "col": s["id"], "stats": rec["stats"], "source": "brain/miner.py", "date": date}})
            promoted.append(s["id"])
        try:
            from .learn import _log_append
            _log_append({"date": date, "kind": "combo_mined",
                         "observation": f"searched {n_trials} combos, {len(survivors)} passed OOS gate "
                                        f"(family PBO {pbo})",
                         "action": f"proposed {len(promoted)} to the user (✅ needed): {', '.join(promoted)}"})
        except Exception:
            pass

    summary = (f"family PBO {pbo} > {PBO_MAX} — search looks overfit, promoted nothing"
               if family_overfit else
               f"{len(survivors)} combos passed of {n_trials} searched"
               + (f", promoted {len(promoted)}" if apply else " (dry-run)"))
    return {"applied": apply, "summary": summary, "tested": n_trials, "family_pbo": pbo,
            "n_survivors": len(survivors), "promoted": promoted,
            "survivors": [{k: s[k] for k in ("id", "display", "median", "lift", "train_mean",
                                             "verify_mean", "n_days", "top_day_share", "worst_year", "pos", "dsr")}
                          for s in survivors],
            "n_rejected": len(rejected), "rejected": rejected}


if __name__ == "__main__":
    print(json.dumps(mine(apply=False), indent=2, ensure_ascii=False))
