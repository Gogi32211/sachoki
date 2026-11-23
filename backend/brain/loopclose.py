"""brain/loopclose.py — 🔁 closes the Brain's open loops (user 2026-11-01: "why are some nodes not connected?" → the
monitors only watched; nothing they saw ever changed a decision).

Every run it reads what the monitors measured and turns it into PROPOSALS — one sentence in Georgian, the evidence,
and one concrete action. Nothing is applied until the user approves (chat "ki" or the ✅ button in the Brain panel);
an approved size proposal becomes an override that gates.evaluate() applies to that setup (`gate_override`).

Rules (deterministic, written before any proposal was made):
  drift 🔴 broken                          → pause the setup (×0, a veto)
  drift 🟡 weakening AND post CI upper < 0 → halve the setup (×0.5)        (significant decay only)
  drift back to 🟢 for an overridden setup → lift the override (×1)
  FULL audit: a flag whose SKIPS beat its TAKES by ≥ 1 pp at 20 d over ≥ 20 decision-days → stop using it as a skip reason
  queued by other modules (risk-INCREASING changes, user 2026-11-01): calibrate promotions (watch → core), miner combos
  📙 SHADOW book (user 2026-11-02, rules in brain/shadow.py — day means, day-bootstrap CI):
    R1 ⛔ gate-vetoed fires beat ✅ passed ones (≤ −1 pp, CI upper < 0, ≥ 40 days)  → review the gate(s) with a sealed study
    R2 📘 STRICT's allocated picks no better than "no slot" (≤ 0, CI upper < +0.5, ≥ 40 days) → review the rank with a sealed study
    R3 a setup's shadow day mean CI upper < 0 (≥ 30 days, ≥ 60 trades)              → halve the setup (×0.5), like drift 🟡
Files: brain/proposals.json (history, statuses) · brain/overrides.json (approved, active) · reports/brain_daily/proposals.json.
CLI: backend/.venv/bin/python -m brain.loopclose            (refresh proposals)
     backend/.venv/bin/python -m brain.loopclose approve <id> | reject <id>
"""
from __future__ import annotations
from brain.runlog import logged as _rl_logged

import json
import os
import sys
from datetime import date, datetime

_DIR = os.path.dirname(os.path.abspath(__file__))
_ROOT = os.path.dirname(os.path.dirname(_DIR))
PROPOSALS = os.path.join(_DIR, "proposals.json")
OVERRIDES = os.path.join(_DIR, "overrides.json")
REPORT = os.path.join(_ROOT, "reports", "brain_daily")


def _j(p, d):
    try:
        with open(p) as f:
            return json.load(f)
    except Exception:
        return d


def _save(p, obj):
    tmp = p + ".tmp"
    with open(tmp, "w") as f:
        json.dump(obj, f, indent=1, ensure_ascii=False, default=str)
    os.replace(tmp, p)


QUEUE = os.path.join(_DIR, "proposals_queue.json")


def queue_proposal(p: dict) -> None:
    """Other Brain modules (learn.calibrate promotions, the miner) put a risk-INCREASING change here instead of applying
    it (user 2026-11-01: "promotion only with my ✅"). It shows up as a proposal; decide() applies it on approval."""
    q = _j(QUEUE, [])
    if any(x["id"] == p["id"] for x in q):
        return
    q.append(p); _save(QUEUE, q)


def overrides() -> dict:
    """{setup_id: {"mult", "proposal", "approved"}} — read by gates.evaluate()."""
    return _j(OVERRIDES, {})


def _candidates() -> list:
    out = [dict(x) for x in _j(QUEUE, [])]                # promotions / mined combos waiting for the user
    drift = _j(os.path.join(REPORT, "drift.json"), [])
    ov = overrides()
    for r in drift if isinstance(drift, list) else []:
        sid, code = r.get("setup"), r.get("status_code")
        title = r.get("title") or sid
        ev = (f"ისტორია {r.get('ref_mean')} → რეესტრში შესვლის მერე {r.get('post_mean')} "
              f"[{r.get('post_lo')}, {r.get('post_hi')}], {r.get('post_days')} დღე · {r.get('reason')}")
        cur = float((ov.get(sid) or {}).get("mult", 1.0))   # already applied → nothing to ask
        if code == "broken" and cur > 0.0:
            out.append({"id": f"drift_pause_{sid}", "kind": "size_setup", "setup": sid, "mult": 0.0,
                        "ka": f"⛔ {title} გაფუჭდა (ზედიზედ 2 კვარტალი სანდოდ მინუსში) — შევაჩეროთ, სანამ არ გამოსწორდება?",
                        "evidence": ev, "source": "drift"})
        elif code == "weakening" and cur > 0.5 and r.get("post_hi") is not None and r["post_hi"] < 0:
            out.append({"id": f"drift_half_{sid}", "kind": "size_setup", "setup": sid, "mult": 0.5,
                        "ka": f"🟡 {title} სანდოდ სუსტდება (ინტერვალი მთლიანად 0-ზე დაბლა) — ზომა ×0.5 გავხადოთ?",
                        "evidence": ev, "source": "drift"})
        elif code == "healthy" and sid in ov:
            pm = r.get("post_mean")
            if pm is not None and pm < 0:                  # 🟢 = no longer significantly below own runs, NOT recovered
                ka = (f"🟢 {title} აღარ არის სანდოდ სუსტი, მაგრამ რეესტრის მერე ჯერ კიდევ მინუსშია ({pm:+.2f}) — "
                      f"შემცირება/შეჩერება მოვხსნათ თუ დაველოდოთ?")
            else:
                ka = f"🟢 {title} გამოსწორდა — შემცირება/შეჩერება მოვხსნათ?"
            out.append({"id": f"drift_lift_{sid}", "kind": "size_setup", "setup": sid, "mult": 1.0,
                        "ka": ka, "evidence": ev, "source": "drift"})
    try:                                                   # 📙 SHADOW book rules (brain/shadow.py monitor)
        from .shadow import monitor
        m = monitor()
        ci = lambda r: f"{r['mean']} pp [{r['lo']}, {r['hi']}], {r['days']} დღე"
        if m["gates_all"]["fires"]:
            out.append({"id": "shadow_gates_all", "kind": "review", "mult": None,
                        "ka": "📙 SHADOW: gate-ების მიერ უარყოფილმა სიგნალებმა გავლილებს აჯობა — gate-ები დალუქული კვლევით გადავხედოთ?",
                        "evidence": "passed − vetoed: " + ci(m["gates_all"]), "source": "shadow"})
        for name, r in m["gates_each"].items():
            if r["fires"]:
                out.append({"id": f"shadow_gate_{name}", "kind": "review", "gate": name, "mult": None,
                            "ka": f"📙 SHADOW: gate „{name}“-ის მიერ უარყოფილებმა გავლილებს აჯობა — ეს gate დალუქული კვლევით გადავხედოთ?",
                            "evidence": "passed − vetoed by this gate: " + ci(r), "source": "shadow"})
        if m["rank"]["fires"]:
            out.append({"id": "shadow_rank", "kind": "review", "mult": None,
                        "ka": "📙 SHADOW: STRICT-ის მიერ არჩეულები „ადგილი არ იყო“-ზე უკეთესი არ არიან — რეიტინგი დალუქული კვლევით გადავხედოთ?",
                        "evidence": "allocated − no slot: " + ci(m["rank"]), "source": "shadow"})
        for sid, r in m["setups"].items():
            if r["fires"] and float((ov.get(sid) or {}).get("mult", 1.0)) > 0.5:
                out.append({"id": f"shadow_half_{sid}", "kind": "size_setup", "setup": sid, "mult": 0.5,
                            "ka": f"📙 SHADOW: {r['title']} ცოცხალ მექანიკაზე სანდოდ მინუსშია — ზომა ×0.5 გავხადოთ?",
                            "evidence": f"day mean {ci(r)}, {r['n']} ტრეიდი", "source": "shadow"})
    except Exception:
        pass
    aq = _j(os.path.join(REPORT, "answer_quality.json"), {})
    h20 = ((aq.get("full_decisions") or {}).get("horizons") or {}).get("20d") or {}
    fd = aq.get("full_decisions") or {}
    if (fd.get("days") or 0) >= 20:
        for flag, v in (h20.get("by_flag_split") or {}).items():
            if v.get("skip_minus_take_pp", 0) >= 1.0 and v.get("days", 0) >= 20:
                out.append({"id": f"flag_stop_{flag}", "kind": "full_flag", "flag": flag, "mult": None,
                            "ka": f"📗 Claude-ის გამოტოვებებმა ტეგით „{flag}“ აღებულებს {v['skip_minus_take_pp']} pp-ით აჯობა 20 დღეში — "
                                  f"ეს მიზეზი აღარ გამოვიყენოთ გამოტოვებისთვის?", "evidence": json.dumps(v, ensure_ascii=False), "source": "evals"})
    return out


REOPEN_DAYS = 20   # a decided proposal whose condition is still / again live is asked again after this many days


def _reopen(p: dict) -> bool:
    """ask again? expired = its condition had gone, so it is a new situation → yes at once; approved / rejected
    (a user 'wait') → only after REOPEN_DAYS, so a decision is not re-asked every evening."""
    if p["status"] == "proposed":
        return False
    if p["status"] == "expired":
        return True
    try:
        return (datetime.now() - datetime.strptime(p.get("closed", ""), "%Y-%m-%d %H:%M")).days >= REOPEN_DAYS
    except ValueError:
        return False


@_rl_logged("loopclose.refresh")
def refresh() -> dict:
    """add new proposals, keep decided ones, retire open ones whose condition is gone."""
    hist = _j(PROPOSALS, [])
    latest = {}                                    # newest entry per base id (a base id can be proposed again later)
    for p in hist:
        latest[p.get("base", p["id"])] = p
    now = datetime.now().strftime("%Y-%m-%d %H:%M")
    live = {c["id"]: c for c in _candidates()}
    new = []
    for cid, c in live.items():
        p = latest.get(cid)
        if p is None or _reopen(p):
            nid = cid if p is None else f"{cid}#{now[:10]}"
            if any(x["id"] == nid for x in hist):
                continue
            hist.append({**c, "id": nid, "base": cid, "created": now, "status": "proposed"}); new.append(nid)
        elif p["status"] == "proposed":
            p.update({k: c[k] for k in ("ka", "evidence")})
    for p in hist:
        if p["status"] == "proposed" and p.get("base", p["id"]) not in live:
            p["status"] = "expired"; p["closed"] = now
    _save(PROPOSALS, hist)
    open_ = [p for p in hist if p["status"] == "proposed"]
    recent = [p for p in hist if p["status"] in ("approved", "rejected", "expired")][-10:]
    os.makedirs(REPORT, exist_ok=True)
    _save(os.path.join(REPORT, "proposals.json"), {"built": now, "open": open_, "recent": recent, "overrides": overrides()})
    return {"open": len(open_), "new": new, "overrides": overrides()}


def decide(pid: str, approve: bool, by: str = "user") -> dict:
    hist = _j(PROPOSALS, [])
    p = next((x for x in hist if x["id"] == pid), None)
    if not p:
        return {"error": f"proposal {pid} not found"}
    if p["status"] != "proposed":
        return {"error": f"proposal {pid} is {p['status']}"}
    p["status"] = "approved" if approve else "rejected"
    p["closed"] = datetime.now().strftime("%Y-%m-%d %H:%M"); p["decided_by"] = by
    q = _j(QUEUE, [])                                     # a decided queue item leaves the queue (any kind)
    if any(x["id"] == pid for x in q):
        _save(QUEUE, [x for x in q if x["id"] != pid])
    if p["kind"] in ("tier_promote", "miner_add"):
        if approve:
            from . import registry
            from .learn import _log_append
            if p["kind"] == "tier_promote":
                registry.register({"id": p["setup"], "tier": p["to"], "status": "live"})
                _log_append({"date": date.today().isoformat(), "kind": "calibration", "edge": p["setup"],
                             "observation": p.get("evidence", ""), "action": f"promote {p.get('from')}->{p['to']} (user ✅)"})
            else:
                mf = os.path.join(_DIR, "mined_combos.json"); mined = _j(mf, [])
                mined = [m for m in mined if m.get("id") != p["rec"]["id"]] + [p["rec"]]
                _save(mf, mined)
                registry.record(**p["record"])
                _log_append({"date": date.today().isoformat(), "kind": "combo_mined", "edge": p["rec"]["id"],
                             "observation": p.get("evidence", ""), "action": "added after user ✅"})
    if approve and p["kind"] == "size_setup":
        ov = overrides()
        if p["mult"] == 1.0:
            ov.pop(p["setup"], None)
        else:
            ov[p["setup"]] = {"mult": p["mult"], "proposal": pid, "approved": date.today().isoformat()}
        _save(OVERRIDES, ov)
    _save(PROPOSALS, hist)
    refresh()
    return p


if __name__ == "__main__":
    a = sys.argv[1:] or ["refresh"]
    if a[0] in ("approve", "reject") and len(a) > 1:
        print(json.dumps(decide(a[1], a[0] == "approve", by="cli"), ensure_ascii=False, indent=1))
    else:
        print(json.dumps(refresh(), ensure_ascii=False, indent=1))
