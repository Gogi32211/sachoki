"""brain/critic_pack.py — 🧑‍⚖️ the evidence pack for the FULL critic (user 2026-11-01: "a second Claude that tries to
kill each FULL take").

After the routine writes reports/brain_daily/full_decisions_today.json, this builds one pack per TAKE: the setup's
registry entry and drift status, the candidate's gate trace, the dossier headlines, the next report date, and the
Brain's laws / nulls / discriminators (the rules a critic argues from). The routine hands the pack to a critic
sub-agent (skill `brain-full-critic`), which answers keep / downsize / veto with the rule it used; the routine applies
it to the decisions file BEFORE `fullbook apply` and records the verdict in the decision's flags.

CLI: backend/.venv/bin/python -m brain.critic_pack   → reports/brain_daily/critic_pack.json
"""
from __future__ import annotations
from brain.runlog import logged as _rl_logged

import json
import os
from datetime import date, datetime, timedelta

_DIR = os.path.dirname(os.path.abspath(__file__))
REPORT = os.path.join(os.path.dirname(os.path.dirname(_DIR)), "reports", "brain_daily")


def _j(p, d):
    try:
        with open(p) as f:
            return json.load(f)
    except Exception:
        return d


@_rl_logged("critic.pack")
def build() -> dict:
    decs = _j(os.path.join(REPORT, "full_decisions_today.json"), [])
    cands = {c["ticker"]: c for c in _j(os.path.join(REPORT, "full_candidates.json"), {}).get("candidates", [])}
    reg = _j(os.path.join(_DIR, "findings.json"), {})
    items = reg.get("findings", reg) if isinstance(reg, dict) else reg
    items = items if isinstance(items, list) else []
    edges = {e["id"]: e for e in items if e.get("type") == "edge"}
    rules = [{"id": e["id"], "type": e["type"], "title": e.get("title"), "rule": (e.get("definition") or "")[:260]}
             for e in items if e.get("type") in ("law", "null", "discriminator") and e.get("status", "live") == "live"]
    drift = {r.get("setup"): r for r in _j(os.path.join(REPORT, "drift.json"), []) if isinstance(r, dict)}
    today = date.today()
    # only a catalyst answer still valid today — an old position's answer (e.g. CCSI's Aug-Nov hold) is stale
    reqs = {r.get("ticker"): r for r in _j(os.path.join(_DIR, "requests.json"), [])
            if r.get("kind") == "catalyst" and str(r.get("valid_until") or "") >= today.isoformat()}
    try:
        from brain import answers as _ans
        feed, feed_age = _ans._feed()
    except Exception:
        _ans, feed, feed_age = None, {}, None

    def _next_report(tk):
        """fresh estimate for a NEW take: hold = today .. today + 60 bars (≈ 87 calendar days)."""
        if (reqs.get(tk) or {}).get("answer"):
            return reqs[tk]["answer"]
        if _ans is None or not feed.get(tk):
            return None
        nxt, how = _ans.next_report(feed.get(tk) or [], today, feed_age)
        if not nxt:
            return None
        end = today + timedelta(days=_ans.HOLD_CAL_DAYS)
        inside = today <= nxt <= end
        return (f"Next report ≈ {nxt.isoformat()} (estimate; {how}) — {'INSIDE' if inside else 'outside'} the "
                f"60-bar hold if filled now (to ≈ {end.isoformat()}).")
    packs = []
    for d in decs:
        if d.get("action") != "take":
            continue
        tk = str(d.get("ticker", "")).upper(); c = cands.get(tk, {}); eid = c.get("edge")
        e = edges.get(eid, {}); dr = drift.get(eid, {})
        dos = c.get("dossier") or {}
        packs.append({
            "ticker": tk, "decision": {k: d.get(k) for k in ("size", "reason", "flags")},
            "setup": {"id": eid, "title": c.get("edge_title"), "tier": c.get("tier"), "definition": (e.get("definition") or "")[:300],
                      "stats": e.get("stats"), "drift": {k: dr.get(k) for k in ("status", "reason", "ref_mean", "post_mean", "post_hi")}},
            "strict_allocated": c.get("strict_allocated"), "gate_trace": c.get("gate_trace"),
            "headlines": [(f"{h.get('date')} · " if h.get("date") else "") + (h.get("headline") or "") for h in ((dos.get("news") or {}).get("headlines") or [])][:6],
            "insider_buys_180d": (dos.get("insider") or {}).get("buys_180d"),
            "next_report": _next_report(tk),
            "report_age": {k: (dos.get("state") or {}).get(k) for k in ("days_since_report", "report_headline_d", "report_note")},
            "frame": {k: (dos.get("state") or {}).get(k) for k in ("frame_cov", "frame_note")},
        })
    out = {"built": datetime.now().strftime("%Y-%m-%d %H:%M"), "takes": len(packs), "packs": packs, "rules": rules}
    os.makedirs(REPORT, exist_ok=True)
    tmp = os.path.join(REPORT, "critic_pack.json.tmp")
    with open(tmp, "w") as f:
        json.dump(out, f, ensure_ascii=False, indent=1, default=str)
    os.replace(tmp, os.path.join(REPORT, "critic_pack.json"))
    return {"takes": len(packs), "rules": len(rules)}


if __name__ == "__main__":
    print(json.dumps(build(), ensure_ascii=False))
