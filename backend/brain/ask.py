"""brain/ask.py — 🗣 "Ask the Brain" agent (user 2026-11-01: "a function where I type a signal and it tells me whether it
would buy or not, why not and why yes — make a separate agent for it").

explain(ticker) runs the ticker through the SAME live path the 17:30 loop uses (live.run_universe(only=[ticker]): registry
setups that fired → spine → 20 gates → policy sizing), adds what decides the rest (its place in the last full run's slot
competition from day_trace.json, open / pending positions in both books, the setup's drift status, approved overrides,
the next report date, Claude's FULL decision on it today), and returns
  verdict   YES · QUALIFIES_NO_SLOT · QUALIFIES · WAITING · OWNED · NO
  steps     the chain with ✓ / ✗ and the reason at each stage, every gate with its note
  explanation_ka  a short Georgian explanation written by Claude from these facts only (template if the API is off)
Read-only: places no order, changes no file. Cached 10 min per ticker.
"""
from __future__ import annotations

import json
import os
import time
from datetime import date

_DIR = os.path.dirname(os.path.abspath(__file__))
REPORT = os.path.join(os.path.dirname(os.path.dirname(_DIR)), "reports", "brain_daily")
_CACHE: dict = {}
MODEL = "claude-sonnet-5-5"

SYSTEM = (
    "You explain the decisions of a rule-based paper-trading engine called the Brain to its owner. Write in GEORGIAN "
    "(Mkhedruli), max 8 short lines. First line: the answer — would the Brain buy this ticker now, yes or no — and the ONE "
    "main reason. Then the 2-4 facts that decided it, naming the exact stage / gate / rule from the facts. If it qualifies but "
    "lacks a slot, say that the order inside a day's pool is close to random (research RANK_POOL_V1), so not getting a slot "
    "says nothing bad about this stock. Use ONLY the JSON facts given; never invent numbers, never predict the price, never "
    "give personal investment advice — describe what the Brain's rules do. It is a paper book, no real money.")


def _j(p, d):
    try:
        with open(p) as f:
            return json.load(f)
    except Exception:
        return d


def _template_ka(v: dict) -> str:
    """Georgian explanation without the API — built only from the same facts."""
    f, steps = v.get("facts", {}), v.get("steps", [])
    lines = [{"YES": "✅ კი — Brain იყიდდა: ბოლო გაშვებაში ადგილი მიიღო და ვარდნაზე ორდერი დადგა.",
              "QUALIFIES_NO_SLOT": "🟡 ყველა შემოწმება გაიარა, მაგრამ ადგილი ვერ მიიღო — ამ დღეს ბევრმა გაიარა და ადგილი მხოლოდ რამდენიმეს ჰქონდა.",
              "QUALIFIES": "🟢 ყველა შემოწმება გაიარა — იყიდება თუ არა, 17:30-ის კონკურენცია გადაწყვეტს (თავისუფალი ადგილები).",
              "WAITING": "⏳ ორდერი უკვე დგას — Brain ელოდება, რომ ფასი სიგნალის ბარის მინიმუმს ქვემოთ ჩავიდეს და მწვანედ დაიხუროს.",
              "OWNED": "📘 ეს აქცია უკვე გვიჭირავს — ხელახლა არ ყიდულობს.",
              "NO": "⛔ არა — Brain არ იყიდდა."}[v["verdict"]]]
    fired = next((s_ for s_ in steps if s_["stage"] == "setup fired"), None)
    if fired and not fired["ok"]:
        lines.append("მიზეზი: ბოლო ბარებზე Brain-ის რეესტრის (დადასტურებული) სეტაპი არ დაიწვა. Brain მხოლოდ ამ სეტაპებს ვაჭრობს — "
                     + ("დაფაზე სხვა კოდი ჩანს, მაგრამ ის ვაჭრობის სიაში არ არის." if f.get("recent_fires") else "ამიტომ ამ აქციას საერთოდ არ განიხილავს."))
    elif fired:
        lines.append(f"სეტაპი: {fired['text']}.")
    veto = next((s_ for s_ in steps if s_["stage"] == "gate" and not s_["ok"]), None)
    if veto:
        lines.append(f"გაჩერდა უსაფრთხოების შემოწმებაზე: {veto.get('gate')} — {veto.get('text')}.")
    else:
        bad = [s_ for s_ in steps if s_["stage"] == "gate" and (s_.get("mult") or 1) < 1]
        if bad:
            lines.append("ზომა შეამცირა: " + "; ".join(f"{s_.get('gate')} ×{s_.get('mult')}" for s_ in bad[:3]) + ".")
    if v["verdict"] == "QUALIFIES_NO_SLOT":
        lr = f.get("last_run", {})
        lines.append(f"ბოლო გაშვებაში შემოწმება {lr.get('pool')}-მა გაიარა, ადგილი {lr.get('slots_given')}-ს ჰქონდა. კვლევამ (RANK_POOL_V1) აჩვენა, "
                     "რომ ამ სიის შიგნით რიგი თითქმის შემთხვევითია — ადგილის არქონა ამ აქციაზე ცუდს არაფერს ნიშნავს.")
    if f.get("setup_drift"):
        lines.append(f"სეტაპის მდგომარეობა: {f['setup_drift'].get('status')}.")
    if f.get("next_report"):
        lines.append(f"📅 {f['next_report']}")
    return "\n".join(lines)


def explain(ticker: str, use_llm: bool = True) -> dict:
    t = str(ticker or "").upper().strip()
    if not t:
        return {"error": "ticker is empty"}
    hit = _CACHE.get(t)
    if hit and time.time() - hit[0] < 600:
        return hit[1]
    from . import live, answers, loopclose
    out = {"ticker": t, "asked": time.strftime("%Y-%m-%d %H:%M"), "steps": [], "facts": {}}
    steps = out["steps"]

    # books: owned / pending
    for book, bf, pf in (("📘 STRICT", "book.json", "pending.json"), ("📗 FULL", "book_full.json", "pending_full.json")):
        for p in _j(os.path.join(_DIR, bf), {}).get("positions", []):
            if p.get("ticker") == t:
                out["facts"].setdefault("owned", []).append({"book": book, "opened": p.get("opened"), "entry": p.get("entry"), "stop": p.get("stop"), "edge": p.get("edge_title") or p.get("edge")})
        pend = _j(os.path.join(_DIR, pf), {})
        for o in (pend.get("orders", []) if isinstance(pend, dict) else pend):
            if o.get("ticker") == t:
                out["facts"].setdefault("pending", []).append({"book": book, "below": o.get("below"), "fire_date": o.get("fire_date")})

    # recent fires (any setup on the board, last 5 bars)
    try:
        import edge_replay as er
        em = er.latest_edges_map(build=False) or {}
        out["facts"]["recent_fires"] = [{"code": c, "age_bars": a} for c, a in em.get(t, [])]
    except Exception as e:
        out["facts"]["recent_fires_error"] = str(e)[:120]

    # the live path, this ticker only
    res = live.run_universe(max_age=1, only=[t])
    d = (res.get("decided") or {}).get(t)
    reg = res.get("regime") or {}
    out["facts"]["regime"] = {k: reg.get(k) for k in ("risk_mult", "setups", "reasons")}
    steps.append({"stage": "regime", "ok": (reg.get("risk_mult") or 0) > 0, "text": f"market permission ×{reg.get('risk_mult')} ({reg.get('setups')})"})

    tr = _j(os.path.join(REPORT, "day_trace.json"), {})
    row = next((r for r in tr.get("rows", []) if r.get("ticker") == t), None)
    out["facts"]["last_run"] = {"built": tr.get("built"), "preview": tr.get("preview", False), "stage": (row or {}).get("stage"),
                                "reason": (row or {}).get("reason"), "pool": (tr.get("funnel") or {}).get("passed_gates"),
                                "slots_given": (tr.get("funnel") or {}).get("allocated")}
    if out["facts"].get("owned"):
        steps.append({"stage": "book", "ok": True, "text": "already owned: " + ", ".join(f"{o['book']} since {o['opened']}" for o in out["facts"]["owned"])})

    if d is None:
        fired_any = bool(out["facts"].get("recent_fires"))
        steps.append({"stage": "setup fired", "ok": False,
                      "text": ("a board code fired, but none of the registry setups the Brain trades (last 2 bars)" if fired_any
                               else "no validated setup fired on the last bars — the Brain does not look at it")})
        verdict, reason = ("OWNED", "already in the book") if out["facts"].get("owned") else \
                          ("WAITING", "a pullback order is already queued") if out["facts"].get("pending") else \
                          ("NO", "no registry setup fired on it now")
    else:
        edge = d.get("edge")
        steps.append({"stage": "setup fired", "ok": True, "text": f"{d.get('edge_title') or edge} [{d.get('tier') or '—'}]"})
        gates = d.get("gates") or []
        for g in gates:
            steps.append({"stage": "gate", "ok": not g.get("veto"), "gate": g.get("title"), "applicable": g.get("applicable"),
                          "mult": g.get("mult"), "text": g.get("note")})
        dr = next((r for r in _j(os.path.join(REPORT, "drift.json"), []) if isinstance(r, dict) and r.get("setup") == edge), None)
        if dr:
            out["facts"]["setup_drift"] = {k: dr.get(k) for k in ("status", "reason", "ref_mean", "post_mean")}
        ov = loopclose.overrides().get(edge)
        if ov:
            out["facts"]["override"] = ov
        if d.get("decision") == "BUY":
            steps.append({"stage": "sizing", "ok": True, "text": f"{d.get('shares')} sh · stop ${d.get('stop')} · gates ×{d.get('gate_mult')} · regime ×{d.get('regime_risk_mult')}"})
            st = (row or {}).get("stage")
            if out["facts"].get("owned"):
                verdict, reason = "OWNED", "qualifies, but already in the book"
            elif out["facts"].get("pending"):
                verdict, reason = "WAITING", "qualifies; the pullback order is already queued"
            elif st in ("allocated", "ordered"):
                verdict, reason = "YES", f"got a slot in the last run — pullback order below ${(d.get('pullback') or {}).get('below')}"
                steps.append({"stage": "slot", "ok": True, "text": "got one of the free slots"})
            elif st == "not_allocated":
                verdict, reason = "QUALIFIES_NO_SLOT", f"passed every check, but {tr.get('funnel', {}).get('passed_gates')} others did too and only {tr.get('funnel', {}).get('allocated')} slots were free"
                steps.append({"stage": "slot", "ok": False, "text": "ranked below the free slots (core → setup median → ev_n)"})
            else:
                verdict, reason = "QUALIFIES", "passed every check; whether it is bought depends on the 17:30 slot competition"
        else:
            r_ = str(d.get("reason") or "")
            stage = "gate" if r_.startswith("gate:") else "sizing"
            steps.append({"stage": stage, "ok": False, "text": r_})
            verdict, reason = ("OWNED", "already in the book") if out["facts"].get("owned") else ("NO", r_.replace("gate: ", "stopped by a safety check: "))

    try:
        feed, age = answers._feed()
        out["facts"]["next_report"] = answers.resolve_catalyst(t, feed, age).get("value")
    except Exception:
        pass
    today = date.today().isoformat()
    fl = [e for e in _j(os.path.join(_DIR, "full_log.json"), []) if e.get("ticker") == t][-3:]
    if fl:
        out["facts"]["claude_full"] = [{k: e.get(k) for k in ("date", "action", "size", "reason", "result")} for e in fl]

    out["verdict"], out["reason"] = verdict, reason
    out["explanation_ka"], out["llm"] = None, False
    if use_llm:
        try:
            from claude_client import ask as _ask
            txt = _ask(json.dumps({"ticker": t, "verdict": verdict, "reason": reason, "steps": steps, "facts": out["facts"]},
                                  ensure_ascii=False, default=str)[:12000], system=SYSTEM, max_tokens=600, model=MODEL)
            if txt:
                out["explanation_ka"], out["llm"] = txt.strip(), True
        except Exception:
            pass
    if use_llm and not out["explanation_ka"]:
        # no API key? the Claude Code CLI on this Mac (your Claude subscription, `claude -p`) — used only if it is
        # installed and logged in (env CLAUDE_CLI or `claude` on PATH); otherwise the Georgian template below
        try:
            import shutil, subprocess
            cli = os.environ.get("CLAUDE_CLI") or shutil.which("claude")
            if cli:
                facts = json.dumps({"ticker": t, "verdict": verdict, "reason": reason, "steps": steps, "facts": out["facts"]},
                                   ensure_ascii=False, default=str)[:12000]
                r = subprocess.run([cli, "-p", SYSTEM + "\n\nFACTS:\n" + facts, "--output-format", "text"],
                                   capture_output=True, text=True, timeout=90, cwd="/tmp")
                txt = (r.stdout or "").strip()
                if r.returncode == 0 and txt and "Not logged in" not in txt:
                    out["explanation_ka"], out["llm"] = txt, "cli"
        except Exception:
            pass
    if not out["explanation_ka"]:
        out["explanation_ka"] = _template_ka(out)
    _CACHE[t] = (time.time(), out)
    return out


if __name__ == "__main__":
    import sys
    print(json.dumps(explain(sys.argv[1] if len(sys.argv) > 1 else "AAPL", use_llm=False), ensure_ascii=False, indent=1, default=str))
