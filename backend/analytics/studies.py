"""📊 კვლევები (user 2026-11-07: "statistikis warmoeba unda movifiqrot kargad" → one standard card per sealed study). Read-only.

index()      every study in research_out/protocol_v2/ledger.json + its question, verdicts, and whether a card exists
card(dir)    research_out/<dir>/card.json when present (written by research_out/protocol_v2/cards.py), else a fallback with the
             spec question and RESULT.md text. Card schema (all optional except name):
  {name, seal, sealed, question, verdict, summary, kpis:[{label, value, tone}], r2, snr,
   charts:[{kind:"lines", title, x, series:[{name, values, dash}], unit}
           {kind:"bars",  title, x, values, marks}                       marks = bear years etc.
           {kind:"box",   title, groups:[{name, p5, p25, p50, p75, p95, mean, n}]}
           {kind:"table", title, cols, rows}], notes:[...]}"""
import os, json
from . import paths

RO = paths.RESEARCH


def _read(p, default=None):
    try:
        return json.load(open(p))
    except Exception:
        return default


def index():
    L = _read(os.path.join(RO, "protocol_v2", "ledger.json"), []) or []
    out = []
    for r in L:
        d = os.path.join(RO, r.get("dir", ""))
        spec = _read(os.path.join(d, "spec.json"), {}) or {}
        q = spec.get("question") or ""
        res = _read(os.path.join(d, "RESULT.json"), {}) or {}
        kp = res.get("k_pass") if isinstance(res, dict) else None
        out.append({"dir": r.get("dir"), "name": r.get("name"), "sealed": r.get("sealed"), "seal": r.get("seal"), "k": r.get("k"),
                    "pass": r.get("pass", 0), "weak": r.get("weak", 0), "verdicts": r.get("verdicts", {}),
                    "question": q if isinstance(q, str) else json.dumps(q, ensure_ascii=False),
                    "card": os.path.exists(os.path.join(d, "card.json")), "card_verdict": (_read(os.path.join(d, "card.json"), {}) or {}).get("verdict") or (f"{kp}/{r.get('k')}" if kp is not None else None), "result_md": os.path.exists(os.path.join(d, "RESULT.md")),
                    "forward": "FWD" in str(r.get("name", "")).upper()})
    out.sort(key=lambda x: (x["sealed"] or "", x["name"] or ""), reverse=True)
    return {"studies": out, "n": len(out), "cards": sum(x["card"] for x in out)}


def card(study_dir):
    d = os.path.realpath(os.path.join(RO, study_dir or ""))
    if not d.startswith(os.path.realpath(RO) + os.sep) or not os.path.isdir(d):
        return {"error": "unknown study"}
    c = _read(os.path.join(d, "card.json"))
    if c:
        return c
    spec = _read(os.path.join(d, "spec.json"), {}) or {}
    md = ""
    if os.path.exists(os.path.join(d, "RESULT.md")):
        md = open(os.path.join(d, "RESULT.md")).read()[:20000]
    return {"name": spec.get("name", study_dir), "sealed": spec.get("sealed"), "question": spec.get("question"),
            "fallback": True, "result_md": md}
