"""One CLI behind the Analytics Center skills (.claude/skills/*): every number an agent reports comes from here, never from its prose.
usage: backend/.venv/bin/python -m analytics.cli <command> [args] [--selftest]

  report [--rebuild]                 N7.3 daily report (markdown)                         analytics-routine (A1)
  diagnose                           N6.4 health + last nightly status + known heal path   data-heal (A2)
  discover [--budget small|full]     L4 batch + shuffled control, funnel                  discovery-batch (A4)
  audit <batch> <candidate_id>       extra kill checks on one candidate                   candidate-audit (A5)
  tournament                         N5.2 leaderboard                                      forecaster-tournament (A7)
  why <signal> [<ticker> <date>]     N4.4 card / N5.4 one-fire explanation                 why-explainer (A8)
  diff <date_a> <date_b>             📅 beliefs on a vs b                                   date-diff (A8)
  package <study_dir> [--submit]     evidence pack → Brain proposal queue (✅ needed)       brain-proposal (A9)
  selftest                           runs every command's smoke check (tests/test_phase6)"""
import os, sys, json, glob, time
import numpy as np, pandas as pd
from . import paths


def report(rebuild=False):
    from . import monitors
    R = (None if rebuild else monitors.latest()) or monitors.report(log=lambda *a: None)
    md = os.path.join(monitors.REPD, f"daily_{R['date']}.md")
    return open(md).read() if os.path.exists(md) else monitors._md(R)


def diagnose():
    from . import monitors
    H = monitors.health(); out = [f"lake last day {H.get('lake_last_day')} · RAM free {H.get('ram_free_pct')} % · disk {H.get('disk_free_gb')} GB"]
    out += [f"contract {k}: {v['gate']} ({v['at']})" for k, v in H["contract"].items()]
    log = os.path.expanduser("~/Library/Logs/sachoki_update.log")
    if os.path.exists(log):
        tail = open(log, errors="ignore").read()[-200_000:].splitlines()
        done = [l for l in tail if "DONE — STATUS" in l]; last = done[-1] if done else "no DONE line"
        out.append(f"last nightly: {last.strip('═ ')}")
        i = tail.index(done[-1]) if done else -1
        if i >= 0 and i + 1 < len(tail) and "skipped" in tail[i + 1]:
            out.append("   " + tail[i + 1].strip())
        if done and "DEGRADED" in last and any("VERDICT: NOT PASS" in l for l in tail[-6000:]):
            out.append("KNOWN SIGNATURE: 1H/4H trust gate NOT PASS (Massive 502 / timeouts on a few tickers) → heal: "
                       "`cd backend && .venv/bin/python update_intraday_db.py --dual --workers 8` (heavy, ~25 min, max 2 tries); on VERDICT: PASS "
                       "re-run the skipped stages listed above from update_all.sh, log to ~/Library/Logs/sachoki_heal_<YYYYMMDD>.log ending '=== heal end'")
    out += [f"ALERT {a}" for a in H["alerts"]]
    return "\n".join(out)


def discover(budget="small"):
    from .discovery import run
    G, S = run(budget, log=lambda *a: None, out=time.strftime("%Y%m%d_%H%M") + f"_{budget}")
    G2, S2 = run(budget, shuffle=True, log=lambda *a: None, out=time.strftime("%Y%m%d_%H%M") + f"_{budget}_shuffled")
    return json.dumps({"real": S, "shuffled_control": S2}, indent=1, ensure_ascii=False, default=str)


def audit(batch, cid):
    """candidate-audit (A5): kill checks the gate does not run — top-20 tickers removed, +50 bp cost, A_idio, 1/99 trim, bands."""
    from .discovery import Lab, wstat, FOLDS, read
    G = pd.read_parquet(os.path.join(paths.LAKE, "discovery", batch, "candidates.parquet")); r = G[G.id == cid]
    if not len(r):
        return f"no candidate {cid} in {batch}"
    r = r.iloc[0]; terms = [tuple(tuple(x) if isinstance(x, list) else x for x in t) for t in json.loads(r.terms)]
    lab = Lab(log=lambda *a: None); side = int(r.side); W = np.zeros(lab.D, bool)
    for k in range(int(r.k0), FOLDS):
        W |= lab.val[k]
    R = lab.rows(terms); R = R[lab.ok[R] & W[lab.day[R]]]
    tk = pd.Series(lab.tid[R]).value_counts(); top = set(tk.index[:20]); keep = ~np.isin(lab.tid[R], list(top))
    def dm(rr, y):
        d = lab.day[rr]; n = np.bincount(d, minlength=lab.D); s = np.bincount(d, y[rr], lab.D); v = n > 0; return float((s[v] / n[v]).mean()) if v.any() else np.nan
    base = dm(R, lab.yA); checks = {"level_A": base, "without_top20_tickers": dm(R[keep], lab.yA), "cost_50bp": base - 0.5 * side,
                                    "idio": dm(R, lab.yI), "trim_1_99": dm(R, lab.yAw)}
    band = np.asarray(lab.dense["C:band"])[R]
    checks.update({f"band_{b}": dm(R[band == b], lab.yA) for b in range(3)})
    kill = [k for k, v in checks.items() if k != "level_A" and not k.startswith("band") and not (np.isfinite(v) and side * v > 0)]
    nb = sum(1 for b in range(3) if np.isfinite(checks[f"band_{b}"]) and side * checks[f"band_{b}"] > 0)
    if nb < 2:
        kill.append("bands")
    return json.dumps({"candidate": r.label, "side": side, "checks": {k: None if not np.isfinite(v) else round(v, 3) for k, v in checks.items()},
                       "top20_share_of_events": round(float(tk.iloc[:20].sum() / max(tk.sum(), 1)), 3), "verdict": "KILL" if kill else "PASS", "killed_by": kill},
                      indent=1, ensure_ascii=False)


def tournament():
    from .beliefs import tournament as T
    L = T(); out = [f"champion {L['champion']} · {L.get('champion_note')}"]
    for p, rows in L["periods"].items():
        out.append(p)
        out += [f"  {f:12s} logscore {r['logscore']:+.4f}  ECE raw {r['ece']:.3f} cal {r.get('ece_cal')}  DM p {r.get('dm_p')}" for f, r in rows.items()]
    return "\n".join(out)


def why(signal, ticker=None, d=None):
    from .n44_why import read, explain
    if ticker:
        return json.dumps(explain(signal, ticker, d), indent=1, ensure_ascii=False, default=str)
    c = read(signal).get("card")
    if not c:
        return f"no why card for {signal} (built weekly; list: python -m analytics.cli why '')"
    L = [f"{signal}: 2004-22 {c['fires_2004_22']} fires, A {c['level_A']:+.2f}, idio {c['level_idio']:+.2f}, contexts tested {c['contexts_tested']}"]
    L += [f"  ▲ {h['label']}  I {h['I']:+.2f}  share {h['share']:.0%}  folds {h['agree']}/7" for h in c["helpers"]]
    L += [f"  ▼ {h['label']}  I {h['I']:+.2f}  share {h['share']:.0%}  folds {h['agree']}/7" for h in c["hurters"]]
    L += [f"  failure type {t['share_of_failures']:.0%}: {(t['rule'] or {}).get('label', 'no replicated context')}" for t in c.get("failure_types", [])]
    return "\n".join(L)


def diff(a, b):
    from .beliefs import diff as D
    r = D(a, b, 15)
    return "\n".join([f"{r['a']} → {r['b']} · {r['signals']} signals · up {r['up']}"] +
                     [f"  {x['signal']}: P {x['p_a']:.0%} → {x['p_b']:.0%} · {x['why']}" for x in r["rows"]])


def package(study_dir, submit=False):
    """brain-proposal (A9): an evidence pack from a study directory; --submit queues it (only for a forward-confirmed result)."""
    d = os.path.abspath(study_dir); S = json.load(open(os.path.join(d, "spec.json"))); R = {}
    for f in ("RESULT.json", "READ_LEDGER.json"):
        if os.path.exists(os.path.join(d, f)):
            R = json.load(open(os.path.join(d, f)))
    import hashlib
    seal = hashlib.sha256(open(os.path.join(d, "spec.json"), "rb").read()).hexdigest()[:16]
    v = json.dumps(R.get("verdict", R.get("verdicts", "")), ensure_ascii=False)
    ok = any(k in v for k in ("CONFIRMED", "SUPPORTED", "PASS")) and "FWD" in str(S.get("name", "")).upper()
    pack = {"id": f"analytics:{S.get('name')}:{seal}", "source": "analytics-center", "study": S.get("name"), "seal": seal, "question": S.get("question"),
            "verdict": R.get("verdict", R.get("verdicts")), "eligible": ok, "created": time.strftime("%FT%T"),
            "note": "evidence pack only — the Brain changes nothing until the user approves the proposal"}
    if submit:
        if not ok:
            return json.dumps({**pack, "submitted": False, "why": "only a forward-confirmed sealed result can be proposed"}, indent=1, ensure_ascii=False)
        sys.path.insert(0, paths.ROOT + "/backend")
        from brain.loopclose import queue_proposal
        queue_proposal({"id": pack["id"], "kind": "analytics", "proposal": pack["study"], "evidence": pack}); pack["submitted"] = True
    return json.dumps(pack, indent=1, ensure_ascii=False, default=str)


def selftest():
    res = {}
    for name, fn in (("report", lambda: report()), ("diagnose", diagnose), ("tournament", tournament),
                     ("why", lambda: why("EDGE:🧊Coil-Floor")), ("diff", lambda: diff("2025-03-31", "2026-10-30")),
                     ("package", lambda: package(os.path.join(paths.RESEARCH, "veto_holdout_v1")))):
        try:
            out = fn(); res[name] = "OK" if out and "Traceback" not in out else "EMPTY"
        except Exception as e:
            res[name] = f"FAIL {e!r}"[:200]
    print(json.dumps(res, ensure_ascii=False)); return all(v == "OK" for v in res.values())


if __name__ == "__main__":
    a = sys.argv[1:]
    if not a:
        print(__doc__); sys.exit(0)
    c, rest = a[0], [x for x in a[1:] if not x.startswith("--")]
    if c == "selftest":
        sys.exit(0 if selftest() else 1)
    fn = {"report": lambda: report("--rebuild" in a), "diagnose": diagnose, "tournament": tournament,
          "discover": lambda: discover(a[a.index("--budget") + 1] if "--budget" in a else "small"),
          "audit": lambda: audit(*rest[:2]), "why": lambda: why(*rest[:3]), "diff": lambda: diff(*rest[:2]),
          "package": lambda: package(rest[0], "--submit" in a)}[c]
    print(fn())
