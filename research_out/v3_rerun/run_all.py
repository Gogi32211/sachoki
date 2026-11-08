"""V3 RE-RUN of the sealed studies (user 2026-11-08: "220 ze meti kvleva … yvelani V3 ze ar unda gadavitvalot?" → "gaushvi dges 23:00").
For every ledger study measured with Book2 / Book21 / HBook / the research Book / the lake Store (not forward reads, not account tests):
  1. APFS clone of the study folder → research_out/<dir>__v3 (copy-on-write: no extra disk, the original is never written)
  2. its sealed test script run there with PROTOCOL_V3=1 — the switch in book2 / hbook / udn_confirm common / analytics.engine makes the
     outcome "raw − same-day mean of all eligible bars" (market-excess) instead of the matched-cell A2, and verdict_v2 applies the v3 bar
     (+0.19, block bound > 0, ≥ 200 days, ≥ 100 tickers; no era / years / share requirement). Custom bars written inline in a test stay v2
     (flagged "bar inline" when no [V3-VERDICT] line appears).
  3. verdicts of the clone vs the original ledger → TABLE.json / TABLE.md (v2 → v3), progressively.
One study at a time; waits while the nightly update / lake build runs or free memory < 25 %; 60-minute cap per study.
Descriptive: a re-read of seen data — anything that flips is a candidate for a forward read, not a finding.
usage: backend/.venv/bin/python research_out/v3_rerun/run_all.py [--list]"""
import os, sys, json, glob, re, subprocess, time, shutil
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H); ROOT = os.path.dirname(RO)
sys.path.insert(0, os.path.join(RO, "protocol_v2"))
PY = os.path.join(ROOT, "backend", ".venv", "bin", "python")
DONE = os.path.join(H, "DONE"); TABLE = os.path.join(H, "TABLE.json"); LOG = os.path.join(H, "run.log")
log = lambda *a: (print(time.strftime("%m-%d %H:%M:%S"), *a, flush=True))


def verdicts(d):
    out = {}
    def walk(x, pre=""):
        if isinstance(x, dict):
            for k, v in x.items():
                if k in ("verdict", "tests") and not isinstance(v, (dict, list)): out[pre or k] = v
                elif k == "tests" and isinstance(v, dict) and all(isinstance(z, str) for z in v.values()): out.update({f"{pre}{a}": b for a, b in v.items()})
                elif isinstance(v, (dict, list)) and k not in ("years", "table", "per_setup", "bands"): walk(v, f"{pre}{k}." if pre else f"{k}.")
    walk(d); return out


def pick():
    L = json.load(open(os.path.join(RO, "protocol_v2", "ledger.json"))); out = []
    for r in sorted(L, key=lambda x: x.get("sealed") or ""):
        d = r.get("dir"); name = str(r.get("name", ""))
        p = os.path.join(RO, d or "")
        if not d or not os.path.isdir(p) or "FWD" in name.upper() or d.startswith(("v3_re", "fwd_")) or "fwd" in d:
            continue
        cands = []
        for f in sorted(glob.glob(f"{p}/*.py")):
            src = open(f, errors="ignore").read()
            if re.search(r"SEAL\s*==\s*sys\.argv\[1\]|sys\.argv\[1\]\s*==\s*SEAL", src):
                cands.append((f, src))
        if not cands:
            continue
        f, src = sorted(cands, key=lambda x: (os.path.basename(x[0]) not in ("test.py", "run.py"), x[0]))[0]
        if re.search(r"sharpe|maxdd|\baccount\(", src, re.I):
            continue
        allsrc = src + "".join(open(g, errors="ignore").read() for g in glob.glob(f"{p}/*.py"))
        if not re.search(r"Book21|Book2\b|HBook|\bBook\(|Store\.get", allsrc):
            continue
        out.append({"dir": d, "name": name, "seal": r.get("seal"), "script": os.path.basename(f), "v2": r.get("verdicts", {})})
    return out


def dirty():
    """tracked files under research_out with uncommitted changes (a study that runpy-runs ANOTHER study's original script writes there)."""
    o = subprocess.run(["git", "status", "--porcelain", "--untracked-files=no", "research_out"], cwd=ROOT, capture_output=True, text=True).stdout
    return {l[3:].strip() for l in o.splitlines() if l.strip()}


def busy():
    try:
        ps = subprocess.run(["pgrep", "-fl", "update_all|analytics.orchestrator|n21_atoms|hist_1m_fetch|update_intraday_db"], capture_output=True, text=True).stdout
        if ps.strip():
            return "nightly job running"
        mp = subprocess.run(["memory_pressure"], capture_output=True, text=True).stdout
        m = re.search(r"free percentage:\s*(\d+)", mp)
        if m and int(m.group(1)) < 25:
            return f"free memory {m.group(1)} %"
    except Exception:
        pass
    return None


def main():
    S = pick()
    if "--list" in sys.argv:
        for s in S: print(s["dir"], s["script"])
        print(len(S), "studies"); return
    if os.path.exists(DONE):
        log("already done"); return
    T = json.load(open(TABLE)) if os.path.exists(TABLE) else {}
    log("start", len(S), "studies,", len(T), "already in the table")
    for i, s in enumerate(S):
        if s["dir"] in T:
            continue
        while (why := busy()):
            log("waiting:", why); time.sleep(120)
        src = os.path.join(RO, s["dir"]); dst = src + "__v3"
        if os.path.exists(dst):
            shutil.rmtree(dst, ignore_errors=True)
        subprocess.run(["cp", "-cR", src, dst], check=True)                       # APFS clone (copy-on-write)
        for f in glob.glob(f"{dst}/RESULT*.json") + glob.glob(f"{dst}/*.out") + glob.glob(f"{dst}/card.json"):
            os.remove(f)
        out = os.path.join(dst, "v3.out"); t0 = time.time(); state = "ok"; pre = dirty()
        env = {**os.environ, "PROTOCOL_V3": "1", "PYTHONUNBUFFERED": "1"}
        try:
            with open(out, "w") as fh:
                rc = subprocess.run([PY, os.path.join(dst, s["script"]), s["seal"]], cwd=ROOT, env=env, stdout=fh, stderr=subprocess.STDOUT, timeout=3600).returncode
            state = "ok" if rc == 0 else f"error rc={rc}"
        except subprocess.TimeoutExpired:
            state = "timeout 60 min"
        leaked = sorted(dirty() - pre)
        if leaked:                                                             # restore originals the study touched outside its clone
            subprocess.run(["git", "checkout", "--"] + leaked, cwd=ROOT)
            log(f"   restored originals written outside the clone: {leaked}")
        txt = open(out, errors="ignore").read()
        V = {}
        for rp in glob.glob(f"{dst}/RESULT*.json"):
            try:
                V.update(verdicts(json.load(open(rp))))
            except Exception:
                pass
        T[s["dir"]] = {"name": s["name"], "script": s["script"], "state": state, "secs": round(time.time() - t0),
                       "switch": sorted(set(re.findall(r"\[V3-SWITCH\] ([^\n]+)", txt))), "v3_bar": "[V3-VERDICT]" in txt,
                       "v2": s["v2"], "v3": V, "leaked": leaked, "tail": txt.strip().splitlines()[-3:] if state != "ok" else []}
        json.dump(T, open(TABLE, "w"), ensure_ascii=False, indent=1)
        log(f"[{i + 1}/{len(S)}] {s['dir']}: {state} {round(time.time() - t0)} s · v2 {list(s['v2'].values())[:4]} → v3 {list(V.values())[:4]}")
        write_md(T)
    write_md(T); open(DONE, "w").write(time.strftime("%Y-%m-%d %H:%M")); log("done")


def write_md(T):
    up = lambda v: str(v).upper()
    rank = lambda v: 2 if up(v).startswith(("SUPPORTED", "PASS")) else 1 if up(v).startswith("WEAK") else 0
    rows = []
    for d, r in T.items():
        b2 = max([rank(v) for v in r["v2"].values()] or [0]); b3 = max([rank(v) for v in r["v3"].values()] or [0])
        rows.append((d, r, b2, b3))
    with open(os.path.join(H, "TABLE.md"), "w") as f:
        f.write("# v2 → v3 re-run of the sealed studies (descriptive; seen data — a flip is a forward candidate, not a finding)\n\n")
        f.write(f"studies run: {len(T)} · ok {sum(r['state'] == 'ok' for r in T.values())} · "
                f"v3 better than v2: {sum(b3 > b2 for _, _, b2, b3 in rows)} · same: {sum(b3 == b2 for _, _, b2, b3 in rows)} · worse: {sum(b3 < b2 for _, _, b2, b3 in rows)}\n\n")
        f.write("| study | state | v2 best | v3 best | v3 bar applied | switch | v3 verdicts |\n|---|---|---|---|---|---|---|\n")
        for d, r, b2, b3 in sorted(rows, key=lambda x: (-(x[3] - x[2]), x[0])):
            nm = ["NULL", "WEAK", "SUPPORTED"]
            f.write(f"| {r['name']} | {r['state']} | {nm[b2]} | {nm[b3]} | {'yes' if r['v3_bar'] else 'no (bar inline)'} | {'; '.join(r['switch']) or '—'} | "
                    f"{'; '.join(f'{k}: {v}' for k, v in list(r['v3'].items())[:6])} |\n")


if __name__ == "__main__":
    main()
