"""Analytics Center orchestrator — runs the DAG in nodes.yaml.

  python -m analytics.orchestrator run [--nightly] [--only n03_marks,n06_marks] [--dry]
  python -m analytics.orchestrator status

Rules: topological order · heavy nodes strictly one at a time (and never while another heavy job of the app holds the
heavy lock / a 20-year research job runs — checked by memory pressure before each heavy node) · a gate node that fails
(exit ≠ 0) marks every downstream node SKIPPED for this run · every start / end goes to lake/runs.jsonl."""
import os, sys, json, time, subprocess
import yaml
from . import paths

HERE = os.path.dirname(os.path.abspath(__file__))


def load():
    return yaml.safe_load(open(os.path.join(HERE, "nodes.yaml")))["nodes"]


def _log(rec):
    paths.ensure()
    with open(paths.RUNS, "a") as f:
        f.write(json.dumps(rec, ensure_ascii=False) + "\n")


def _order(nodes):
    byid = {n["id"]: n for n in nodes}; seen, out = set(), []
    def visit(i):
        if i in seen:
            return
        for d in byid[i].get("deps", []):
            visit(d)
        seen.add(i); out.append(byid[i])
    for n in nodes:
        visit(n["id"])
    return out


def _mem_free_pct():
    try:
        out = subprocess.run(["memory_pressure"], capture_output=True, text=True, timeout=20).stdout
        return int(out.strip().splitlines()[-1].split(":")[-1].strip().rstrip("%"))
    except Exception:
        return 100


def run(nightly=False, only=None, dry=False):
    nodes = _order(load()); state = {}
    for n in nodes:
        nid = n["id"]
        if only and nid not in only:
            state[nid] = "not-selected"; continue
        blocked = [d for d in n.get("deps", []) if state.get(d) not in ("ok", "not-selected")]
        if blocked:
            state[nid] = "skipped"; _log({"node": nid, "state": "skipped", "because": blocked, "at": time.strftime("%FT%T")})
            print(f"⏭  {nid}: skipped (upstream {blocked})", flush=True); continue
        args = list(n.get("args", [])) + (list(n.get("nightly", [])) if nightly else [])
        cmd = [sys.executable, "-m", n["cmd"], *args]
        if dry:
            state[nid] = "ok"; print("DRY", nid, " ".join(cmd)); continue
        if n.get("resource") == "heavy":
            for _ in range(60):                                   # wait up to 30 min for memory to free up
                if _mem_free_pct() >= 35:
                    break
                time.sleep(30)
        t0 = time.time(); _log({"node": nid, "state": "start", "at": time.strftime("%FT%T"), "cmd": " ".join(cmd)})
        print(f"▶  {nid}: {n.get('title', '')}", flush=True)
        rc = subprocess.run(cmd, cwd=paths.BACKEND).returncode
        st = "ok" if rc == 0 else ("gate-fail" if n.get("gate") else "error")
        state[nid] = st
        _log({"node": nid, "state": st, "rc": rc, "secs": round(time.time() - t0, 1), "at": time.strftime("%FT%T")})
        print(f"{'✓' if rc == 0 else '✗'}  {nid}: {st} ({time.time()-t0:.0f}s)", flush=True)
    return state


def status(last=30):
    if not os.path.exists(paths.RUNS):
        print("no runs yet"); return
    lines = open(paths.RUNS).read().splitlines()[-last:]
    for l in lines:
        print(l)


if __name__ == "__main__":
    a = sys.argv[1:]
    if a and a[0] == "status":
        status()
    else:
        only = None
        if "--only" in a:
            only = set(a[a.index("--only") + 1].split(","))
        st = run(nightly="--nightly" in a, only=only, dry="--dry" in a)
        sys.exit(0 if all(v in ("ok", "not-selected") for v in st.values()) else 1)


# ── 🧩 node map for the UI: the DAG, what every node does, its artefact and its last run ──
DESC = {
    "n31_structure": ("დაკვირვებადი სტრუქტურა ყოველ ბარზე (swing-ები, BOS/CHoCH, დიაპაზონი, მოცულობა) — სიტყვები, ☁️ ღრუბლები, 🌊 სკანერი", "structure/census.json"),
    "n01_bars": ("ლეიკის დღიური ბარები: 2004-21 ისტორია + app DB 2021→, ერთ ცხრილად შეკერილი", "bars_1d.parquet"),
    "n06_bars": ("კონტრაქტი: დუბლიკატები, ფასის ნახტომები, სერიების უწყვეტობა. FAIL აჩერებს ქვემოთ ყველაფერს", "contract/status_bars.json"),
    "n03_marks": ("Superchart-ის ~2,100 მარკი ყოველ ბარზე (ისტორია + prod)", "marks"),
    "n06_marks": ("კონტრაქტი: მარკების join-ი, parity prod-თან", "contract/status_marks.json"),
    "n11_outcomes": ("Book60 / h1-h20 შედეგი ყოველ ბარზე (A = უჯრაზე ექსცესი), მომწიფების თარიღით", "outcomes.parquet"),
    "n06_outcomes": ("კონტრაქტი: შედეგები, lookahead-ის შემოწმება", "contract/status_outcomes.json"),
    "n21_atoms": ("ატომების საცავი: ყოველი მარკი / Edge fire = მწკრივების სია + ფასის / კონტექსტის ბინები", "atoms/atoms.json"),
    "n05_factors": ("დღიური ფაქტორები (RS, momentum, reversal, ვარდნა, ზომა, სექტორი) + A_idio", "factors.parquet"),
    "n51_beliefs": ("რწმენის ბარათები: 1,886 სიგნალი × ყოველი თვე, Kalman, P(6 თვე > 0), კალიბრაცია", "beliefs.parquet"),
    "n52_tournament": ("6 პროგნოზისტის ტურნირი, ჩემპიონი, კალიბრირებული ალბათობა", "leaderboard.json"),
    "n07_junk": ("junk / pump tier-ები J0-J3 ყოველ ბარზე", "junk.json"),
    "n4_discovery": ("აღმოჩენა: miner A/B/C → N4.5 კარიბჭე (შაბათობით)", "discovery"),
    "n7_report": ("მონიტორები (drift, forward, ჯანმრთელობა) + დღის რეპორტი", os.path.join(paths.ROOT, "reports", "analytics")),
    "n44_why": ("„რატომ“ ბარათები: გამეორებული კონტექსტები, წარუმატებლობის ტიპები (შაბათობით)", "why/index.json"),
}
AGENTS = [
    ("A1", "მთავარი ანალიტიკოსი", "analytics-routine", "ორშ-პარ 08:20 (scheduled task analytics-daily-routine)"),
    ("A2", "მონაცემთა მეურვე", "data-heal · data-contract-check", "კონტრაქტი FAIL / DEGRADED ღამე"),
    ("A3", "მოთხოვნების ანალიტიკოსი", "combo-query", "შენი კითხვა „შეამოწმე X + Y“"),
    ("A4", "აღმოჩენის ლიდერი", "discovery-batch", "შაბათი (n4_discovery) ან მოთხოვნით"),
    ("A5", "სკეპტიკოსი", "candidate-audit · quant-study", "ყოველი გადარჩენილი კანდიდატი"),
    ("A6", "რეგისტრატორი", "sealed-study", "გადარჩენილზე spec → seal → HOLDOUT / forward"),
    ("A7", "ტურნირის მსაჯი", "forecaster-tournament", "ყოველ ღამე (n52_tournament)"),
    ("A8", "ახსნელი", "why-explainer · date-diff", "„რატომ არ იმუშავა“ / ორი თარიღი"),
    ("A9", "Brain-ის კავშირი", "brain-proposal", "forward CONFIRMED → წინადადება, მხოლოდ ✅-ით"),
]


def node_map():
    import glob as _g
    nodes = load(); byid = {n["id"]: n for n in nodes}; depth = {}
    def dep(i):
        if i not in depth:
            depth[i] = 1 + max((dep(d) for d in byid[i].get("deps", [])), default=-1)
        return depth[i]
    runs = {}
    try:
        for l in open(paths.RUNS).read().splitlines():
            r = json.loads(l)
            if r.get("node") and r.get("state") in ("ok", "fail", "error", "skip", "skipped"):
                runs.setdefault(r["node"], []).append(r)
    except Exception:
        pass
    out = []
    for n in nodes:
        desc, art = DESC.get(n["id"], (n.get("title", ""), None)); p = os.path.normpath(os.path.join(paths.LAKE, art)) if art else None
        mt = None
        if p and os.path.exists(p):
            if os.path.isdir(p):
                fs = [f for f in _g.glob(os.path.join(p, "**", "*"), recursive=True) if os.path.isfile(f)]
                mt = max((os.path.getmtime(f) for f in fs), default=None)
            else:
                mt = os.path.getmtime(p)
        rr = runs.get(n["id"], []); last = rr[-1] if rr else None
        secs = [float(r.get("secs", 0)) for r in rr if r.get("state") == "ok"]
        out.append({"id": n["id"], "title": n.get("title"), "desc": desc, "deps": n.get("deps", []), "resource": n.get("resource"),
                    "gate": bool(n.get("gate")), "schedule": "შაბათობით" if "--weekly" in (n.get("nightly") or []) else "ყოველ ღამე",
                    "depth": dep(n["id"]), "artifact": art, "updated": time.strftime("%Y-%m-%d %H:%M", time.localtime(mt)) if mt else None,
                    "age_h": round((time.time() - mt) / 3600, 1) if mt else None,
                    "last_run": last and {"state": last.get("state"), "at": last.get("at"), "secs": last.get("secs")},
                    "median_secs": round(sorted(secs)[len(secs) // 2], 1) if secs else None})
    ev = []
    try:
        for l in open(paths.RUNS).read().splitlines()[-400:]:
            r = json.loads(l)
            if r.get("node") and r.get("state") != "start":
                ev.append({"at": r.get("at"), "src": r["node"], "msg": f"{r.get('state')}{' · ' + str(round(float(r['secs']))) + ' s' if r.get('secs') else ''}",
                           "k": "done" if r.get("state") == "ok" else "warn"})
    except Exception:
        pass
    for b in sorted(_g.glob(os.path.join(paths.LAKE, "discovery", "*", "summary.json")), key=os.path.getmtime)[-6:]:
        try:
            S = json.load(open(b)); ev.append({"at": S.get("built"), "src": "discovery", "k": "agent",
                                               "msg": f"{S['batch']}: {S['n_eval']:,} ცდა → {S['candidates']} კანდიდატი → {S['survivors']} გადარჩა" + (" (უარყოფითი კონტროლი)" if S.get("shuffled") else "")})
        except Exception:
            pass
    for f, src, msg in (("leaderboard.json", "tournament", "ტურნირი გადაითვალა"), ("why/index.json", "why", "„რატომ“ ბარათები აიწყო"),
                        ("beliefs.parquet", "beliefs", "რწმენის ბარათები აიწყო")):
        fp = os.path.join(paths.LAKE, f)
        if os.path.exists(fp):
            ev.append({"at": time.strftime("%Y-%m-%dT%H:%M:%S", time.localtime(os.path.getmtime(fp))), "src": src, "msg": msg, "k": "done"})
    ev = sorted([e for e in ev if e.get("at")], key=lambda e: e["at"], reverse=True)[:40]
    return {"events": ev, "nodes": out, "agents": [dict(zip(("id", "role", "skills", "when"), a)) for a in AGENTS],
            "schedule": [["03:00-07:00", "მონაცემი (არსებული ღამის განახლება, update_all.sh)"],
                         ["~07:00-08:00", "ლეიკის DAG: ბარები → კონტრაქტი → მარკები → შედეგები → ატომები → ფაქტორები → რწმენა → ტურნირი → რეპორტი"],
                         ["08:20", "A1 აგენტი კითხულობს რეპორტს და წერს შეჯამებას (ორშ-პარ)"],
                         ["შაბათი", "აღმოჩენის batch + „რატომ“ ბარათები"],
                         ["11:00 / 17:30 / 18:15", "Brain (ცალკე, ანალიტიკა არ ერევა)"]]}
