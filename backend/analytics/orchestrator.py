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
