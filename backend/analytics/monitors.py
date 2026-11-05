"""L6 monitors + N7.3 daily report (docs/analytics_brain_architecture.html, L6 / L7). Light: reads lake files only, writes
reports/analytics/daily_<date>.json (+ .md, Georgian) and lake/alerts.json. Never changes anything — alerts are a research queue.

  N6.1 drift     one-sided CUSUM per signal on matured belief residuals z = (next6 − m) / √pv, rescaled by the empirical sd of z
                 (pv is over-confident) and taken every 6th snapshot (non-overlapping 6-month windows), both directions:
                 S⁺ = max(0, S⁺ + z − k), S⁻ = max(0, S⁻ − z − k), k = 0.5, alert when S > h = 5 at the latest snapshot
  N6.2 factors   last 20 / 60 / 250-day factor returns and their historical percentile (beliefs.factors)
  N6.3 forward   registry of sealed forward reads in research_out/*/spec.json (read date, seal, script, done?) — due ≤ 30 days
  N6.4 health    contract gates, last run of every node vs its median duration, lake freshness, RAM, free disk
  N7.3 report    what changed: 5 biggest belief moves (latest vs previous snapshot) with the reason, tournament champion,
                 discovery survivors, alerts, forward reads due, health"""
import os, sys, json, glob, time, subprocess, shutil
import numpy as np, pandas as pd
from . import paths

REPD = os.path.join(paths.ROOT, "reports", "analytics")


def drift(k=0.5, h=5.0):
    B = pd.read_parquet(os.path.join(paths.LAKE, "beliefs.parquet"), columns=["as_of", "signal", "family", "m", "pv", "next6"])
    B = B[B.next6.notna()].sort_values(["signal", "as_of"]); z = (B.next6 - B.m) / np.sqrt(B.pv.clip(lower=1e-6))
    B = B.assign(z=z / float(np.nanstd(z)))            # pv is over-confident (tournament probit slope ≈ 0.58): use the empirical scale
    snaps = np.sort(B.as_of.unique()); keep = set(snaps[::-1][::6])   # non-overlapping 6-month residuals, counted back from the latest
    B = B[B.as_of.isin(keep)]
    out = []
    for s, g in B.groupby("signal"):
        sp = sn = 0.0
        for v in g.z.to_numpy():
            sp = max(0.0, sp + v - k); sn = max(0.0, sn - v - k)
        if sp > h or sn > h:
            out.append({"signal": s, "family": g.family.iloc[-1], "direction": "better than believed" if sp > h else "worse than believed",
                        "cusum": round(max(sp, sn), 1), "last_settled": str(g.as_of.iloc[-1]), "mean_z_last12": round(float(g.z.tail(12).mean()), 2)})
    return sorted(out, key=lambda r: -r["cusum"])


def forward_guard(today=None):
    today = today or time.strftime("%Y-%m-%d"); out = []
    for sp in glob.glob(os.path.join(paths.RESEARCH, "*", "spec.json")):
        try:
            S = json.load(open(sp))
        except Exception:
            continue
        if not isinstance(S, dict):
            continue
        w = {**(S.get("window") if isinstance(S.get("window"), dict) else {}), **(S.get("windows") if isinstance(S.get("windows"), dict) else {})}
        rd = w.get("read_on_or_after") or w.get("read_not_before") or S.get("read_on_or_after") or S.get("read_date")
        rd = rd[:10] if isinstance(rd, str) else rd
        if not isinstance(rd, str) or not rd[:4].isdigit():
            continue
        if not rd:
            continue
        d = os.path.dirname(sp); seal = __import__("hashlib").sha256(open(sp, "rb").read()).hexdigest()[:16]
        done = os.path.exists(os.path.join(d, "RESULT.json")) or os.path.exists(os.path.join(d, "READ_LEDGER.json"))
        script = next((x for x in ("read.py", "run_forward.py", "test.py") if os.path.exists(os.path.join(d, x))), None)
        days = (pd.Timestamp(rd) - pd.Timestamp(today)).days
        out.append({"name": S.get("name"), "read_on": rd, "days_left": days, "seal": seal, "script": script, "done": done,
                    "status": "done" if done else ("DUE" if days <= 0 else "due soon" if days <= 30 else "waiting")})
    return sorted(out, key=lambda r: r["read_on"])


def health():
    out = {"contract": {}, "nodes": {}, "lake_last_day": None, "ram_free_pct": None, "disk_free_gb": None}
    for p in glob.glob(os.path.join(paths.CONTRACT, "status_*.json")):
        try:
            d = json.load(open(p)); out["contract"][d["stage"]] = {"gate": d["gate"], "at": d["at"]}
        except Exception:
            pass
    try:
        runs = [json.loads(l) for l in open(paths.RUNS).read().splitlines()]
        R = pd.DataFrame([r for r in runs if "node" in r and r.get("state") in ("ok", "fail", "error", "skip")])
        if len(R):
            R["seconds"] = R["secs"].astype(float) if "secs" in R else 0.0
            for n, g in R.groupby("node"):
                last = g.iloc[-1]; med = float(g.seconds.median())
                out["nodes"][n] = {"last": str(last.get("at", "")), "ok": last.get("state") in ("ok", "skip"),
                                   "seconds": float(last.seconds), "median": round(med, 1), "slow": bool(last.seconds > 3 * max(med, 30))}
    except Exception:
        pass
    try:
        out["lake_last_day"] = json.load(open(os.path.join(paths.LAKE, "atoms", "days.json")))[-1]
    except Exception:
        pass
    try:
        mp = subprocess.run(["memory_pressure"], capture_output=True, text=True, timeout=10).stdout
        out["ram_free_pct"] = int([l for l in mp.splitlines() if "free percentage" in l][0].split(":")[1].strip().rstrip("%"))
    except Exception:
        pass
    try:
        out["disk_free_gb"] = round(shutil.disk_usage(paths.LAKE).free / 1e9, 1)
    except Exception:
        pass
    alerts = []
    for s, v in out["contract"].items():
        if v["gate"] != "PASS":
            alerts.append(f"contract {s}: {v['gate']}")
    for n, v in out["nodes"].items():
        if not v["ok"]:
            alerts.append(f"node {n} failed at {v['last']}")
        elif v["slow"]:
            alerts.append(f"node {n} slow: {v['seconds']:.0f}s vs median {v['median']:.0f}s")
    if out["ram_free_pct"] is not None and out["ram_free_pct"] < 20:
        alerts.append(f"RAM free {out['ram_free_pct']} %")
    if out["disk_free_gb"] is not None and out["disk_free_gb"] < 50:
        alerts.append(f"lake disk free {out['disk_free_gb']} GB")
    out["alerts"] = alerts
    return out


def belief_moves(top=5):
    from .beliefs import _load, diff
    B, dates = _load()
    if len(dates) < 2:
        return {}
    return diff(str(dates[-2]), str(dates[-1]), top)


def report(log=print):
    from .beliefs import factors
    day = time.strftime("%Y-%m-%d"); os.makedirs(REPD, exist_ok=True)
    R = {"date": day, "built": time.strftime("%FT%T")}
    for k, f in (("moves", belief_moves), ("drift", drift), ("forward", forward_guard), ("health", health)):
        try:
            R[k] = f()
        except Exception as e:
            R[k] = {"error": repr(e)[:200]}
    try:
        F = factors("book60", 60); R["factors"] = {"last": F["last"], "pct": F["pct"]}
    except Exception as e:
        R["factors"] = {"error": repr(e)[:200]}
    try:
        L = json.load(open(os.path.join(paths.LAKE, "leaderboard.json")))
        R["tournament"] = {"champion": L["champion"], "note": L.get("champion_note"), "test": {f: L["periods"]["2017-26"][f]["logscore"] for f in L["periods"]["2017-26"]}}
    except Exception:
        R["tournament"] = None
    try:
        from .discovery import read as dread
        D = dread(); S = D["batches"][0] if D.get("batches") else None
        surv = [r for r in D.get("rows", []) if r.get("survivor")]
        R["discovery"] = {"batch": S and S["batch"], "survivors": len(surv), "candidates": S and S["candidates"], "spa_p": S and S.get("spa_p"),
                          "top": [r["label"] for r in surv[:5]]}
    except Exception:
        R["discovery"] = None
    alerts = []
    alerts += [f"drift: {d['signal']} {d['direction']} (CUSUM {d['cusum']})" for d in (R["drift"] if isinstance(R["drift"], list) else [])[:10]]
    alerts += [f"forward read DUE: {f['name']} ({f['read_on']})" for f in (R["forward"] if isinstance(R["forward"], list) else []) if f["status"] == "DUE"]
    alerts += (R["health"].get("alerts") or []) if isinstance(R["health"], dict) else []
    R["alerts"] = alerts
    json.dump(R, open(os.path.join(REPD, f"daily_{day}.json"), "w"), indent=1, ensure_ascii=False, default=str)
    json.dump({"built": R["built"], "alerts": alerts}, open(os.path.join(paths.LAKE, "alerts.json"), "w"), indent=1, ensure_ascii=False)
    open(os.path.join(REPD, f"daily_{day}.md"), "w").write(_md(R))
    log("N7.3 report", day, "alerts", len(alerts))
    return R


def _md(R):
    L = [f"# ანალიტიკის დღის რეპორტი · {R['date']}", ""]
    mv = R.get("moves") or {}
    if mv.get("rows"):
        L += [f"## რწმენის 5 ყველაზე დიდი ცვლილება ({mv['a']} → {mv['b']})", ""]
        L += [f"- `{r['signal']}` P(6 თვე) {r['p_a']*100:.0f}% → {r['p_b']*100:.0f}% · {r['why']}" for r in mv["rows"][:5]]
    f = R.get("factors") or {}
    if f.get("last"):
        L += ["", "## ფაქტორების ამინდი (60 დღე)", ""] + [f"- {k}: {v:+.3f} ({f['pct'][k]}-ე პერცენტილი)" for k, v in f["last"].items()]
    t = R.get("tournament")
    if t:
        L += ["", f"## ტურნირი: ჩემპიონი {t['champion']} · {t.get('note') or ''}"]
    d = R.get("discovery")
    if d:
        L += ["", f"## აღმოჩენა: batch {d['batch']} · კანდიდატები {d['candidates']} · გადარჩენილი {d['survivors']} · SPA p {d['spa_p']}"]
    fw = [x for x in (R.get("forward") or []) if isinstance(x, dict) and x["status"] != "done"]
    if fw:
        L += ["", "## forward წაკითხვები", ""] + [f"- {x['name']}: {x['read_on']} ({x['status']}, {x['days_left']} დღე)" for x in fw]
    L += ["", "## ალერტები", ""] + ([f"- {a}" for a in R["alerts"]] or ["- არ არის"])
    h = R.get("health") or {}
    if isinstance(h, dict):
        L += ["", f"## ჯანმრთელობა: ლეიკის ბოლო დღე {h.get('lake_last_day')} · RAM თავისუფალი {h.get('ram_free_pct')} % · დისკი {h.get('disk_free_gb')} GB"]
    return "\n".join(L) + "\n"


def latest():
    fs = sorted(glob.glob(os.path.join(REPD, "daily_*.json")))
    return json.load(open(fs[-1])) if fs else None


if __name__ == "__main__":
    report(); sys.exit(0)
