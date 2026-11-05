"""🤖 AUTORESEARCH harness (2026-11-05, user: "an analyst free from us that invents theories and algorithms itself").

The research-agent skill (an LLM) does only two creative things: it writes an idea card and a causal features.py that
turns raw data into EVENTS (sym, d, arm). Everything that touches outcomes is this file, fixed and deterministic, so the
agent cannot tune, peek or move a threshold:

  guard            is the machine free for one heavy job (16 GB)?
  new <slug>       new study dir research_out/ar_NNN_<slug>/ from templates (spec.json, features.py)
  contract <dir>   run features.py twice (full + --until 2010-06-30) — events before the cut must be IDENTICAL (catches
                   pivots, centred windows, full-sample z-scores); source lint (no outcome / negative-shift tokens);
                   duplicates, years, arm sizes. Fail-closed → CONTRACT.json
  seal <dir>       hash features.py + events into spec.json, write SPEC.md, git commit, seal.py --check
  run <dir>        MINE screen 2004-12 on a Book21 that ENDS 2012-12-31 (no later outcome is computed at all) →
                   only arms passing the screen go to VERIFY 2013-21 (standard Book21, last 2021-09-30), each VERIFY
                   test bets alpha from ONE global alpha-investing wealth (alpha_ledger.json) → RESULT.json/md, journal,
                   queue, LEDGER, commit
  report           REPORT.md + status.json (what was tried, killed, survived; wealth)

🔒 VAULT: 2022-26 outcomes are never computed here (Book21 last ≤ 2021-09-30 is asserted); the holdout is opened only by
a separate quarterly step, and the final judge of any AUTO_CANDIDATE is a sealed forward read on live data.
🧠 The Brain is never touched: a candidate becomes a Brain proposal only via the brain-proposal skill + the user's ✅."""
import os, sys, json, glob, hashlib, re, subprocess, time, datetime, shutil, gc

H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H); ROOT = os.path.dirname(RO)
PY = os.path.join(ROOT, "backend", ".venv", "bin", "python")
SEAL_PY = os.path.join(ROOT, ".claude", "skills", "sealed-study", "scripts", "seal.py")
QUEUE, ALPHA, JOURNAL = (os.path.join(H, f) for f in ("queue.json", "alpha_ledger.json", "journal.json"))
MINE = ("2004-01-02", "2012-12-31"); VERIFY = ("2013-01-02", "2021-12-31"); VAULT_LAST = "2021-09-30"
CUT = "2010-06-30"                                 # causality cut for the --until re-run
SCREEN = dict(delta=0.25, p=0.10, years=5, days=100, tickers=50, n=300)            # MINE: a screen, not a claim
CONFIRM = dict(delta=0.30, years=6, share=0.35, days=200, tickers=100, robust=0.15)  # VERIFY: the claim, at alpha_j
W0, PAYOUT, BET, CAP = 0.025, 0.025, 0.20, 0.01   # alpha-investing (Foster-Stine): mFDR ≤ 0.05 over ALL autonomous tests
K_MAX = 3
FORBID = [r"shift\(\s*-", r"\bA2\b", r"\bR2\b", r"\.ret\(", r"trail_", r"\.adj\(", r"book2", r"Book2", r"outcomes",
          r"n11_", r"RESULT", r"\bfwd", r"future", r"lead\(", r"center\s*=\s*True", r"forward_", r"ret_fwd", r"\bmfe", r"\bmae\b"]
now = lambda: datetime.datetime.now().strftime("%Y-%m-%d %H:%M")
jload = lambda p, d: json.load(open(p)) if os.path.exists(p) else d
jdump = lambda o, p: json.dump(o, open(p, "w"), indent=1, ensure_ascii=False, default=str)


def sh(*a, **kw):
    return subprocess.run(list(a), capture_output=True, text=True, cwd=ROOT, **kw)


# ───────────────────────────────────────── guard ─────────────────────────────────────────
def guard():
    busy = []
    for pat in ("update_all.sh", "update_intraday_db.py", "/test.py ", "harness.py run", "discovery", "orchestrator run"):
        r = sh("pgrep", "-fl", pat)
        mine = [l for l in r.stdout.splitlines() if str(os.getpid()) not in l.split()[0] and "pgrep" not in l]
        if mine: busy.append(f"{pat}: {mine[0][:80]}")
    m = re.search(r"free percentage:\s*(\d+)%", sh("memory_pressure").stdout); free = int(m.group(1)) if m else -1
    if 0 <= free < 25: busy.append(f"memory free {free}% < 25%")
    print(json.dumps({"ok": not busy, "busy": busy, "mem_free_pct": free}))
    return not busy


# ───────────────────────────────────────── new ─────────────────────────────────────────
SPEC_T = {"name": "", "sealed": "", "protocol": "v2.1-auto (research_out/autoresearch/harness.py)", "author": "research-agent (autonomous)",
          "idea_id": "", "question": "", "mechanism": "who loses money to whom, and why it should persist", "source": "",
          "data": [], "features": "plain-language definition of every arm (what is computed, from which columns, lags)",
          "universe": "all", "tests": {"arms": {"H1_name": {"side": 1, "definition": ""}}, "k": 1, "alpha": "alpha-investing, see bar"},
          "windows": {"MINE": list(MINE), "VERIFY": list(VERIFY), "HOLDOUT": "2022-26 vault — not computed by this study"},
          "first_test": f"MINE screen: side·Δ ≥ {SCREEN['delta']} pp, block-bootstrap p ≤ {SCREEN['p']}, ≥ {SCREEN['years']}/9 years, "
                        f"≥ {SCREEN['days']} days, ≥ {SCREEN['tickers']} tickers, ≥ {SCREEN['n']} events; a failed screen = STOP for that arm",
          "bar": f"VERIFY: side·Δ ≥ {CONFIRM['delta']} pp, block p ≤ alpha_j (global alpha-investing wealth), MINE sign = VERIFY sign, "
                 f"≥ {CONFIRM['years']}/9 years, max year share ≤ {CONFIRM['share']}, ≥ {CONFIRM['days']} days, ≥ {CONFIRM['tickers']} tickers, "
                 f"Δ without the top-20 tickers and 1/99-trimmed Δ ≥ {CONFIRM['robust']} → AUTO_CANDIDATE (forward seal next); else NULL",
          "measure": "A2 = Book21 excess vs date × price band × ATR-quintile opportunity set (trail_v2, 60 bars, 15 bp); "
                     "Δ = mean A2(arm) − mean A2(universe ∖ arm), day sums, stationary block bootstrap (mean block 20 d)",
          "seed": 20261124, "features_sha256": "", "events_sha256": "", "contract": ""}

FEAT_T = '''"""{name} — features (NO outcomes). Writes EVENTS: one row per (sym, d, arm) where the arm condition holds on the
CLOSE of day d (entry is the next open, Book21 does that). Must be causal: with --until D it may read only bars ≤ D and
must produce exactly the same events up to D (the harness checks this). Optional universe rows: arm == "__universe__".
usage: python features.py --out data/events.parquet [--until YYYY-MM-DD]"""
import argparse, duckdb, pandas as pd
ap = argparse.ArgumentParser(); ap.add_argument("--out", required=True); ap.add_argument("--until", default="2026-12-31")
a = ap.parse_args()
STITCHED = "/Volumes/QUANT_RESEARCH/source_data/hist_1d/bars_hist_2026_stitched.parquet"
B = duckdb.sql(f"""select sym, ticker, d, open, high, low, close, volume, atr_14, rsi_14, avg_vol_20d
                   from '{{STITCHED}}' where d <= '{{a.until}}' and d >= '2003-09-01' order by ticker, d""").df()
# … compute per ticker with groupby(...).shift(+k) / rolling(..) only (no negative shifts, no centred windows,
#   no full-sample statistics — use expanding() or a fixed constant; rank ties broken by sym: order by x, sym) …
E = B.loc[[], ["sym", "d"]].assign(arm="H1_name")
E[["sym", "d", "arm"]].drop_duplicates().to_parquet(a.out, index=False)
print("events", len(E))
'''


def new(slug):
    slug = re.sub(r"[^a-z0-9_]", "_", slug.lower()).strip("_")[:40]
    n = 1 + max([int(m.group(1)) for p in glob.glob(f"{RO}/ar_*") if (m := re.match(r"ar_(\d+)_", os.path.basename(p)))] or [0])
    d = os.path.join(RO, f"ar_{n:03d}_{slug}"); os.makedirs(f"{d}/data")
    sp = dict(SPEC_T, name=f"AR_{n:03d}_{slug.upper()}"); jdump(sp, f"{d}/spec.json")
    open(f"{d}/features.py", "w").write(FEAT_T.format(name=sp["name"]))
    open(f"{d}/.gitignore", "w").write("data/\n")
    print(d); return d


# ───────────────────────────────────────── contract ─────────────────────────────────────────
def _events(path):
    import pandas as pd
    E = pd.read_parquet(path)
    assert {"sym", "d", "arm"} <= set(E.columns), f"events need sym, d, arm — got {list(E.columns)}"
    E["d"] = E.d.astype(str).str[:10]; E["sym"] = E.sym.astype(str); E["arm"] = E.arm.astype(str); return E


def contract(d):
    import pandas as pd
    d = os.path.abspath(d); sp = json.load(open(f"{d}/spec.json")); fails, warn, info = [], [], {}
    src = open(f"{d}/features.py").read()
    code = re.sub(r'"""[\s\S]*?"""', "", src); code = "\n".join(l.split("#")[0] for l in code.splitlines())
    hits = [p for p in FORBID if re.search(p, code)]
    if hits: fails.append(f"forbidden tokens in features.py: {hits}")
    arms = sp["tests"]["arms"]; k = len(arms)
    if k > K_MAX or sp["tests"].get("k") != k: fails.append(f"k must equal the number of arms and be ≤ {K_MAX} (k={sp['tests'].get('k')}, arms={k})")
    if any(a.get("side") not in (1, -1) for a in arms.values()): fails.append("every arm needs side +1 (booster) or −1 (veto)")
    t0 = time.time()
    r1 = sh(PY, f"{d}/features.py", "--out", f"{d}/data/events.parquet", timeout=3600)
    info["features_full_s"] = round(time.time() - t0); info["features_stdout"] = r1.stdout[-400:]
    if r1.returncode: fails.append(f"features.py failed: {r1.stderr[-800:]}")
    r2 = sh(PY, f"{d}/features.py", "--out", f"{d}/data/events_until.parquet", "--until", CUT, timeout=3600)
    if r2.returncode: fails.append(f"features.py --until failed: {r2.stderr[-800:]}")
    if not fails:
        E = _events(f"{d}/data/events.parquet"); U = _events(f"{d}/data/events_until.parquet")
        a = set(map(tuple, E[E.d <= CUT][["sym", "d", "arm"]].values)); b = set(map(tuple, U[U.d <= CUT][["sym", "d", "arm"]].values))
        info["causality"] = {"cut": CUT, "full_before_cut": len(a), "until_before_cut": len(b), "only_full": len(a - b), "only_until": len(b - a)}
        if a != b: fails.append(f"LOOKAHEAD: events up to {CUT} change when later bars are removed ({len(a - b)} only in full, {len(b - a)} only in truncated)")
        if len(U[U.d > CUT]): fails.append("--until ignored: events after the cut in the truncated run")
        dup = int(E.duplicated(["sym", "d", "arm"]).sum()); info["duplicates"] = dup
        if dup: fails.append(f"{dup} duplicate (sym, d, arm) rows")
        names = set(E.arm) - {"__universe__"}
        if names != set(arms): fails.append(f"arms in events {sorted(names)} ≠ spec arms {sorted(arms)}")
        if sp.get("universe", "all") != "all" and not (E.arm == "__universe__").any(): fails.append("universe ≠ all but no __universe__ rows")
        yr = E[E.arm != "__universe__"].assign(y=E.d.str[:4]).groupby(["arm", "y"]).size().unstack(0).fillna(0).astype(int)
        info["events_by_year"] = yr.to_dict(); info["events"] = E[E.arm != "__universe__"].groupby("arm").size().to_dict()
        for arm_, n_ in info["events"].items():
            nm = int(((E.arm == arm_) & (E.d >= MINE[0]) & (E.d <= MINE[1])).sum())
            if nm < SCREEN["n"]: warn.append(f"{arm_}: only {nm} raw events in MINE (< {SCREEN['n']}) — screen will likely fail")
        info["date_range"] = [E.d.min(), E.d.max()]
    out = {"verdict": "FAIL" if fails else "PASS", "fails": fails, "warn": warn, "at": now(), **info}
    jdump(out, f"{d}/CONTRACT.json"); print(json.dumps({k: out[k] for k in ("verdict", "fails", "warn")}, ensure_ascii=False))
    return not fails


# ───────────────────────────────────────── seal ─────────────────────────────────────────
def _sha(p): return hashlib.sha256(open(p, "rb").read()).hexdigest()


def seal(d):
    d = os.path.abspath(d); C = jload(f"{d}/CONTRACT.json", {})
    assert C.get("verdict") == "PASS", "contract must PASS before sealing"
    sp = json.load(open(f"{d}/spec.json")); assert sp["question"] and sp["mechanism"] and sp["idea_id"], "question / mechanism / idea_id empty"
    sp["sealed"] = datetime.date.today().isoformat(); sp["features_sha256"] = _sha(f"{d}/features.py")
    sp["events_sha256"] = _sha(f"{d}/data/events.parquet"); sp["contract"] = f"PASS {C['at']} causality {C.get('causality')}"
    jdump(sp, f"{d}/spec.json")
    arms = "\n".join(f"| {k} | {'+ booster' if v['side'] > 0 else '− veto'} | {v['definition']} |" for k, v in sp["tests"]["arms"].items())
    open(f"{d}/SPEC.md", "w").write(
        f"# {sp['name']} — sealed {sp['sealed']} (autonomous)\n\n**Question.** {sp['question']}\n\n**Mechanism.** {sp['mechanism']}\n\n"
        f"**Source.** {sp['source']}\n\n**Features.** {sp['features']}\n\n| arm | side | definition |\n|---|---|---|\n{arms}\n\n"
        f"**Universe.** {sp['universe']}  ·  **k** = {sp['tests']['k']}\n\n**Screen (MINE {MINE[0]}..{MINE[1]}).** {sp['first_test']}\n\n"
        f"**Bar (VERIFY {VERIFY[0]}..{VERIFY[1]}).** {sp['bar']}\n\n**Measure.** {sp['measure']}\n\n"
        f"features.py sha256 `{sp['features_sha256'][:16]}` · events sha256 `{sp['events_sha256'][:16]}` · 2022-26 = vault.\n")
    rel = os.path.relpath(d, ROOT)
    sh("git", "add", "-f", f"{rel}/spec.json", f"{rel}/SPEC.md", f"{rel}/features.py", f"{rel}/CONTRACT.json", f"{rel}/.gitignore")
    msg = f"research(auto): {sp['name']} spec sealed — {sp['question'][:120]} (k={sp['tests']['k']})\n\nCo-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>"
    r = sh("git", "commit", "-m", msg, "--", f"{rel}/spec.json", f"{rel}/SPEC.md", f"{rel}/features.py", f"{rel}/CONTRACT.json", f"{rel}/.gitignore")
    if r.returncode: sys.exit(f"commit failed: {r.stderr or r.stdout}")
    chk = sh(PY, SEAL_PY, rel, "--check"); print(chk.stdout.strip())
    if chk.returncode: sys.exit(f"seal check failed: {chk.stdout} {chk.stderr}")
    s = _sha(f"{d}/spec.json")[:16]; _queue_set(sp["idea_id"], status="sealed", study=os.path.basename(d), seal=s); print("SEAL", s); return s


# ───────────────────────────────────────── run ─────────────────────────────────────────
def _join(bk, syms, dates):
    import numpy as np
    n = bk.n; SYM = bk.B["sym"].astype(str).to_numpy(); D = bk.D
    U_, inv = np.unique(np.r_[SYM, syms], return_inverse=True); fc, qc = inv[:n], inv[n:]
    DAYS = np.unique(D); fd = np.searchsorted(DAYS, D); qd = np.searchsorted(DAYS, dates); okd = qd < len(DAYS)
    okd[okd] &= DAYS[np.minimum(qd, len(DAYS) - 1)][okd] == dates[okd]
    FK = fc.astype(np.int64) * 20000 + fd; ORD = np.argsort(FK, kind="stable"); SK = FK[ORD]
    q = qc.astype(np.int64) * 20000 + np.minimum(qd, len(DAYS) - 1); pos = np.minimum(np.searchsorted(SK, q), n - 1)
    return np.where(okd & (SK[pos] == q), ORD[pos], -1)


def _boot(xa, da, xb, db, nb=5000, mb=20, seed=20261124, block=True):
    """bootstrap distribution of Δ = mean(a) − mean(b) over the calendar of event days (day sums)."""
    import numpy as np
    days = np.unique(np.r_[da, db]); ia, ib = np.searchsorted(days, da), np.searchsorted(days, db)
    sa, wa = np.bincount(ia, xa, len(days)), np.bincount(ia, None, len(days)).astype(float)
    sb, wb = np.bincount(ib, xb, len(days)), np.bincount(ib, None, len(days)).astype(float)
    rng = np.random.default_rng(seed); N = len(days); out = np.empty(nb)
    for b in range(nb):
        if block:
            L = rng.geometric(1 / mb, size=N // 8 + 64); st = rng.integers(N, size=len(L)); cs = np.cumsum(L)
            while cs[-1] < N:
                L = np.r_[L, rng.geometric(1 / mb, size=64)]; st = np.r_[st, rng.integers(N, size=64)]; cs = np.cumsum(L)
            k = np.searchsorted(cs, N) + 1; L, st, cs = L[:k], st[:k], cs[:k]
            ix = ((np.repeat(st, L) + np.arange(cs[-1]) - np.repeat(cs - L, L)) % N)[:N]
        else:
            ix = rng.integers(0, N, N)
        out[b] = sa[ix].sum() / max(wa[ix].sum(), 1e-9) - sb[ix].sum() / max(wb[ix].sum(), 1e-9)
    return out


def _measure(bk, arm_m, base_m, side, win, years):
    import numpy as np, pandas as pd
    idx = np.arange(bk.n); W = bk.in_window(idx, *win); A2 = bk.A2; D = bk.D; tk = bk.tk
    a = arm_m & W; b = base_m & W
    if a.sum() < 20 or b.sum() < 20: return {"n": int(a.sum()), "delta": None, "pass_reason": "too few events"}
    mean = lambda m: float(np.nanmean(A2[m]))
    dl = mean(a) - mean(b); bs = _boot(A2[a], D[a], A2[b], D[b]); p = float((1 + (side * bs <= 0).sum()) / (1 + len(bs)))
    db_ = _boot(A2[a], D[a], A2[b], D[b], nb=2000, block=False); p_day = float((1 + (side * db_ <= 0).sum()) / (1 + len(db_)))
    y = pd.Series(A2[a]).groupby(D[a].astype("U4")).mean() - pd.Series(A2[b]).groupby(D[b].astype("U4")).mean()
    y = y.reindex([str(x) for x in years]).dropna(); pos = (side * y).clip(lower=0)
    # robustness: drop the 20 tickers contributing most to the claimed side; 1/99 trim of arm A2
    contrib = pd.Series(side * A2[a]).groupby(tk[a]).sum().sort_values(ascending=False); top = contrib.index[:20].to_numpy()
    a_nt = a & ~np.isin(tk, top); lo, hi = np.nanpercentile(A2[a | b], [1, 99]); tr = lambda m: float(np.nanmean(np.clip(A2[m], lo, hi)))
    bands = {bl: [int((a & (bk.band == k)).sum()), round(mean(a & (bk.band == k)) - mean(b & (bk.band == k)), 3) if (a & (bk.band == k)).sum() >= 20 else None]
             for k, bl in ((0, "$8-21"), (1, "$21-89"), (2, ">=$89"))}
    return {"n": int(a.sum()), "n_base": int(b.sum()), "arm_A2": round(mean(a), 3), "base_A2": round(mean(b), 3), "delta": round(dl, 3),
            "median_arm": round(float(np.nanmedian(A2[a])), 3), "median_base": round(float(np.nanmedian(A2[b])), 3),
            "p_block": round(p, 5), "p_day": round(p_day, 5), "years": {k: round(float(v), 3) for k, v in y.items()},
            "years_sign": f"{int((side * y > 0).sum())}/{len(y)}", "years_pos": int((side * y > 0).sum()),
            "max_year_share": round(float(pos.max() / max(pos.sum(), 1e-9)), 3), "days": int(len(np.unique(D[a]))), "tickers": int(len(np.unique(tk[a]))),
            "delta_wo_top20": round(mean(a_nt) - mean(b), 3) if a_nt.sum() >= 20 else None, "delta_trim": round(tr(a) - tr(b), 3), "bands": bands}


def _masks(bk, E, sp):
    import numpy as np
    base_ok = bk.ok & np.isfinite(bk.A2); masks = {}; info = {}
    if sp.get("universe", "all") != "all":
        U = E[E.arm == "__universe__"]; ui = _join(bk, U.sym.to_numpy(), U.d.to_numpy()); uni = np.zeros(bk.n, bool); uni[ui[ui >= 0]] = True
        base_ok &= uni; info["universe_rows_on_frame"] = int(uni.sum())
    for arm_ in sp["tests"]["arms"]:
        X = E[E.arm == arm_]; ix = _join(bk, X.sym.to_numpy(), X.d.to_numpy()); m = np.zeros(bk.n, bool); m[ix[ix >= 0]] = True
        masks[arm_] = m & base_ok; info[arm_] = {"events": len(X), "on_frame": int((ix >= 0).sum()), "eligible": int(masks[arm_].sum())}
    return base_ok, masks, info


def run(d):
    d = os.path.abspath(d); sp = json.load(open(f"{d}/spec.json")); rel = os.path.relpath(d, ROOT)
    chk = sh(PY, SEAL_PY, rel, "--check")
    if chk.returncode: sys.exit(f"not sealed: {chk.stdout} {chk.stderr}")
    s16 = _sha(f"{d}/spec.json")[:16]
    assert _sha(f"{d}/features.py") == sp["features_sha256"], "features.py changed after the seal"
    assert _sha(f"{d}/data/events.parquet") == sp["events_sha256"], "events changed after the seal"
    sys.path.insert(0, f"{RO}/protocol_v2")
    import numpy as np, logging; logging.disable(logging.WARNING)
    from book2 import Book21
    t0 = time.time(); log = lambda *a: print(f"[{time.time() - t0:5.0f}s]", *a, flush=True)
    E = _events(f"{d}/data/events.parquet"); arms = sp["tests"]["arms"]
    res = {"name": sp["name"], "seal": s16, "run_at": now(), "stages": {}, "tests": {}}
    _queue_set(sp["idea_id"], status="running")
    # ── MINE: a Book21 that ends 2012-12-31 — later outcomes are never computed in this stage
    bk = Book21(first="2004-01-02", last=MINE[1]); log("MINE book", bk.n, "ok", int(bk.ok.sum()))
    base_ok, masks, info = _masks(bk, E, sp); res["stages"]["MINE_join"] = info; mine = {}
    for arm_, a in arms.items():
        r = _measure(bk, masks[arm_], base_ok & ~masks[arm_], a["side"], MINE, range(2004, 2013)); s = a["side"]
        ok = r.get("delta") is not None and s * r["delta"] >= SCREEN["delta"] and r["p_block"] <= SCREEN["p"] and r["years_pos"] >= SCREEN["years"] \
            and r["days"] >= SCREEN["days"] and r["tickers"] >= SCREEN["tickers"] and r["n"] >= SCREEN["n"]
        r["screen"] = "PASS" if ok else "STOP"; mine[arm_] = r; log("MINE", arm_, r["screen"], "Δ", r.get("delta"), "p", r.get("p_block"), "yrs", r.get("years_sign"), "n", r["n"])
    res["stages"]["MINE"] = mine; del bk; gc.collect()
    go = [k for k, r in mine.items() if r["screen"] == "PASS"]
    AL = jload(ALPHA, {"W0": W0, "payout": PAYOUT, "bet": BET, "cap": CAP, "wealth": W0, "tests": []})
    if go and AL["wealth"] > 1e-4:
        assert VAULT_LAST <= "2021-09-30"
        bk = Book21(first="2004-01-02", last=VAULT_LAST); log("VERIFY book", bk.n)
        base_ok, masks, info = _masks(bk, E, sp); res["stages"]["VERIFY_join"] = info; ver = {}
        for arm_ in go:
            s = arms[arm_]["side"]; aj = min(AL["wealth"] * BET, CAP)
            r = _measure(bk, masks[arm_], base_ok & ~masks[arm_], s, VERIFY, range(2013, 2022))
            rej = r.get("delta") is not None and r["p_block"] <= aj
            ok = rej and s * r["delta"] >= CONFIRM["delta"] and np.sign(r["delta"]) == np.sign(mine[arm_]["delta"]) and r["years_pos"] >= CONFIRM["years"] \
                and r["max_year_share"] <= CONFIRM["share"] and r["days"] >= CONFIRM["days"] and r["tickers"] >= CONFIRM["tickers"] \
                and r["delta_wo_top20"] is not None and s * r["delta_wo_top20"] >= CONFIRM["robust"] and s * r["delta_trim"] >= CONFIRM["robust"]
            cost = 0.0 if rej else aj / (1 - aj); AL["wealth"] = round(AL["wealth"] - cost + (PAYOUT if rej else 0.0), 6)
            AL["tests"].append({"at": now(), "study": sp["name"], "arm": arm_, "alpha_j": round(aj, 6), "p_block": r.get("p_block"), "rejected": bool(rej),
                                "wealth_after": AL["wealth"]})
            r.update(alpha_j=round(aj, 6), alpha_rejected=bool(rej), verdict="AUTO_CANDIDATE" if ok else "NULL"); ver[arm_] = r
            log("VERIFY", arm_, r["verdict"], "Δ", r.get("delta"), "p", r.get("p_block"), "α_j", round(aj, 5), "wealth", AL["wealth"])
        res["stages"]["VERIFY"] = ver; del bk; gc.collect(); jdump(AL, ALPHA)
    elif go:
        res["stages"]["VERIFY"] = "SKIPPED: alpha wealth exhausted"
    for arm_ in arms:
        v = res["stages"].get("VERIFY"); v = v.get(arm_) if isinstance(v, dict) else None
        res["tests"][arm_] = v["verdict"] if v else ("STOP" if mine[arm_]["screen"] == "STOP" else "NULL")
    res["verdict"] = "AUTO_CANDIDATE" if "AUTO_CANDIDATE" in res["tests"].values() else ("NULL" if go else "STOP")
    res["alpha_wealth"] = AL["wealth"]; jdump(res, f"{d}/RESULT.json"); _result_md(d, sp, res)
    J = jload(JOURNAL, []); J.append({"at": now(), "study": os.path.basename(d), "name": sp["name"], "idea_id": sp["idea_id"], "question": sp["question"],
                                      "verdict": res["verdict"], "tests": res["tests"], "mine": {k: {x: v.get(x) for x in ("delta", "p_block", "years_sign", "n")} for k, v in mine.items()},
                                      "verify": {k: {x: v.get(x) for x in ("delta", "p_block", "alpha_j", "years_sign", "n")} for k, v in (res["stages"].get("VERIFY") or {}).items()} if isinstance(res["stages"].get("VERIFY"), dict) else None,
                                      "wealth": AL["wealth"], "minutes": round((time.time() - t0) / 60, 1)})
    jdump(J, JOURNAL); _queue_set(sp["idea_id"], status="done", verdict=res["verdict"])
    sh(PY, f"{RO}/protocol_v2/ledger.py"); report()
    files = [f"{rel}/RESULT.json", f"{rel}/RESULT.md", "research_out/autoresearch/journal.json", "research_out/autoresearch/queue.json",
             "research_out/autoresearch/REPORT.md", "research_out/autoresearch/status.json", "research_out/LEDGER.md"] + \
            (["research_out/autoresearch/alpha_ledger.json"] if os.path.exists(ALPHA) else [])
    sh("git", "add", "-f", *files)
    summ = ", ".join(f"{k} {v}" for k, v in res["tests"].items())
    sh("git", "commit", "-m", f"research(auto): {sp['name']} — {res['verdict']}: {summ}\n\nCo-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>", "--", *files)
    log("DONE", res["verdict"], res["tests"]); return res


def _result_md(d, sp, res):
    L = [f"# {sp['name']} — {res['verdict']} (autonomous, seal `{res['seal']}`)\n", f"**Question.** {sp['question']}\n", f"**Mechanism.** {sp['mechanism']}\n",
         "| arm | side | stage | n | Δ A2 pp | median arm/base | p block | years | days | tickers | verdict |", "|---|---|---|---|---|---|---|---|---|---|---|"]
    for arm_, a in sp["tests"]["arms"].items():
        for st in ("MINE", "VERIFY"):
            r = res["stages"].get(st); r = r.get(arm_) if isinstance(r, dict) else None
            if not r: continue
            v = r.get("screen") if st == "MINE" else f"{r['verdict']} (α_j {r['alpha_j']})"
            L.append(f"| {arm_} | {'+' if a['side'] > 0 else '−'} | {st} | {r['n']} | {r.get('delta')} | {r.get('median_arm')}/{r.get('median_base')} | {r.get('p_block')} | "
                     f"{r.get('years_sign')} | {r.get('days')} | {r.get('tickers')} | {v} |")
    L.append(f"\nAlpha-investing wealth after this study: {res['alpha_wealth']}. 2022-26 not computed (vault). Bands / years / robustness in RESULT.json.\n")
    open(f"{d}/RESULT.md", "w").write("\n".join(L))


# ───────────────────────────────────────── queue / report ─────────────────────────────────────────
def _queue_set(idea_id, **kw):
    Q = jload(QUEUE, [])
    for q in Q:
        if q.get("id") == idea_id: q.update(kw, updated=now())
    jdump(Q, QUEUE)


def report():
    Q = jload(QUEUE, []); J = jload(JOURNAL, []); AL = jload(ALPHA, {"wealth": W0, "tests": []})
    from collections import Counter
    vc = Counter(j["verdict"] for j in J if "verdict" in j); qc = Counter(q.get("status") for q in Q)
    st = {"at": now(), "studies": len([j for j in J if "verdict" in j]), "verdicts": dict(vc), "queue": dict(qc), "alpha_wealth": AL["wealth"],
          "verify_tests": len(AL["tests"]), "candidates": [j for j in J if j.get("verdict") == "AUTO_CANDIDATE"], "last": J[-5:]}
    jdump(st, os.path.join(H, "status.json"))
    L = ["# 🤖 Autoresearch — journal\n", f"{st['studies']} studies · {dict(vc)} · queue {dict(qc)} · alpha wealth {AL['wealth']} (start {W0}) · VERIFY tests {len(AL['tests'])}\n",
         "| when | study | question | verdict | MINE Δ / p | VERIFY Δ / p (α_j) |", "|---|---|---|---|---|---|"]
    for j in reversed(J):
        if "verdict" not in j:
            L.append(f"| {j['at']} | — | {j.get('note', '')} | {j.get('status', '')} | | |"); continue
        m = "; ".join(f"{k} {v['delta']}/{v['p_block']}" for k, v in (j.get("mine") or {}).items())
        v = "; ".join(f"{k} {x['delta']}/{x['p_block']} ({x['alpha_j']})" for k, x in (j.get("verify") or {}).items()) if j.get("verify") else ""
        L.append(f"| {j['at']} | {j['study']} | {j['question'][:90]} | {j['verdict']} | {m} | {v} |")
    L += ["\n## Queue\n", "| id | status | title | priority |", "|---|---|---|---|"] + \
         [f"| {q['id']} | {q.get('status')} | {q.get('title', '')[:90]} | {q.get('priority', '')} |" for q in Q]
    open(os.path.join(H, "REPORT.md"), "w").write("\n".join(L) + "\n"); print(json.dumps({k: st[k] for k in ("studies", "verdicts", "queue", "alpha_wealth")}))


def note(text, status="skipped"):
    J = jload(JOURNAL, []); J.append({"at": now(), "note": text, "status": status}); jdump(J, JOURNAL); report()


if __name__ == "__main__":
    cmd = sys.argv[1] if len(sys.argv) > 1 else ""
    if cmd == "guard": sys.exit(0 if guard() else 3)
    elif cmd == "new": new(sys.argv[2])
    elif cmd == "contract": sys.exit(0 if contract(sys.argv[2]) else 1)
    elif cmd == "seal": seal(sys.argv[2])
    elif cmd == "run": run(sys.argv[2])
    elif cmd == "report": report()
    elif cmd == "note": note(sys.argv[2], sys.argv[3] if len(sys.argv) > 3 else "skipped")
    else: sys.exit(__doc__)
