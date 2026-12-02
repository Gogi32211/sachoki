"""Create + dry-run + seal + commit a forward test for the PASSED sides of one code (same design as TZ_ARROWS_V2_Z2G_FWD).
usage: make_fwd.py CODE up[,dn] [suffix]   → research_out/tz_arrows_v2_<code><suffix>_fwd"""
import os, sys, json, shutil, hashlib, subprocess
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H); ROOT = os.path.dirname(RO)
code, sides = sys.argv[1], sys.argv[2].split(","); sfx = sys.argv[3] if len(sys.argv) > 3 else ""
name = f"TZ_ARROWS_V2_{code}{sfx.upper()}_FWD"; d = f"{RO}/tz_arrows_v2_{code.lower()}{sfx}_fwd"; os.makedirs(d, exist_ok=False)
live = json.load(open(f"{ROOT}/backend/tz_arrows_v2_rules.json"))["codes"][code]
fr = {k: v for k, v in live.items() if k != "status"}; fr["show"] = sides
json.dump({"version": "TZ_ARROWS_V2", "rule": "score = #up − #down families; ↑ ≥ +2, ↓ ≤ −2", "codes": {code: fr}}, open(f"{d}/rules_frozen.json", "w"), indent=1, ensure_ascii=False)
src = open(f"{ROOT}/backend/tz_arrows.py").read().split("\n")
src = [f'"""FROZEN COPY (2026-12-02) of backend/tz_arrows.py for the sealed forward test {name}. Do not edit.'] + [src[0].replace('"""', '', 1)] + src[1:]
src = [l if not l.startswith("RULES = ") else f'RULES = json.load(open(os.path.join(HERE, "rules_frozen.json")))   # FROZEN copy for {name}' for l in src]
open(f"{d}/arrows_frozen.py", "w").write("\n".join(src)); shutil.copy(f"{H}/fwd_test_template.py", f"{d}/test.py")
D = json.load(open(f"{H}/decisions.json"))[code]
arms = [[f"H{i + 1}", s, 1 if s == "up" else -1] for i, s in enumerate(sides)]
seen = "; ".join(f"{'↑' if s == 'up' else '↓'} 2013-21 {D['sides'][s]['E1']['d_mean']:+.2f}/{D['sides'][s]['E1']['d_median']:+.2f} (liq {D['sides'][s]['E1']['liquid_d_mean']:+.2f}), 2022-26 {D['sides'][s]['E2']['d_mean']:+.2f}/{D['sides'][s]['E2']['d_median']:+.2f} (liq {D['sides'][s]['E2']['liquid_d_mean']:+.2f}), {D['sides'][s]['years_ok']}/{D['sides'][s]['years_n']} yrs" for s in sides)
spec = {"name": name, "sealed": "2026-12-02",
 "protocol": f"Protocol v3 (market-excess decides at 0.19). FORWARD-ONLY: {code} rule built with selection on 2004-12 and checked on 2013-21 / 2022-26 (research_out/tz_arrows_v2/RESULT_{code}_auto.json) — those eras are now seen. PASSED under BATCH_RULE.md.",
 "origin": f"User 2026-12-02 'yvela Z … T signalebs satitaod da yvela daamate shesabamisad … damatebiti tanxmoba rom ar gWirdebodes' (batch pre-authorised; same design as TZ_ARROWS_V2_Z2G_FWD, which the user approved). Rule frozen: rules_frozen.json ({code}, show = {sides}) + arrows_frozen.py. {len(fr['families'])} families. Seen (NOT evidence): {seen}.",
 "question": f"On a {code} bar, does each shown arrow out-perform the same-day {code} bars without that arrow over the next 20 sessions, on data after the seal?",
 "data": "Analytics lake (BARS, OUTCOMES.eligible, atoms; nightly) + zone_pcross daily TZ codes. Outcome r20 = close[t+20] / open[t+1] − 1; EX = r20 − same-day mean r20 of all eligible lake bars.",
 "universe": f"PRIMARY all eligible {code} lake bars; liquid-500 point-in-time descriptive; ATR q × band matched Δ descriptive.",
 "tests": {**{a[0]: f"mean over {code} {'↑' if a[1] == 'up' else '↓'} bars of [EX − same-day mean EX of {code} bars without an arrow] {'>' if a[2] > 0 else '<'} 0" for a in arms}, "k": len(arms), "alpha": f"0.05/{len(arms)} one-sided"},
 "arms": arms,
 "windows": {"FORWARD": ["2026-12-02", None], "READ": "2029-12-31 (verdict, ONCE); 2027-12-31 interim = descriptive only (test.py --interim)", "rule": f"only {code} bars dated ≥ 2026-12-02 with a matured 20-day outcome"},
 "first_test": "≥ 300 days and ≥ 100 tickers in each arm at the 2029-12-31 read, else UNDERPOWERED (not NULL)",
 "bar": "per arm, on its claimed side: CONFIRMED = side·Δ ≥ +0.19 AND side·block bound (mean block 20 d) > 0 at alpha AND ≥ 100 days AND ≥ 100 tickers. WEAK = side·Δ ≥ +0.095 AND side·day-cluster bound > 0. Else NULL.",
 "descriptive": "share; raw win %, mean, median; liquid-500 Δ; matched Δ; score dose-response; monthly Δ.",
 "dry_run": "test.py <seal> --dry 2025-01-02 2025-10-31 = pipeline check only (inside the seen 2022-26 era).", "seed": 20261124}
json.dump(spec, open(f"{d}/spec.json", "w"), indent=1, ensure_ascii=False)
open(f"{d}/SPEC.md", "w").write(f"# {name} — sealed 2026-12-02\n\n**Question.** {spec['question']}\n\n- **Rule frozen:** `rules_frozen.json` + `arrows_frozen.py`.\n- **Tests (k = {len(arms)}):** " + " · ".join(f"{a[0]}: {spec['tests'][a[0]]}" for a in arms) +
  f"\n- **Verdict read 2029-12-31, ONCE**; interim 2027-12-31 descriptive (`--interim`). Script refuses earlier.\n- **Bar:** {spec['bar']}\n- **Seen before the seal (not evidence):** {seen}.\n")
seal = hashlib.sha256(open(f"{d}/spec.json", "rb").read()).hexdigest()[:16]
r = subprocess.run(["taskpolicy", "-t", "2", "-l", "2", f"{ROOT}/backend/.venv/bin/python", f"{d}/test.py", seal, "--dry", "2025-01-02", "2025-10-31"], capture_output=True, text=True, cwd=ROOT)
print(r.stdout.strip().split("\n")[-3:], r.stderr.strip()[-300:])
rel = os.path.relpath(d, ROOT)
subprocess.run(["python3", ".claude/skills/sealed-study/scripts/seal.py", rel], cwd=ROOT, check=True, capture_output=True)
files = [f"{rel}/{f}" for f in ("spec.json", "SPEC.md", "rules_frozen.json", "arrows_frozen.py", "test.py", "DRY_2025-01-02_2025-10-31.json") if os.path.exists(f"{d}/{f}")]
subprocess.run(["git", "add", *files], cwd=ROOT, check=True)
subprocess.run(["git", "commit", "-q", "-m", f"research: {name} spec sealed ({seal}) — {code} {'/'.join('↑' if s == 'up' else '↓' for s in sides)} vs same-day {code} without arrow (k={len(arms)}); verdict 2029-12-31, interim 2027-12-31\n\nCo-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>"], cwd=ROOT, check=True)
chk = subprocess.run(["python3", ".claude/skills/sealed-study/scripts/seal.py", rel, "--check"], cwd=ROOT, capture_output=True, text=True)
print(name, seal, chk.stdout.strip().split("\n")[-1])
