"""ROW_TIERS_DESC — L5 row (bar_line5) tokens → tiers ✗✗ −2 / ✗ −1 / · 0 / ✓ +1 / ✓✓ +2 (user 2026-11-29: "erti xazi … kargi da cudi
gamovarchiot … qulebs mivanichebt"). Descriptive, Analytics lake /api/analytics/eval (Book60 = Book21 A2, day-mean).
Tier rule fixed BEFORE the run, on 2004-12 (P1) and 2013-21 (P2) day-means (mean of yearly day-means, years weighted by days):
  ✓✓ P1 ≥ +0.5 and P2 ≥ +0.5 · ✓ P1 > 0 and P2 > 0 and 2004-21 ≥ +0.19 · ✗✗ P1 ≤ −0.5 and P2 ≤ −0.5 · ✗ P1 < 0 and P2 < 0 and 2004-21 ≤ −0.19 · else 0.
2022-26 shown as the check (not used for the tier)."""
import json, sys, urllib.request
TOK = sys.argv[1:] or None
def ev(atom):
    q = json.dumps({"terms": [{"atom": atom}], "from": "2004-01-01", "to": "2026-12-31", "who": "claude:ROW_TIERS_DESC L5"}).encode()
    r = json.load(urllib.request.urlopen(urllib.request.Request("http://127.0.0.1:8080/api/analytics/eval", q, {"Content-Type": "application/json"}), timeout=600))
    return r["kinds"]["book60"]
def per(b, lo, hi):
    ys = [(v["day_mean"], v["days"]) for y, v in b["years"].items() if lo <= int(y) <= hi and v.get("days")]
    w = sum(d for _, d in ys); return round(sum(m * d for m, d in ys) / w, 3) if w else None
toks = json.load(open("tokens.json"))
out = []
for t in toks:
    b = ev(f"bar_line5:{t}")
    p1, p2, p3, pp = per(b, 2004, 2012), per(b, 2013, 2021), per(b, 2022, 2026), per(b, 2004, 2021)
    if p1 is None or p2 is None: tier = 0
    elif p1 >= .5 and p2 >= .5: tier = 2
    elif p1 > 0 and p2 > 0 and pp >= .19: tier = 1
    elif p1 <= -.5 and p2 <= -.5: tier = -2
    elif p1 < 0 and p2 < 0 and pp <= -.19: tier = -1
    else: tier = 0
    row = {"token": t, "n": b["n"], "days": b["days"], "tickers": b["tickers"], "win": b["win"], "median": b["median"], "day_mean": b["day_mean"],
           "P1": p1, "P2": p2, "P3": p3, "P12": pp, "years_pos": b["years_pos"], "tier": tier}
    out.append(row); print(json.dumps(row, ensure_ascii=False), flush=True)
json.dump(out, open("l5_tiers.json", "w"), indent=1, ensure_ascii=False)
