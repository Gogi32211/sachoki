"""📊 study cards — research_out/<dir>/card.json for the 📊 კვლევები tab (schema in backend/analytics/studies.py). Reads RESULT.json
(+ the lake for outcome distributions where a study measured lake rows). Never changes a result; re-runnable.
usage: backend/.venv/bin/python research_out/protocol_v2/cards.py [dir ...]   (no args = every study with an adapter)"""
import os, sys, json
import numpy as np
RO = os.path.dirname(os.path.dirname(os.path.abspath(__file__))); ROOT = os.path.dirname(RO)
sys.path.insert(0, os.path.join(ROOT, "backend"))
BEAR = {2008, 2011, 2015, 2016, 2018, 2020, 2022}
WN = ("MINE", "VERIFY", "HOLDOUT")
WL = {"MINE": "2004-12", "VERIFY": "2013-21", "HOLDOUT": "2022-26"}


def R(d):
    return json.load(open(os.path.join(RO, d, "RESULT.json")))


def S(d):
    return json.load(open(os.path.join(RO, d, "spec.json")))


def f(x, nd=2, sign=True):
    if x is None or (isinstance(x, float) and not np.isfinite(x)):
        return "—"
    return (f"{x:+.{nd}f}" if sign else f"{x:.{nd}f}")


def tone(x, lo=0.0):
    return "neutral" if x is None else ("good" if x > lo else "bad")


def years_chart(title, yd, key=None):
    ys = sorted(int(y) for y in yd)
    vals = [(yd[str(y)] if str(y) in yd else yd.get(y)) for y in ys]
    vals = [v.get(key) if isinstance(v, dict) and key else (v if not isinstance(v, dict) else v.get("day_mean", v.get("mean"))) for v in vals]
    return {"kind": "bars", "title": title, "x": [str(y) for y in ys], "values": [None if v is None else round(float(v), 3) for v in vals],
            "marks": [y in BEAR for y in ys], "mark_label": "SPY-ის დათვის წელი", "unit": "pp"}


def win_row(label, rec, key="mean"):
    return [label] + [f(rec.get(w, {}).get(key)) if isinstance(rec.get(w), dict) else f(rec.get(w)) for w in WN]


def base(d, verdict, summary):
    s = S(d)
    return {"name": s["name"], "dir": d, "seal": __import__("hashlib").sha256(open(os.path.join(RO, d, "spec.json"), "rb").read()).hexdigest()[:16],
            "sealed": s.get("sealed"), "question": s.get("question"), "verdict": verdict, "summary": summary, "kpis": [], "charts": [], "notes": []}


# ───────────────────────── distributions from the lake (outcome A_book60, 2004-21 purged windows) ─────────────────────────
_L = {}


def lake():
    if not _L:
        from analytics.engine import Store
        st = Store.get(); N = st.N; days = np.asarray(st.days)
        day = np.asarray(st.day).astype(np.int64); tid = np.asarray(st.tid); A = np.asarray(st.Akind["book60"], np.float64)
        ok = np.asarray(st.elig) & np.isfinite(A) & (np.asarray(st.Mkind["book60"]) >= 0)
        hi = int(np.searchsorted(days, "2021-12-31", side="right")) - 62; lo = int(np.searchsorted(days, "2004-01-02"))
        ok &= (day >= lo) & (day <= hi)
        _L.update(st=st, N=N, day=day, tid=tid, A=A, ok=ok)
    return _L


def qbox(name, x):
    x = x[np.isfinite(x)]
    q = np.percentile(x, [5, 25, 50, 75, 95])
    return {"name": name, "p5": round(q[0], 2), "p25": round(q[1], 2), "p50": round(q[2], 2), "p75": round(q[3], 2), "p95": round(q[4], 2),
            "mean": round(float(x.mean()), 3), "n": int(len(x)), "mean_wo_top1": round(float(np.sort(x)[:len(x) - max(1, len(x) // 100)].mean()), 3)}


def r2_two(a, b):
    """share of outcome variance explained by group membership (a vs b) and signal-to-noise = Δmean / pooled sd."""
    a, b = a[np.isfinite(a)], b[np.isfinite(b)]; x = np.r_[a, b]
    ssb = len(a) * (a.mean() - x.mean()) ** 2 + len(b) * (b.mean() - x.mean()) ** 2; sst = ((x - x.mean()) ** 2).sum()
    return float(ssb / sst), float((a.mean() - b.mean()) / x.std())


# ───────────────────────── adapters ─────────────────────────

def rs_age_v1():
    d = "rs_age_v1"; r = R(d); h2 = r["H2"]["MINE+VERIFY"]
    c = base(d, "2/3 SUPPORTED", "ახალი RS (1-20 დღე) ცუდია; RS, რომელიც 21+ დღე ძლებს, +0.48-ით სჯობს იმავე დღისა და მომენტუმის ახალ RS-ს.")
    L = lake(); st = L["st"]; tid = L["tid"]; N = L["N"]
    rs = np.asarray(st.dense_arr("C:rs")); on = rs == 1; cs = np.r_[True, tid[1:] != tid[:-1]]; s0 = on & (cs | ~np.r_[False, on[:-1]])
    idx = np.arange(N); AGE = np.where(on, idx - np.maximum.accumulate(np.where(s0, idx, 0)) + 1, 0)
    ok, A = L["ok"], L["A"]
    fresh, held = A[ok & (AGE >= 1) & (AGE <= 20)], A[ok & (AGE >= 21)]
    r2, snr = r2_two(held, fresh)
    c["r2"], c["snr"] = round(r2, 5), round(snr, 3)
    c["kpis"] = [{"label": "21+ დღე vs 1-20 (H2)", "value": f(h2["mean"]) + " pp", "tone": "good"},
                 {"label": "წლები პლიუსში", "value": h2["years_sign"], "tone": "good"},
                 {"label": "ბლოკ-bound", "value": f(h2["block_bound"]), "tone": tone(h2["block_bound"])},
                 {"label": "R² (ჯგუფი ხსნის)", "value": f"{100 * r2:.3f} %", "tone": "neutral"},
                 {"label": "სიგნალი / ხმაური", "value": f"{snr:.3f} σ", "tone": "neutral"}]
    bx = r["buckets_X"]
    c["charts"].append({"kind": "lines", "title": "RS-ში დღეები → 60 დღის ჭარბი (იმავე დღე × მომენტუმი)", "x": list(bx), "unit": "pp",
                        "series": [{"name": WL[w], "values": [bx[b][w].get("mean") for b in bx], "dash": ds} for w, ds in zip(WN, ("solid", "dash", "dot"))]})
    c["charts"].append(years_chart("21+ − 1-5 დღე, წლების მიხედვით", r["descriptive"]["by_year_spread"], "spread_21plus_minus_1to5"))
    c["charts"].append({"kind": "box", "title": "განაწილება 2004-21 (60 დღის ჭარბი, pp): ხმაური ეფექტზე ბევრად დიდია",
                        "groups": [qbox("RS 1-20 დღე", fresh), qbox("RS 21+ დღე", held), qbox("RS გატეხილი", A[ok & (rs == 0)])]})
    D = r["descriptive"]
    c["charts"].append({"kind": "table", "title": "21+ − 1-5 რეჟიმების მიხედვით", "cols": ["", *WL.values()],
                        "rows": [[k, *[f(v.get(w)) for w in WN]] for k, v in {**D["spread_by_spy"], **D["spread_by_regime"]}.items()]})
    c["notes"] = ["H3 (ყიდვა ზუსტად მე-20 დღეს): STOP — მუშაობს მდგომარეობა, არა მომენტი.", "Forward: RS_AGE_FWD_V1, წაკითხვა ≥ 2028-02-07 (ნიშნის შემოწმება).",
                  "✅ Brain-ში ჩართულია 2026-11-07: gate_rs_dr_default — RS ითვლება მხოლოდ ≥ 21 დღიდან."]
    p2 = os.path.join(RO, "stats2_demo", "RESULT.json")
    if os.path.exists(p2):
        S2 = json.load(open(p2)); a = S2["A_RS_AGE_held_vs_fresh"]; pw = S2["C_power_RS_AGE_FWD"]
        c["charts"].append({"kind": "table", "title": "Fama-MacBeth (ყველა კონტროლი ერთად: მომენტუმი, EMA200, RSI, ATR, ფასი)", "cols": ["", "კოეფ. pp", "NW t", "დღეები"],
                            "rows": [[w, f(a[w]["b"]), f"{a[w]['nw_t']:.2f}", a[w]["days"]] for w in ("all", "MINE", "VERIFY", "HOLDOUT")] + [["წლები პლიუსში", a["years_pos"], "", ""]]})
        c["charts"].append({"kind": "table", "title": "Forward ტესტის სიმძლავრე (RS_AGE_FWD_V1)", "cols": ["forward დღეები", "მინ. დასანახი ეფექტი (80 %)"],
                            "rows": [[k, f"{v:.2f} pp"] for k, v in pw["MDE_by_days"].items()]})
        c["notes"].append(f"სიმძლავრე: 250 დღეში ნამდვილი +0.48-ის დადასტურების შანსი ~{round(100 * pw['scenarios'][3]['P_meet_bar'])} % — forward NULL აქ ინფორმაციული არ იქნება.")
    return c


def leader_base_v1():
    d = "leader_base_v1"; r = R(d); v = r["H1"]["MINE+VERIFY"]
    c = base(d, "0/3", "„მშვიდი ლიდერი“ +0.13 / +0.49 / +0.68, მაგრამ RS-ზე დამატებით ≈ 0 — ეს RS-ია.")
    c["kpis"] = [{"label": "H1 2004-26 pooled", "value": f(v["mean"]) + " pp", "tone": "good"},
                 {"label": "H1 2004-12 (STOP < +0.25)", "value": f(r["H1"]["MINE"]["mean"]), "tone": "bad"},
                 {"label": "RS-ზე დამატებით (H2)", "value": f(r["H2"]["MINE+VERIFY"]["mean"]), "tone": "bad"},
                 {"label": "ჩამორჩენილი სექტორი (H3)", "value": f(r["H3"]["pooled_diff"]), "tone": "neutral"}]
    c["charts"].append(years_chart("პირველი დღე, წლების მიხედვით (day-mean)", {str(k): v for k, v in r["H1"]["by_year"].items()}))
    D = r["descriptive"]
    rows = [win_row("პირველი დღე", D["EVENT"]), win_row("მდგომარეობა, ნებისმიერი ბარი", D["STATE_any_bar"]),
            win_row("RS-ის ჩართვის დღე", D["RS_only_events"]), win_row("კონტექსტი RS-ის გარეშე", D["context_without_RS_events"])]
    rows += [win_row(k.replace("without_", "− "), v) for k, v in D["leave_one_out"].items()]
    c["charts"].append({"kind": "table", "title": "ნაწილები (ჭარბი, pp)", "cols": ["", *WL.values()], "rows": rows})
    c["charts"].append({"kind": "table", "title": "დინამიკა: შესვლა t+k-ზე", "cols": ["", *WL.values()],
                        "rows": [win_row(f"{k} ისევ მდგომარეობაში", v["still"]) for k, v in D["DEVELOPMENT"].items()] +
                                [win_row(f"{k} გავიდა", v["lost"]) for k, v in D["DEVELOPMENT"].items()]})
    c["charts"].append({"kind": "table", "title": "რეჟიმები", "cols": ["", *WL.values()],
                        "rows": [win_row(k, v) for k, v in {**D["by_spy"], **D["regimes"]}.items()]})
    return c


def regime_all_v1():
    d = "regime_all_v1"; r = R(d); G = r["G"]
    c = base(d, "G FAIL", "რეჟიმის მიხედვით სიგნალის არჩევა 2004-12-დან 2013-21-ში არ მეორდება (403 სიგნალი).")
    c["kpis"] = [{"label": "კორელაცია MINE→VERIFY", "value": f(G["rho"], 3), "tone": "bad"},
                 {"label": "შემთხვევითი კალენდრის მედიანა", "value": f(G["placebo_p50"], 3), "tone": "neutral"},
                 {"label": "p (placebo)", "value": f(G["placebo_p"], 2, False), "tone": "bad"},
                 {"label": "საუკეთესო რეჟიმი მეორდება", "value": f"{100 * G['best_regime_replication']:.0f} % (შემთხვ. 33 %)", "tone": "bad"}]
    top = r.get("top_if_routing", [])[:30]
    c["charts"].append({"kind": "table", "title": "აღწერითი: უჯრები, რომლებიც ორივე პერიოდში ერთ მხარესაა", "cols": ["სიგნალი", "რეჟიმი", "2004-12", "2013-21", "2022-26", "კონტრასტი"],
                        "rows": [[t["atom"], t["regime"], f(t["MINE"]), f(t["VERIFY"]), f(t.get("HOLDOUT")), f(t["contrast"])] for t in top]})
    c["notes"] = ["PHYS:S0 / FUCHSIA_RL / wyc NEUTRAL სტრიქონები ბათილია (warm-up არტეფაქტი, გასწორდა 2026-11-07)."]
    return c


def regime_split_v1():
    d = "regime_split_v1"; r = R(d); a = R("regime_analog_v1")
    c = base(d, "0/12", "რეჟიმი წყვეტს, რომელი სიგნალი მუშაობს: მშვიდზე Coil/HB15, სტრესში Washout/G3 (post-hoc).")
    keys = [k for k in r if k.startswith(("S", "CONTROL")) and isinstance(r[k], dict) and "STRESS" in r[k]]
    rows = []
    for k in keys:
        an = a.get(k, {}).get("ANALOG", {}).get("mean")
        rows.append([k.split("_", 1)[1] if "_" in k else k, f(an), f(r[k]["STRESS"]["SEG"]["mean"]), f(r[k]["BROAD"]["SEG"]["mean"]),
                     r[k]["STRESS"].get("verdict") or "—", r[k]["BROAD"].get("verdict") or "—"])
    c["charts"].append({"kind": "table", "title": "სიგნალი × რეჟიმი (60 დღის ჭარბი, 2004-21)", "cols": ["", "დღევანდელის მსგავსი", "სტრესი", "ფართო ზრდა", "სტრესი ვერდ.", "ფართო ვერდ."], "rows": rows})
    return c


def regime_analog_v1():
    d = "regime_analog_v1"; r = R(d)
    c = base(d, "0/6", "დღევანდელის მსგავს ბაზარზე შემობრუნების setup-ები ისტორიულად ყველაზე ცუდად მუშაობდა.")
    rows = [[k, f(v["ANALOG"]["mean"]), f(v["FAR"]["mean"]), f(v["MINE_ANALOG"]["mean"]), f(v["VERIFY_ANALOG"]["mean"]),
             f((v.get("placebo") or {}).get("pct_of_analog"), 2, False), v.get("verdict") or "კონტროლი"] for k, v in r.items() if isinstance(v, dict) and "ANALOG" in v]
    c["charts"].append({"kind": "table", "title": "ანალოგი vs შორს", "cols": ["", "ანალოგი", "შორს", "2004-12", "2013-21", "placebo pct", "ვერდიქტი"], "rows": rows})
    return c


def furie_generic(d, h_keys, verdict, summary):
    r = R(d); c = base(d, verdict, summary)
    rows = []
    for h in h_keys:
        rec = r[h]; rows.append([h] + [f(rec[w].get("mean")) for w in WN] + [rec["MINE+VERIFY"].get("years_sign", "—"), rec["verdict"]])
    c["charts"].append({"kind": "table", "title": "ჰიპოთეზები", "cols": ["", *WL.values(), "წლები", "ვერდიქტი"], "rows": rows})
    c["charts"].append(years_chart(f"{h_keys[0]} წლების მიხედვით", {str(k): v for k, v in r[h_keys[0]]["by_year"].items()}))
    rg = r[h_keys[0]].get("by_spy_regime")
    if rg:
        names = list(next(iter(rg.values())).keys())
        c["charts"].append({"kind": "table", "title": "SPY რეჟიმი (day-mean)", "cols": ["", *WL.values()],
                            "rows": [[n] + [f(rg[w][n].get("day_mean")) for w in WN] for n in names]})
    c["kpis"] = [{"label": h_keys[0] + " pooled", "value": f(r[h_keys[0]]["MINE+VERIFY"]["mean"]) + " pp", "tone": tone(r[h_keys[0]]["MINE+VERIFY"]["mean"])},
                 {"label": "ვერდიქტი", "value": verdict, "tone": "bad"}]
    return c


ADAPTERS = {
    "rs_age_v1": rs_age_v1, "leader_base_v1": leader_base_v1, "regime_all_v1": regime_all_v1, "regime_split_v1": regime_split_v1,
    "regime_analog_v1": regime_analog_v1,
    "furie_quiet_v1": lambda: furie_generic("furie_quiet_v1", ["H1_QUIET", "H2_ORDER"], "0/2 STOP", "R²-ის დინამიკა (ხმაური → წესრიგი) edge-ს არ იძლევა."),
    "furie_align4_v1": lambda: furie_generic("furie_align4_v1", ["H1_TR", "H2_TURN64"], "0/2 STOP", "↑↑↑↑-ის პირველი ბარი ისევ მცირე მინუსია; მდგომარეობა ციმციმებს."),
    "furie_u64_v1": lambda: furie_generic("furie_u64_v1", ["H1_U64", "H2_BEND_OVER_DOWN"], "0/2 STOP", "64-იანის „U-შემობრუნება“ ხმაურია; შემობრუნება მხოლოდ უკან ყურებით ჩანს."),
}

def main():
    todo = sys.argv[1:] or list(ADAPTERS)
    for d in todo:
        c = ADAPTERS[d]()
        json.dump(c, open(os.path.join(RO, d, "card.json"), "w"), ensure_ascii=False, indent=1, default=float)
        print("card", d, len(c["charts"]), "charts", c.get("r2"))


# ───────────────────────── generic adapter (every other study; heuristic over RESULT.json + the study's markdown) ─────────────────────────
import re, glob

YR = re.compile(r"^(19|20)\d\d$")


def _md_text(d, name):
    cands = [os.path.join(RO, d, "RESULT.md")] + sorted(glob.glob(os.path.join(RO, d, "*.md")))
    cands += [os.path.join(RO, f"{name}.md")]
    for p in cands:
        if os.path.exists(p) and not p.endswith("SPEC.md") and not p.endswith("SPEC_FWD.md"):
            try:
                return os.path.basename(p), open(p).read()[:30000]
            except Exception:
                pass
    return None, ""


def _num(v):
    if isinstance(v, (int, float)) and not isinstance(v, bool) and np.isfinite(v):
        return float(v)
    if isinstance(v, dict):
        for k in ("mean", "day_mean", "delta", "diff", "estimate", "median"):
            if isinstance(v.get(k), (int, float)) and not isinstance(v.get(k), bool):
                return float(v[k])
    return None


def _hyp_rows(R):
    rows = []
    def walk(x, path, depth):
        if not isinstance(x, dict) or depth > 4:
            return
        v = x.get("verdict")
        if isinstance(v, str) and path and path[-1] not in ("MINE+VERIFY", "pooled", "verdict_v2"):
            mv = x.get("MINE+VERIFY") if isinstance(x.get("MINE+VERIFY"), dict) else {}
            pooled = _num(mv) if mv else _num(x)
            rows.append([" › ".join(path[-2:]), *[f(_num(x.get(w))) for w in WN], f(pooled),
                         mv.get("years_sign") or x.get("years_sign") or x.get("years") if isinstance(mv.get("years_sign") or x.get("years_sign") or x.get("years"), str) else "—",
                         f(mv.get("block_bound", x.get("block_bound"))) if isinstance(mv.get("block_bound", x.get("block_bound")), (int, float)) else "—", v])
            return
        for k, y in x.items():
            if k in ("descriptive", "by_year", "by_spy_regime", "bands", "spec", "contract"):
                continue
            walk(y, path + [str(k)], depth + 1)
    walk(R, [], 0)
    return rows[:24]


def _year_series(R):
    found = []
    def walk(x, path, depth):
        if len(found) >= 2 or depth > 6:
            return
        if isinstance(x, dict) and x:
            ks = list(x.keys())
            if sum(bool(YR.match(str(k))) for k in ks) >= max(5, int(0.8 * len(ks))):
                vals = {str(k): _num(v) for k, v in x.items() if YR.match(str(k))}
                if sum(v is not None for v in vals.values()) >= 5:
                    found.append((" › ".join(path[-2:]) or "წლები", vals)); return
            for k, y in x.items():
                walk(y, path + [str(k)], depth + 1)
    walk(R, [], 0)
    return found


def generic(d):
    s = S(d); name = s.get("name", d)
    R = {}
    try:
        R = R_(d)
    except Exception:
        pass
    mdname, md = _md_text(d, name)
    title = md.splitlines()[0].lstrip("# ").strip() if md else ""
    verdict = None
    if isinstance(R, dict) and R.get("k_pass") is not None:
        verdict = f"{R['k_pass']}/{(s.get('tests') or {}).get('k', '?')}"
    elif "—" in title:
        verdict = title.split("—", 1)[1].split("(")[0].strip()[:40]
    summ = ""
    for line in md.splitlines()[1:]:
        t = line.strip()
        if t and not t.startswith(("|", "#", "---")):
            summ = re.sub(r"\*\*|`", "", t)[:400]; break
    c = {"name": name, "dir": d, "seal": __import__("hashlib").sha256(open(os.path.join(RO, d, "spec.json"), "rb").read()).hexdigest()[:16],
         "sealed": s.get("sealed"), "question": s.get("question"), "verdict": verdict, "summary": summ, "kpis": [], "charts": [], "notes": [],
         "generic": True, "result_md": md, "result_md_name": mdname}
    rows = _hyp_rows(R) if isinstance(R, dict) else []
    if rows:
        c["charts"].append({"kind": "table", "title": "ჰიპოთეზები (ავტომატურად RESULT.json-იდან)", "cols": ["", *WL.values(), "pooled", "წლები", "bound", "ვერდიქტი"], "rows": rows})
        npass = sum(str(r[-1]).upper() in ("SUPPORTED", "PASS", "CONFIRMED", "HOLDS") for r in rows)
        c["kpis"] = [{"label": "ჰიპოთეზები", "value": str(len(rows)), "tone": "neutral"},
                     {"label": "გავიდა", "value": str(npass), "tone": "good" if npass else "bad"}]
    for t, vals in _year_series(R) if isinstance(R, dict) else []:
        ys = sorted(vals)
        c["charts"].append({"kind": "bars", "title": f"წლების მიხედვით — {t}", "x": ys, "values": [None if vals[y] is None else round(vals[y], 3) for y in ys],
                            "marks": [int(y) in BEAR for y in ys], "mark_label": "SPY-ის დათვის წელი", "unit": ""})
    if "FWD" in name.upper():
        w = s.get("windows") or s.get("window") or {}
        info = [[k, v if isinstance(v, str) else " … ".join(map(str, v)) if isinstance(v, list) and all(isinstance(x, str) for x in v) else json.dumps(v, ensure_ascii=False)[:120]]
                for k, v in (w.items() if isinstance(w, dict) else [])]
        bar = s.get("bar") or s.get("pass")
        if bar:
            info.append(["ზღვარი", str(bar)[:300]])
        if info:
            c["charts"].append({"kind": "table", "title": "Forward: ფანჯარა, წაკითხვა, ზღვარი", "cols": ["", ""], "rows": info})
        pa = os.path.join(RO, "fwd_power_audit", "RESULT.json")
        if os.path.exists(pa):
            for r in json.load(open(pa))["rows"]:
                if name.upper() in r["study"].upper():
                    c["charts"].append({"kind": "table", "title": "სიმძლავრე (FWD power audit 2026-11-07)", "cols": ["", ""],
                                        "rows": [["მინ. დასანახი ეფექტი (80 %)", f"{r['MDE']:.2f} pp"], ["ზღვარი", f"{r['bar']:.2f}"],
                                                 ["შანსი, თუ ნამდვილი = ზღვარს", "—" if r["P_if_true_eq_bar"] is None else f"{round(100 * r['P_if_true_eq_bar'])} %"],
                                                 ["შეფასება", {"UNDERPOWERED": "სიმძლავრე არ ჰყოფნის — NULL ინფორმაციული არ არის", "WEAK": "სუსტი, მაგრამ შანსი აქვს", "OK": "საკმარისი"}[r["verdict"]]],
                                                 ["დაშვება", r["note"]]]})
                    c["kpis"].append({"label": "მინ. დასანახი ეფექტი", "value": f"{r['MDE']:.2f} pp", "tone": "bad" if r["verdict"] == "UNDERPOWERED" else "neutral"})
                    break
        if not md:
            c["verdict"] = c["verdict"] or "forward — ჯერ არ წაკითხულა"
    if not rows and not md and not c["charts"]:
        c["notes"].append("ამ კვლევას შედეგის ფაილი საქაღალდეში არ აქვს — შედეგი შეიძლება სხვა ფაილშია (research_out/*.md) ან კვლევა დაუსრულებელია.")
    return c


def R_(d):
    for fn in ("RESULT.json", "READ_LEDGER.json"):
        p = os.path.join(RO, d, fn)
        if os.path.exists(p):
            return json.load(open(p))
    return {}


def all_generic():
    L = json.load(open(os.path.join(RO, "protocol_v2", "ledger.json"))); n = 0
    for r in L:
        d = r["dir"]
        if d in ADAPTERS or not os.path.exists(os.path.join(RO, d, "spec.json")):
            continue
        try:
            c = generic(d)
        except Exception as e:
            print("FAIL", d, repr(e)[:120]); continue
        json.dump(c, open(os.path.join(RO, d, "card.json"), "w"), ensure_ascii=False, indent=1, default=float); n += 1
    print("generic cards", n)


if __name__ == "__main__":
    if sys.argv[1:] == ["--all"]:
        sys.argv = sys.argv[:1]; main(); all_generic()
    else:
        main()
