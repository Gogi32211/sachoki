"""SWING_LAWS_MTF — HTML report from laws_{1W,1D,4H,1H,15M}.json + laws_MTF.json → REPORT.html (Georgian, self-contained, light/dark)."""
import html
import json
import os

H_ = os.path.dirname(os.path.abspath(__file__))
TFS = ["1W", "1D", "4H", "1H", "15M"]
COL = {"1W": 1, "1D": 2, "4H": 3, "1H": 4, "15M": 5}
R = {tf: json.load(open(f"{H_}/laws_{tf}.json")) for tf in TFS}
M = json.load(open(f"{H_}/laws_MTF.json")) if os.path.exists(f"{H_}/laws_MTF.json") else None
N = json.load(open(f"{H_}/laws_1D_NULL.json")) if os.path.exists(f"{H_}/laws_1D_NULL.json") else None
E = lambda s: html.escape(str(s))
f1 = lambda x: "—" if x is None else (f"{x:.1f}" if isinstance(x, float) else str(x))


def line_chart(title, xlabels, series, ylabel, ymin=None, ymax=None, note="", null=None):
    """series: {tf: [y or None]} — inline SVG, one axis, direct end labels, <title> tooltips, + a table view."""
    W, Hh, L, Rm, T, B = 640, 340, 60, 70, 20, 52
    vals = [v for s in series.values() for v in s if v is not None] + [v for v in (null or []) if v is not None]
    lo = ymin if ymin is not None else min(vals); hi = ymax if ymax is not None else max(vals)
    if hi == lo:
        hi = lo + 1
    pad = (hi - lo) * 0.08; lo -= pad if ymin is None else 0; hi += pad
    xs = [L + i * (W - L - Rm) / max(len(xlabels) - 1, 1) for i in range(len(xlabels))]
    y = lambda v: T + (hi - v) / (hi - lo) * (Hh - T - B)
    g = []
    for k in range(5):
        tv = lo + (hi - lo) * k / 4; yy = y(tv)
        g.append(f'<line x1="{L}" x2="{W - Rm}" y1="{yy:.1f}" y2="{yy:.1f}" class="grid"/><text x="{L - 8}" y="{yy + 4:.1f}" class="tick" text-anchor="end">{tv:.0f}</text>')
    for i, xl in enumerate(xlabels):
        g.append(f'<text x="{xs[i]:.1f}" y="{Hh - B + 22}" class="tick" text-anchor="middle">{E(xl)}</text>')
    g.append(f'<text x="{(L + W - Rm) / 2:.0f}" y="{Hh - 6}" class="axis" text-anchor="middle">{E(ylabel)}</text>')
    last_y = []
    if null:
        pts = [(xs[i], y(v)) for i, v in enumerate(null) if v is not None]
        d = " ".join(f"{'M' if j == 0 else 'L'}{px:.1f},{py:.1f}" for j, (px, py) in enumerate(pts))
        g.append(f'<path d="{d}" class="ln nul"/>')
        for i, v in enumerate(null):
            if v is not None:
                g.append(f'<circle cx="{xs[i]:.1f}" cy="{y(v):.1f}" r="4" class="pt nulp"><title>შემთხვევითი (1D, აურეული ბარები) · {E(xlabels[i])}: {v:.1f}</title></circle>')
        last_y.append([pts[-1][1], "შემთხვ.", pts[-1][0]])
    for tf, s in series.items():
        pts = [(xs[i], y(v), v) for i, v in enumerate(s) if v is not None]
        if not pts:
            continue
        d = " ".join(f"{'M' if j == 0 else 'L'}{px:.1f},{py:.1f}" for j, (px, py, _) in enumerate(pts))
        g.append(f'<path d="{d}" class="ln s{COL[tf]}"/>')
        for i, v in enumerate(s):
            if v is not None:
                g.append(f'<circle cx="{xs[i]:.1f}" cy="{y(v):.1f}" r="5.5" class="pt s{COL[tf]}"><title>{E(tf)} · {E(xlabels[i])}: {v:.1f}</title></circle>')
        last_y.append([pts[-1][1], tf, pts[-1][0]])
    last_y.sort()
    for j in range(1, len(last_y)):
        if last_y[j][0] - last_y[j - 1][0] < 18:
            last_y[j][0] = last_y[j - 1][0] + 18
    for yy, tf, xx in last_y:
        g.append(f'<text x="{xx + 10:.1f}" y="{yy + 4:.1f}" class="lab">{E(tf)}</text>')
    legend = "".join(f'<span class="lg"><i class="sw s{COL[tf]}"></i>{E(tf)}</span>' for tf in series) + ('<span class="lg"><i class="sw nulsw"></i>შემთხვევითი (1D, აურეული)</span>' if null else "")
    rows = "".join(f"<tr><th>{E(tf)}</th>" + "".join(f"<td>{f1(v)}</td>" for v in s) + "</tr>" for tf, s in series.items())
    if null:
        rows += "<tr><th>შემთხვევითი</th>" + "".join(f"<td>{f1(v)}</td>" for v in null) + "</tr>"
    table = f'<details><summary>ცხრილი</summary><table class="t"><tr><th></th>{"".join(f"<th>{E(x)}</th>" for x in xlabels)}</tr>{rows}</table></details>'
    return (f'<figure><figcaption>{E(title)}</figcaption><div class="legend">{legend}</div>'
            f'<svg viewBox="0 0 {W} {Hh}" role="img" aria-label="{E(title)}">{"".join(g)}</svg>'
            f'{f"<p class=note>{E(note)}</p>" if note else ""}{table}</figure>')


def tbl(head, rows, cls="t"):
    return f'<table class="{cls}"><tr>{"".join(f"<th>{E(h)}</th>" for h in head)}</tr>' + "".join(
        "<tr>" + "".join(f"<td>{c}</td>" for c in r) + "</tr>" for r in rows) + "</table>"


eras = lambda v: " / ".join(f1(x) for x in v)
up = {tf: R[tf]["legs"]["up"] for tf in TFS}; dn = {tf: R[tf]["legs"]["down"] for tf in TFS}
G = {tf: R[tf]["grammar"] for tf in TFS}
parts = []
# ── header
parts.append(f"""<header><h1>სვინგების კანონზომიერებები — 5 ტაიმფრეიმი</h1>
<p class="lede">LL · HL · HH · LH სტრუქტურა, ასვლა-ჩამოსვლის ანატომია, გადახურება და ტაიმფრეიმებს შორის კავშირები — 2004-2026,
ერთი და იგივე კოდით 1W · 1D · 4H · 1H · 15m-ზე. <b>აღწერაა — განაწილებები და პირობითი სიხშირეები, არა პროგნოზი და არა ყიდვის წესი.</b></p>
<p class="meta">პივოტი = აპის 3-3 წესი (ცნობილია პივოტ + 3 ბარზე) · მონაკვეთი = ზიგზაგი (ზედიზედ ერთი მხარის პივოტებიდან უკიდურესი) ·
ზომა = ATR (Wilder 14, იმავე ტაიმფრეიმის) · ჰორიზონტი = 120 ბარი იმავე ტაიმფრეიმზე · მოვლენები მხოლოდ იმ დღეებში, როცა აქცია
იმ დღის 500 ყველაზე ლიკვიდურს შორისაა · სამი ეპოქა 2004-12 / 2013-21 / 2022-26 ·
ბარები: 1W {R['1W']['bars']:,} · 1D {R['1D']['bars']:,} · 4H {R['4H']['bars']:,} · 1H {R['1H']['bars']:,} · 15m {R['15M']['bars']:,} (15m = 400 ყველაზე ლიკვიდური) ·
შიდადღიური დღე გადაყვანილია დღიურ split-adjusted საფუძველზე.</p></header>""")
# ── summary of laws
s1d = up["1D"]["hold_surface_size_x_retr"]
def nv(path, default=None):
    try:
        x = N
        for k in path:
            x = x[k]
        return x
    except Exception:
        return default
U1 = up["1D"]; NU1 = N["legs"]["up"] if N else None; ND1 = N["legs"]["down"] if N else None
rv = lambda real, null: f"{f1(real)} · <span class=nv>{f1(null)}</span>"
cmp_rows = [
 ["სიჩქარე: 50 % 1-ელ ბარზე → დაბლობი შენარჩუნდა %", rv(U1["hold_by_50pct_touch_bar"]["1"][1], NU1["hold_by_50pct_touch_bar"]["1"][1]), "გეომეტრია"],
 ["სიჩქარე: 50 %-ს არ შეხებია → შენარჩუნდა %", rv(U1["hold_by_50pct_touch_bar"]["never"][1], NU1["hold_by_50pct_touch_bar"]["never"][1]), "გეომეტრია"],
 ["ხანგრძლივობა: მოკლე → გრძელი ასვლა, შენარჩუნდა %", f'{f1(U1["by_leg1_bars"]["hold_%_by_era"][0][1])} → {f1(U1["by_leg1_bars"]["hold_%_by_era"][4][1])} · <span class=nv>{f1(NU1["by_leg1_bars"]["hold_%_by_era"][0][1])} → {f1(NU1["by_leg1_bars"]["hold_%_by_era"][4][1])}</span>', "გეომეტრია"],
 ["≥8 ATR ასვლა + &lt;38.2 % ჩამოსვლა → შენარჩუნდა % (2013-21)", rv(U1["hold_surface_size_x_retr"]["≥8"]["<38.2"][1], NU1["hold_surface_size_x_retr"]["≥8"]["<38.2"][1]), "გეომეტრია"],
 ["ზომის კანონი: ≥8 ATR ასვლის ჩამოსვლა %", rv(U1["hold_surface_size_x_retr"]["≥8"]["retr_median"], NU1["hold_surface_size_x_retr"]["≥8"]["retr_median"]), "ძირითადად გეომეტრია (რეალური ~3-15 pp ნაკლებს აბრუნებს)"],
 ["HL→HL→HL დიდი ასვლის წინ (lift)", rv([r["lift"] for r in U1["pre_structure_big5"]["last3_lows"] if r["seq"] == "HL→HL→HL"][0], [r["lift"] for r in NU1["pre_structure_big5"]["last3_lows"] if r["seq"] == "HL→HL→HL"][0]), "გეომეტრია"],
 ["აქციის წილი შენარჩუნების ვარიაციაში (ICC %)", rv(U1["character_vs_episode_ICC"]["start_holds"]["icc_%"], NU1["character_vs_episode_ICC"]["start_holds"]["icc_%"]), "გეომეტრია (მხოლოდ მერყეობის სხვაობა)"],
 ["ფიბონაჩის სიმკვრივე 61.8 %-ზე", rv(U1["fib_density_ratio_at_level_vs_±1-5%"]["0.618"], NU1["fib_density_ratio_at_level_vs_±1-5%"]["0.618"]), "არც ერთში"],
 ["UP მდგომარეობა გრძელდება ერთ პივოტზე %", rv(G["1D"]["state_transition_%"]["UP (HH+HL)"]["UP (HH+HL)"], nv(["grammar", "state_transition_%", "UP (HH+HL)", "UP (HH+HL)"])), "<b>ბაზარი</b>: აღმავალი ტრენდი +3 pp უფრო მდგრადია"],
 ["DOWN მდგომარეობა გრძელდება %", rv(G["1D"]["state_transition_%"]["DOWN (LH+LL)"]["DOWN (LH+LL)"], nv(["grammar", "state_transition_%", "DOWN (LH+LL)", "DOWN (LH+LL)"])), "<b>ბაზარი</b>: დაღმავალი −2 pp ნაკლებად მდგრადი"],
 ["HL1-ის შემდეგ ისევ HL %", rv(G["1D"]["chain_continue_after_HLn"]["1"]["again_%_all"], nv(["grammar", "chain_continue_after_HLn", "1", "again_%_all"])), "<b>ბაზარი</b>: +3.5 pp"],
 ["4 LL-ის შემდეგ HL %", rv(G["1D"]["hazard_after_k_LL"]["4"]["turn_%_all"], nv(["grammar", "hazard_after_k_LL", "4", "turn_%_all"])), "<b>ბაზარი</b>: +4 pp (მეტი შემობრუნება)"],
 ["≥8 ATR + 78-100 % ჩამოსვლა → შენარჩუნდა % (ეპოქები)", f'{eras(U1["hold_surface_size_x_retr"]["≥8"]["78.6-100"])} · <span class=nv>{eras(NU1["hold_surface_size_x_retr"]["≥8"]["78.6-100"])}</span>', "<b>ბაზარი</b> (2 ეპოქაში): ღრმა ჩამოსვლა დიდი ასვლის შემდეგ შემთხვევითზე უარესია (−12…−18 pp)"],
 ["EMA50-ზე 6 ATR-ის შემდეგ ბრუნდება %", rv(R["1D"]["extension"]["6"]["giveback_q"]["50"], nv(["extension", "6", "giveback_q", "50"])), "<b>ბაზარი</b>: ~4 pp ნაკლებს აბრუნებს (X=2-ზე −11)"],
 ["ვარდნის მოცულობა Q5 → მაღლობი შენარჩუნდა %", rv(dn["1D"]["by_leg1_volume"]["hold_%_by_era"][4][1], ND1["by_leg1_volume"]["hold_%_by_era"][4][1]), "<b>ბაზარი</b>: +4.6 pp"],
 ["ასვლის მოცულობა Q5 → დაბლობი შენარჩუნდა %", rv(U1["by_leg1_volume"]["hold_%_by_era"][4][1], NU1["by_leg1_volume"]["hold_%_by_era"][4][1]), "<b>ბაზარი</b>: +4 pp"],
 ["H-ბარის მოცულობა Q5 → შენარჩუნდა %", rv(U1["by_B_bar_volume"]["hold_%_by_era"][4][1], NU1["by_B_bar_volume"]["hold_%_by_era"][4][1]), "<b>ბაზარი</b>: +2.7 pp"],
]
parts.append(f"""<section><h2>მთავარი დასკვნა: რა არის ბაზრის და რა — შემთხვევითობის</h2>
<p>შემოწმება: ყოველი აქციის დღიური ბარები შემთხვევით რიგში ავურიე (ბარის ფორმა წინა დახურვასთან და მოცულობა რჩება, თანმიმდევრობა
იშლება — არ რჩება ტრენდი, მერყეობის დაჯგუფება, საშუალოსკენ დაბრუნება) და იგივე ანალიზი გავუშვი. <b>რაც აურეულ ბარებზეც ჩნდება,
შემთხვევითობის გეომეტრიაა</b> — ის ნებისმიერ შემთხვევით სვლაზე იქნებოდა. ცხრილში: რეალური · <span class=nv>შემთხვევითი</span> (1D, 2004-26).</p>
{tbl(["კანონი", "რეალური · შემთხვევითი", "ვისია"], cmp_rows)}
<ol class="laws">
<li><b>სვინგების სტატისტიკის დიდი ნაწილი შემთხვევითობის გეომეტრიაა</b>: სიჩქარის, ხანგრძლივობისა და ზომის კანონები, შენარჩუნების ზედაპირი, „რა უძღვის დიდ ასვლას“ — აურეულ ბარებზეც იგივე გამოდის. ესენი ზუსტი ალბათობებია (გამოსადეგია როგორც საზომი), მაგრამ ბაზრის საიდუმლო არ არის.</li>
<li><b>ამიტომაც არის ყველაფერი თვითმსგავსი</b> 1W-დან 15m-მდე — შემთხვევითი სვლა ATR-სა და ბარებში ყველა მასშტაბზე ერთნაირად გამოიყურება.</li>
<li><b>ბაზრის ნამდვილი კვალი მცირეა (2-5 pp), მაგრამ თანმიმდევრული</b>: აღმავალი ტრენდი ცოტა უფრო მდგრადია, დაღმავალი — ნაკლებად; ბევრი LL-ის შემდეგ შემობრუნება ცოტა ხშირია; გადახურება ნაკლებს აბრუნებს (იმპულსი); მძიმე მოცულობის ვარდნის შემდეგ მაღლობი უფრო ხშირად რჩება; დიდ ასვლას ღრმა ჩამოსვლა (78-100 %) შემთხვევითზე უარესად მოსდევს.</li>
<li><b>ფიბონაჩი</b> — არც რეალურში, არც შემთხვევითში.</li>
<li><b>აქციის „ხასიათი“ არ არსებობს</b> ამ ზომებში: ICC რეალურში და შემთხვევითში ერთნაირია.</li>
<li><b>უფროსი ტაიმფრეიმის კონტექსტი</b> უმცროსის სვინგებს თითქმის არ ცვლის (±3 pp) — იხ. ნაწილი 6.</li>
</ol></section>""")
# ── 1 grammar
parts.append("<section><h2>1. სტრუქტურის გრამატიკა</h2>")
ks = list(G["1D"]["hazard_after_k_LL"].keys())
parts.append(line_chart("P(შემდეგი დაბლობი HL-ია) — k ზედიზედ LL-ის შემდეგ", ks, {tf: [G[tf]["hazard_after_k_LL"][k]["turn_%_all"] for k in ks] for tf in TFS}, "k = რამდენი LL იყო ზედიზედ", 35, 70,
                        "ხაზები ბრტყელია: რამდენი LL-იც არ უნდა ყოფილიყო, შემობრუნების შანსი არ იზრდება — „მე-3 LL-ზე შემობრუნდება“ კანონი არ არსებობს.", null=([N['grammar']['hazard_after_k_LL'][k]['turn_%_all'] for k in ks] if N else None)))
ns = list(G["1D"]["chain_continue_after_HLn"].keys())[:9]
parts.append(line_chart("P(შემდეგიც HL-ია) — HLn-ის შემდეგ", ns, {tf: [G[tf]["chain_continue_after_HLn"][k]["again_%_all"] for k in ns] for tf in TFS}, "n = HL-ის ნომერი LL-ის შემდეგ", 35, 70,
                        "ჯაჭვი ყოველ ნაბიჯზე დაახლოებით მონეტის აგდებით გრძელდება — HL3, HL5, HL8 სპეციალური არ არის; 15m-ზე ჯაჭვი უფრო ხშირად წყდება.", null=([N['grammar']['chain_continue_after_HLn'][k]['again_%_all'] for k in ns] if N else None)))
kh = list(G["1D"]["hazard_after_k_HH"].keys())
parts.append(line_chart("P(შემდეგი მაღლობი LH-ია) — k ზედიზედ HH-ის შემდეგ", kh, {tf: [G[tf]["hazard_after_k_HH"][k]["turn_%_all"] for k in kh] for tf in TFS}, "k = რამდენი HH იყო ზედიზედ", 30, 65, null=([N['grammar']['hazard_after_k_HH'][k]['turn_%_all'] for k in kh] if N else None)))
st_names = ["UP (HH+HL)", "DOWN (LH+LL)", "EXPAND (HH+LL)", "CONTRACT (LH+HL)"]
parts.append("<h3>მდგომარეობები: დროის წილი და შენარჩუნება ერთ ახალ პივოტზე</h3>" + tbl(
    ["TF"] + [f"{s} წილი %" for s in st_names] + ["UP → UP %", "DOWN → DOWN %"],
    [[tf] + [f1(G[tf]["state_share_%"].get(s)) for s in st_names] + [f1(G[tf]["state_transition_%"]["UP (HH+HL)"]["UP (HH+HL)"]), f1(G[tf]["state_transition_%"]["DOWN (LH+LL)"]["DOWN (LH+LL)"])] for tf in TFS]))
parts.append("<h3>ეპოქებით (1D): HL-ის შანსი LL-ის შემდეგ, k = 1 … 5</h3>" + tbl(["k", "2004-12", "2013-21", "2022-26", "n"],
             [[k] + [f1(x) for x in G["1D"]["hazard_after_k_LL"][k]["turn_%"]] + [G["1D"]["hazard_after_k_LL"][k]["n"]] for k in ks[:5]]))
parts.append("</section>")
# ── 2 legs
parts.append("<section><h2>2. ასვლა-ჩამოსვლის ანატომია</h2>")
parts.append(tbl(["TF", "ასვლის ზომა ATR (მედიანა · p90 · p95 · p99)", "ასვლის ბარები (მედიანა · p90)", "ჩამოსვლა % (p25 · მედიანა · p75)", "ვარდნის აბრუნება % (მედიანა)", "დაბლობი შენარჩუნდა % (ეპოქები)", "მაღლობი შენარჩუნდა % (ვარდნის შემდეგ)"],
                 [[tf, f"{f1(up[tf]['leg1_size_atr_q']['50'])} · {f1(up[tf]['leg1_size_atr_q']['90'])} · {f1(up[tf]['leg1_size_atr_q']['95'])} · {f1(up[tf]['leg1_size_atr_q']['99'])}",
                   f"{f1(up[tf]['leg1_bars_q']['50'])} · {f1(up[tf]['leg1_bars_q']['90'])}", f"{f1(up[tf]['retr_q']['25'])} · {f1(up[tf]['retr_q']['50'])} · {f1(up[tf]['retr_q']['75'])}",
                   f1(dn[tf]["retr_q"]["50"]), eras(up[tf]["start_holds_%_by_era"]), eras(dn[tf]["start_holds_%_by_era"])] for tf in TFS]))
sl = list(up["1D"]["hold_surface_size_x_retr"].keys())
parts.append(line_chart("ზომის კანონი: ჩამოსვლის მედიანა % ასვლის ზომის მიხედვით", sl, {tf: [up[tf]["hold_surface_size_x_retr"][s]["retr_median"] for s in sl] for tf in TFS}, "ასვლის ზომა (ATR)", 0, 190,
                        "ყველა ტაიმფრეიმზე ერთი და იგივე მონოტონური მრუდი.", null=([N['legs']['up']['hold_surface_size_x_retr'][x]['retr_median'] for x in sl] if N else None)))
rl = ["<38.2", "38.2-50", "50-61.8", "61.8-78.6", "78.6-100"]
rows = []
for s in sl:
    rows.append([s, up["1D"]["hold_surface_size_x_retr"][s]["n"]] + [eras(up["1D"]["hold_surface_size_x_retr"][s][r]) for r in rl])
parts.append("<h3>შენარჩუნების ზედაპირი (1D): დაბლობი 120 ბარში შენარჩუნდა %, 2004-12 / 2013-21 / 2022-26</h3>" + tbl(["ასვლა ATR", "n"] + [f"ჩამოსვლა {r} %" for r in rl], rows))
rows = [[tf] + [eras(up[tf]["hold_surface_size_x_retr"]["≥8"][r]) for r in rl] for tf in TFS]
parts.append("<h3>≥8 ATR ასვლები — ყველა ტაიმფრეიმზე</h3>" + tbl(["TF"] + [f"{r} %" for r in rl], rows))
tl = ["1", "2", "3", "4", "5+", "never"]
parts.append(line_chart("სიჩქარის კანონი: დაბლობი შენარჩუნდა % — რომელ ბარზე შეეხო 50 %-ს H-ის შემდეგ", ["1", "2", "3", "4", "5+", "არასდროს"],
                        {tf: [up[tf]["hold_by_50pct_touch_bar"][k][1] for k in tl] for tf in TFS}, "50 %-ის პირველი შეხება (ბარი)", 0, 60,
                        f"1D-ზე ასვლების {f1(up['1D']['touch_bar_share_%']['1'])} % 50 %-ს უკვე პირველ ბარზე ეხება.", null=([N['legs']['up']['hold_by_50pct_touch_bar'][k][1] for k in tl] if N else None)))
parts.append(line_chart("ხანგრძლივობის კანონი: დაბლობი შენარჩუნდა % — ასვლის ბარების მეხუთედით", ["Q1 (მოკლე)", "Q2", "Q3", "Q4", "Q5 (გრძელი)"],
                        {tf: [x[1] for x in up[tf]["by_leg1_bars"]["hold_%_by_era"]] for tf in TFS}, "ასვლის ხანგრძლივობა", 0, 50, null=([x[1] for x in N['legs']['up']['by_leg1_bars']['hold_%_by_era']] if N else None)))
parts.append(line_chart("მოცულობა ასვლაზე → დაბლობი შენარჩუნდა %", ["Q1 (მცირე)", "Q2", "Q3", "Q4", "Q5 (დიდი)"],
                        {tf: [x[1] for x in up[tf]["by_leg1_volume"]["hold_%_by_era"]] for tf in TFS}, "ასვლის მოცულობა / 20 ბარი მანამდე", 0, 35, null=([x[1] for x in N['legs']['up']['by_leg1_volume']['hold_%_by_era']] if N else None)))
parts.append(line_chart("მოცულობა ვარდნაზე → მაღლობი შენარჩუნდა %", ["Q1 (მცირე)", "Q2", "Q3", "Q4", "Q5 (დიდი)"],
                        {tf: [x[1] for x in dn[tf]["by_leg1_volume"]["hold_%_by_era"]] for tf in TFS}, "ვარდნის მოცულობა / 20 ბარი მანამდე", 0, 35,
                        "მძიმე მოცულობის ვარდნის შემდეგ მაღლობი 2-3-ჯერ უფრო ხშირად რჩება მაღლობად.", null=([x[1] for x in N['legs']['down']['by_leg1_volume']['hold_%_by_era']] if N else None)))
parts.append("<h3>რაც არ მოქმედებს</h3>" + tbl(["TF", "ფიბონაჩის სიმკვრივე 38.2 · 50 · 61.8 · 78.6 (1 = ჩვეულებრივი)", "H-ის ზედა ჩრდილი Q1 → Q5: შენარჩუნება %", "ფორმა (≥4 ATR): აჩქარებული · სწორი · შენელებული — შენარჩუნება % (2013-21)"],
                                                [[tf, " · ".join(f1(up[tf]["fib_density_ratio_at_level_vs_±1-5%"][k]) for k in ("0.382", "0.5", "0.618", "0.786")),
                                                  " → ".join(f1(x[1]) for x in up[tf]["by_B_bar_wick"]["hold_%_by_era"]),
                                                  " · ".join(f1(x[1]) for x in up[tf]["big_legs_by_shape"]["hold_%_by_era"]) if up[tf]["big_legs_by_shape"] else "—"] for tf in TFS]))
parts.append("</section>")
# ── 3 extension
parts.append("<section><h2>3. გადახურება და blow-off</h2>")
xs = ["2", "3", "4", "6", "8"]
parts.append(line_chart("40 ბარში რამდენი ბრუნდება (%), EMA50-ზე X ATR-ით მაღლა ასვლის შემდეგ — მედიანა", [f"{x} ATR" for x in xs],
                        {tf: [R[tf]["extension"][x].get("giveback_q", {}).get("50") for x in xs] for tf in TFS}, "გადახურება EMA50-ზე", 0, 130,
                        "1W-ზე X ≥ 6 იშვიათია (n მცირე), ამიტომ იქ მრუდი ზევით იხრება.", null=([N['extension'][x].get('giveback_q', {}).get('50') for x in xs] if N else None)))
parts.append(tbl(["TF", "X=6: სიხშირე / 1000 ბარი", "X=6: EMA50-მდე ბრუნდება % (ეპოქები)", "X=6: blow-off წილი %", "X=6: ბრუნდება % blow-off · არა", "X=8: ბრუნდება % blow-off · არა"],
                 [[tf, f1(R[tf]["extension"]["6"].get("per_1000_liquid_bars")), eras(R[tf]["extension"]["6"].get("back_to_ema50_%_by_era", [None] * 3)),
                   f1(R[tf]["extension"]["6"].get("blowoff_share_%")), " · ".join(f1(x) for x in R[tf]["extension"]["6"].get("giveback_median_blowoff_vs_not", [None, None])),
                   " · ".join(f1(x) for x in R[tf]["extension"]["8"].get("giveback_median_blowoff_vs_not", [None, None]))] for tf in TFS]))
parts.append("</section>")
# ── 4 pre-structure
parts.append("<section><h2>4. რა უძღვის წინ დიდ ასვლას (ზომით ზედა 5 %)</h2><p>რიცხვი = რამდენჯერ ხშირია ეს თანმიმდევრობა დიდი ასვლის წინ, ვიდრე ნებისმიერი ასვლის წინ (1 = ერთნაირად).</p>")
rows = []
for tf in TFS:
    P = up[tf].get("pre_structure_big5")
    if not P:
        continue
    d = {r["seq"]: r["lift"] for r in P["last3_lows"]}; dh = {r["seq"]: r["lift"] for r in P["last3_highs"]}
    rows.append([tf, f1(P["big_threshold_atr"]), f1(d.get("HL→HL→HL")), f1(d.get("LL→LL→LL")), f1(dh.get("HH→HH→HH")), f1(dh.get("LH→LH→LH")),
                 f"{f1(P['range40_atr_median']['big'])} · {f1(P['range40_atr_median']['all'])}"])
parts.append(tbl(["TF", "დიდი ≥ ATR", "HL→HL→HL", "LL→LL→LL", "HH→HH→HH", "LH→LH→LH", "40-ბარიანი დიაპაზონი ATR: დიდი · ყველა"], rows))
parts.append("<p class=note>მხოლოდ 1W-ზე ჩანს: დიდ კვირეულ ასვლას აღმავალი სტრუქტურა უძღვის (1.2-1.3×), დაღმავალი — იშვიათად (0.5-0.6×). 1D-დან ქვემოთ ≈ 1, ანუ დიდი ასვლის წინ სტრუქტურა ჩვეულებრივია; „შეკუმშვა“ (დიაპაზონი) არც ერთზე არ განსხვავდება.</p></section>")
# ── 5 character
parts.append("<section><h2>5. ხასიათი თუ ეპიზოდი</h2>" + tbl(["TF", "ჩამოსვლის სიღრმე: აქციის წილი ვარიაციაში %", "დაბლობის შენარჩუნება: აქციის წილი %", "ვარდნის აბრუნება: აქციის წილი %", "აქციები"],
                                                             [[tf, f1(up[tf]["character_vs_episode_ICC"].get("retracement", {}).get("icc_%")), f1(up[tf]["character_vs_episode_ICC"].get("start_holds", {}).get("icc_%")),
                                                               f1(dn[tf]["character_vs_episode_ICC"].get("retracement", {}).get("icc_%")), up[tf]["character_vs_episode_ICC"].get("retracement", {}).get("tickers")] for tf in TFS])
             + "<p class=note>ერთი და იგივე აქციის სხვადასხვა ასვლა ერთმანეთს ისევე არ ჰგავს, როგორც სხვადასხვა აქციების — ქცევა კონკრეტულ ეპიზოდს ეკუთვნის (STOCK_CHARACTER_OOS_V1-ის შედეგი 30 მილიონ ბარზე).</p></section>")
# ── 6 MTF
if M:
    parts.append("<section><h2>6. ტაიმფრეიმებს შორის</h2>")
    def ctx_rows(key, lab):
        rows = []
        for nm in ("UP", "CONTRACT", "EXPAND", "DOWN"):
            u = M[key]["up"][nm]; d = M[key]["down"][nm]
            rows.append([nm, f1(u["share_%"]), f1(u["retr_median"]), eras(u["start_holds_%_by_era"]), f1(u["big_legs_≥4ATR_start_holds_%"]), f1(d["retr_median"]), eras(d["start_holds_%_by_era"])])
        return f"<h3>{E(lab)}</h3>" + tbl(["უფროსი TF-ის მდგომარეობა", "ასვლების წილი %", "ჩამოსვლა მედიანა %", "დაბლობი შენარჩუნდა % (ეპოქები)", "≥4 ATR ასვლა: შენარჩუნდა %", "ვარდნის აბრუნება %", "მაღლობი შენარჩუნდა % (ეპოქები)"], rows)
    parts.append(ctx_rows("1D_legs_by_1W_state", "1D მონაკვეთები — წინა დასრულებული კვირის 1W მდგომარეობით"))
    parts.append(ctx_rows("1D_legs_by_own_1D_state", "შედარებისთვის: 1D მონაკვეთები — საკუთარი 1D მდგომარეობით"))
    parts.append(ctx_rows("4H_legs_by_1D_state", "4H მონაკვეთები — წინა დღის 1D მდგომარეობით"))
    parts.append(ctx_rows("1H_legs_by_1D_state", "1H მონაკვეთები — წინა დღის 1D მდგომარეობით"))
    if "nesting_1h_pivots_per_daily_leg" in M:
        nn = M["nesting_1h_pivots_per_daily_leg"]
        parts.append("<h3>ჩადგმულობა: რამდენი 1H პივოტი ეტევა 1D-ის ერთ ასვლა/ვარდნაში</h3>" + tbl(["1D მონაკვეთი ATR", "1H პივოტები (მედიანა)", "p25 · p75", "1H პივოტი ერთ 1D ბარზე"],
                                                                                                  [[k, f1(v["median"]), " · ".join(f1(x) for x in (v["p25_p75"] or [None, None])), f1(v["per_daily_bar"])] for k, v in nn.items()]))
    if "daily_legs_by_1h_state_at_C_day_end" in M:
        cc = M["daily_legs_by_1h_state_at_C_day_end"]
        rows = [[nm, f1(cc["up"][nm]["share_%"]), eras(cc["up"][nm]["daily_start_holds_%_by_era"]), eras(cc["up"][nm]["daily_end_holds_%_by_era"])] for nm in ("UP", "CONTRACT", "EXPAND", "DOWN")]
        parts.append("<h3>1H-ის მდგომარეობა 1D-ის ჩამოსვლის დაბლობის დღის ბოლოს</h3>" + tbl(["1H მდგომარეობა", "წილი %", "1D: საწყისი დაბლობი შენარჩუნდა %", "1D: ჩამოსვლის დაბლობი შენარჩუნდა %"], rows))
    parts.append("</section>")
parts.append("""<section><h2>რას ნიშნავს და რას არა</h2><ul>
<li>ეს არის სტრუქტურის სტატისტიკური აღწერა 20+ წელზე და 5 მასშტაბზე — რა ხდება ჩვეულებრივ და რამდენად მყარად, და არა ვაჭრობის სიგნალი.</li>
<li>„შენარჩუნება“ ნიშნავს, რომ დაბლობი/მაღლობი 120 ბარში აღარ გატყდა; ის არ ამბობს, რამდენს მოიგებდა ყიდვა — წინა ტესტებში (PULLBACK_ENTRY, BOTTOM_STRUCT_TRADE) ასეთი ცოდნა შესვლის მოგებად არ გადაიქცა.</li>
<li>კოდი: research_out/swing_laws_mtf/ (laws.py · analyze.py · run_1d_1w.py · run_intraday.py · mtf.py), შედეგები laws_*.json.</li></ul></section>""")
CSS = """
:root{color-scheme:light;--bg:#ffffff;--fg:#191919;--fg2:#555;--grid:#e3e3e3;--line:#cfcfcf;--card:#f6f6f6;
--s1:#257de0;--s2:#f47230;--s3:#00b894;--s4:#f2a600;--s5:#ee7fac}
@media (prefers-color-scheme:dark){:root:not([data-theme="light"]){color-scheme:dark;--bg:#161616;--fg:#ededed;--fg2:#a8a8a8;--grid:#2c2c2c;--line:#3a3a3a;--card:#1f1f1f;
--s1:#338ced;--s2:#e76624;--s3:#00a888;--s4:#d28e05;--s5:#e24d8b}}
:root[data-theme="dark"]{color-scheme:dark;--bg:#161616;--fg:#ededed;--fg2:#a8a8a8;--grid:#2c2c2c;--line:#3a3a3a;--card:#1f1f1f;
--s1:#338ced;--s2:#e76624;--s3:#00a888;--s4:#d28e05;--s5:#e24d8b}
body{background:var(--bg);color:var(--fg);font:17px/1.6 -apple-system,"Segoe UI",system-ui,sans-serif;margin:0}
main{max-width:1020px;margin:0 auto;padding:24px 16px 64px}
h1{font-size:28px;margin:8px 0}h2{font-size:22px;margin:40px 0 12px;border-bottom:1px solid var(--line);padding-bottom:6px}h3{font-size:18px;margin:24px 0 8px}
.lede{font-size:18px}.meta,.note{color:var(--fg2);font-size:15px}
.laws li{margin:8px 0}
table.t{border-collapse:collapse;width:100%;font-size:15px;margin:8px 0 16px;display:block;overflow-x:auto}
table.t th,table.t td{border-bottom:1px solid var(--line);padding:6px 10px;text-align:left;white-space:nowrap}
table.t th{color:var(--fg2);font-weight:600}
figure{margin:20px 0;padding:12px 12px 4px;background:var(--card);border-radius:10px}
figcaption{font-weight:600;margin-bottom:6px}
svg{width:100%;height:auto;display:block}
.grid{stroke:var(--grid);stroke-width:1}.tick,.axis{fill:var(--fg2);font-size:17px}.lab{fill:var(--fg);font-size:17px;font-weight:600}
.ln{fill:none;stroke-width:2.5}.pt{stroke:var(--card);stroke-width:2}.pt:hover{r:7}
.s1{stroke:var(--s1)}.pt.s1{fill:var(--s1)}.s2{stroke:var(--s2)}.pt.s2{fill:var(--s2)}.s3{stroke:var(--s3)}.pt.s3{fill:var(--s3)}.s4{stroke:var(--s4)}.pt.s4{fill:var(--s4)}.s5{stroke:var(--s5)}.pt.s5{fill:var(--s5)}
.nul{stroke:var(--fg2);stroke-dasharray:6 5;stroke-width:2}.nulp{fill:var(--fg2)}.nulsw{background:repeating-linear-gradient(90deg,var(--fg2) 0 5px,transparent 5px 9px)}
.legend{display:flex;gap:16px;flex-wrap:wrap;font-size:14px;color:var(--fg2)}.lg{display:inline-flex;align-items:center;gap:6px}
.sw{display:inline-block;width:18px;height:3px;border-radius:2px}.sw.s1{background:var(--s1)}.sw.s2{background:var(--s2)}.sw.s3{background:var(--s3)}.sw.s4{background:var(--s4)}.sw.s5{background:var(--s5)}
details{margin:6px 0 8px;color:var(--fg2);font-size:14px}summary{cursor:pointer}
"""
doc = f"""<!doctype html><html lang="ka"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>სვინგების კანონზომიერებები</title><style>{CSS}</style></head><body><main>{''.join(parts)}</main></body></html>"""
KA = [("UP (HH+HL)", "აღმავალი (HH+HL)"), ("DOWN (LH+LL)", "დაღმავალი (LH+LL)"), ("EXPAND (HH+LL)", "გაფართოება (HH+LL)"),
      ("CONTRACT (LH+HL)", "შევიწროება (LH+HL)"), ("<td>UP</td>", "<td>აღმავალი</td>"), ("<td>DOWN</td>", "<td>დაღმავალი</td>"),
      ("<td>EXPAND</td>", "<td>გაფართოება</td>"), ("<td>CONTRACT</td>", "<td>შევიწროება</td>"), ("<th>TF</th>", "<th>ტაიმფრეიმი</th>"),
      ("UP → UP %", "აღმავალი გრძელდება %"), ("DOWN → DOWN %", "დაღმავალი გრძელდება %"), ("UP მდგომარეობა", "აღმავალი მდგომარეობა"),
      ("DOWN მდგომარეობა", "დაღმავალი მდგომარეობა"), ("<th>n</th>", "<th>რაოდენობა</th>"), ("p25 · p75", "25-ე · 75-ე პროცენტილი"),
      ("(lift)", "(რამდენჯერ ხშირი)"), ("lift = ", ""), ("ICC %", "ICC — აქციის წილი %"), ("<summary>ცხრილი</summary>", "<summary>ცხრილი (რიცხვები)</summary>"),
      ("(მედიანა · p90 · p95 · p99)", "(მედიანა · 90-ე · 95-ე · 99-ე პროცენტილი)"), ("(მედიანა · p90)", "(მედიანა · 90-ე პროცენტილი)"),
      ("(p25 · მედიანა · p75)", "(25-ე · მედიანა · 75-ე)"), (" 1W ", " 1W "), ("never", "არასდროს")]
for a_, b_ in KA:
    doc = doc.replace(a_, b_)
open(f"{H_}/REPORT.html", "w").write(doc)
print("REPORT.html", len(doc) // 1024, "KB", "MTF" if M else "(no MTF yet)")
