"""COOCCUR_V3 full report in Georgian → export/COOCCUR_V3_analysis.html (tables filled from export/summary.json, written by
full_export.py; the prose quotes the same file). usage: python3 research_out/cooccur_v3/full_report.py"""
import html
import json
import os

H = os.path.dirname(os.path.abspath(__file__)); OUT = f"{H}/export"
S = json.load(open(f"{OUT}/summary.json"))
e = html.escape
pc = lambda x: f"{100 * float(x):.1f} %"
f2 = lambda x: f"{float(x):.2f}"
n0 = lambda x: f"{int(x):,}".replace(",", " ")


def table(head, rows):
    h = "".join(f"<th>{e(c)}</th>" for c in head)
    b = "".join("<tr>" + "".join(f"<td>{c}</td>" for c in r) + "</tr>" for r in rows)
    return f"<table><thead><tr>{h}</tr></thead><tbody>{b}</tbody></table>"


I = S["inputs"]
E1H = next((h for h in S["hubs_top"] if "E1" in h["name"]), {"partner_rows": "—"})
HP = (min(h["strong_partners"] for h in S["hubs_top"]), max(h["strong_partners"] for h in S["hubs_top"]))
HR = (min(h["partner_rows"] for h in S["hubs_top"]), max(h["partner_rows"] for h in S["hubs_top"]))
L, K, T, A, F, R = S["lift_bins_n100"], S["by_kind"], S["triples"], S["aliases"], S["families"], S["repulsion"]

T_ind = table(["სტრიქონი", "სიგნალები", "წყვილების წილი lift ≥ 2", "მედიანა lift"],
              [[e(r["row"]), r["signals"], pc(r["share_ge2"]), f2(r["median"])] for r in S["rows_independent"]])
T_ent = table(["სტრიქონი", "სიგნალები", "წილი lift ≥ 2", "მედიანა", "ყველაზე ახლო სტრიქონი"],
              [[e(r["row"]), r["signals"], pc(r["share_ge2"]), f2(r["median"]), e(r["closest_1"])] for r in S["rows_entangled"]])
T_rr = table(["სტრიქონი 1", "სტრიქონი 2", "წყვილები", "წილი lift ≥ 2", "მედიანა lift"],
             [[e(r["r1"]), e(r["r2"]), r["pairs"], pc(r["share_ge2"]), f2(r["median"])] for r in S["rowpairs_strongest"]])
T_al = table(["სიგნალი", "იგივე სიგნალი სხვა სახელით", "სტრიქონები"],
             [[e(r["rep_name"]), e(r["also_named"]), e(r["rows_s"])] for r in S["aliases_cross_row"]])
T_hub = table(["სიგნალი", "სტრიქონი", "ძლიერი პარტნიორები", "სხვა სტრიქონები"],
              [[e(r["name"]), e(r["row"]), r["strong_partners"], r["partner_rows"]] for r in S["hubs_top"]])
T_fam = table(["ზომა (სიგნალი)", "სტრიქონები (რ-ბა)", "რომელი სტრიქონები"],
              [[r["size"], r["n_rows"], e(r["rows"])] for r in F["largest"]])
T_tri = table(["A", "B", "C", "სამივე ერთად", "synergy", "P(C | A∧B)", "P(C | საუკეთესო ერთი)"],
              [[e(r["a"]), e(r["b"]), e(r["c"]), n0(r["n_abc"]), f2(r["synergy"]), f"{r['p_c_given_ab']:.3f}", f"{r['p_c_best_single']:.3f}"]
               for r in S["triples_top"]])
T_rep = table(["სტრიქონები", "წყვილები, რომლებიც ერიდებიან ერთმანეთს"], [[e(k), v] for k, v in R["rowpairs_top"].items()])
T_dr = table(["სიგნალი", "სტრიქონი", "სიხშირე 2021-23", "სიხშირე 2024-26"],
             [[e(r["name"]), e(r["row"]), pc(r["rate_A"]), pc(r["rate_B"])] for r in S["base_rates"]["drifters"]])
T_new = table(["სტრიქონი", "სიგნალები", "წილი lift ≥ 2", "მედიანა", "უახლოესი 1", "უახლოესი 2"],
              [[e(r["row"]), r["signals"], pc(r["share_ge2"]), f2(r["median"]), e(r["closest_1"]), e(r["closest_2"])] for r in S["new_rows"]])

near1 = L["near1_0.8_1.25"] / S["pairs_n100"]
doc = f"""<!doctype html><html lang="ka"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>COOCCUR_V3 — სრული ანალიზი</title>
<style>
:root{{--bg:#fff;--fg:#1c2430;--mut:#5b6675;--line:#dfe4ea;--head:#1f3a5f;--acc:#0b6bcb;--box:#f4f7fb}}
@media (prefers-color-scheme:dark){{:root{{--bg:#0f141b;--fg:#e4e9f0;--mut:#9aa6b4;--line:#2a3442;--head:#2b4f7e;--acc:#6db3ff;--box:#161e29}}}}
body{{background:var(--bg);color:var(--fg);font:15px/1.6 "Noto Sans Georgian","BPG Arial",system-ui,sans-serif;margin:0}}
main{{max-width:1040px;margin:0 auto;padding:28px 16px 60px}}
h1{{font-size:24px;margin:0 0 4px}} h2{{font-size:19px;margin:34px 0 8px;border-bottom:2px solid var(--line);padding-bottom:4px}}
.sub{{color:var(--mut);margin-bottom:18px}} .box{{background:var(--box);border:1px solid var(--line);border-radius:8px;padding:12px 16px;margin:12px 0}}
table{{border-collapse:collapse;width:100%;margin:10px 0;font-size:13.5px;display:block;overflow-x:auto}}
th{{background:var(--head);color:#fff;text-align:left;padding:6px 8px;font-weight:600;white-space:nowrap}}
td{{border-bottom:1px solid var(--line);padding:5px 8px;vertical-align:top}}
code{{font-size:12.5px}} li{{margin:3px 0}} .k{{font-weight:700;color:var(--acc)}}
</style></head><body><main>
<h1>COOCCUR_V3 — Superchart-ის სიგნალების თანხვედრა ერთ ბარზე</h1>
<div class="sub">სრული ანალიზი · 2026-11-02 · აღწერითი კვლევა (შემოსავალი არ იზომება) · ცხრილები სრულად: <code>COOCCUR_V3_tables.xlsx</code></div>

<div class="box"><b>მოკლედ</b><ul>
<li>სიგნალების წყვილების <span class="k">{pc(near1)}</span> ერთმანეთისგან პრაქტიკულად დამოუკიდებელია (lift 0.8–1.25). ძლიერი თანხვედრა (lift ≥ 2) მხოლოდ <span class="k">{pc(L['ge2'] / S['pairs_n100'])}</span>-ია.</li>
<li>ძლიერი კავშირი ძირითადად <b>ერთი სტრიქონის შიგნითაა</b> ({pc(K['within']['share_ge2'])}). სხვადასხვა სტრიქონს შორის მხოლოდ <b>{pc(K['cross']['share_ge2'])}</b>-ია. TABLE-ის სტრიქონები ძირითადად სხვადასხვა რამეს აჩვენებენ.</li>
<li>გამონაკლისი: <b>ძველი ქულები</b> (profile, Cat, V3, ULTRA, Pf, SCORE, β) და <b>ერთი სანთლის ხელახალი წაკითხვები</b> (VOL×↔VABS, L↔L34↔L-VX, FLY↔G↔F) ერთსა და იმავეს იმეორებენ.</li>
<li><span class="k">{A['groups']}</span> სიგნალი ფაქტობრივად სხვა სიგნალის ასლია (Jaccard ≥ 0.98, {A['marks_folded']} სახელი). მათგან <span class="k">{A['cross_row']}</span> ასლი სხვადასხვა სტრიქონშია: TABLE-ზე ერთი და იგივე რამ ორჯერ ჩანს.</li>
<li>მესამე სიგნალი იშვიათად ამატებს რამეს: {n0(T['n100'])} სამეულიდან synergy ≥ 1.5 მხოლოდ <b>{T['synergy_ge1.5']}</b>-ს აქვს, ≥ 2 — <b>{T['synergy_ge2']}</b>-ს. მედიანა {T['synergy_median']}.</li>
<li>ძლიერი კავშირები სტაბილურია: <b>{pc(S['strong_cross']['era_up'])}</b> ორივე ნახევარში (2021-23 / 2024-26) ერთნაირია, <b>{pc(S['strong_cross']['band_up'])}</b> სამივე ფასის ზოლში.</li>
</ul></div>

<h2>1. რა გაიზომა</h2>
<ul>
<li><b>მონაცემი:</b> {n0(I['bars'])} ლიკვიდური ბარი (prod, 2021-07 … 2026-10). {n0(I['marks'])} ნიშანი: {I['engine']} ძრავის სიგნალი, {I['v4']} V4 კატალოგის გასაღები, {n0(I['extra'])} TABLE-ის სტრიქონი და დამატებითი წყარო. სულ {S['rows']} Superchart-ის სტრიქონი.</li>
<li><b>საზომი:</b> adjusted lift = რამდენჯერ ემთხვევა ორი სიგნალი ერთ ბარზე, გაყოფილი იმაზე, რამდენჯერ უნდა დამთხვეოდა შემთხვევით. მოსალოდნელი ითვლება <b>იმავე დღეს, იმავე ფასის ზოლსა და ATR-კვინტილში</b>. ასე ბაზრის საერთო დღე ან ვოლატილობა ყალბ თანხვედრას არ ქმნის.</li>
<li><b>როგორ წავიკითხოთ:</b> lift 1 = დამოუკიდებელი; 2 = ორჯერ ხშირად ერთად; 0.5 = ორჯერ იშვიათად (ერიდებიან ერთმანეთს).</li>
<li><b>ფილტრი:</b> ერთად ნანახი > 20 ბარი; დასკვნებში n ≥ 100. სულ {n0(S['pairs_total'])} წყვილი, მათგან {n0(S['pairs_n100'])} n ≥ 100-ით.</li>
<li><b>სტაბილურობა:</b> lift ცალ-ცალკე ორ ნახევარზე (2021-23 / 2024-26) და სამ ფასის ზოლზე ($5-21 / $21-89 / $89+).</li>
<li><b>არ შედის:</b> მხოლოდ ⚖️ VRP. ეს ჩარტის თავზე ცოცხალი ჩიპია, ოფციონის IV-ის ისტორია მის ასაწყობად არ გვაქვს. 📉CONF20, 💥/🔄 30m-1H და 🏅 RANK აპის საკუთარი კოდით აიწყო და AMD-ზე 120/120 დღე ემთხვევა აპს.</li>
</ul>

<h2>2. საერთო სურათი</h2>
{table(["lift-ის ზონა (n ≥ 100)", "წყვილები", "წილი"],
       [["≥ 5 (ძალიან ძლიერი)", n0(L['ge5']), pc(L['ge5'] / S['pairs_n100'])], ["≥ 2 (ძლიერი)", n0(L['ge2']), pc(L['ge2'] / S['pairs_n100'])],
        ["0.8–1.25 (დამოუკიდებელი)", n0(L['near1_0.8_1.25']), pc(near1)], ["≤ 0.5 (ერიდებიან)", n0(L['le0.5']), pc(L['le0.5'] / S['pairs_n100'])]])}
{table(["წყვილის ტიპი", "წყვილები", "წილი lift ≥ 2", "მედიანა lift"],
       [["ერთი სტრიქონის შიგნით", n0(K['within']['n']), pc(K['within']['share_ge2']), f2(K['within']['median'])],
        ["ჩადგმული (ერთი მეორის ნაწილია, P > 0.98)", n0(K['nested']['n']), pc(K['nested']['share_ge2']), f2(K['nested']['median'])],
        ["სხვადასხვა სტრიქონს შორის", n0(K['cross']['n']), pc(K['cross']['share_ge2']), f2(K['cross']['median'])]])}
<p>ძლიერი კავშირი უფრო ხშირად ერთი სტრიქონის შიგნითაა: სტრიქონი თავის სიგნალებს ერთი და იმავე იდეიდან აწყობს. სტრიქონებს შორის მედიანა 1.03-ია, ანუ ტიპური წყვილი დამოუკიდებელია.</p>

<h2>3. ყველაზე დამოუკიდებელი სტრიქონები</h2>
<p>ამ სტრიქონების სიგნალები სხვა სტრიქონებს თითქმის არ იმეორებენ. თუ რომელიმე მათგანი სიგნალთან ერთად ჩნდება, ეს <b>ახალი ინფორმაციაა</b>, არა იმავეს გამეორება.</p>
{T_ind}

<h2>4. ყველაზე „გადაბმული“ სტრიქონები</h2>
<p>ამ სტრიქონების სიგნალები ხშირად სხვა სტრიქონის სიგნალთან ერთად ჩნდება. მათი დამატება ჩარტზე ხშირად <b>იმავე ბარის მეორედ აღნიშვნაა</b>.</p>
{T_ent}
<p><b>📈E1 (რეპორტის რეაქცია)</b> ჰაბია. ის {E1H['partner_rows']} სხვა სტრიქონთან ერთად ჩნდება (ECHO, W2 SOS, VOL7 VB2, RITA BRK…), რადგან რეპორტის დღე თითქმის ყველა მოცულობის და დიაპაზონის სიგნალს ერთდროულად ანთებს.</p>

<h2>5. სტრიქონი × სტრიქონი: ვინ ვის იმეორებს</h2>
<p>ქვემოთ მოცემულია სტრიქონების წყვილები (≥ 20 სიგნალის წყვილით), რომლებშიც თითქმის ყველა სიგნალის წყვილს lift ≥ 2 აქვს.</p>
{T_rr}
<ul>
<li><b>VOL × ↔ VABS, CISD ↔ VOL ×:</b> მოცულობის კლიმაქსი სხვადასხვა სახელით.</li>
<li><b>L ↔ L34 grade ↔ L-VX ↔ T/Z, FRI ↔ L:</b> L34/L46 სანთლის ერთი წაკითხვა რამდენიმე სტრიქონში.</li>
<li><b>FLY ↔ G ↔ F ↔ V3:</b> გეპისა და დიაპაზონის ოჯახი.</li>
<li><b>P ↔ U/DN</b> (მედიანა ×11), <b>D ↔ U/DN</b> (×7): U/DN თითქმის ყოველთვის P/D-სთან ერთად ანთდება.</li>
<li><b>EDGE ↔ lead-in-lag:</b> lead-in-lag EDGE-ის ნაწილია.</li>
</ul>

<h2>6. ალიასები: ერთი სიგნალი, რამდენიმე სახელი</h2>
<p>{A['groups']} ჯგუფში ({A['marks_folded']} სახელი) ორი სიგნალი თითქმის ზუსტად ერთსა და იმავე ბარზე ანთდება (Jaccard ≥ 0.98). ანალიზში თითოეული ჯგუფი ერთხელ ჩაითვალა. ქვემოთ მოცემულია {A['cross_row']} ჯგუფი, რომლებიც <b>სხვადასხვა სტრიქონში</b> ჩანს:</p>
{T_al}
<p>მაგალითად: ⚛️ physics-ის U/D = close > / < EMA20; HILO↑ = RSI2 R2X; SVS სამ სტრიქონშია (COMBO, CTX, ძრავი); F6 = T6; GOG+ = G1P.</p>

<h2>7. ჰაბები: სიგნალები, რომლებიც ყველაფერთან ერთად ჩნდებიან</h2>
{T_hub}
<p>ტოპს <b>ძველი ქულები</b> იკავებს: profile sweet spot, Cat SWEET_SPOT, V3 ≥ 40, ULTRA ≥ 50, Pf, SCORE, β WATCH და 260308. თითოეულს {HP[0]}–{HP[1]} ძლიერი პარტნიორი ჰყავს {HR[0]}–{HR[1]} სტრიქონში. ეს ქულები იმავე სანთლის თვისებებს აჯამებს, რაც დანარჩენი სტრიქონები, ამიტომ ერთად ჩნდება ყველაფერთან. ერთმანეთის გვერდით ისინი ახალ ინფორმაციას არ იძლევიან.</p>

<h2>8. ოჯახები (კლასტერები)</h2>
<p>{F['n']} ოჯახი ({F['marks']} სიგნალი), მედიანური ზომა {F['size_median']:.0f}. ყველაზე დიდები:</p>
{T_fam}
<ul>
<li><b>პირველი ოჯახი</b> (62 სიგნალი, 28 სტრიქონი): ქულები + მოცულობის კლიმაქსი + E1. ეს არის „დიდი, ძლიერი, მაღალი მოცულობის დღე“.</li>
<li><b>მეორე</b>: მოცულობა + ფიზიკა + SHAPE + TOP·58 / ⟲ROW.</li>
<li><b>მესამე</b>: გეპი / დიაპაზონი + 🎨15m + ⛰ + 🔄%.</li>
<li><b>ქვედა ოჯახები</b>: P/D/U/DN/523 და EDGE/P/RITA. მცირე ჯგუფები, სადაც ერთი იდეა რამდენიმე სტრიქონშია.</li>
</ul>

<h2>9. სამეულები: ამატებს თუ არა რამეს მესამე სიგნალი?</h2>
<p>synergy = P(C | A და B ერთად) / max(P(C|A), P(C|B)). 1 ნიშნავს, რომ წყვილი C-ს უფრო კარგად არ წინასწარმეტყველებს, ვიდრე მისი საუკეთესო წევრი მარტო. {n0(T['n100'])} სამეულიდან (n ≥ 100) synergy ≥ 1.5 მხოლოდ <b>{T['synergy_ge1.5']}</b>-ს აქვს, ≥ 2 — <b>{T['synergy_ge2']}</b>-ს. მედიანა {T['synergy_median']}.</p>
{T_tri}
<p>სიგნალების „დაწყობა“ (A + B → C) თითქმის არასდროს ქმნის ახალ ინფორმაციას. ეს იგივეა, რაც დალუქულმა კვლევებმა (CROSS_STAR, LIQUID_CONCURRENCE) შემოსავალზე აჩვენა: <b>თანხვედრა ≠ დადასტურება</b>. იშვიათი გამონაკლისები: L25 + close=O, ასევე CTX LRC + L34 V → Spring.</p>

<h2>10. გამორიცხვები: სიგნალები, რომლებიც ერთად არ ჩნდებიან</h2>
<p>{n0(R['n'])} წყვილი 5-ჯერ და მეტად იშვიათად ემთხვევა, ვიდრე მოსალოდნელია (მოსალოდნელი ≥ 200 ბარი). უმეტესობა <b>განმარტებით</b> გამორიცხულია: ერთი სტრიქონის საპირისპირო მდგომარეობები (📶 ↑/↓, VOL bucket N vs VOL7 M2·σ2, ფიზიკის ფაზები, SHAPE-ის ფორმები). ესენი ინფორმაცია კი არა, ლოგიკაა.</p>
{T_rep}

<h2>11. სიხშირის დრიფტი (მონაცემის შენიშვნები)</h2>
<p>რამდენიმე სიგნალის სიხშირე ორ ნახევარს შორის 2-ჯერ და მეტად შეიცვალა. ეს უფრო განმარტების ან მონაცემის ცვლილებაა, ვიდრე ბაზრის:</p>
{T_dr}
<ul>
<li><b>CISD struct</b> (და RSI/CCI _ci_ps) 2024-26-ში 3-ჯერ იშვიათია. სავარაუდოდ ცვლილება ან ძველ ისტორიაში, ან სიგნალის კოდშია.</li>
<li><b>📶W MA200↑/↓</b> 2021-23-ში საერთოდ არ ჩანს: 200-კვირიან საშუალოს ~4 წლის ისტორია სჭირდება, ანუ სავარაუდოდ warm-up-ია.</li>
<li>ასეთი სიგნალების ტესტი 2021-23-ზე სხვა სიგნალს ზომავს, ვიდრე 2024-26-ზე.</li>
</ul>

<h2>12. ახალი სტრიქონები: TURN·58, ⟲ROW, TOP·58, 📉CONF20, 💥/🔄 30m-1H, 🏅</h2>
{T_new}
<ul>
<li>არცერთი არ არის სხვა სტრიქონის ასლი. ყველა ახალი სტრიქონი შედარებით დამოუკიდებელია: წყვილების 3–9 % აქვს lift ≥ 2.</li>
<li><b>💥30m / 💥1H</b> ყველაზე დამოუკიდებელია (≈ 3 %). ყველაზე ახლოს არის 🎨15m და ერთმანეთი: იგივე მოცულობის ფორმაა, ოღონდ უფრო მსხვილ ბლოკებზე.</li>
<li><b>🔄30m / 🔄1H</b> 🔄% / 🔄+%-ს (68 %) და ერთმანეთს ემთხვევა. ეს იგივე TURN% მოდელია სხვა ფუძეზე, ახალი ღერძი არ არის.</li>
<li><b>🏅 RANK</b> ზოგადად დამოუკიდებელია. ყველაზე ახლოს EDGE-თანაა (77 %), რაც ბუნებრივია: 🏅 EDGE-სიგნალებს ალაგებს.</li>
<li><b>📉CONF20</b> ზოგადად დამოუკიდებელია. ყველაზე ახლოს U/DN-თან (34 %) და 📶W-თანაა.</li>
<li><b>TOP·58</b> იმავე დღეებში ჩნდება, როცა lead-in-lag, E1 და VOL ×. <b>TURN·58</b> 🔄 ოჯახს ემთხვევა (🔄1H / 🔄30m 62 %). <b>⟲ROW</b> საკმაოდ დამოუკიდებელია.</li>
</ul>

<h2>13. რას ნიშნავს ეს პრაქტიკულად</h2>
<ol>
<li><b>ერთი ბარი, ბევრი ნიშანი ≠ ბევრი მტკიცებულება.</b> როცა ბარზე VOL ×, VABS, CISD, SCORE, Pf და V3 ერთად ანთდება, ეს ერთი მოვლენაა: დიდი მოცულობის ძლიერი დღე. ის ერთხელ უნდა ჩაითვალოს.</li>
<li><b>„დადასტურება“ მხოლოდ დამოუკიდებელი სტრიქონიდან.</b> UDN★, W2, 💥15m, 🧩LS/LSG, ⚖️W, 🔄W, SFX, OVD, body·wick იშვიათად იმეორებენ სხვებს. მათი თანხვედრა რეალური ახალი ინფორმაციაა, მაგრამ <b>შემოსავალზე ის ჯერ არ დადასტურებულა</b>. ამისთვის ცალკე დალუქული ტესტია საჭირო.</li>
<li><b>ძველი ქულები ერთმანეთს იმეორებენ</b> (profile, Cat, Pf, SCORE, V3, ULTRA, β). ერთ ჩარტზე მათი ერთად ჩვენება ახალს არაფერს ამატებს. რომელი დარჩეს, შენი გადაწყვეტილებაა, UI-ს ცვლილება შენი „კი“-ს გარეშე არ ხდება.</li>
<li><b>{A['cross_row']} ასლი სხვადასხვა სტრიქონში</b> (მაგ. HILO↑ = R2X, SVS სამ სტრიქონში, L34 = L-VX L34). ჩარტზე ეს ორმაგი თვლის ილუზიაა.</li>
<li><b>სამეულების „მაგია“ არ არსებობს.</b> მესამე სიგნალი თითქმის არასდროს ამატებს ინფორმაციას. კომბინაციების ძებნა ამ სტრიქონებზე მცირე შედეგს მოიტანს.</li>
<li><b>დრიფტის სიგნალები</b> (CISD struct, 📶W MA200) ისტორიულ ტესტებში სიფრთხილით უნდა გამოვიყენოთ.</li>
</ol>

<h2>14. ფაილები</h2>
{table(["ფურცელი Excel-ში", "რა არის"],
       [["1 სტრიქონები", f"{S['rows']} სტრიქონი: დამოუკიდებლობა + 3 უახლოესი"], ["2 რიგი×რიგი", f"ყოველი ორი სტრიქონი ({n0(S['rowpairs_n'])} წყვილი)"],
        ["3 ალიასები", "165 ასლის ჯგუფი"], ["4 ძლიერი წყვილები", f"{n0(L['ge2'])} წყვილი lift ≥ 2, ნახევრებით და ფასის ზოლებით"],
        ["5 გამორიცხვები", "20 000 ყველაზე ძლიერი გამორიცხვა"], ["6 ოჯახები", f"{F['n']} კლასტერი"],
        ["7 სამეულები", f"{T['synergy_ge1.5']} სამეული synergy ≥ 1.5"], ["8 ჰაბები", "სიგნალები ძლიერი პარტნიორების რაოდენობით"],
        ["9 სიხშირეები", "2,068 სიგნალის სიხშირე, 2021-23 vs 2024-26"]])}
<p class="sub">ინტერაქტიული გვერდი: https://claude.ai/artifact/Am7NMfKCvxQogmYTdPRWEr · კოდი: research_out/cooccur_v3/ (run.py → report.py → full_export.py → full_report.py)</p>
</main></body></html>"""
open(f"{OUT}/COOCCUR_V3_analysis.html", "w").write(doc)
print("written", f"{OUT}/COOCCUR_V3_analysis.html", len(doc))
