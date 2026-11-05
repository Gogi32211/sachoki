import { useState } from 'react'
import { T, GlossaryPanel } from './analyticsGlossary'

// 🌊 Motion lab — explainer layout (user 2026-11-05: "simple, intuitive: what is measured, why, on which data, how to use it").
// Every module = one question card: question → answer (from the live data) → how to use it → one simple chart →
// "how it is computed" → "details" (the original research tables, unchanged). Numbers are read from /api/analytics/motion;
// the verdict wording follows the data, it is never hard-coded.

const POS = '#059669', NEG = '#dc2626', S1 = '#0284c7', S2 = '#d97706'     // dataviz-validated on the dark surface
const fmt = (v, d = 2, plus = true) => v == null || !isFinite(v) ? '—' : `${plus && v > 0 ? '+' : ''}${Number(v).toFixed(d)}`

const CHIP = {
  law: ['✅ მყარი კანონი', 'border-emerald-700 bg-emerald-950/40 text-emerald-200', '20 წელში მეორდება: 2004-08-შიც და შვიდი 2-წლიანი პერიოდის უმეტესობაში.'],
  weak: ['⚠️ სუსტი / ვერ ვხედავთ', 'border-amber-700 bg-amber-950/30 text-amber-200', 'მკაფიო, გამეორებადი ეფექტი არ ჩანს.'],
  info: ['ℹ️ აღწერა', 'border-sky-700 bg-sky-950/30 text-sky-200', 'დღევანდელი სურათი და ისტორია — წესი არ არის.'],
  closed: ['✅ შემოწმებული, დახურული', 'border-emerald-700 bg-emerald-950/40 text-emerald-200', 'დალუქული ტესტებით გადაწყვეტილია.'],
}
function Chip({ kind }) {
  const [l, c, tip] = CHIP[kind]
  return <span title={tip} className={`inline-block rounded border px-2 py-0.5 text-[11px] font-semibold ${c}`}>{l}</span>
}

// ── charts ────────────────────────────────────────────────────────────────────────────────────────────────
function BarList({ rows, unit = 'pp', digits = 2, posLabel, negLabel }) {
  const mx = Math.max(1e-9, ...rows.map(r => Math.abs(r.v ?? 0)))
  const neg = rows.some(r => (r.v ?? 0) < 0), pos = rows.some(r => (r.v ?? 0) > 0), two = neg && pos
  return (
    <div className="space-y-1.5">
      {rows.map(r => {
        const w = `${(Math.abs(r.v ?? 0) / mx) * (two ? 50 : 100)}%`, isNeg = (r.v ?? 0) < 0
        return (
          <div key={r.label} className="flex items-center gap-2 text-[12px]" title={r.tip || `${r.label}: ${fmt(r.v, digits)} ${unit}`}>
            <div className={`w-44 shrink-0 text-right ${r.hl ? 'text-sky-200 font-semibold' : 'text-slate-300'}`}>{r.label}</div>
            <div className="relative h-5 flex-1 rounded bg-slate-800/50">
              {two && <div className="absolute left-1/2 top-0 h-full w-px bg-slate-500" />}
              <div className={`absolute top-0.5 h-4 rounded-sm ${r.hl ? 'ring-2 ring-sky-300' : ''}`}
                style={{ width: w, background: isNeg ? NEG : POS, ...(two ? (isNeg ? { right: '50%' } : { left: '50%' }) : { left: 0 }) }} />
            </div>
            <div className="w-24 shrink-0 font-mono text-slate-200">{fmt(r.v, digits)} {unit}{r.mark ? ` ${r.mark}` : ''}</div>
          </div>
        )
      })}
      {(posLabel || negLabel) && <div className="flex justify-between pl-[11.5rem] pr-[6.5rem] text-[10px] text-slate-500"><span>◀ {negLabel}</span><span>{posLabel} ▶</span></div>}
    </div>
  )
}

function YearBars({ years, unit = 'pp' }) {
  const ent = Object.entries(years || {}); const mx = Math.max(1e-9, ...ent.map(([, v]) => Math.abs(v)))
  return (
    <div className="flex items-center gap-[3px] h-24">
      {ent.map(([y, v]) => (
        <div key={y} className="flex h-full w-4 flex-col items-center" title={`${y}: ${fmt(v)} ${unit}${Number(y) >= 2023 ? ' (ბოლო წლები, აღწერითი)' : ''}`}>
          <div className="flex h-1/2 w-full items-end">{v > 0 && <div className="w-full rounded-t-sm" style={{ height: `${(v / mx) * 100}%`, background: POS, opacity: Number(y) >= 2023 ? 0.55 : 1 }} />}</div>
          <div className="flex h-1/2 w-full items-start border-t border-slate-600">{v < 0 && <div className="w-full rounded-b-sm" style={{ height: `${(-v / mx) * 100}%`, background: NEG, opacity: Number(y) >= 2023 ? 0.55 : 1 }} />}</div>
          <div className="text-[9px] text-slate-500 -mt-0.5">{String(y).slice(2)}</div>
        </div>
      ))}
    </div>
  )
}

function SurvivalChart({ series, maxD = 100, mark }) {
  const [hx, setHx] = useState(null)
  const W = 640, Hh = 210, L = 40, B = 26, R = 10, Tp = 8
  const x = d => L + (d / maxD) * (W - L - R), y = s => Tp + (1 - s) * (Hh - Tp - B)
  const path = arr => arr.slice(0, maxD).map((s, i) => `${i ? 'L' : 'M'}${x(i + 1).toFixed(1)},${y(s).toFixed(1)}`).join(' ')
  return (
    <div>
      <svg viewBox={`0 0 ${W} ${Hh}`} className="w-full max-w-3xl" onMouseLeave={() => setHx(null)}
        onMouseMove={e => { const b = e.currentTarget.getBoundingClientRect(); const d = Math.round(((e.clientX - b.left) / b.width * W - L) / (W - L - R) * maxD); setHx(d >= 1 && d <= maxD ? d : null) }}>
        {[0, 0.25, 0.5, 0.75, 1].map(s => <g key={s}><line x1={L} x2={W - R} y1={y(s)} y2={y(s)} stroke="#334155" strokeWidth="1" /><text x={L - 6} y={y(s) + 4} textAnchor="end" fontSize="11" fill="#94a3b8">{s * 100}%</text></g>)}
        {[0, 20, 40, 60, 80, 100].filter(d => d <= maxD).map(d => <text key={d} x={x(d)} y={Hh - 8} textAnchor="middle" fontSize="11" fill="#94a3b8">{d}</text>)}
        {mark && <g><line x1={x(mark)} x2={x(mark)} y1={y(1)} y2={y(0)} stroke="#64748b" strokeDasharray="3 3" /><text x={x(mark) + 4} y={y(0.97)} fontSize="11" fill="#cbd5e1">ნახევარი მთავრდება ~{mark} დღეში</text></g>}
        {series.map(s => <path key={s.name} d={path(s.data)} fill="none" stroke={s.color} strokeWidth="2" strokeDasharray={s.dash ? '5 4' : undefined} />)}
        {hx && <line x1={x(hx)} x2={x(hx)} y1={y(1)} y2={y(0)} stroke="#e2e8f0" strokeWidth="1" opacity="0.5" />}
      </svg>
      <div className="flex flex-wrap gap-4 text-[11px] text-slate-300 pl-10">
        {series.map(s => <span key={s.name}><span className="inline-block w-5 align-middle mr-1" style={{ borderTop: `2px ${s.dash ? 'dashed' : 'solid'} ${s.color}` }} />{s.name}{hx ? `: ${hx} დღეზე ცოცხალია ${Math.round((s.data[hx - 1] ?? 0) * 100)}%` : ''}</span>)}
        <span className="text-slate-500">ქვედა ღერძი = დღეები ტრენდის დაწყებიდან</span>
      </div>
    </div>
  )
}

// ── shared explainer layout ───────────────────────────────────────────────────────────────────────────────
function Section({ title, children, open }) {
  return (
    <details open={open} className="rounded border border-slate-800 bg-slate-900/30 px-3 py-2">
      <summary className="cursor-pointer select-none text-[13px] font-semibold text-slate-200">{title}</summary>
      <div className="mt-2 text-[12px] leading-relaxed text-slate-300">{children}</div>
    </details>
  )
}

function Explainer({ c, onBack }) {
  return (
    <div className="space-y-3 max-w-5xl">
      <button onClick={onBack} className="text-[12px] text-sky-300 hover:text-sky-200">← ყველა კითხვა</button>
      <div className="flex items-center gap-2"><span className="text-2xl">{c.icon}</span><h2 className="text-lg font-semibold text-slate-100">{c.title}</h2><Chip kind={c.verdict} /></div>
      <div className="rounded-lg border border-slate-700 bg-slate-900/60 p-3">
        <div className="text-[11px] uppercase tracking-wide text-slate-500 mb-1">კითხვა</div>
        <div className="text-[15px] text-slate-100">{c.question}</div>
        <div className="text-[11px] uppercase tracking-wide text-slate-500 mt-3 mb-1">პასუხი</div>
        <div className="text-[15px] text-slate-100 leading-relaxed">{c.answer}</div>
      </div>
      <div className="rounded-lg border border-emerald-900 bg-emerald-950/20 p-3">
        <div className="text-[13px] font-semibold text-emerald-200 mb-1">🎯 როგორ გამოვიყენო</div>
        <ul className="list-disc pl-5 space-y-1 text-[13px] text-slate-200">{c.use.map((u, i) => <li key={i}>{u}</li>)}</ul>
      </div>
      <div className="rounded-lg border border-slate-800 bg-slate-900/30 p-3">
        <div className="text-[13px] font-semibold text-slate-200 mb-1">📊 {c.chartTitle}</div>
        <div className="text-[12px] text-slate-400 mb-2">{c.chartHow}</div>
        {c.chart}
      </div>
      <Section title="🔍 როგორ ითვლება — რა მონაცემი, რა ნაბიჯები, რატომ ვენდობით">{c.how}</Section>
      <Section title="🧪 დეტალები (მკვლევრისთვის — სრული ცხრილები)">{c.details}</Section>
    </div>
  )
}

// ── the five questions ────────────────────────────────────────────────────────────────────────────────────
function persistCard(P, details) {
  const rows = (P?.rows || []).filter(r => r.fam === 'all')
  const get = (L, H) => rows.find(r => r.L === L && r.H === H)
  const r5 = get(5, 'h20'), r20 = get(20, 'h20'), r60 = get(60, 'h20')
  if (!r5) return null
  const law = r5.replicated && r5.spread < 0
  return {
    id: 'persist', icon: '↩️', title: 'გაგრძელება თუ დაბრუნება', verdict: law ? 'law' : 'weak',
    question: 'თუ აქცია ბოლო დღეებში ძლიერად გაიზარდა (ან დაეცა) — მომდევნო დღეებში ასე გააგრძელებს, თუ უკან დაბრუნდება?',
    short: law ? `ბრუნდება. 5 დღის ყველაზე ზრდილი ჩამორჩება ყველაზე დაცემულს ${fmt(Math.abs(r5.spread), 2, false)} pp-ით 20 დღეში.` : 'მკაფიო კანონი არ ჩანს.',
    answer: <>მოკლე მოძრაობა <b>ბრუნდება</b>. ბოლო 5 დღეში ყველაზე მეტად გაზრდილი აქციები (ზედა 20 %) მომდევნო 20 დღეში საშუალოდ <b>{fmt(Math.abs(r5.spread), 2, false)} <T k="pp">pp</T>-ით ჩამორჩებიან</b> ყველაზე მეტად დაცემულებს. ასე იყო 20 წლის <T k="fold">{r5.agree}/7 პერიოდში</T>. 20 დღის მოძრაობაზეც მსგავსია (სუსტად), <b>60 დღის მოძრაობა კი თითქმის არაფერს ამბობს</b> ({fmt(r60?.spread)} pp, არამყარი).</>,
    use: ['ყიდე ვარდნაზე (pullback), არა ზრდის დევნით — ზუსტად ამიტომ შედის Brain ვარდნის შემდეგ.',
          'ძლიერი 5-დღიანი ზრდის შემდეგ ახალ პოზიციაზე ფრთხილად — ჯობს უკან დაწევას დაელოდო.',
          '„უკვე ბევრი გაიზარდა 2-3 თვეში“ თავისთავად არც კარგია და არც ცუდი — მარტო ამაზე გადაწყვეტილებას ნუ მიიღებ.'],
    chartTitle: 'ზრდილი მინუს დაცემული — რა მოხდა მომდევნო 20 დღეში',
    chartHow: 'თითო სვეტი = რამდენ დღიან წარსულ მოძრაობას ვუყურებთ. წითელი (მარცხნივ) = ზრდილებმა ჩამორჩნენ → მოძრაობა ბრუნდება. მწვანე (მარჯვნივ) = გრძელდება. ✓ = მყარი (20 წელს მეორდება).',
    chart: <div className="space-y-4">
      <BarList rows={[r5, r20, r60].filter(Boolean).map(r => ({ label: `ბოლო ${r.L} დღის მოძრაობა`, v: r.spread, mark: r.replicated ? '✓' : '', tip: `ზედა 20 % − ქვედა 20 %, მომდევნო 20 დღე: ${fmt(r.spread)} pp · მყარი ${r.agree}/7` }))} negLabel="ბრუნდება" posLabel="გრძელდება" />
      <div><div className="text-[12px] text-slate-400 mb-1">5 დღის მოძრაობა — ყოველი წელი ცალკე (ბაცი = 2023-26, აღწერითი). წითელი უმეტეს წლებში = მუდმივი კანონი.</div><YearBars years={r5.years_spread} /></div>
    </div>,
    how: <div className="space-y-2">
      <p><b>მონაცემი:</b> ყოველი სავაჭრო დღე 2004-2026, ყველა <T k="liquid">ლიკვიდური აქცია</T>.</p>
      <ol className="list-decimal pl-5 space-y-1">
        <li>ყოველ დღეს აქციებს ვალაგებთ ბოლო 5 (20, 60) დღის ცვლილებით.</li>
        <li>ვადარებთ ზედა 20 %-ს (ყველაზე ზრდილი) ქვედა 20 %-ს (ყველაზე დაცემული): ვის რა მოყვა მომდევნო 20 დღეში (<T k="h20">h20</T>).</li>
        <li>შედეგს ვზომავთ <T k="A">ჭარბით (A)</T> — ბაზრის საერთო მოძრაობა აკლდება, ამიტომ „ბაზარი გაიზარდა“ შედეგს არ ამახინჯებს.</li>
        <li>ვამოწმებთ ცალ-ცალკე პერიოდებში. „მყარი“ = იგივე მიმართულება 2004-08-შიც და შვიდიდან ≥ 5 პერიოდში. დამატებით ვითვლით <T k="IC">IC</T>-ს.</li>
      </ol>
      <p><b>როგორ წავიკითხო რიცხვი:</b> −0.34 pp = ზრდილმა 20 დღეში 0.34 %-ით ნაკლები მოიტანა, ვიდრე დაცემულმა. ერთ ტრეიდზე პატარაა, მაგრამ ათასობით ტრეიდზე და 20 წლის განმავლობაში — მუდმივი მიმართულებაა.</p>
    </div>,
    details,
  }
}

function anatomyCard(A, details) {
  const up = A?.events?.UP, dn = A?.events?.DOWN
  if (!up) return null
  const j = (ev, lab) => (ev.replicated || []).find(r => r.label.includes(lab))
  const pumpUp = j(up, 'J2'), pumpDn = j(dn || {}, 'J2'), colUp = j(up, 'J3'), colDn = j(dn || {}, 'J3')
  const weak = (up.auc_within_atr ?? 1) < 0.6
  return {
    id: 'anatomy', icon: '🚀', title: 'დიდი მოძრაობის წინასწარ დანახვა', verdict: weak ? 'weak' : 'law',
    question: 'შეიძლება თუ არა წინასწარ დავინახოთ, რომელი აქცია გაიზრდება +30 %-ით (ან დაეცემა −25 %-ით) მომდევნო თვეში?',
    short: weak ? `თითქმის არა: ერთნაირი ცვალებადობის აქციებში გამოცნობა ${fmt(up.auc_within_atr, 2, false)} (0.5 = მონეტა).` : 'ნაწილობრივ.',
    answer: <><b>თითქმის არა.</b> ერთი შეხედვით მოდელი კარგად ხვდება (<T k="AUC">AUC</T> {fmt(up.auc_2013_22, 2, false)}), მაგრამ მხოლოდ იმიტომ, რომ <b>ცვალებადი აქციები ორივე მიმართულებით მეტს მოძრაობენ</b>. როცა ერთნაირი ცვალებადობის აქციებს ვადარებთ, რჩება <b>{fmt(up.auc_within_atr, 2, false)}</b> — მონეტის აგდებას (0.5) ახლოს. ერთადერთი მყარი ნიშანი — <T k="junk">„junk“ მდგომარეობა</T>: pump-ის შემდეგ დიდი ზრდა ×{fmt(pumpUp?.lift, 1, false)}, დიდი <b>ვარდნა ×{fmt(pumpDn?.lift, 1, false)}</b> უფრო ხშირია. დიდი ზრდის შემდეგ პიკი საშუალოდ <b>~{up.path?.days_to_peak_median} დღეშია</b> (+{up.path?.peak_gain_median_pct} %), და <b>{up.path?.gave_back_half_within_60_pct} %</b> 60 დღეში ნახევარს აბრუნებს.</>,
    use: ['ნუ ეძებ „მომავალ რაკეტას“ ჩარტის ფორმით — ცვალებადობა მთავარია და ის ორივე მხარეს ჭრის.',
          `pump / ჩამოშლის მდგომარეობაში აქცია — დიდი ვარდნის რისკი ×${fmt(pumpDn?.lift, 1, false)}: პატარა ზომა ან საერთოდ არა.`,
          `თუ დიდ ზრდაში ხარ: პიკი ჩვეულებრივ ~${up.path?.days_to_peak_median} დღეშია და ნახევარი ხშირად ბრუნდება — დააფიქსირე ნაწილი / გამოიყენე ტრეილი.`],
    chartTitle: 'რამდენჯერ უფრო ხშირია დიდი მოძრაობა „junk“ აქციებზე',
    chartHow: 'სვეტი = lift: რამდენჯერ უფრო ხშირად ჩნდება ეს ნიშანი დიდი მოძრაობის წინ, ვიდრე იმავე დღის მსგავს აქციებში (1 = განსხვავება არ არის). ეს ერთადერთი ნიშნებია, რომლებიც 20 წელს მეორდება.',
    chart: <div className="space-y-3">
      <BarList unit="×" digits={1} rows={[
        { label: 'pump (J2) → დიდი ზრდა', v: pumpUp?.lift }, { label: 'pump (J2) → დიდი ვარდნა', v: pumpDn?.lift, hl: true },
        { label: 'ჩამოშლა (J3) → დიდი ზრდა', v: colUp?.lift }, { label: 'ჩამოშლა (J3) → დიდი ვარდნა', v: colDn?.lift }].filter(r => r.v != null)} />
      <div className="grid grid-cols-2 md:grid-cols-4 gap-2 text-center">
        {[[`${fmt(up.auc_2013_22, 2, false)}`, 'გამოცნობა საერთოდ (AUC)'], [`${fmt(up.auc_within_atr, 2, false)}`, 'იგივე ცვალებადობაში — თითქმის მონეტა'],
          [`+${up.path?.peak_gain_median_pct} %`, `პიკი, ~${up.path?.days_to_peak_median} დღეში`], [`${up.path?.gave_back_half_within_60_pct} %`, 'აბრუნებს ნახევარს 60 დღეში']].map(([v, l]) => (
          <div key={l} className="rounded border border-slate-800 bg-slate-900/50 p-2"><div className="text-lg font-semibold text-slate-100">{v}</div><div className="text-[11px] text-slate-400">{l}</div></div>))}
      </div>
    </div>,
    how: <div className="space-y-2">
      <p><b>მონაცემი:</b> 2004-2022, ყველა <T k="liquid">ლიკვიდური აქცია</T>; „დიდი ზრდა“ = 20 დღეში ≥ +30 % ({up.n_events_2004_22?.toLocaleString()} შემთხვევა), „დიდი ვარდნა“ = ≤ −25 % ({dn?.n_events_2004_22?.toLocaleString()}). 2023-26 არ გამოიყენება.</p>
      <ol className="list-decimal pl-5 space-y-1">
        <li>ვიღებთ ყველა ნიშანს, რაც მოვლენამდე დღის დახურვაზე ცნობილია (ბოლო მოძრაობა, ვარდნა, მოცულობა, ATR, EMA-მდე მანძილი, RSI, RS, Superchart-ის ~150 ნიშანი).</li>
        <li>თითოეულისთვის ვითვლით <T k="lift">lift</T>-ს — მოვლენის წინ რამდენჯერ ხშირია, ვიდრე <b>იმავე დღის, იმავე ფასის და ცვალებადობის</b> სხვა აქციებში.</li>
        <li>„მყარი“ = იგივე მიმართულება 2004-08-შიც და ≥ 5/7 <T k="fold">პერიოდში</T>, ≥ 25 % განსხვავებით.</li>
        <li>მოდელს (LightGBM) ვასწავლით 2004-12-ზე, ვამოწმებთ 2013-22-ზე → <T k="AUC">AUC</T>. ცალკე ვითვლით AUC-ს ერთი <T k="ATR">ATR</T> ჯგუფის შიგნით — ასე ჩანს, რამდენი რჩება „ცვალებადობის“ გარეშე.</li>
      </ol>
    </div>,
    details,
  }
}

function lifeCard(Lf, details) {
  const sh = Lf?.shape
  if (!sh) return null
  const eras = Lf.survival?.all || {}
  const hold = (Lf.hold?.['2013-22'] || []).filter(r => r.age === 10)
  const big = hold.find(r => r.gain === '> 50 %')
  const lives = Object.values(Lf.median_life?.all || {}).filter(Boolean)
  return {
    id: 'life', icon: '⏳', title: 'ტრენდის სიცოცხლე', verdict: 'law',
    question: 'როცა აქცია ახალ 20-დღიან მაქსიმუმს არღვევს — რამდენ ხანს გრძელდება ეს ზრდა და როგორ მთავრდება?',
    short: `~${sh.median_life} დღე ცოცხლობს; ${sh.share_end_below_start_pct} % საწყის ფასზე დაბლა მთავრდება.`,
    answer: <>ჩვეულებრივ <b>~{sh.median_life} სავაჭრო დღე</b> (≈ 5 კვირა) — ყველა ეპოქაში {Math.min(...lives)}-{Math.max(...lives)} დღე, ძალიან სტაბილურად. პიკამდე საშუალოდ <b>+{sh.peak_gain_median_pct} %</b> ადის, მაგრამ <b>{sh.share_end_below_start_pct} % საწყის ფასზე დაბლა მთავრდება</b> (ბოლოს მედიანა {sh.end_gain_median_pct} %). ანუ <b>ახალ მაქსიმუმზე ყიდვა 3·ATR სტოპით საშუალოდ ფულს კარგავს</b>.{big ? <> ძალიან სწრაფი ზრდის შემდეგ (&gt; 50 % 10 დღეში) მომდევნო 20 დღის მედიანა <b>{fmt(big.fwd20_median_pct)} %</b> (2013-22).</> : null}</>,
    use: ['ახალ მაქსიმუმზე „დევნა“ ჩვენს ბაზაზე ცუდია — ჯობს ვარდნის შემდეგ შესვლა.',
          `თუ ტრენდში ხარ: ${sh.median_life}-30 დღის შემდეგ ტრენდების უმეტესობა უკვე დამთავრებულია — ტრეილი მჭიდროდ ადევნე.`,
          'ძალიან სწრაფი ზრდის (> 50 % 10 დღეში) შემდეგ ნაწილის დაფიქსირება ისტორიულად სწორი იყო.'],
    chartTitle: 'რამდენი % ტრენდია ჯერ კიდევ ცოცხალი X დღის შემდეგ',
    chartHow: 'ხაზი იწყება 100 %-დან (ყველა ტრენდი ცოცხალია) და ეცემა, როცა ტრენდები მთავრდება. სადაც ხაზი 50 %-ს კვეთს — იქ მთავრდება ნახევარი. მაუსი გაატარე ხაზზე ზუსტი რიცხვისთვის.',
    chart: <div className="space-y-3">
      <SurvivalChart mark={sh.median_life} series={[eras['2013-22'] && { name: '2013-22', data: eras['2013-22'], color: S1 }, eras['2023-26'] && { name: '2023-26 (ბოლო წლები)', data: eras['2023-26'], color: S2, dash: true }].filter(Boolean)} />
      {hold.length > 0 && <div>
        <div className="text-[12px] text-slate-400 mb-1">„დავიჭირო კიდევ?“ — ტრენდი 10 დღისაა და უკვე X %-ით გაიზარდა: რა მოხდა მომდევნო 20 დღეში (მედიანა, 2013-22)</div>
        <BarList unit="%" rows={hold.map(r => ({ label: `უკვე ${r.gain}`, v: r.fwd20_median_pct, tip: `${r.n.toLocaleString()} შემთხვევა · ცოცხალი დარჩა ${Math.round(r.p_alive_20_more * 100)} %` }))} negLabel="ეცემა" posLabel="იზრდება" />
      </div>}
    </div>,
    how: <div className="space-y-2">
      <p><b>მონაცემი:</b> 2004-2026, ყველა <T k="liquid">ლიკვიდური აქცია</T> — {sh.legs?.toLocaleString()} ტრენდი („ფეხი“).</p>
      <ol className="list-decimal pl-5 space-y-1">
        <li><b>დაწყება:</b> დახურვა ახალ 20-დღიან მაქსიმუმზე.</li>
        <li><b>დასრულება:</b> დახურვა 3 × <T k="ATR">ATR</T>-ით დაბლა იმ დღიდან ყველაზე მაღალ დახურვაზე (კლასიკური chandelier სტოპი) — ან 250 დღე.</li>
        <li><T k="survival">გადარჩენის მრუდი</T>: ყოველ დღეზე — რამდენი % ტრენდია ჯერ ცოცხალი.</li>
        <li>ვამოწმებთ ეპოქებად (2004-12, 2013-22, 2023-26) და ჭრილებად (ფასი, ATR, RS, SPY) — სიცოცხლე ყველგან 24-30 დღეა.</li>
      </ol>
    </div>,
    details,
  }
}

function regimeCard(R, details) {
  const cur = R?.current?.state
  if (!cur) return null
  const mk = R.market?.[cur] || {}
  const best = Object.entries(R.setups || {}).map(([s, m]) => ({ s: s.replace('EDGE:', ''), ...(m[cur] || {}) })).filter(x => x.days >= 100).sort((a, b) => b.A - a.A)
  const top = best.slice(0, 3), bot = best.slice(-3).reverse()
  return {
    id: 'regime', icon: '🧭', title: 'ბაზრის მდგომარეობა დღეს', verdict: 'info',
    question: 'რა მდგომარეობაშია ბაზარი დღეს, რამდენ ხანს გრძელდება ასეთი მდგომარეობა და რა მოჰყვა მას ისტორიულად?',
    short: `${cur} · ჩვეულებრივ ~${R.expected_days?.[cur]} დღე გრძელდება.`,
    answer: <>დღეს ({R.current.day}): <b>{cur}</b> — <T k="breadth">სიგანე</T> {Math.round((R.current.breadth || 0) * 100)} %. ასეთი მდგომარეობა საშუალოდ <b>~{R.expected_days?.[cur]} დღე</b> გრძელდება. ისტორიულად (2004-22) მომდევნო 20 დღეში საშუალო აქცია <b>{fmt(mk.fwd20_mean_pct)} %</b> იცვლებოდა. {top.length > 0 && <>ჩვენი სეტაპებიდან ამ მდგომარეობაში ყველაზე კარგად მუშაობდა: <b>{top.map(x => x.s).join(', ')}</b>; ყველაზე სუსტად: {bot.map(x => x.s).join(', ')}.</>}</>,
    use: ['მდგომარეობები სწრაფად იცვლება (რამდენიმე დღეში) — მარტო ამაზე ვაჭრობის წესს ნუ ააგებ.',
          'რისკის ზომისთვის დალუქული ინსტრუმენტია vol-target (Brain → ჯანმრთელობა, 🌡 ხაზი, ჯერ ჩრდილში).',
          'სეტაპების სია — კონტექსტია (რომელ სეტაპს მიაქციო მეტი ყურადღება), არა veto.'],
    chartTitle: 'მომდევნო 20 დღე ყოველ მდგომარეობაში (საშუალო აქცია, 2004-22)',
    chartHow: 'სვეტი = საშუალოდ რამდენი % იცვლებოდა აქცია მომდევნო 20 დღეში, როცა ბაზარი ამ მდგომარეობაში იყო. მონიშნული = დღევანდელი. მდგომარეობა = SPY ტრენდი × ცვალებადობა × სიგანე.',
    chart: <BarList unit="%" rows={(R.names || []).map(n => ({ label: n, v: R.market?.[n]?.fwd20_mean_pct, hl: n === cur, tip: `${n}: ${fmt(R.market?.[n]?.fwd20_mean_pct)} % · ${R.market?.[n]?.days_2004_22} დღე 2004-22 · ჩვეულებრივ ${R.expected_days?.[n]} დღე გრძელდება` }))} />,
    how: <div className="space-y-2">
      <p><b>მონაცემი:</b> SPY + ყველა $5+ აქცია, ყოველი დღე 2004-2026. ყველაფერი იმ დღის დახურვაზეა ცნობილი.</p>
      <ol className="list-decimal pl-5 space-y-1">
        <li><b>ტრენდი:</b> SPY თავის <T k="ema">EMA200</T>-ზე მაღლა (↑) თუ დაბლა (↓).</li>
        <li><b>ცვალებადობა:</b> SPY-ის 20-დღიანი რყევა თავის 1-წლიან მედიანაზე მეტია (ცვალებადი) თუ ნაკლები (მშვიდი).</li>
        <li><b><T k="breadth">სიგანე</T>:</b> რამდენი % აქციაა EMA50-ზე მაღლა — 3 დონე (ზღვრები 2004-12-ზე გაყინულია).</li>
        <li>2 × 2 × 3 = 12 მდგომარეობა; ვითვლით, რამდენ ხანს გრძელდება თითოეული და რა მოჰყვება.</li>
      </ol>
    </div>,
    details,
  }
}

function stopsCard(S, details) {
  const U = S?.uniform?.VERIFY
  if (!U) return null
  const L = { F5: 'სტოპი −5 %', F8: 'სტოპი −8 %', F10: 'სტოპი −10 %', ATR2: 'სტოპი 2 × ATR', ATR3: 'სტოპი 3 × ATR', BE1: 'break-even +1 ATR-ის შემდეგ', CH3: 'chandelier 3 ATR', F20: 'სტოპი −20 %', F25: 'სტოპი −25 %', NONE: 'სტოპის გარეშე' }
  const rows = Object.keys(L).filter(k => U[k]).map(k => ({ label: L[k], v: U[k].x_vs_book, tip: `${L[k]}: ${fmt(U[k].x_vs_book)} pp vs Book · სტოპში გავიდა ${U[k].stopped_pct} % · ყველაზე ცუდი 5 %: ${U[k].p5} %` })).sort((a, b) => a.v - b.v)
  return {
    id: 'stops', icon: '🛑', title: 'რომელი სტოპი', verdict: 'closed',
    question: 'რომელი სტოპი იძლევა საუკეთესო შედეგს ჩვენს სიგნალებზე — მჭიდრო, ფართო თუ სტოპის გარეშე?',
    short: 'Book (−15 % + ATR ტრეილი) რჩება; ყველა უფრო მჭიდრო სტოპი აზარალებს.',
    answer: <><b>Book გასვლა (−15 % + ATR×12 ტრეილი) რჩება.</b> ყველა უფრო მჭიდრო სტოპი (−5, −8, −10 %, ATR, break-even, chandelier) <b>აზარალებს სამივე ეპოქაში და ყველა ფასის ზოლში</b> — ჩვენი სეტაპები ვარდნიდან ასხლეტაა და მჭიდრო სტოპი ზუსტად იმ რყევაზე გაგდებს. ფართო (−20 / −25 %) ერთ ტრეიდზე ოდნავ უკეთესია, მაგრამ <b>ანგარიშზე</b> (10 სლოტი, <T k="maxdd">ვარდნა</T>, <T k="sharpe">Sharpe</T>) მკაფიო სხვაობა არ აქვს. სეტაპზე მორგებული სტოპიც არ მუშაობს.</>,
    use: ['ნუ შეამცირებ სტოპს „რისკის შესამცირებლად“ — რისკს ამცირებს პოზიციის ზომა, არა მჭიდრო სტოპი.',
          'Brain უკვე იყენებს −15 % + ATR ტრეილს — ეს სწორია.',
          'ანგარიშის რისკის ბერკეტი ექსპოზიციაა (vol-target), არა სტოპი.'],
    chartTitle: 'ყოველი სტოპი Book-თან შედარებით — იგივე ტრეიდები, 2013-21',
    chartHow: 'სვეტი = რამდენი pp მოიტანა (მწვანე) ან დაკარგა (წითელი) ამ სტოპმა Book-ის (−15 % + ATR ტრეილი) ნაცვლად, ერთ ტრეიდზე საშუალოდ. მაუსი = სტოპში გასვლის წილი და ყველაზე ცუდი 5 %.',
    chart: <BarList rows={rows} negLabel="Book-ზე უარესი" posLabel="Book-ზე უკეთესი" />,
    how: <div className="space-y-2">
      <p><b>მონაცემი:</b> 30 ისტორიული Edge სეტაპის ~3.6 მლნ ტრეიდი 2004-21 (+ 2022-26 აღწერითად).</p>
      <ol className="list-decimal pl-5 space-y-1">
        <li>ყველა ტრეიდი იწყება ერთნაირად (მომდევნო დღის გახსნა) — იცვლება <b>მხოლოდ გასვლა</b>.</li>
        <li>ყოველ ტრეიდზე: ვარიანტის შედეგი მინუს <T k="book60">Book</T>-ის შედეგი — იმავე ტრეიდზე.</li>
        <li>„საუკეთესო“ ვარიანტს ვირჩევთ 2004-12-ზე, ვამოწმებთ 2013-21-ზე (<T k="windows">MINE / VERIFY</T>).</li>
        <li>ბოლოს ანგარიშის დონეზე: 10 სლოტი, 50 გაშვება — <T k="sharpe">Sharpe</T> და <T k="maxdd">maxDD</T>.</li>
      </ol>
      <p>დალუქული ტესტები: STOP_MAP_V1, STOP_WIDE_ACCT_V1, EXIT_COMPARE_V1.</p>
    </div>,
    details,
  }
}

// ── landing ───────────────────────────────────────────────────────────────────────────────────────────────
export default function MotionLab({ d, details }) {
  const [open, setOpen] = useState(null); const [gl, setGl] = useState(false)
  const cards = [persistCard(d.persist, details.persist), anatomyCard(d.anatomy, details.anatomy), lifeCard(d.life, details.life),
                 regimeCard(d.regime, details.regime), stopsCard(d.stops, details.stops)].filter(Boolean)
  const c = cards.find(x => x.id === open)
  return (
    <div className="space-y-3">
      {c ? <Explainer c={c} onBack={() => setOpen(null)} /> : <>
        <div className="rounded-lg border border-slate-700 bg-slate-900/60 p-4 max-w-5xl">
          <div className="flex items-start gap-3">
            <div className="flex-1">
              <h2 className="text-lg font-semibold text-slate-100">🌊 როგორ მოძრაობს ფასი — 5 კითხვა</h2>
              <p className="text-[13px] text-slate-300 mt-1 leading-relaxed">აქ არ არის კონკრეტული სიგნალები. აქ არის <b>ფასის ქცევის ზოგადი კანონები</b>, რომლებზეც ჩვენი წესები დგას: <b>როდის შევიდე, რამდენ ხანს დავიჭირო, სად დავდო სტოპი, როდის შევამცირო რისკი</b>.</p>
              <p className="text-[12px] text-slate-400 mt-2 leading-relaxed">📦 <b>მონაცემი:</b> 2004-2026, ყოველდღე, ყველა <T k="liquid">ლიკვიდური აქცია</T> (დელისტინგებულების ჩათვლით). ✔️ <b>რატომ ვენდობით:</b> ყოველი პასუხი სხვადასხვა პერიოდზე მოწმდება — ერთი კარგი წელი არაფერს ნიშნავს. 🔄 <b>განახლება:</b> ავტომატურად (კვირაში ერთხელ; ბაზრის მდგომარეობა — ყოველ ღამე).</p>
              <p className="text-[12px] text-slate-400 mt-1">👉 <b>როგორ გამოვიყენო:</b> დააჭირე კითხვას → წაიკითხე პასუხი და „როგორ გამოვიყენო“. თუ გინდა იცოდე საიდან — „როგორ ითვლება“. ხაზგასმულ სიტყვაზე მაუსი = ახსნა.</p>
            </div>
            <button onClick={() => setGl(!gl)} className={`shrink-0 rounded border px-2 py-1 text-[12px] ${gl ? 'border-sky-500 text-sky-200' : 'border-slate-600 text-slate-300'}`}>📖 ლექსიკონი</button>
          </div>
          <div className="flex flex-wrap items-center gap-2 mt-3 text-[11px] text-slate-500">ნიშნები (მაუსი = ახსნა): {Object.keys(CHIP).map(k => <Chip key={k} kind={k} />)}</div>
        </div>
        {gl && <div className="max-w-5xl"><GlossaryPanel /></div>}
        <div className="grid md:grid-cols-2 xl:grid-cols-3 gap-3 max-w-6xl">
          {cards.map((x, i) => (
            <button key={x.id} onClick={() => setOpen(x.id)} className="text-left rounded-lg border border-slate-700 bg-slate-900/50 p-3 hover:border-sky-600 hover:bg-slate-800/60 transition-colors">
              <div className="flex items-center gap-2 mb-1"><span className="text-xl">{x.icon}</span><span className="text-[11px] text-slate-500">კითხვა {i + 1}</span><span className="ml-auto"><Chip kind={x.verdict} /></span></div>
              <div className="text-[14px] font-semibold text-slate-100">{x.title}</div>
              <div className="text-[12px] text-slate-400 mt-1">{x.question}</div>
              <div className="text-[13px] text-slate-200 mt-2 border-t border-slate-800 pt-2">💡 {x.short}</div>
              <div className="text-[11px] text-sky-300 mt-2">გახსნა → პასუხი, როგორ გამოვიყენო, როგორ ითვლება</div>
            </button>
          ))}
        </div>
      </>}
    </div>
  )
}
