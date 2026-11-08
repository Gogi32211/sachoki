import { useState } from 'react'
import { T, GlossaryPanel } from './analyticsGlossary'

// 🧭 Analytics UX phase 2 (user 2026-11-05: "every tab must be understandable at first sight — what it measures, why,
// on which data, how to use it"). <TabGuide> sits on top of every analytics tab: the question the tab answers →
// today's answer (built by the tab from its own live data) → how to use it → how it is computed (collapsible).
// The tab's original content follows unchanged under "📊 სრული სურათი". <AnalyticsMap> is the 🏠 start page.

export function TabGuide({ icon, title, question, answer, use = [], how, children, compact }) {
  const [open, setOpen] = useState(false)                     // calm by default (user 2026-11-06); today's answer stays visible
  return (
    <div className="space-y-3">
      <div className="rounded-lg border border-slate-700 bg-slate-900/60 p-3 max-w-6xl">
        <div className="flex items-center gap-2">
          <span className="text-xl">{icon}</span><h2 className="text-[15px] font-semibold text-slate-100">{title}</h2>
          <button onClick={() => setOpen(!open)} className="ml-auto text-[11px] text-slate-400 hover:text-slate-200">{open ? '▲ დაკეცვა' : '▼ რას აკეთებს ეს გვერდი?'}</button>
        </div>
        <div className="text-[13px] text-slate-300 mt-1"><span className="text-slate-500">კითხვა: </span>{question}</div>
        {answer && <div className="mt-2 rounded border border-sky-900 bg-sky-950/20 px-3 py-2 text-[13px] text-slate-100 leading-relaxed"><span className="text-[11px] uppercase tracking-wide text-sky-300 mr-1">დღეს:</span>{answer}</div>}
        {open && <>
          <div className="grid md:grid-cols-2 gap-3 mt-2">
            {use.length > 0 && <div className="rounded border border-emerald-900 bg-emerald-950/20 px-3 py-2">
              <div className="text-[12px] font-semibold text-emerald-200 mb-1">🎯 როგორ გამოვიყენო</div>
              <ul className="list-disc pl-5 space-y-0.5 text-[12px] text-slate-200">{use.map((u, i) => <li key={i}>{u}</li>)}</ul>
            </div>}
            {how && <details className="rounded border border-slate-800 bg-slate-900/40 px-3 py-2">
              <summary className="cursor-pointer text-[12px] font-semibold text-slate-200">🔍 როგორ ითვლება (მონაცემი, ნაბიჯები)</summary>
              <div className="mt-1 text-[12px] leading-relaxed text-slate-300">{how}</div>
            </details>}
          </div>
        </>}
      </div>
      {children && <div>
        <div className="text-[11px] uppercase tracking-wide text-slate-500 mb-2 border-b border-slate-800 pb-1 max-w-6xl">📊 სრული სურათი — ცხრილები და გრაფიკები</div>
        {children}
      </div>}
    </div>
  )
}

// which tab answers which question — the 🏠 start page map
export const TAB_HELP = {
  home: ['🏠', 'მთავარი', 'რა შეიცვალა დღეს და რას უნდა მივაქციო ყურადღება?', 'ყოველ დილით, 1 წუთი'],
  studies: ['📊', 'კვლევები', 'ყველა დალუქული კვლევა და მისი ბარათი — ეფექტი, წლები, განაწილება, R², Fama-MacBeth, სიმძლავრე', 'როცა გინდა ნახო, რა გამოვიდა და რამდენად სანდოა'],
  quick: ['⚡', 'სწრაფი შემოწმება', 'ჩემი სიგნალი: რამდენჯერ გაიზარდა მომდევნო 5 / 10 / 20 ბარში? — ნედლი %, ყოველგვარი კორექციის გარეშე', 'როცა უბრალოდ გინდა ნახო, რა ხდება სიგნალის შემდეგ'],
  console: ['🧪', 'კონსოლი', 'რა ხდება, როცა ჩნდება X (და Y)? — ნებისმიერი კომბინაციის შემოწმება 20 წელზე', 'როცა იდეა გაქვს ან ჩარტზე რამე შეამჩნიე'],
  weather: ['🌦', 'სიგნალების ამინდი', 'რომელი სიგნალი მუშაობს ახლა და რამდენად ვენდოთ?', 'სეტაპის აღებამდე / კვირაში ერთხელ'],
  diff: ['📅', 'თარიღების შედარება', 'რა შეიცვალა სისტემის რწმენაში ორ თარიღს შორის და რატომ?', 'კვირის / თვის მიმოხილვისას'],
  factors: ['🧭', 'ფაქტორები', 'რას აჯილდოებს ბაზარი ახლა — ძლიერ აქციებს, დაცემულებს, მცირეებს?', 'როცა სიგნალები ერთად კარგად / ცუდად მიდის'],
  tournament: ['⚔️', 'ტურნირი', 'რომელ მეთოდს ვენდოთ სიგნალის მომავლის პროგნოზისთვის?', 'იშვიათად — სანდოობის შესამოწმებლად'],
  discovery: ['⛏', 'აღმოჩენები', 'არის თუ არა ახალი, უცნობი კომბინაცია, რომელიც ნამდვილად მუშაობს?', 'კვირაში ერთხელ (შაბათის batch-ის შემდეგ)'],
  why: ['🔍', 'რატომ', 'რატომ მუშაობს სიგნალი ზოგჯერ და ზოგჯერ არა?', 'როცა სეტაპი წააგებს ან გაგიკვირდება'],
  nodes: ['🧩', 'ნოდები', 'როგორ მუშაობს ანალიტიკის მანქანა და ყველაფერი განახლდა თუ არა?', 'როცა რამე „ძველი“ ან წითელია'],
  motion: ['🌊', 'მოძრაობა', 'როგორ მოძრაობს ფასი — 5 ზოგადი კანონი (შესვლა, დაჭერა, სტოპი, რისკი)', 'წესის შექმნისას / სწავლისთვის'],
}

export function AnalyticsMap({ onGo }) {
  const [gl, setGl] = useState(false)
  return (
    <div className="space-y-3 max-w-6xl">
      <div className="rounded-lg border border-slate-700 bg-slate-900/60 p-4">
        <div className="flex items-start gap-3">
          <div className="flex-1">
            <h2 className="text-lg font-semibold text-slate-100">🔬 ანალიტიკა — რა არის და ვისთვის</h2>
            <p className="text-[13px] text-slate-300 mt-1 leading-relaxed"><b>შენთვისაა, როცა ვაჭრობის გადაწყვეტილებას იღებ ან წესს ქმნი.</b> Brain ყოველდღე ვაჭრობს; ანალიტიკა პასუხობს კითხვებს მის <b>უკან</b>: რომელი სიგნალი მუშაობს ახლა, რატომ, რა შეიცვალა, რა არის ახალი და როგორ იქცევა ფასი.</p>
            <p className="text-[12px] text-slate-400 mt-2 leading-relaxed">📦 <b>მონაცემი:</b> 2004-2026, ყოველდღე, ყველა <T k="liquid">ლიკვიდური აქცია</T> (დელისტინგებულების ჩათვლით), Superchart-ის ~2,100 ნიშანი და Edge სეტაპები. 📏 <b>ერთი საზომი ყველგან:</b> <T k="A">ჭარბი შედეგი (A)</T> — სიგნალის შედეგი იმავე დღის მსგავს აქციებთან შედარებით, <T k="book60">ჩვენი სტანდარტული ტრეიდით</T>. ✔️ <b>რატომ ვენდობით:</b> ყოველი რიცხვი სხვადასხვა პერიოდზე მოწმდება; რაც მხოლოდ ერთ ეპოქაში „მუშაობს“, ასე აღინიშნება. ⚠️ <b>ანალიტიკა თვითონ არაფერს ცვლის Brain-ში</b> — ცვლილება მხოლოდ დალუქული ტესტით და შენი ✅-ით.</p>
          </div>
          <button onClick={() => setGl(!gl)} className={`shrink-0 rounded border px-2 py-1 text-[12px] ${gl ? 'border-sky-500 text-sky-200' : 'border-slate-600 text-slate-300'}`}>📖 ლექსიკონი</button>
        </div>
      </div>
      {gl && <GlossaryPanel />}
      <div>
        <div className="text-[12px] text-slate-400 mb-2">👉 <b>რომელ ჩანართს როდის:</b> დააჭირე ბარათს — გადაგიყვანს.</div>
        <div className="grid sm:grid-cols-2 lg:grid-cols-3 gap-2">
          {Object.entries(TAB_HELP).filter(([k]) => k !== 'home').map(([k, [ic, t, q, when]]) => (
            <button key={k} onClick={() => onGo?.(k)} className="text-left rounded-lg border border-slate-800 bg-slate-900/40 p-2.5 hover:border-sky-600 hover:bg-slate-800/50 transition-colors">
              <div className="text-[13px] font-semibold text-slate-100">{ic} {t}</div>
              <div className="text-[12px] text-slate-300 mt-0.5">{q}</div>
              <div className="text-[11px] text-slate-500 mt-1">⏱ {when}</div>
            </button>))}
        </div>
      </div>
    </div>
  )
}
