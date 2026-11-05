import { useEffect, useMemo, useRef, useState } from 'react'
import { api } from '../api'

// 🧩 Analytics Center node canvas (user 2026-11-05: "make the nodes like the Brain's — clearer"). Same editor as BrainCanvas:
// typed nodes with ports and wires, live values, pan (drag background), zoom (wheel), drag a node by its header (layout kept in
// localStorage), click for the Georgian drawer, a library, an assistant and an execution timeline. Badges come from the
// orchestrator journal (lake/runs.jsonl) or, for nodes run by hand, from their artefact's age — never invented.

const KIND = {
  data: { c: '#22d3ee', ka: 'მონაცემი' },
  gate: { c: '#f87171', ka: 'კარიბჭე' },
  engine: { c: '#60a5fa', ka: 'ძრავა' },
  belief: { c: '#34d399', ka: 'რწმენა / პროგნოზი' },
  discover: { c: '#facc15', ka: 'აღმოჩენა' },
  watch: { c: '#f472b6', ka: 'მონიტორინგი' },
  agent: { c: '#a78bfa', ka: 'აგენტი' },
  human: { c: '#fb923c', ka: 'ადამიანი / Brain' },
}
const BADGE = { done: ['DONE', '#34d399'], fresh: ['DATA', '#22d3ee'], warn: ['STALE', '#fbbf24'], fail: ['FAIL', '#f87171'],
  never: ['NO RECORD', '#475569'], idle: ['ON DEMAND', '#64748b'], live: ['LIVE', '#22d3ee'], sched: ['SCHEDULED', '#a78bfa'] }
const NW = 236
const ORCH = { bars: ['n01_bars'], marks: ['n03_marks'], outcomes: ['n11_outcomes'], junk: ['n07_junk'], contract: ['n06_bars', 'n06_marks', 'n06_outcomes'],
  atoms: ['n21_atoms'], factors: ['n05_factors'], beliefs: ['n51_beliefs'], tournament: ['n52_tournament'], miners: ['n4_discovery'],
  why: ['n44_why'], report: ['n7_report'] }

const NODES = [
  { id: 'bars', k: 'data', x: 20, y: 20, ic: '📥', t: 'Lake bars', ka: 'დღიური ბარები 2004 → დღეს', out: ['bars'],
    when: 'ყოველ ღამე, update_all.sh-ის შემდეგ', file: 'analytics/n01_bars.py → bars_1d.parquet',
    what: 'ყველა აქციის დღიური ბარი ერთ ცხრილში: 2004-2021 ისტორიული ბაზა + app-ის DB 2021-დან. ერთი და იგივე აქცია „ჯაჭვად“ ერთდება (სახელის ცვლა / ხელახლა გამოყენებული ტიკერი ცალკე რჩება). ყველაფერი დანარჩენი აქედან იწყება.',
    io: 'ისტორიული DB + app DB → bars_1d (~33M ბარი)' },
  { id: 'marks', k: 'data', x: 20, y: 220, ic: '🏷', t: 'Superchart marks', ka: 'ყველა row-ის მარკი ყოველ ბარზე', in: ['bars'], out: ['marks'],
    when: 'ყოველ ღამე (მიმდინარე წელი)', file: 'analytics/n03_marks.py → marks/X_<era>_<year>.npz',
    what: 'Superchart-ის ~2,100 მარკი (T/Z, L, VSA, PHYS, wyc_phase, gap …) ყოველი ბარისთვის: ისტორია 2004-21-ის ძრავიდან, 2021-დან prod-იდან. სვეტების რიგი გაყინულია, ახალი მარკი ბოლოში ემატება.',
    io: 'ბარები + ძრავები → მარკების მატრიცა' },
  { id: 'outcomes', k: 'data', x: 20, y: 420, ic: '🎯', t: 'Outcomes (Book60)', ka: 'რა მოხდა ყოველი ბარის შემდეგ', in: ['bars'], out: ['A'],
    when: 'ყოველ ღამე', file: 'analytics/n11_outcomes.py → outcomes.parquet',
    what: 'ყოველ ბარზე: თუ მეორე დღის open-ზე იყიდდი, Book60-ის წესით (−15 % სტოპი, ATR×12 trail, 60 ბარი) რამდენს მიიღებდი. A = იგივე მინუს იმავე დღის, ფასის ზოლის და ATR-კვინტილის ყველა აქციის საშუალო. ასევე h5/h10/h20 და „როდის მომწიფდა“.',
    io: 'ბარები → R, A, მომწიფების თარიღი' },
  { id: 'junk', k: 'data', x: 20, y: 620, ic: '🗑', t: 'Junk tiers', ka: 'J0 სუფთა · J1 მყიფე · J2 pump · J3 ჩამოშლა', in: ['bars'], out: ['junk'],
    when: 'ყოველ ღამე', file: 'analytics/n07_junk.py → atoms/dense/C:junk.npy',
    what: 'ყოველ ბარს ენიჭება ნაგვის / მანიპულაციის რისკის დონე (< $5, ახალი IPO, pump, ჩამოშლა). ყოველი ანალიზი ითვლება სამ ჭრილში: ყველა / J0 / J1-J3. თუ ეფექტი მხოლოდ junk-შია, მას „junk-only“ ეწერება.',
    io: 'ბარები → tier ყოველ ბარზე' },

  { id: 'contract', k: 'gate', x: 320, y: 220, ic: '🧹', t: 'Data contract', ka: '3 კარიბჭე: ბარები · მარკები · შედეგები', in: ['bars', 'marks', 'A'], out: ['clean'],
    when: 'ყოველ ღამე, თითოეული ნაბიჯის შემდეგ', file: 'analytics/n06_contract.py → contract/status_*.json',
    what: 'დუბლიკატები, ფასის ნახტომები, მარკების join-ი, prod-თან თანხვედრა, lookahead. თუ რომელიმე FAIL-ია, ქვემოთ არაფერი ახლდება და ყველა წინა (სანდო) ვერსიას იყენებს.',
    io: 'ახალი მონაცემი → PASS / FAIL' },

  { id: 'atoms', k: 'engine', x: 620, y: 120, ic: '🧱', t: 'Atom store', ka: 'ყოველი მარკი / Edge = სწრაფი ინდექსი', in: ['clean', 'junk'], out: ['atoms'],
    when: 'ყოველ ღამე', file: 'analytics/n21_atoms.py → atoms/',
    what: 'ყოველი მარკი და Edge fire = მწკრივების სია (memory-mapped), პლუს ფასის გზის კვინტილები (ret, RSI, EMA მანძილი …) და კონტექსტი (RS, SPY რეჟიმი, ფასის ზოლი, ATR). ამის წყალობით ნებისმიერი კომბინაცია ~2 წამში ითვლება.',
    io: 'მარკები + ბარები → ატომები' },
  { id: 'factors', k: 'engine', x: 620, y: 330, ic: '🧭', t: 'Factors · A_idio', ka: 'ბაზრის ფაქტორები და „ფაქტორის გარეშე“ შედეგი', in: ['atoms'], out: ['idio'],
    when: 'ყოველ ღამე', file: 'analytics/n05_factors.py → factors.parquet',
    what: 'ყოველ დღე: რამდენს იღებდა RS-იანი აქცია, momentum, reversal, ვარდნა, ზომა, სექტორი. A_idio = შედეგი ამ ფაქტორების გამოკლებით. თუ სიგნალი მხოლოდ RS-ზე „ზის“, მისი A_idio ≈ 0.',
    io: 'A + ექსპოზიციები → ფაქტორები, A_idio' },
  { id: 'console', k: 'engine', x: 620, y: 530, ic: '🧪', t: 'Console', ka: 'ნებისმიერი კომბინაციის შემოწმება', in: ['atoms', 'idio'],
    when: 'მოთხოვნით (🧪 ჩანართი, Superchart ბარი → კონსოლი, combo-query)', file: 'analytics/engine.py · /api/analytics/eval',
    what: 'შენი ნებისმიერი იდეა: მარკები, ლაგი, ფანჯარა, თანმიმდევრობა, კონტექსტი. პასუხი სტანდარტულ ფორმაშია: h5-Book60, წლები, ეპოქები, რეჟიმი, კომპონენტები, placebo. ყოველი შემოწმება ledger-ში იწერება (მრავალჯერადი ტესტირებისთვის).',
    io: 'კომბინაცია → ანგარიში (აღწერითი, არა ვერდიქტი)' },

  { id: 'beliefs', k: 'belief', x: 920, y: 20, ic: '🌦', t: 'Belief cards', ka: '1,886 სიგნალის „ამინდი“ თვეების მიხედვით', in: ['idio'], out: ['beliefs'],
    when: 'ყოველ ღამე', file: 'analytics/n51_beliefs.py → beliefs.parquet',
    what: 'ყოველ სიგნალზე, ყოველი თვის ბოლოს, მხოლოდ იმ დროისთვის ცნობილი მონაცემით: Kalman-ის დონე, P(შემდეგი 6 თვე > 0), კლასი (static / variable), win, win $, payoff, PF.',
    io: 'დასრულებული ვაჭრობები → რწმენის ბარათები' },
  { id: 'tournament', k: 'belief', x: 920, y: 230, ic: '⚔️', t: 'Forecaster tournament', ka: '6 მეთოდი ეჯიბრება, ჩემპიონი იმარჯვებს', in: ['beliefs'], out: ['p'],
    when: 'ყოველ ღამე', file: 'analytics/n52_tournament.py → leaderboard.json',
    what: 'სტატიკური, Kalman, რეჟიმი, ფაქტორი, LightGBM და ანსამბლი წინასწარმეტყველებენ ყოველი სიგნალის შემდეგ 6 თვეს, მხოლოდ წარსულზე სწავლით. ჩემპიონი = საუკეთესო 2017-26, თუ Diebold-Mariano-თი სანდოდ ჯობია Kalman-ს. ალბათობა კალიბრირებულია (ECE ≤ 0.03).',
    io: 'რწმენა → პროგნოზი + ალბათობა (🌦 სვეტი)' },

  { id: 'miners', k: 'discover', x: 920, y: 450, ic: '⛏', t: 'Miners A · B · C', ka: 'კომბინაციების ძიება ჩვენი ვარაუდების გარეშე', in: ['atoms', 'idio'], out: ['cands'],
    when: 'შაბათობით (n4_discovery)', file: 'analytics/discovery.py',
    what: 'A = beam search ატომებზე (სიღრმე ≤ 4), B = LightGBM-ის ფოთლები → წესები, C = თანმიმდევრობა a → b. ეძებენ მხოლოდ DISCOVER ფანჯარაში (2004-…). 2023-26 HOLDOUT-ს ვერასდროს ხედავენ.',
    io: 'ატომები → ათასობით კანდიდატი' },
  { id: 'n45', k: 'gate', x: 1220, y: 450, ic: '🚪', t: 'Replication gate N4.5', ka: '7 პირობა: მხოლოდ გამეორებული გადის', in: ['cands'], out: ['survivors'],
    when: 'ყოველი batch-ის ბოლოს', file: 'analytics/discovery.py · gate()',
    what: '(1) 7 validate fold-იდან ≥ 70 %-ში იგივე ნიშანი · (2) placebo: დროში ციკლური ძვრა, 200×, p < 0.01 · (3) ფაქტორის გარეშე ≥ 0.2 · (4) ყოველი ნაწილის მოხსნა ამცირებს შედეგს · (5) Romano-Wolf + FDR + PBO · (6) ≥ 2 ფასის ზოლი · (7) junk-ის და კუდის გარეშე. უარყოფითი კონტროლი: შედეგები აირევა და არაფერი უნდა გაიაროს.',
    io: 'კანდიდატები → გადარჩენილები (ჯერ 0)' },
  { id: 'why', k: 'discover', x: 1220, y: 650, ic: '🔍', t: 'Why engine', ka: 'რატომ მუშაობს / ვერ მუშაობს სიგნალი', in: ['atoms', 'idio'], out: ['why'],
    when: 'შაბათობით (n44_why) + ერთი fire მოთხოვნით', file: 'analytics/n44_why.py',
    what: 'ყოველ Brain edge-ზე: რომელი კონტექსტი ეხმარება ან ავნებს (მხოლოდ გამეორებული, 2004-08 + ≥ 5/7 fold + FDR), წაგებული fire-ების ტიპები (SHAP კლასტერები) და ერთი fire-ის ახსნა. გაუმეორებელ მიზეზს არ იგონებს.',
    io: 'სიგნალი → helpers / hurters / ტიპები' },

  { id: 'sealed', k: 'discover', x: 1520, y: 450, ic: '📜', t: 'Sealed study · HOLDOUT', ka: 'დალუქვა → ერთი წაკითხვა → forward', in: ['survivors'], out: ['verdict'],
    when: 'გადარჩენილზე ან შენი კითხვით', file: 'research_out/<study>/ · sealed-study skill',
    what: 'ჰიპოთეზა, ზღვრები და ფანჯრები შედეგის ნახვამდე ილუქება (hash + commit). 2023-26 HOLDOUT ერთხელ იკითხება, შემდეგ forward, რომელიც თარიღამდე ვერ გაეშვება. მაგალითი: S2D bear rally, HOLDOUT −1.83 → Brain-ში ×0.5, forward 2027-08-02.',
    io: 'კანდიდატი → SUPPORTED / WEAK / NULL' },

  { id: 'report', k: 'watch', x: 1220, y: 20, ic: '📰', t: 'Monitors · daily report', ka: 'drift, forward-ები, ჯანმრთელობა, რეპორტი', in: ['beliefs', 'p', 'survivors', 'clean'], out: ['alerts'],
    when: 'ყოველ ღამე (n7_report)', file: 'analytics/monitors.py → reports/analytics/daily_<date>',
    what: 'CUSUM: სიგნალი, რომელიც რწმენას მკვეთრად ცდება · forward-ების რეესტრი (16 დალუქული) · კონტრაქტი, RAM, დისკი · რწმენის 5 ყველაზე დიდი ცვლილება მიზეზით. ალერტი = კვლევის რიგი, ავტომატურად არაფერი იცვლება.',
    io: 'ყველა ზემოთ → 🏠 ჩანართი + რეპორტი' },

  { id: 'a1', k: 'agent', x: 1520, y: 20, ic: '🧠', t: 'A1 · Chief analyst', ka: 'დილის აგენტი 08:20', in: ['alerts'], out: ['summary', 'handover'],
    when: 'ორშ-პარ 08:20 (scheduled task)', file: '.claude/skills/analytics-routine',
    what: 'Claude კითხულობს დღის რეპორტს, წერს ქართულ შეჯამებას (≤ 12 ხაზი) და ალერტს შესაბამის აგენტს გადასცემს. მხოლოდ კითხულობს: heal-ს, forward-ს და Brain-ს არ ეხება.',
    io: 'რეპორტი → შეჯამება + გადაცემა' },
  { id: 'a2', k: 'agent', x: 1820, y: 0, ic: '🩺', t: 'A2 · Data steward', ka: 'დიაგნოზი და heal', in: ['handover'],
    when: 'კონტრაქტი FAIL / DEGRADED ღამე', file: '.claude/skills/data-heal · analytics.cli diagnose',
    what: 'ცნობილი შეცდომა (Massive 502 → 1H/4H gate NOT PASS) → dual writer თავიდან, მერე გამოტოვებული ნაბიჯები. მაქსიმუმ 2 ცდა, მერე შენთან.',
    io: 'ალერტი → heal / შენთან' },
  { id: 'a5', k: 'agent', x: 1820, y: 230, ic: '🗡', t: 'A4 · A5 · Lead & skeptic', ka: 'batch-ის მართვა და კანდიდატის „მოკვლა“', in: ['survivors'], out: ['audited'],
    when: 'შაბათი / ყოველ გადარჩენილზე', file: 'discovery-batch · candidate-audit',
    what: 'A4 უშვებს batch-ს და უარყოფით კონტროლს. A5 ცდილობს მოკლას: top-20 ტიკერის მოხსნა, +50 bp ხარჯი, A_idio, 1/99 trim, ზოლები, lookahead. ერთი FAIL = მოკლულია.',
    io: 'გადარჩენილი → PASS / KILL' },
  { id: 'a8', k: 'agent', x: 1820, y: 650, ic: '💬', t: 'A3 · A7 · A8 · Analysts', ka: 'კითხვები, ტურნირი, ახსნა, თარიღები', in: ['why', 'p'],
    when: 'შენი კითხვით', file: 'combo-query · forecaster-tournament · why-explainer · date-diff',
    what: 'A3 შენს კითხვას კომბინაციად აქცევს, A7 ტურნირს კითხულობს, A8 ხსნის, რატომ ვერ იმუშავა fire-მა, და ადარებს ორ თარიღს. რიცხვებს მხოლოდ ფაილებიდან იღებენ.',
    io: 'კითხვა → სტანდარტული პასუხი ქართულად' },
  { id: 'you', k: 'human', x: 2120, y: 300, ic: '👤', t: 'You', ka: 'ყოველი ცვლილება მხოლოდ შენი ✅-ით', in: ['summary', 'audited', 'verdict'], out: ['approve'],
    when: 'ყოველთვის', file: '—',
    what: 'იღებ შეჯამებას, ვერდიქტებს და წინადადებებს. Brain-ის წესი, gate და ზღვარი იცვლება მხოლოდ მაშინ, როცა შენ იტყვი „ki“.',
    io: 'მტკიცებულება → ✅ / ✖' },
  { id: 'brain', k: 'human', x: 2120, y: 560, ic: '🤖', t: 'Brain (A9 bridge)', ka: 'წინადადება → loopclose → Brain', in: ['approve'],
    when: 'forward CONFIRMED-ის შემდეგ', file: 'brain-proposal · brain/loopclose.py',
    what: 'A9 forward-ით დადასტურებულ შედეგს მტკიცებულების პაკეტად აწყობს და Brain-ის წინადადებების რიგში დებს. Brain მას შენი ✅-ის შემდეგ იღებს. დღეს ამ გზით მოქმედებს: RS/DR ×0.5, S2D ×0.5.',
    io: 'დადასტურებული → Brain-ის gate / ზომა' },
]

const WIRES = [
  ['bars', 'bars', 'marks', 'bars', 'data', true], ['bars', 'bars', 'outcomes', 'bars', 'data', true], ['bars', 'bars', 'junk', 'bars', 'data'],
  ['bars', 'bars', 'contract', 'bars', 'gate'], ['marks', 'marks', 'contract', 'marks', 'gate', true], ['outcomes', 'A', 'contract', 'A', 'gate', true],
  ['contract', 'clean', 'atoms', 'clean', 'engine', true], ['junk', 'junk', 'atoms', 'junk', 'data'],
  ['atoms', 'atoms', 'factors', 'atoms', 'engine', true], ['atoms', 'atoms', 'console', 'atoms', 'engine'], ['factors', 'idio', 'console', 'idio', 'engine'],
  ['factors', 'idio', 'beliefs', 'idio', 'belief', true], ['beliefs', 'beliefs', 'tournament', 'beliefs', 'belief', true],
  ['atoms', 'atoms', 'miners', 'atoms', 'discover', true], ['factors', 'idio', 'miners', 'idio', 'discover'], ['miners', 'cands', 'n45', 'cands', 'discover', true],
  ['atoms', 'atoms', 'why', 'atoms', 'discover'], ['factors', 'idio', 'why', 'idio', 'discover'],
  ['n45', 'survivors', 'sealed', 'survivors', 'discover', true], ['n45', 'survivors', 'a5', 'survivors', 'agent'],
  ['beliefs', 'beliefs', 'report', 'beliefs', 'watch'], ['tournament', 'p', 'report', 'p', 'watch', true], ['n45', 'survivors', 'report', 'survivors', 'watch'],
  ['contract', 'clean', 'report', 'clean', 'watch'], ['report', 'alerts', 'a1', 'alerts', 'agent', true],
  ['a1', 'handover', 'a2', 'handover', 'agent'], ['a1', 'summary', 'you', 'summary', 'human', true], ['a5', 'audited', 'you', 'audited', 'human'],
  ['sealed', 'verdict', 'you', 'verdict', 'human', true], ['why', 'why', 'a8', 'why', 'agent'], ['tournament', 'p', 'a8', 'p', 'agent'],
  ['you', 'approve', 'brain', 'approve', 'human', true],
]

const nodeH = () => 74 + 2 * 19 + 30
const hm = t => (t || '').slice(5, 16).replace('T', ' ')

export default function AnalyticsCanvas() {
  const [nm, setNm] = useState(null); const [home, setHome] = useState(null); const [why, setWhy] = useState(null); const [st, setSt] = useState(null)
  const [sel, setSel] = useState(null)
  const [pos, setPos] = useState(() => { try { return JSON.parse(localStorage.getItem('analyticsCanvasPos1') || '{}') } catch { return {} } })
  const [view, setView] = useState({ x: 10, y: 10, k: 0.7 })
  const [q, setQ] = useState('')
  const drag = useRef(null); const moved = useRef(false); const box = useRef(null)

  const load = () => {
    api.analyticsNodes().then(d => setNm(d?.error ? null : d)).catch(() => {})
    api.analyticsHome().then(d => setHome(d?.error ? null : d)).catch(() => {})
    api.analyticsWhy().then(d => setWhy(d?.error ? null : d)).catch(() => {})
    api.analyticsStatus().then(d => setSt(d?.error ? null : d)).catch(() => {})
  }
  useEffect(() => { load(); const t = setInterval(load, 60000); return () => clearInterval(t) }, [])
  useEffect(() => { try { localStorage.setItem('analyticsCanvasPos1', JSON.stringify(pos)) } catch { /* private mode */ } }, [pos])

  const live = useMemo(() => {
    const by = Object.fromEntries((nm?.nodes || []).map(n => [n.id, n]))
    const badge = ids => {
      const ns = ids.map(i => by[i]).filter(Boolean); if (!ns.length) return 'never'
      if (ns.some(n => ['fail', 'error'].includes(n.last_run?.state))) return 'fail'
      if (ns.some(n => n.age_h == null)) return 'never'
      const lim = ns.some(n => n.schedule === 'შაბათობით') ? 24 * 8 : 36
      if (ns.some(n => n.age_h > lim)) return 'warn'
      return ns.every(n => n.last_run?.state === 'ok') ? 'done' : 'fresh'
    }
    const upd = ids => { const n = by[ids[0]]; return n?.updated ? `${n.updated.slice(5)} · ${n.age_h} სთ` : '—' }
    const h = home?.health || {}, c = h.contract || {}, f = home?.factors || {}, t = home?.tournament, dsc = home?.discovery
    const fw = (Array.isArray(home?.forward) ? home.forward : []).filter(x => x.status !== 'done')
    const out = {
      bars: [badge(ORCH.bars), [['ბოლო დღე', h.lake_last_day || '—'], ['განახლდა', upd(ORCH.bars)]]],
      marks: [badge(ORCH.marks), [['მარკები', '~2,100 + Edge'], ['განახლდა', upd(ORCH.marks)]]],
      outcomes: [badge(ORCH.outcomes), [['ერთეული', 'Book60 A'], ['განახლდა', upd(ORCH.outcomes)]]],
      junk: [badge(ORCH.junk), [['ჭრილები', 'ყველა · J0 · J1-J3'], ['განახლდა', upd(ORCH.junk)]]],
      contract: [Object.values(c).some(v => v.gate !== 'PASS') ? 'fail' : badge(ORCH.contract), [['bars · marks · outc.', ['bars', 'marks', 'outcomes'].map(k => c[k]?.gate || '—').join(' · ')], ['შემოწმდა', upd(['n06_outcomes'])]]],
      atoms: [badge(ORCH.atoms), [['ატომები', st?.atoms ? `${st.atoms.sparse.toLocaleString()} + ${st.atoms.dense}` : '—'], ['განახლდა', upd(ORCH.atoms)]]],
      factors: [badge(ORCH.factors), [['RS 60 დ.', f.last ? `${f.last.rs >= 0 ? '+' : ''}${f.last.rs} (p${f.pct?.rs})` : '—'], ['momentum', f.last ? `${f.last.mom >= 0 ? '+' : ''}${f.last.mom} (p${f.pct?.mom})` : '—']]],
      console: ['idle', [['სიჩქარე', '~2 წმ'], ['ledger', 'ყოველი შემოწმება']]],
      beliefs: [badge(ORCH.beliefs), [['სიგნალები', '1,886 × თვე'], ['განახლდა', upd(ORCH.beliefs)]]],
      tournament: [badge(ORCH.tournament), [['ჩემპიონი', t?.champion || '—'], ['განახლდა', upd(ORCH.tournament)]]],
      miners: [badge(ORCH.miners), [['ბოლო batch', dsc?.batch || '—'], ['კანდიდატები', dsc?.candidates ?? '—']]],
      n45: [dsc ? 'fresh' : 'never', [['გადარჩა', dsc?.survivors ?? '—'], ['SPA p', dsc?.spa_p ?? '—']]],
      why: [badge(ORCH.why), [['სიგნალები', why?.signals?.length ?? '—'], ['გამეორებული ≥1', why?.signals ? why.signals.filter(s => s.helpers + s.hurters > 0).length : '—']]],
      sealed: ['idle', [['forward-ები', fw.length || '—'], ['უახლოესი', fw[0] ? `${fw[0].read_on} ${fw[0].name}` : '—']]],
      report: [badge(ORCH.report), [['ალერტები', home?.alerts?.length ?? '—'], ['drift', Array.isArray(home?.drift) ? home.drift.length : '—']]],
      a1: ['sched', [['შემდეგი', 'ორშ-პარ 08:20'], ['გამოსავალი', 'routine_<date>.md']]],
      a2: [(home?.alerts || []).some(a => /contract|failed|RAM|disk/.test(a)) ? 'warn' : 'idle', [['დღეს', (home?.alerts || []).some(a => /contract|failed/.test(a)) ? 'საჭიროა' : 'საჭირო არაა'], ['RAM', h.ram_free_pct != null ? `${h.ram_free_pct}% თავისუფალი` : '—']]],
      a5: ['idle', [['აუდიტზე', dsc?.survivors ?? 0], ['წესი', '1 FAIL = KILL']]],
      a8: ['idle', [['skill-ები', '4'], ['ენა', 'ქართული']]],
      you: ['live', [['გადასაწყვეტი', home?.alerts?.length ? `${home.alerts.length} ალერტი` : '—'], ['წესი', 'მხოლოდ ✅']]],
      brain: ['live', [['მოქმედი', 'RS/DR ×0.5 · S2D ×0.5'], ['forward', '2027-08-02 · 08-15']]],
    }
    return out
  }, [nm, home, why, st])

  const P = id => ({ x: (pos[id]?.x ?? NODES.find(n => n.id === id).x), y: (pos[id]?.y ?? NODES.find(n => n.id === id).y) })
  const portY = (n, list, name) => P(n.id).y + 52 + 14 + (Math.max(0, (list || []).indexOf(name))) * 16
  const onDown = e => {
    if (e.button !== 0) return
    const nid = e.target.closest?.('[data-drag]')?.getAttribute('data-drag')
    drag.current = nid ? { kind: 'node', id: nid, sx: e.clientX, sy: e.clientY, ox: P(nid).x, oy: P(nid).y, moved: false }
      : e.target.closest?.('[data-node]') ? null : { kind: 'pan', sx: e.clientX, sy: e.clientY, ox: view.x, oy: view.y }
  }
  const onMove = e => {
    const d = drag.current; if (!d) return
    const dx = e.clientX - d.sx, dy = e.clientY - d.sy
    if (d.kind === 'pan') setView(v => ({ ...v, x: d.ox + dx, y: d.oy + dy }))
    else { d.moved = d.moved || Math.abs(dx) + Math.abs(dy) > 3; setPos(p => ({ ...p, [d.id]: { x: Math.round(d.ox + dx / view.k), y: Math.round(d.oy + dy / view.k) } })) }
  }
  const onUp = () => { moved.current = !!drag.current?.moved; drag.current = null }
  useEffect(() => {
    const el = box.current; if (!el) return
    const wheel = e => {
      e.preventDefault()
      const r = el.getBoundingClientRect(), mx = e.clientX - r.left, my = e.clientY - r.top
      setView(v => { const k = Math.min(1.6, Math.max(0.3, v.k * (e.deltaY < 0 ? 1.1 : 0.9))); return { k, x: mx - (mx - v.x) * k / v.k, y: my - (my - v.y) * k / v.k } })
    }
    el.addEventListener('wheel', wheel, { passive: false })
    return () => el.removeEventListener('wheel', wheel)
  }, [])
  const fit = () => {
    const el = box.current; if (!el) return
    const xs = NODES.map(nd => P(nd.id).x), ys = NODES.map(nd => P(nd.id).y)
    const w = Math.max(...xs) + NW - Math.min(...xs) + 40, h = Math.max(...ys) + 200 - Math.min(...ys) + 40
    const k = Math.max(0.3, Math.min(1.1, el.clientWidth / w, el.clientHeight / h))
    setView({ k, x: 20 - Math.min(...xs) * k, y: 20 - Math.min(...ys) * k })
  }
  useEffect(() => { const t = setTimeout(fit, 60); return () => clearTimeout(t) }, [])  // eslint-disable-line react-hooks/exhaustive-deps
  const focus = id => { const p = P(id); setSel(id); setView(v => ({ ...v, x: 260 - p.x * v.k, y: 160 - p.y * v.k })) }

  const insights = useMemo(() => {
    const I = [], d = home?.discovery
    if (d) I.push(`აღმოჩენის ბოლო batch (${d.batch}): ${d.candidates} კანდიდატიდან კარიბჭე ${d.survivors}-მა გაიარა. ეს ნორმალურია: შემთხვევითად არეულ შედეგებზე იგივე ძრავა 0-ს იძლევა, ანუ რაც გადის, ხმაური არ არის.`)
    const nw = (why?.signals || []).filter(s => s.helpers + s.hurters === 0).length
    if (why?.signals) I.push(`Brain-ის ${why.signals.length} სიგნალიდან ${nw}-ს არცერთი გამეორებული „როდის უკეთ მუშაობს“ პირობა არ აქვს. კონტექსტური წესები ერთ პერიოდში ჩანს და მეორეში ქრება, ამიტომ მათ Brain-ში არ ვამატებთ.`)
    const fw = (Array.isArray(home?.forward) ? home.forward : []).filter(x => x.status === 'DUE')
    fw.forEach(x => I.push(`⏳ ${x.name}: forward-ის წაკითხვის დროა (seal ${x.seal}). ერთხელ, sealed-study skill-ით.`))
    if (Array.isArray(home?.drift) && home.drift.length) I.push(`📉 ${home.drift.length} სიგნალი რწმენას მკვეთრად ცდება (CUSUM). ეს კვლევის რიგია და არა ვერდიქტი, ავტომატურად არაფერი იცვლება.`)
    return I
  }, [home, why])

  const n = sel && NODES.find(x => x.id === sel)
  const lib = Object.entries(KIND).map(([k, v]) => [k, v, NODES.filter(x => x.k === k && (!q || (x.t + x.ka).toLowerCase().includes(q.toLowerCase())))])
  const events = nm?.events || []

  return (
    <div className="flex flex-col" style={{ height: 'calc(100vh - 185px)', minHeight: 600, background: '#070b14' }}>
      <div className="flex items-center gap-3 px-3 py-2 border-b border-slate-800 text-[11px] flex-wrap">
        <span className="font-mono font-bold tracking-widest text-cyan-300">ANALYTICS · NODE MAP</span>
        <span className="text-slate-500">ზედა ზოლის გადათრევა: კვანძის გადაადგილება · ფონი: ხედის გადაადგილება · ბორბალი: ზუმი · დაჭერა: ახსნა</span>
        <span className="flex-1" />
        {Object.entries(KIND).map(([k, v]) => <span key={k} className="flex items-center gap-1 text-slate-400"><span className="w-2 h-2 rounded-full" style={{ background: v.c }} />{v.ka}</span>)}
        <button onClick={fit} className="ml-2 px-2 py-0.5 rounded bg-slate-800 hover:bg-slate-700 text-slate-200">⤢ fit</button>
        <button onClick={() => setPos({})} className="px-2 py-0.5 rounded bg-slate-800 hover:bg-slate-700 text-slate-200">↺ layout</button>
      </div>
      <div className="flex flex-1 min-h-0">
        <div ref={box} className="relative flex-1 overflow-hidden select-none" style={{ cursor: drag.current?.kind === 'pan' ? 'grabbing' : 'grab',
          backgroundImage: 'radial-gradient(#1e293b 1px, transparent 1px)', backgroundSize: `${22 * view.k}px ${22 * view.k}px`, backgroundPosition: `${view.x}px ${view.y}px` }}
          onMouseDown={onDown} onMouseMove={onMove} onMouseUp={onUp} onMouseLeave={onUp}>
          <div style={{ position: 'absolute', left: 0, top: 0, transform: `translate(${view.x}px,${view.y}px) scale(${view.k})`, transformOrigin: '0 0' }}>
            <svg width="2400" height="900" style={{ position: 'absolute', left: 0, top: 0, overflow: 'visible', pointerEvents: 'none' }}>
              {WIRES.map(([a, ao, b, bi, k, main], i) => {
                const A = NODES.find(x => x.id === a), B = NODES.find(x => x.id === b)
                const x1 = P(a).x + NW, y1 = portY(A, A.out, ao), x2 = P(b).x, y2 = portY(B, B.in, bi)
                const dx = Math.max(60, Math.abs(x2 - x1) / 2), on = sel && (sel === a || sel === b)
                return <path key={i} d={`M${x1},${y1} C${x1 + dx},${y1} ${x2 - dx},${y2} ${x2},${y2}`} fill="none" stroke={KIND[k].c}
                  strokeWidth={on ? 3 : main ? 2.2 : 1.5} opacity={sel && !on ? 0.25 : 0.9} strokeDasharray={main ? undefined : '4 5'} />
              })}
            </svg>
            {NODES.map(nd => {
              const p = P(nd.id), c = KIND[nd.k].c, [stt, kv] = live[nd.id] || ['idle', []]
              const [bl, bc] = BADGE[stt] || BADGE.idle, isSel = sel === nd.id
              return (
                <div key={nd.id} data-node={nd.id} onClick={() => { if (!moved.current) setSel(isSel ? null : nd.id); moved.current = false }}
                  className="absolute rounded-lg text-left cursor-pointer"
                  style={{ left: p.x, top: p.y, width: NW, background: '#0d1424', border: `1.5px solid ${isSel ? c : c + '88'}`,
                    boxShadow: isSel ? `0 0 0 3px ${c}33, 0 8px 24px #0008` : '0 6px 18px #0006' }}>
                  <div data-drag={nd.id} className="flex items-center gap-1.5 px-2.5 py-1.5 rounded-t-lg" style={{ background: c + '1f', cursor: 'move', borderBottom: `1px solid ${c}44` }}>
                    <span>{nd.ic}</span>
                    <span className="text-[12px] font-semibold text-slate-100 tracking-wide truncate">{nd.t}</span>
                    <span className="ml-auto text-[9px] font-mono font-bold px-1.5 py-0.5 rounded" style={{ color: bc, border: `1px solid ${bc}`, background: bc + '1a' }}>{bl}</span>
                  </div>
                  <div className="px-2.5 pt-1.5 pb-2">
                    <div className="text-[11px] text-slate-400 mb-1.5">{nd.ka}</div>
                    {kv.map(([k, v]) => (
                      <div key={k} className="flex items-center justify-between rounded px-1.5 py-0.5 mb-0.5 font-mono text-[10.5px]" style={{ background: '#111c30' }}>
                        <span className="text-slate-500">{k}</span><span className="text-slate-200 truncate ml-2">{String(v ?? '—')}</span>
                      </div>
                    ))}
                    <div className="mt-1.5 flex items-center gap-1 flex-wrap">
                      {(nd.in || []).map(x => <span key={x} className="text-[9px] font-mono px-1 rounded bg-slate-800 text-slate-400">◂ {x}</span>)}
                      {(nd.out || []).map(x => <span key={x} className="text-[9px] font-mono px-1 rounded" style={{ background: c + '22', color: c }}>{x} ▸</span>)}
                    </div>
                  </div>
                  {(nd.in || []).map(x => <span key={x} className="absolute w-2.5 h-2.5 rounded-full" style={{ left: -6, top: portY(nd, nd.in, x) - p.y - 5, background: '#0d1424', border: `2px solid ${c}` }} />)}
                  {(nd.out || []).map(x => <span key={x} className="absolute w-2.5 h-2.5 rounded-full" style={{ right: -6, top: portY(nd, nd.out, x) - p.y - 5, background: c }} />)}
                </div>
              )
            })}
          </div>
        </div>
        <div className="w-[320px] shrink-0 border-l border-slate-800 flex flex-col min-h-0" style={{ background: '#0a0f1c' }}>
          {n ? (
            <div className="p-3 overflow-y-auto">
              <div className="flex items-center gap-2 mb-2">
                <span className="text-lg">{n.ic}</span>
                <div><div className="text-sm font-semibold text-slate-100">{n.t}</div><div className="text-[11px]" style={{ color: KIND[n.k].c }}>{KIND[n.k].ka} · {n.ka}</div></div>
                <button className="ml-auto text-slate-500 hover:text-slate-300" onClick={() => setSel(null)}>✕</button>
              </div>
              <div className="text-[10px] font-mono text-slate-500 mb-1">რას აკეთებს</div>
              <p className="text-[13px] text-slate-200 leading-relaxed mb-3">{n.what}</p>
              <div className="space-y-2 text-[12px]">
                <div><div className="text-[10px] font-mono text-slate-500">როდის მუშაობს</div><div className="text-slate-300">{n.when}</div></div>
                <div><div className="text-[10px] font-mono text-slate-500">შემავალი → გამომავალი</div><div className="text-slate-300">{n.io}</div></div>
                <div><div className="text-[10px] font-mono text-slate-500">სად არის კოდი</div><div className="text-slate-400 font-mono text-[11px] break-words">{n.file}</div></div>
                <div><div className="text-[10px] font-mono text-slate-500 mb-1">ახლა</div>
                  {((live[n.id] || [])[1] || []).map(([k, v]) => <div key={k} className="flex justify-between font-mono text-[11px] text-slate-300"><span className="text-slate-500">{k}</span><span>{String(v ?? '—')}</span></div>)}
                  {(ORCH[n.id] || []).map(id => { const o = (nm?.nodes || []).find(x => x.id === id); return o && <div key={id} className="text-[11px] text-slate-500 font-mono">{id}: ბოლო გაშვება {o.last_run ? `${o.last_run.state} ${hm(o.last_run.at)} · ${o.last_run.secs ?? '—'} წმ` : 'ხელით / ჯერ არა'} · მედიანა {o.median_secs ?? '—'} წმ</div> })}
                </div>
                <div><div className="text-[10px] font-mono text-slate-500 mb-1">კავშირები</div>
                  {WIRES.filter(w => w[0] === n.id || w[2] === n.id).map((w, i) => {
                    const other = NODES.find(x => x.id === (w[0] === n.id ? w[2] : w[0]))
                    return <button key={i} onClick={() => focus(other.id)} className="block text-[11px] text-sky-300 hover:underline">{w[0] === n.id ? '→' : '←'} {other.ic} {other.t} <span className="text-slate-500">({w[0] === n.id ? w[1] : w[3]})</span></button>
                  })}
                </div>
              </div>
            </div>
          ) : (
            <>
              <div className="p-3 border-b border-slate-800">
                <div className="text-[10px] font-mono tracking-widest text-slate-500 mb-1.5">ბიბლიოთეკა</div>
                <input value={q} onChange={e => setQ(e.target.value)} placeholder="კვანძის ძებნა…" className="w-full bg-slate-900 border border-slate-700 rounded px-2 py-1 text-[12px] text-slate-200 mb-2" />
                <div className="max-h-[300px] overflow-y-auto space-y-2">
                  {lib.filter(([, , xs]) => xs.length).map(([k, v, xs]) => (
                    <div key={k}>
                      <div className="text-[10px] font-mono mb-0.5" style={{ color: v.c }}>{v.ka.toUpperCase()}</div>
                      {xs.map(x => { const b = BADGE[(live[x.id] || ['idle'])[0]] || BADGE.idle; return (
                        <button key={x.id} onClick={() => focus(x.id)} className="w-full text-left flex items-center gap-2 px-1.5 py-1 rounded hover:bg-slate-800">
                          <span>{x.ic}</span><span className="text-[12px] text-slate-200">{x.t}</span>
                          <span className="ml-auto text-[9px] font-mono px-1 rounded" style={{ color: b[1], border: `1px solid ${b[1]}` }}>{b[0]}</span>
                        </button>) })}
                    </div>
                  ))}
                </div>
              </div>
              <div className="p-3 overflow-y-auto">
                <div className="text-[10px] font-mono tracking-widest text-slate-500 mb-1.5">ასისტენტი</div>
                {insights.map((t, i) => <div key={i} className="rounded border border-amber-800/50 bg-amber-950/20 px-2.5 py-2 text-[12px] text-amber-100/90 mb-2 leading-relaxed">{t}</div>)}
              </div>
            </>
          )}
        </div>
      </div>
      <div className="h-[130px] shrink-0 border-t border-slate-800 overflow-y-auto" style={{ background: '#080d18' }}>
        <div className="sticky top-0 px-3 py-1 text-[10px] font-mono tracking-widest text-slate-500 border-b border-slate-800" style={{ background: '#080d18' }}>შესრულების ქრონიკა · ბოლო მოვლენები</div>
        {events.map((e, i) => (
          <div key={i} className="flex items-center gap-3 px-3 py-0.5 text-[11px] font-mono hover:bg-slate-900">
            <span className="text-slate-500 w-28 shrink-0">{hm(e.at)}</span>
            <span className="w-28 shrink-0 truncate" style={{ color: e.k === 'warn' ? '#fbbf24' : e.k === 'agent' ? '#a78bfa' : '#34d399' }}>{e.src}</span>
            <span className="text-slate-300 truncate" title={e.msg}>{e.msg}</span>
          </div>
        ))}
      </div>
    </div>
  )
}
