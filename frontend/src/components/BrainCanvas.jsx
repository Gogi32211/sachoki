import { useEffect, useMemo, useRef, useState } from 'react'
import { api } from '../api'

// 🧩 Brain node canvas (user 2026-11-01: "the blueprint should look like a node editor — nodes, wires, a library, a
// timeline — with a drawer that explains everything in Georgian"). Pan (drag the background), zoom (wheel), drag nodes
// by their header (layout kept in localStorage), click a node or a library item for the Georgian explanation.

const KIND = {
  data: { c: '#22d3ee', ka: 'მონაცემი' },
  decide: { c: '#facc15', ka: 'გადაწყვეტილება' },
  book: { c: '#34d399', ka: 'წიგნი' },
  agent: { c: '#a78bfa', ka: 'აგენტი' },
  know: { c: '#f59e0b', ka: 'ცოდნა' },
  human: { c: '#f87171', ka: 'ადამიანი' },
  watch: { c: '#f472b6', ka: 'მონიტორინგი' },
}
const BADGE = { run: ['RUNNING', '#facc15'], done: ['DONE', '#34d399'], warn: ['WARN', '#fbbf24'], fail: ['FAIL', '#f87171'], blocked: ['BLOCKED', '#f87171'],
  idle: ['IDLE', '#64748b'], never: ['NO RECORD', '#475569'], live: ['DATA', '#22d3ee'] }
// Brain Map audit 2026-11-01: a job's badge comes ONLY from the run journal (reports/brain_daily/runs.jsonl via overview.runs) —
// RUNNING = a start without an end, never inferred from a file existing. Nodes without a job show their data (DATA / IDLE).
const JOBS = {
  fill: ['paper_loop.auto_take', 'paper_loop.auto_close'], fires: ['paper_loop.auto_take'], gates: ['paper_loop.auto_take'],
  rank: ['paper_loop.auto_take'], order: ['paper_loop.auto_take'], full: ['fullbook.apply'], resolver: ['requests_auto'],
  evals: ['answers.score'], loop: ['loopclose.refresh'], stories: ['stories.record', 'stories.score'], weekly: ['weekly.build'],
  critic: ['critic.pack'], hb: ['heartbeat', 'daily_report'], learn: ['learn.calibrate', 'learn.revalidate'],
  shadow: ['shadow.observe'],
}
const RUNSTATE = { running: 'run', ok: 'done', error: 'fail', blocked: 'blocked', abandoned: 'warn', skipped: 'idle' }
const hm = t => (t || '').slice(5, 16).replace('T', ' ')
const NW = 238

// in / out ports by name; wires connect out → in
const NODES = [
  { id: 'data', k: 'data', x: 30, y: 40, ic: '📥', t: 'Market data', ka: 'ფასები და სიგნალები', out: ['bars'],
    when: 'ყოველ ღამე 02:30 (ნიუ-იორკის დახურვიდან 90 წუთში)', file: 'update_all.sh → data/*.duckdb',
    what: 'ყველა აქციის ფასი (1D, 1H, 4H, 15m) და ყველა ძრავის სიგნალი (T/Z, L, VSA…). ყოველ ღამე ახლდება. Brain-ის ყველა გადაწყვეტილება აქედან იწყება.',
    io: 'ვენდორის ბარები → DuckDB → Brain-ის ყველა მოდული' },
  { id: 'ctx', k: 'data', x: 30, y: 250, ic: '📰', t: 'Context feeds', ka: 'კონტექსტი: SEC, ახალი ამბები', out: ['context'],
    when: 'SEC — შაბათობით; news/insider — მოთხოვნისას', file: 'earnings_feed.py · dossier.py',
    what: 'რაც ფასში არ ჩანს: რეპორტების თარიღები SEC-იდან, ახალი ამბების სათაურები, ინსაიდერების ყიდვები, კომპანიის კავშირები, ოფციონების (GEX) ჟურნალი.',
    io: '→ earnings-ის ფილტრი, კითხვებზე პასუხები, Claude-ის dossier' },
  { id: 'ingate', k: 'data', x: 30, y: 430, ic: '🧹', t: 'Input gate', ka: 'ძველი და გაფუჭებული მონაცემის ფილტრი', in: ['bars'], out: ['clean'],
    when: 'ყოველ გაშვებაზე + 11:30 heartbeat', file: 'heartbeat.py · სკანერების stale-ფილტრები',
    what: 'გადაწყვეტილებამდე არ გადის დუბლირებული სტრიქონები, 7 დღეზე ძველი ბარები, ან დღე, როცა ღამის განახლება ჩავარდა.',
    io: 'ბარები → მხოლოდ სუფთა, ახალი ბარები' },

  { id: 'regime', k: 'decide', x: 330, y: 40, ic: '🌦', t: '① Regime', ka: 'ბაზრის ნებართვა', in: ['clean'], out: ['risk'],
    when: '18:35 ორშ-პარ', file: 'brain/regime.py',
    what: 'SPY-ის ტრენდი და ბაზრის სიგანე → რისკის კოეფიციენტი და რომელი სეტაპებია დღეს დაშვებული. კვლევამ აჩვენა: ბაზრის მდგომარეობა ცალკეულ სიგნალს ვერ ფილტრავს, მხოლოდ რისკს ამცირებს.',
    io: 'SPY + breadth → ×რისკი' },
  { id: 'fires', k: 'decide', x: 330, y: 230, ic: '⚡', t: '② Edge fires', ka: 'რომელი სეტაპი დაიწვა', in: ['risk', 'registry'], out: ['candidates'],
    when: '18:35', file: 'brain/live.py · run_universe()',
    what: 'ლიკვიდურ აქციებში ეძებს, სად დაიწვა რეესტრის (დადასტურებული) სეტაპი ბოლო ბარზე. ეს არის კანდიდატების სია.',
    io: 'სიგნალები + რეესტრი → კანდიდატები' },
  { id: 'gates', k: 'decide', x: 630, y: 40, ic: '🛡', t: '③ Safety gates', ka: '20 უსაფრთხოების შემოწმება', in: ['candidates', 'override'], out: ['passed', 'vetoed'],
    when: '18:35, თითოეულ კანდიდატზე', file: 'brain/gates.py (20 gate)',
    what: '20 შემოწმება (+ შენ მიერ დადასტურებული override). რეალურად: 4 აჩერებს ტრეიდს (📉 200-ის ქვემოთ რალი, ექსტრემალური ვოლატილობა, Hurst > 0.65, 📌 „მიჯაჭვული“), 4 ზომას ცვლის (×1.1 / ×1.15 / ×1.1 / ×0.8), 12 მხოლოდ ჩანს და არაფერს ცვლის. მტკიცებულების ფანჯარა თითოეულს სხვადასხვა აქვს — ზოგი 2021-26, ზოგი post-hoc; სია და ფანჯრები ქვემოთ, კოდიდან (gates.GATE_MODE).',
    io: 'კანდიდატი + ბარის მდგომარეობა → stop ან ×ზომა + მიზეზი' },
  { id: 'rank', k: 'decide', x: 630, y: 260, ic: '🏅', t: '④ Rank & slots', ka: 'რეიტინგი და 10 ადგილი', in: ['passed'], out: ['buy', 'trace'],
    when: '18:35', file: 'brain/spine.py · portfolio.py · policy.py',
    what: 'შემოწმებაგავლილებს ალაგებს: core სეტაპი → სეტაპის ისტორიული მედიანა → ⚖️ ev_n. თავისუფალ ადგილებს (სულ 10) საუკეთესოები იკავებენ. ⚠️ ახლა 319-დან ადგილს 2 იღებს — ანუ რეიტინგი წყვეტს თითქმის ყველაფერს.',
    io: 'გაფილტრული სია → ყიდვის გეგმა' },
  { id: 'order', k: 'decide', x: 930, y: 40, ic: '🎯', t: '⑤ Pullback order', ka: 'ვარდნაზე ყიდვის ორდერი', in: ['buy'], out: ['fill'],
    when: 'დგება 18:35, მოწმდება ყოველ სესიას', file: 'brain/pending.py → pending.json',
    what: 'სიგნალს არ ედევნება: ელოდება, რომ ფასი სიგნალის ბარის მინიმუმს ქვემოთ ჩავიდეს და მწვანედ დაიხუროს, 5 ბარის განმავლობაში. თუ ვარდნა არ მოვიდა — ორდერი იწურება.',
    io: 'ყიდვის გეგმა → ორდერი → შესრულება ან ვადის გასვლა' },
  { id: 'fill', k: 'decide', x: 930, y: 250, ic: '🧾', t: '⑥ Fill & exit', ka: 'შესრულება და გამოსვლა', in: ['fill'], out: ['strict'],
    when: '18:35 ყოველ სესიას', file: 'live.py auto_close() · journal.py',
    what: 'ასრულებს მომწიფებულ ორდერებს და მართავს ღია პოზიციებს: 15 % მყარი სტოპი, ATR×12 მცოცავი სტოპი, 60 ბარის შემდეგ გასვლა.',
    io: 'ღია პოზიციები + ბარები → დახურვები → წიგნი' },

  { id: 'strict', k: 'book', x: 1530, y: 60, ic: '📘', t: 'STRICT book', ka: 'წესების წიგნი (paper)', in: ['strict'],
    when: 'ყოველ სესიას', file: 'brain/book.json',
    what: 'პირველი პრაქტიკული (paper) წიგნი: მხოლოდ ფიქსირებული წესები, ადამიანის ან Claude-ის ჩარევის გარეშე. ნამდვილი ფული არ არის.',
    io: '→ Brain-ის პანელი, Brain Daily' },
  { id: 'full', k: 'book', x: 1530, y: 330, ic: '📗', t: 'FULL book', ka: 'Claude-ის წიგნი (paper)', in: ['checked'],
    when: '19:15', file: 'brain/book_full.json',
    what: 'მეორე paper წიგნი: იგივე კანდიდატები, მაგრამ take/skip-ს Claude წყვეტს ახალი ამბების და კონტექსტის წაკითხვის შემდეგ. ორი წიგნის შედარება აჩვენებს, ამატებს თუ არა „მსჯელობა“ რამეს წესებს.',
    io: '→ Brain-ის პანელი, აუდიტი' },

  { id: 'shadow', k: 'book', x: 1530, y: 830, ic: '📙', t: 'SHADOW book', ka: 'დაკვირვების წიგნი — ყველა არჩეული, ლიმიტის გარეშე',
    in: ['passed', 'vetoed'], out: ['shadow'],
    when: '18:35, STRICT-ის შემდეგ', file: 'brain/shadow.py → brain/shadow/ · shadow.json',
    what: 'ყველა კანდიდატი, რომელმაც შემოწმება გაიარა (~430 დღეში, მათ შორის STRICT-ში უკვე ღიაც), სლოტებისა და ფულის ლიმიტის გარეშე — იგივე შესვლით (ვარდნაზე ყიდვა) და გამოსვლით (15 % სტოპი, ATR×12, 60 ბარი), $1,000 თითოზე. კონტროლად — gate-ის მიერ უარყოფილებიც. სწავლობს: ✅ passed vs ⛔ vetoed (მუშაობს თუ არა gate-ები), STRICT-ის არჩეული vs „ადგილი არ იყო“ (მუშაობს თუ არა რეიტინგი), რეიტინგის მეხუთედები, სეტაპები. იკითხება DAYS-ზე (დღის საშუალო), 3-6 თვის შემდეგ.',
    io: 'გავლილი + უარყოფილი → ორდერი → შესრულება/გამოსვლა → შედარება' },

  { id: 'routine', k: 'agent', x: 930, y: 470, ic: '🧠', t: 'Routine (Claude)', ka: 'ყოველდღიური აგენტი 19:15', in: ['candidates', 'context'], out: ['full'],
    when: 'ორშ-პარ 19:15', file: 'ROUTINE.md · fullbook.py · dossier.py',
    what: 'Claude წაიკითხავს დღის კანდიდატებს + dossier-ს (ახალი ამბები, ინსაიდერი, Brain-ის მდგომარეობა), წყვეტს FULL წიგნის take/skip/ზომას, ასწორებს Brain-ის შეცდომებს, აკეთებს ერთ backlog-ამოცანას და აქვეყნებს რეპორტს. პოლიტიკას და კვლევას ვერ ეხება.',
    io: 'კანდიდატები + კონტექსტი → FULL გადაწყვეტილებები (ტეგებით)' },
  { id: 'resolver', k: 'agent', x: 630, y: 470, ic: '🎯', t: 'Answer resolver', ka: 'კითხვებზე პასუხები მტკიცებულებით', in: ['context'],
    when: '18:35, FULL-ის შემდეგ, 19:15', file: 'brain/answers.py · requests_auto.py · RESOLVER.md',
    what: 'Brain-ის ყველა კითხვას (fill, earnings, კონფიგურაცია) პასუხობს წყაროთი და სანდოობით: ✅ დადასტურებული / 🟡 შეფასება / ⚪ უცნობი. რისი შემოწმებაც შეიძლება, პროგნოზად იწერება და მერე ფასდება.',
    io: 'requests.json → პასუხები + სიზუსტის ჟურნალი' },

  { id: 'registry', k: 'know', x: 330, y: 470, ic: '📚', t: 'Registry', ka: 'რას იცის Brain-მა', out: ['registry'], in: ['approved', 'lessons'],
    when: 'იკითხება ყოველ გაშვებაზე', file: 'brain/findings.json · registry.py',
    what: 'ყველა დადასტურებული სეტაპი, კანონი, ფილტრი და „ნული“ (რაც არ მუშაობს), tier-ებით (core/watch). Brain მხოლოდ იმას ვაჭრობს, რაც აქ წერია.',
    io: 'კვლევა + სწავლა → ცოდნა' },
  { id: 'research', k: 'human', x: 30, y: 620, ic: '🔬', t: 'Research lab', ka: 'დალუქული კვლევები', out: ['verdict'],
    when: 'მოთხოვნისას', file: 'research_out/**',
    what: 'ახალი სეტაპები აქედან მოდის: ჰიპოთეზა იდლუქება შედეგამდე, მოწმდება 20 წელზე, placebo-თი. მხოლოდ შენს მიერ დადასტურებული შედეგი შედის რეესტრში.',
    io: 'იდეა → დალუქვა → ვერდიქტი → (შენი „კი“) → რეესტრი' },
  { id: 'you', k: 'human', x: 330, y: 680, ic: '👤', t: 'You approve', ka: 'შენი გადაწყვეტილებები', in: ['verdict', 'proposal', 'review'], out: ['approved', 'override'],
    when: 'როცა ეთანხმები', file: 'შენი „კი“ ჩატში → commit',
    what: 'რასაც Brain თავად ვერასდროს გადაწყვეტს: გამოსვლის/ზომის პოლიტიკა, სეტაპის დაწინაურება ან ამოღება, კვლევის შედეგის რეესტრში შეყვანა, ნამდვილი ფული, UI-ს ცვლილებები.',
    io: 'შეთავაზება → შენი „კი“ → ცვლილება' },

  { id: 'hb', k: 'watch', x: 630, y: 680, ic: '🫀', t: 'Heartbeat & report', ka: 'თვითშემოწმება დღეში ორჯერ',
    when: '11:30 და 20:30 · რეპორტი 19:15', file: 'heartbeat.py · daily_report.py',
    what: 'ამოწმებს, რომ ყველაფერი გაეშვა: ღამის განახლება, ახალი მონაცემი, სწავლა, paper loop, შესრულებები, რუტინა. რეპორტი ავსებს Brain-ის პანელს და დეშბორდს.',
    io: 'ლოგები → მწვანე / ყვითელი / წითელი' },
  { id: 'drift', k: 'watch', x: 930, y: 680, ic: '📊', t: 'Setup drift', ka: 'სუსტდება თუ არა სეტაპი', out: ['drift'],
    when: 'ყოველ ღამე', file: 'brain/drift.py (დალუქული წესები)',
    what: 'თითოეული სეტაპის ახალ შედეგებს (რეესტრში შესვლის მერე) ადარებს მის ისტორიას. 🟡 მხოლოდ გაფრთხილებაა; 🔴-სთვის ზედიზედ 2 ცუდი კვარტალია საჭირო.',
    io: 'სიგნალები → სტატუსი სეტაპზე' },
  { id: 'learn', k: 'watch', x: 1530, y: 600, ic: '🔁', t: 'Learning loop', ka: 'სწავლა საკუთარი ტრეიდებიდან', out: ['lessons'],
    when: '11:00 ორშ-პარ', file: 'learn.py · miner.py · autopsy.py',
    what: 'ორმხრივი სწავლა: calibrate() — საკუთარ დახურულ ტრეიდებზე; revalidate()/drift — მონაცემზე; ყოველი დახურვის „გაკვეთა“ სეტაპის საბაზისო მაჩვენებელთან. tier-ები იცვლება მხოლოდ Brain-ის საკუთარი წესებით.',
    io: 'შედეგები → გაკვეთილები → რეესტრის tier-ები' },
  { id: 'evals', k: 'watch', x: 1230, y: 800, ic: '🧪', t: 'Evals', ka: 'პასუხებისა და გადაწყვეტილებების შეფასება', in: ['stories'], out: ['evals'],
    when: 'ყოველი რეპორტისას', file: 'answers.score() → answer_quality.json',
    what: 'ამოწმებს Brain-ის პასუხებს (რეპორტის თარიღის პროგნოზი vs რეალური ფაილინგი) და Claude-ის გადაწყვეტილებებს (რა ქნეს აღებულებმა და გამოტოვებულებმა 5 და 20 დღეში).',
    io: 'პროგნოზები + შედეგები → სიზუსტე' },
  { id: 'ask', k: 'agent', x: 1230, y: 40, ic: '🗣', t: 'Ask the Brain', ka: '„იყიდდა თუ არა და რატომ?“', in: ['trace'],
    when: 'როცა ჰკითხავ (🧭 How it decides → ჰკითხე)', file: 'brain/ask.py · /api/brain/ask',
    what: 'ჩაწერ ტიკერს — აგენტი მას ნამდვილ გზაზე გაატარებს (სეტაპი → 20 შემოწმება → ზომა → ადგილი ბოლო გაშვებაში), დაამატებს წიგნებს, სეტაპის drift-ს, რეპორტის თარიღს, Claude-ის FULL გადაწყვეტილებას და ქართულად აგიხსნის: იყიდდა თუ არა და რატომ. მხოლოდ კითხულობს — ორდერს არ დებს.',
    io: 'ტიკერი → ვერდიქტი + მიზეზები ქართულად' },
  { id: 'stories', k: 'agent', x: 1230, y: 560, ic: '🎭', t: 'Storyteller', ka: 'ორი ისტორია: ჩვენი და საწინააღმდეგო', in: ['candidates'], out: ['stories'],
    when: '19:15 (რუტინა), FULL-ის გადაწყვეტილებების შემდეგ', file: 'brain/stories.py · STORIES.md · skill brain-storyteller',
    what: 'ყოველ კანდიდატზე ორ ისტორიას წერს ბაზრის ენაზე — ვინ შეუტია, ვინ შთანთქა, ვინ გაიჭედა — და თითოეული შემოწმებადი წინასწარმეტყველებით მთავრდება (მაგ. „5 ბარში მინიმუმი გაძლებს“). ბარები მერე ავტომატურად ამოწმებს, რომელი ისტორია იყო მართალი. ტრეიდზე არ მოქმედებს; სადაც საწინააღმდეგო ისტორია ხშირად მართალია — იქ ახალი კვლევის ჰიპოთეზაა.',
    io: 'კანდიდატები + ბარები → 2 ისტორია + წინასწარმეტყველება → ჟურნალი → შეფასება' },
  { id: 'critic', k: 'agent', x: 1230, y: 300, ic: '🧑‍⚖️', t: 'FULL critic', ka: 'მეორე Claude — ცდილობს take-ის „მოკვლას“', in: ['full'], out: ['checked'],
    when: '19:15, FULL-ის გადაწყვეტილებების შემდეგ', file: 'critic_pack.py · CRITIC.md · skill brain-full-critic',
    what: 'ყოველ FULL take-ს მეორე, მოწინააღმდეგე Claude ამოწმებს: არღვევს თუ არა Brain-ის რომელიმე კანონს ან „ნულს“, სუსტდება თუ არა სეტაპი, მოდის თუ არა რეპორტი. უნდა დაასახელოს წესი ან ფაქტი — თუ ვერ ასახელებს, take რჩება. შედეგი: keep / ×0.5 / veto, და ესეც ფასდება აუდიტში.',
    io: 'take-ები + კანონები → keep / downsize / veto' },
  { id: 'loop', k: 'watch', x: 630, y: 900, ic: '🔁', t: 'Loop closer', ka: 'მონიტორების დასკვნა → შენი წინადადება', in: ['drift', 'evals'], out: ['proposal'],
    when: 'ყოველი რეპორტისას', file: 'brain/loopclose.py → proposals.json · overrides.json',
    what: 'რასაც მონიტორები ხედავენ, ქართულ წინადადებად აქცევს: „ეს სეტაპი სანდოდ სუსტდება — ზომა ×0.5?“. თავად არაფერს ცვლის; შენ ადასტურებ პანელში (✅) ან ჩატში. დამტკიცებულს gate (🔁 override) იყენებს შემდეგი გაშვებიდან.',
    io: 'drift + evals → წინადადება → (შენი „კი“) → gate' },
  { id: 'weekly', k: 'watch', x: 930, y: 900, ic: '📰', t: 'Weekly review', ka: 'პარასკევის მიმოხილვა ქართულად', in: ['shadow'], out: ['review'],
    when: 'პარასკევი 19:15', file: 'brain/weekly.py · WEEKLY.md · skill brain-weekly-review',
    what: 'კვირის ფაქტები (ორივე წიგნი, რა გაიხსნა/დაიხურა, სად არ დაეთანხმა Claude წესებს და ვინ იყო მართალი, სეტაპების ცვლილებები, შემდეგი კვირის რეპორტები) → მოკლე ქართული ტექსტი პანელში.',
    io: 'Brain-ის ფაილები → weekly_review.md' },
]
const WIRES = [
  ['data', 'bars', 'ingate', 'bars', 'data', true],
  ['ingate', 'clean', 'regime', 'clean', 'data', true],
  ['regime', 'risk', 'fires', 'risk', 'decide', true],
  ['registry', 'registry', 'fires', 'registry', 'know'],
  ['fires', 'candidates', 'gates', 'candidates', 'decide', true],
  ['gates', 'passed', 'rank', 'passed', 'decide', true],
  ['rank', 'buy', 'order', 'buy', 'decide', true],
  ['order', 'fill', 'fill', 'fill', 'decide', true],
  ['fill', 'strict', 'strict', 'strict', 'book', true],
  ['gates', 'passed', 'shadow', 'passed', 'book'],
  ['gates', 'vetoed', 'shadow', 'vetoed', 'book'],
  ['shadow', 'shadow', 'weekly', 'shadow', 'watch'],
  ['fires', 'candidates', 'routine', 'candidates', 'agent'],
  ['ctx', 'context', 'routine', 'context', 'agent'],
  ['ctx', 'context', 'resolver', 'context', 'data'],
  ['rank', 'trace', 'ask', 'trace', 'agent'],
  ['fires', 'candidates', 'stories', 'candidates', 'agent'],
  ['stories', 'stories', 'evals', 'stories', 'watch'],
  ['routine', 'full', 'critic', 'full', 'agent'],
  ['critic', 'checked', 'full', 'checked', 'agent'],
  ['drift', 'drift', 'loop', 'drift', 'watch'],
  ['evals', 'evals', 'loop', 'evals', 'watch'],
  ['loop', 'proposal', 'you', 'proposal', 'human'],
  ['weekly', 'review', 'you', 'review', 'watch'],
  ['you', 'override', 'gates', 'override', 'human'],
  ['research', 'verdict', 'you', 'verdict', 'human'],
  ['you', 'approved', 'registry', 'approved', 'human'],
  ['learn', 'lessons', 'registry', 'lessons', 'know'],
]

function nodeH(n, rows) { return 74 + rows * 19 + 30 }

export default function BrainCanvas() {
  const [ov, setOv] = useState(null)
  const [tr, setTr] = useState(null)
  const [mp, setMp] = useState(null)
  const [sel, setSel] = useState(null)
  const [pos, setPos] = useState(() => { try { return JSON.parse(localStorage.getItem('brainCanvasPos2') || '{}') } catch { return {} } })
  const [view, setView] = useState({ x: 10, y: 10, k: 0.82 })
  const [q, setQ] = useState('')
  const drag = useRef(null)
  const moved = useRef(false)
  const box = useRef(null)

  useEffect(() => {
    api.brainOverview().then(d => setOv(d?.error ? null : d)).catch(() => {})
    api.brainDayTrace(false).then(d => setTr(d?.error ? null : d)).catch(() => {})
    api.brainMap().then(d => setMp(d?.error ? null : d)).catch(() => {})
  }, [])
  useEffect(() => { try { localStorage.setItem('brainCanvasPos2', JSON.stringify(pos)) } catch { /* private mode */ } }, [pos])

  // live key-values + status per node
  const live = useMemo(() => {
    const hc = Object.fromEntries((ov?.health || []).map(h => [h.check, h]))
    const st = h => (!h ? 'idle' : h.status === 'OK' ? 'done' : h.status === 'WARN' ? 'warn' : 'fail')
    const s = (ov?.summary || [])[0] || {}
    const B = n => (ov?.compare || []).find(b => b.book?.includes(n)) || {}
    const f = tr?.funnel || {}, stg = tr?.stages || {}
    const dr = ov?.drift || [], dc = k => dr.filter(r => r.status_code === k).length
    const aq = ov?.answer_quality || {}, kn = mp?.knowledge || {}
    const gateStops = {}
    ;(tr?.rows || []).filter(r => r.stage === 'gate').forEach(r => { const g = String(r.reason).replace(/^gate:\s*/, '').split(' — ')[0]; gateStops[g] = (gateStops[g] || 0) + 1 })
    const topGate = Object.entries(gateStops).sort((a, b) => b[1] - a[1])[0]
    const loopAt = (hc['Paper loop']?.detail || '').replace('last run ', '').slice(5, 16)
    const G = ov?.gates_meta || [], gm = m => G.filter(g => g.mode === m && g.id !== 'gate_override').length   // the 20 gates; the approved override is listed apart
    const out = {
      data: [st(hc['Nightly update']), [['bars up to', s.db_session], ['timeframes', '1D · 1H · 4H · 15m']]],
      ctx: [st(hc['Data freshness']), [['SEC dates', 'weekly (Sat)'], ['news / insider', 'on demand']]],
      ingate: [ov?.heartbeat?.status === 'green' ? 'done' : 'warn', [['heartbeat', `${ov?.heartbeat?.mode || ''} ${(ov?.heartbeat?.at || '').slice(5, 16).replace('T', ' ')}`], ['stale filter', '> 7 d dropped']]],
      regime: ['done', [['risk ×', tr?.regime?.risk_mult ?? '—'], ['setups', tr?.regime?.setups || '—']]],
      fires: [tr ? 'done' : 'idle', [['fired', f.fired ?? '—'], ['firing setups', kn.signal_edges ?? '—']]],
      gates: [tr ? 'done' : 'idle', [['passed', tr ? `${f.passed_gates}/${f.considered}` : '—'], ['top stop', topGate ? `${topGate[0].slice(0, 22)} ×${topGate[1]}` : '—'],
        ['veto · size · report', G.length ? `${gm('veto')} · ${gm('size')} · ${gm('report')}` : '—']]],
      rank: [tr ? 'warn' : 'idle', [['got a slot', tr ? `${f.allocated} of ${f.passed_gates}` : '—'], ['no free slot', stg.not_allocated ?? '—']]],
      order: [tr ? 'done' : 'idle', [['ordered', f.ordered ?? '—'], ['expired', f.expired ?? '—']]],
      fill: [st(hc['Paper loop']), [['last run', loopAt || '—'], ['open', B('STRICT').open_positions ?? '—']]],
      strict: ['live', [['equity', B('STRICT').equity != null ? `$${Math.round(B('STRICT').equity)}` : '—'], ['since 10-26', `${B('STRICT').since_full_start_pct ?? '—'}%`]]],
      full: ['live', [['equity', B('FULL').equity != null ? `$${Math.round(B('FULL').equity)}` : '—'], ['open', B('FULL').open_positions ?? '—']]],
      shadow: [ov?.shadow?.start ? 'live' : 'idle', [['open · waiting', ov?.shadow?.start ? `${ov.shadow.open} · ${ov.shadow.pending}` : '—'],
        ['closed · days', ov?.shadow?.start ? `${ov.shadow.closed} · ${ov.shadow.by_class?.passed?.days ?? 0}` : '—'],
        ['day mean ✅ / ⛔', ov?.shadow?.by_class?.passed?.n ? `${ov.shadow.by_class.passed.day_mean}% / ${ov.shadow.by_class.vetoed?.n ? ov.shadow.by_class.vetoed.day_mean + '%' : '—'}` : 'ჯერ ადრეა']]],
      routine: [ov?.routine_notes_at ? 'done' : 'idle', [['last notes', (ov?.routine_notes_at || '—').slice(5)], ['decisions', `${aq.full_decisions?.decisions ?? '—'} on ${aq.full_decisions?.days ?? '—'} d`]]],
      resolver: [(ov?.open_questions ?? 1) === 0 ? 'done' : 'warn', [['open', ov?.open_questions ?? '—'], ['✅ / 🟡 / ⚪', `${aq.answers?.by_confidence?.confirmed ?? 0} / ${aq.answers?.by_confidence?.estimate ?? 0} / ${aq.answers?.by_confidence?.unknown ?? 0}`]]],
      registry: ['live', [['findings', kn.total ?? '—'], ['core / watch', `${kn.by_tier?.core ?? '—'} / ${kn.by_tier?.watch ?? '—'}`]]],
      research: ['idle', [['protocol', 'v2.1 · Book21'], ['gate', 'your yes']]],
      you: ['idle', [['decides', 'policy · edges'], ['also', 'money · UI']]],
      hb: [ov?.heartbeat?.status === 'green' ? 'done' : 'warn', [['status', ov?.heartbeat?.status || '—'], ['report', (ov?.summary_at || '—').slice(5)]]],
      drift: [dc('broken') ? 'fail' : dc('weakening') ? 'warn' : 'done', [['🟢 / 🟡 / 🔴', `${dc('healthy')} / ${dc('weakening')} / ${dc('broken')}`], ['built', dr[0]?.built || '—']]],
      learn: [st(hc['Brain learn']), [['last run', (hc['Brain learn']?.detail || '').replace('last run ', '').slice(5, 16) || '—'], ['next', '11:00']]],
      stories: ['idle', [['stories', ov?.stories?.stories ?? 0], ['scored', ov?.stories?.scored ?? 0]]],
      ask: ['live', [['ask', 'any ticker'], ['answers', 'ქართულად']]],
      critic: ['idle', [['runs', 'on FULL takes (routine)'], ['verdicts', 'keep · ×0.5 · veto']]],
      loop: [(ov?.proposals?.open || []).length ? 'warn' : 'done', [['open proposals', (ov?.proposals?.open || []).length], ['overrides', Object.keys(ov?.proposals?.overrides || {}).length]]],
      weekly: [ov?.weekly_review ? 'done' : 'idle', [['last', ov?.weekly_review_at || 'first on Friday'], ['language', 'ქართული']]],
      evals: ['idle', [['date accuracy', aq.catalyst_backtest?.sec_yoy364 ? `${aq.catalyst_backtest.sec_yoy364.within_7d_pct}% ≤7 d` : '—'], ['pending', aq.catalyst_live?.pending ?? '—']]],
    }
    // journal overrides the badge (and adds the real last-run time) for every node that has a job
    const runs = ov?.runs || {}
    Object.entries(JOBS).forEach(([id, jobs]) => {
      if (!out[id]) return
      const rs = jobs.map(j => runs[j]).filter(Boolean).sort((a, b) => (b.ended || b.started || '').localeCompare(a.ended || a.started || ''))
      const r = rs.find(x => x.state === 'running') || rs[0]
      out[id] = [r ? (RUNSTATE[r.state] || 'idle') : 'never',
        [...out[id][1], ['journal', r ? `${hm(r.ended || r.started)} ${r.state}${r.state === 'blocked' ? ' — ' + String(r.detail || '').slice(0, 40) : ''}` : 'no run logged (journal since 11-01)']]]
    })
    return out
  }, [ov, tr, mp])

  const P = id => ({ x: (pos[id]?.x ?? NODES.find(n => n.id === id).x), y: (pos[id]?.y ?? NODES.find(n => n.id === id).y) })
  const H = n => nodeH(n, 2)
  const portY = (n, list, name) => P(n.id).y + 52 + 14 + (Math.max(0, (list || []).indexOf(name))) * 16

  // pan / zoom / node drag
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
      setView(v => { const k = Math.min(1.6, Math.max(0.35, v.k * (e.deltaY < 0 ? 1.1 : 0.9))); return { k, x: mx - (mx - v.x) * k / v.k, y: my - (my - v.y) * k / v.k } })
    }
    el.addEventListener('wheel', wheel, { passive: false })
    return () => el.removeEventListener('wheel', wheel)
  }, [])
  const fit = () => {
    const el = box.current; if (!el) return
    const xs = NODES.map(nd => P(nd.id).x), ys = NODES.map(nd => P(nd.id).y)
    const w = Math.max(...xs) + NW - Math.min(...xs) + 40, h = Math.max(...ys) + 200 - Math.min(...ys) + 40
    const k = Math.max(0.35, Math.min(1.1, el.clientWidth / w, el.clientHeight / h))
    setView({ k, x: 20 - Math.min(...xs) * k, y: 20 - Math.min(...ys) * k })
  }
  useEffect(() => { const t = setTimeout(fit, 50); return () => clearTimeout(t) }, [])  // eslint-disable-line react-hooks/exhaustive-deps
  const focus = id => { const p = P(id); setSel(id); setView(v => ({ ...v, x: 260 - p.x * v.k, y: 160 - p.y * v.k })) }

  // timeline (newest first) from the report files
  const events = useMemo(() => {
    const E = []
    const push = (at, src, msg, k) => at && E.push({ at: String(at).replace('T', ' ').slice(0, 16), src, msg, k })
    ;(ov?.health || []).forEach(h => {
      const m = String(h.detail || '').match(/(\d{4}-\d{2}-\d{2}[ T]\d{2}:\d{2})/)
      if (m) push(m[1], h.check, `${h.status === 'OK' ? '✓' : '⚠'} ${h.detail}`, h.status === 'OK' ? 'done' : 'warn')
    })
    if (ov?.heartbeat?.at) push(ov.heartbeat.at, 'heartbeat', `${ov.heartbeat.mode} · ${ov.heartbeat.status} · ${(ov.heartbeat.checks || []).map(c => c.msg).join(' · ')}`, ov.heartbeat.status === 'green' ? 'done' : 'warn')
    if (tr?.built) push(tr.built, tr.preview ? 'decision PREVIEW (no orders)' : 'decision run', `${tr.preview ? 'preview · ' : ''}${tr.funnel?.fired} signals → ${tr.funnel?.passed_gates} passed checks → ${tr.funnel?.allocated} got a slot → ${tr.funnel?.ordered} orders`, 'live')
    if (ov?.summary_at) push(ov.summary_at, 'report', 'daily report rebuilt (both books, health, decisions)', 'done')
    ;(ov?.notes || []).filter(n => n.source === 'routine').slice(-6).forEach(n => push(n.at || n.date, 'routine', `${n.at ? '' : '(date only) '}${n.text}`, 'agent'))
    Object.values(ov?.runs || {}).forEach(r => push(r.ended || r.started, r.job, `${r.state}${r.data_session ? ' · data ' + r.data_session : ''}${r.detail ? ' · ' + String(r.detail).slice(0, 120) : ''}`,
      r.state === 'ok' ? 'done' : r.state === 'running' ? 'live' : 'warn'))
    ;(ov?.answers || []).slice(0, 4).forEach(a => push(a.answered_at, 'resolver', `${a.ticker || a.kind} — ${a.confidence || ''} · ${String(a.answer).slice(0, 110)}`, 'done'))
    return E.sort((a, b) => b.at.localeCompare(a.at)).slice(0, 30)
  }, [ov, tr])

  // assistant insights (Georgian)
  const insights = useMemo(() => {
    const I = [], f = tr?.funnel
    if (f && f.passed_gates > 20 && f.allocated <= 5) I.push(`${f.passed_gates} კანდიდატმა გაიარა უსაფრთხოების შემოწმება, ადგილი კი მხოლოდ ${f.allocated}-მა მიიღო. კვლევამ (RANK_POOL_V1) აჩვენა: დღის შიგნით რეიტინგი ლატარეაა — edge მთელ სიაშია. ბერკეტი მეტი სლოტი / პატარა პოზიციებია, არა უკეთესი რეიტინგი.`)
    const w = (ov?.drift || []).filter(r => r.status_code === 'weakening')
    if (w.length) I.push(`${w.length} სეტაპი სუსტდება (ძირითადად „ვარდნის ყიდვა“ ტიპის). ეს მხოლოდ გაფრთხილებაა — 🔴 სტატუსისთვის 2 ცუდი კვარტალია საჭირო.`)
    ;(ov?.proposals?.open || []).forEach(p => I.push(`🔁 ${p.ka} — დაადასტურე Brain-ის ჩანართში.`))
    if ((ov?.open_questions ?? 0) === 0) I.push('ღია კითხვა არ არის — Brain-ის ყველა კითხვას უკვე აქვს პასუხი წყაროთი და სანდოობით.')
    return I
  }, [tr, ov])

  const n = sel && NODES.find(x => x.id === sel)
  const lib = Object.entries(KIND).map(([k, v]) => [k, v, NODES.filter(x => x.k === k && (!q || (x.t + x.ka).toLowerCase().includes(q.toLowerCase())))])

  return (
    <div className="flex flex-col" style={{ height: 'calc(100vh - 185px)', minHeight: 600, background: '#070b14' }}>
      {/* top bar */}
      <div className="flex items-center gap-3 px-3 py-2 border-b border-slate-800 text-[11px]">
        <span className="font-mono font-bold tracking-widest text-cyan-300">BRAIN · NODE MAP</span>
        <span className="text-slate-500">ზედა ზოლის გადათრევა — კვანძის გადაადგილება · ფონი — გადაადგილება · ბორბალი — ზუმი · დაჭერა — ახსნა</span>
        <span className="flex-1" />
        {Object.entries(KIND).map(([k, v]) => <span key={k} className="flex items-center gap-1 text-slate-400"><span className="w-2 h-2 rounded-full" style={{ background: v.c }} />{v.ka}</span>)}
        <button onClick={fit} className="ml-2 px-2 py-0.5 rounded bg-slate-800 hover:bg-slate-700 text-slate-200">⤢ fit</button>
        <button onClick={() => setPos({})} className="px-2 py-0.5 rounded bg-slate-800 hover:bg-slate-700 text-slate-200">↺ layout</button>
      </div>

      <div className="flex flex-1 min-h-0">
        {/* canvas */}
        <div ref={box} className="relative flex-1 overflow-hidden select-none" style={{ cursor: drag.current?.kind === 'pan' ? 'grabbing' : 'grab',
          backgroundImage: 'radial-gradient(#1e293b 1px, transparent 1px)', backgroundSize: `${22 * view.k}px ${22 * view.k}px`, backgroundPosition: `${view.x}px ${view.y}px` }}
          onMouseDown={onDown} onMouseMove={onMove} onMouseUp={onUp} onMouseLeave={onUp}>
          <div style={{ position: 'absolute', left: 0, top: 0, transform: `translate(${view.x}px,${view.y}px) scale(${view.k})`, transformOrigin: '0 0' }}>
            <svg width="1600" height="1000" style={{ position: 'absolute', left: 0, top: 0, overflow: 'visible', pointerEvents: 'none' }}>
              <style>{'.bc-flow{stroke-dasharray:7 7;animation:bcflow 1s linear infinite}@keyframes bcflow{to{stroke-dashoffset:-28}}'}</style>
              {WIRES.map(([a, ao, b, bi, k, main], i) => {
                const A = NODES.find(x => x.id === a), B = NODES.find(x => x.id === b)
                const x1 = P(a).x + NW, y1 = portY(A, A.out, ao), x2 = P(b).x, y2 = portY(B, B.in, bi)
                const dx = Math.max(60, Math.abs(x2 - x1) / 2)
                const on = sel && (sel === a || sel === b), flow = main && ((live[a] || [])[0] === 'run' || (live[b] || [])[0] === 'run')
                return <path key={i} d={`M${x1},${y1} C${x1 + dx},${y1} ${x2 - dx},${y2} ${x2},${y2}`} fill="none" stroke={KIND[k].c}
                  strokeWidth={on ? 3 : main ? 2.2 : 1.5} opacity={sel && !on ? 0.25 : 0.9} className={flow ? 'bc-flow' : ''} strokeDasharray={main ? undefined : '4 5'} />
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

        {/* right sidebar: drawer (Georgian) or library + assistant */}
        <div className="w-[320px] shrink-0 border-l border-slate-800 flex flex-col min-h-0" style={{ background: '#0a0f1c' }}>
          {n ? (
            <div className="p-3 overflow-y-auto">
              <div className="flex items-center gap-2 mb-2">
                <span className="text-lg">{n.ic}</span>
                <div>
                  <div className="text-sm font-semibold text-slate-100">{n.t}</div>
                  <div className="text-[11px]" style={{ color: KIND[n.k].c }}>{KIND[n.k].ka} · {n.ka}</div>
                </div>
                <button className="ml-auto text-slate-500 hover:text-slate-300" onClick={() => setSel(null)}>✕</button>
              </div>
              <div className="text-[10px] font-mono text-slate-500 mb-1">რას აკეთებს</div>
              <p className="text-[13px] text-slate-200 leading-relaxed mb-3">{n.what}</p>
              <div className="space-y-2 text-[12px]">
                <div><div className="text-[10px] font-mono text-slate-500">როდის მუშაობს</div><div className="text-slate-300">{n.when}</div></div>
                <div><div className="text-[10px] font-mono text-slate-500">შემავალი → გამომავალი</div><div className="text-slate-300">{n.io}</div></div>
                <div><div className="text-[10px] font-mono text-slate-500">სად არის კოდი</div><div className="text-slate-400 font-mono text-[11px] break-words">{n.file}</div></div>
                {n.id === 'gates' && (ov?.gates_meta || []).length > 0 && (
                  <div>
                    <div className="text-[10px] font-mono text-slate-500 mb-1">რას აკეთებს თითოეული (კოდიდან)</div>
                    {['veto', 'size', 'report'].map(m => (
                      <div key={m} className="mb-1.5">
                        <div className="text-[10px] font-mono" style={{ color: m === 'veto' ? '#f87171' : m === 'size' ? '#facc15' : '#64748b' }}>
                          {m === 'veto' ? 'აჩერებს' : m === 'size' ? 'ზომას ცვლის' : 'მხოლოდ ჩანს'} · {ov.gates_meta.filter(g => g.mode === m).length}</div>
                        {ov.gates_meta.filter(g => g.mode === m).map(g => (
                          <div key={g.id} className="text-[11px] text-slate-300 leading-snug"><span className="text-slate-100">{g.title}</span> <span className="text-slate-500">— {g.evidence}</span></div>
                        ))}
                      </div>
                    ))}
                  </div>
                )}
                <div>
                  <div className="text-[10px] font-mono text-slate-500 mb-1">ახლა</div>
                  {((live[n.id] || [])[1] || []).map(([k, v]) => <div key={k} className="flex justify-between font-mono text-[11px] text-slate-300"><span className="text-slate-500">{k}</span><span>{String(v ?? '—')}</span></div>)}
                </div>
                <div>
                  <div className="text-[10px] font-mono text-slate-500 mb-1">კავშირები</div>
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
                <input value={q} onChange={e => setQ(e.target.value)} placeholder="კვანძის ძებნა…"
                  className="w-full bg-slate-900 border border-slate-700 rounded px-2 py-1 text-[12px] text-slate-200 mb-2" />
                <div className="max-h-[300px] overflow-y-auto space-y-2">
                  {lib.filter(([, , xs]) => xs.length).map(([k, v, xs]) => (
                    <div key={k}>
                      <div className="text-[10px] font-mono mb-0.5" style={{ color: v.c }}>{v.ka.toUpperCase()}</div>
                      {xs.map(x => (
                        <button key={x.id} onClick={() => focus(x.id)} className="w-full text-left flex items-center gap-2 px-1.5 py-1 rounded hover:bg-slate-800">
                          <span>{x.ic}</span>
                          <span className="text-[12px] text-slate-200">{x.t}</span>
                          <span className="ml-auto text-[9px] font-mono px-1 rounded" style={{ color: BADGE[(live[x.id] || ['idle'])[0]][1], border: `1px solid ${BADGE[(live[x.id] || ['idle'])[0]][1]}` }}>{BADGE[(live[x.id] || ['idle'])[0]][0]}</span>
                        </button>
                      ))}
                    </div>
                  ))}
                </div>
              </div>
              <div className="p-3 overflow-y-auto">
                <div className="text-[10px] font-mono tracking-widest text-slate-500 mb-1.5">ასისტენტი</div>
                {insights.map((t, i) => (
                  <div key={i} className="rounded border border-amber-800/50 bg-amber-950/20 px-2.5 py-2 text-[12px] text-amber-100/90 mb-2 leading-relaxed">{t}</div>
                ))}
              </div>
            </>
          )}
        </div>
      </div>

      {/* execution timeline */}
      <div className="h-[130px] shrink-0 border-t border-slate-800 overflow-y-auto" style={{ background: '#080d18' }}>
        <div className="sticky top-0 px-3 py-1 text-[10px] font-mono tracking-widest text-slate-500 border-b border-slate-800" style={{ background: '#080d18' }}>შესრულების ქრონიკა · ბოლო მოვლენები</div>
        {events.map((e, i) => (
          <div key={i} className="flex items-center gap-3 px-3 py-0.5 text-[11px] font-mono hover:bg-slate-900">
            <span className="text-slate-500 w-28 shrink-0">{e.at.slice(5)}</span>
            <span className="w-28 shrink-0 truncate" style={{ color: e.k === 'warn' ? '#fbbf24' : e.k === 'agent' ? '#a78bfa' : e.k === 'live' ? '#22d3ee' : '#34d399' }}>{e.src}</span>
            <span className="text-slate-300 truncate" title={e.msg}>{e.msg}</span>
          </div>
        ))}
      </div>
    </div>
  )
}
