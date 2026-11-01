import { useEffect, useMemo, useState } from 'react'
import { api } from '../api'

// 🗺 Brain blueprint (user 2026-11-01: "Brain Map should look like a production agent blueprint — so the architecture,
// the decision process and what runs where can be understood, and so we can see what is still missing").
// One SVG in planes: DATA · DECISION LOOP (control) · AGENTS · TOOLS · HUMAN · STATE · OBSERVABILITY. Every box carries a
// live status dot from /api/brain/overview + /api/brain/map; click a box for what / where / when / in → out.

const PLANE = {
  data: { c: '#38bdf8', name: 'data' },
  control: { c: '#60a5fa', name: 'decision loop' },
  state: { c: '#eab308', name: 'state' },
  tools: { c: '#2dd4bf', name: 'tools' },
  agent: { c: '#a78bfa', name: 'agents' },
  human: { c: '#f87171', name: 'human' },
  obs: { c: '#f472b6', name: 'observability' },
}
const DOT = { green: '#34d399', amber: '#fbbf24', red: '#f87171', gray: '#64748b' }

// ── the architecture, as data ─────────────────────────────────────────────────────────────────
const NODES = [
  // DATA (left)
  { id: 'data', p: 'data', x: 20, y: 110, w: 220, h: 118, t: 'Market data', s: ['1D · 1H · 4H · 15m bars', 'engine signals (T/Z, L, VSA…)', 'DuckDB stores'], m: 'nightly 03:00 · update_all.sh',
    what: 'Every bar and every engine signal the Brain can see. Rebuilt each night (Tue-Sat 03:00) by update_all.sh: bars, signal stores, setups (edge_replay), weekly rows.',
    where: 'data/studio_analytics.duckdb (+ studio_1h / 4h / 15m), stores built by update_all.sh', when: 'nightly 03:00 Tue-Sat', io: 'Massive / vendor bars → DuckDB → every Brain module' },
  { id: 'ctx', p: 'data', x: 20, y: 248, w: 220, h: 110, t: 'Context feeds', s: ['SEC report dates (EDGAR)', 'news · insider Form 4 · intel', 'GEX / options log'], m: 'earnings Sat · others on demand',
    what: 'What happens around a ticker that bars do not show: report dates (earnings_feed, weekly), headlines + event tags, open-market insider buys, the company graph, dealer gamma.',
    where: 'backend/earnings_feed.py → data/earnings_dates.json · /api/dashboard/ticker-news · /api/journal/insider · /api/company-intel · GEX forward log', when: 'earnings Saturday; news / insider / intel when a dossier is built', io: '→ 📅 gate_earnings, 🎯 answer resolver, 📗 FULL dossier' },
  { id: 'ingate', p: 'data', x: 20, y: 378, w: 220, h: 104, t: 'Input gate', s: ['data contract: dedup, shape check', 'stale-bar filter (> 7 d dropped)', '🫀 heartbeat 11:30 freshness'], m: 'before every decision',
    what: 'Nothing enters a decision on stale or broken data: duplicate rows dropped, bars older than 7 days filtered, the morning heartbeat checks nightly status, data freshness and stores.',
    where: 'backend/brain/heartbeat.py · stale filters in the scanners', when: '11:30 + inside every run', io: 'bars → only fresh, de-duplicated bars reach the loop' },

  // CONTROL — the 17:30 STRICT loop
  { id: 'regime', p: 'control', x: 290, y: 138, w: 210, h: 82, t: '① Regime (L2)', s: ['SPY vs EMA200 · breadth', '→ risk-mult + allowed setups'], m: 'regime.py',
    what: 'Market permission. Scores the tape and returns a risk multiplier and the setups allowed today. (Research: a SPY state does not gate single signals — it only scales risk.)',
    where: 'backend/brain/regime.py · current_regime()', when: '17:30 in auto-take', io: 'SPY + breadth → risk-mult' },
  { id: 'fires', p: 'control', x: 530, y: 138, w: 210, h: 82, t: '② Edge fires (L1/L3)', s: ['liquid universe (≥ $5, ADV)', 'which registry setups fired'], m: 'live.run_universe',
    what: 'Takes today\'s liquid universe and finds which validated setups (registry edges) fired on which ticker — the candidate list.',
    where: 'backend/brain/live.py · run_universe() + registry.live_edges()', when: '17:30', io: 'stores + registry → candidates' },
  { id: 'gates', p: 'control', x: 770, y: 138, w: 220, h: 82, t: '③ Gates (L4)', s: ['20 gates: veto or ×size', '⚖️ ev≤1 · 📌 pinned · ⛔ sub-200'], m: 'gates.evaluate',
    what: 'Turns measured nulls / laws / gates into executable checks. Each gate either vetoes, scales size, or abstains when its input is missing (never passes silently). Several are report-only until their forward read.',
    where: 'backend/brain/gates.py (GATES list, 20)', when: '17:30 for every candidate', io: 'candidate + bar state → veto | size multiplier + reason' },
  { id: 'rank', p: 'control', x: 770, y: 252, w: 220, h: 82, t: '④ Rank & allocate', s: ['core>watch · median · ⚖️ ev_n', '10 slots · equity / 10'], m: 'spine + portfolio',
    what: 'Orders surviving candidates (core tier first, then the setup\'s median, then ⚖️ ev_n — WITHIN_SETUP_V1) and fills the free slots of the 10-slot book.',
    where: 'backend/brain/spine.py · portfolio.py · policy.py', when: '17:30', io: 'gated candidates → allocated BUYs' },
  { id: 'order', p: 'control', x: 530, y: 252, w: 210, h: 82, t: '⑤ Pullback order', s: ['dip below fire-bar low', '+ green close, within 5 bars'], m: 'pending.py',
    what: 'Never buys the fire itself: queues a dip-and-reclaim order (price must dip under the fire bar\'s low and close green within 5 bars). A fire that never dips is never bought — part of the measured policy.',
    where: 'backend/brain/pending.py → pending.json', when: 'placed 17:30, checked every session', io: 'allocated BUY → pending order → fill or expire' },
  { id: 'fill', p: 'control', x: 290, y: 252, w: 210, h: 82, t: '⑥ Fill & exit', s: ['15 % hard stop · ATR×12 trail', '60-bar time stop'], m: 'auto_close',
    what: 'Fills due orders at the reclaim bar and manages every open position with the book_equal exit: hard 15 % stop from the fill, ATR×12 trailing stop, 60-bar time stop.',
    where: 'backend/brain/live.py auto_close() · journal.py · policy.py', when: '17:30 every session', io: 'open positions + bars → closes → book' },
  { id: 'policy', p: 'control', x: 290, y: 364, w: 700, h: 52, t: '📏 Policy · book_equal (since 2026-10-26)', s: ['equal weight equity/10 × regime × gates · 10 slots · same rules for 📘 STRICT and 📗 FULL · paper only'], m: 'policy.py',
    what: 'The exit and sizing rules both books trade (EXIT_COMPARE_V1: the Book exit beats the old structural stop by +1.41 pp/trade). Changing it is the user\'s decision.',
    where: 'backend/brain/policy.py', when: 'every fill and every exit', io: 'rules → sizing + exits' },
  { id: 'daystate', p: 'control', x: 290, y: 428, w: 700, h: 52, t: '📝 Day state (scratchpad)', s: ['today\'s candidates + gate trace (full_candidates.json) · pending.json · auto-take log → read by the 18:15 routine'], m: 'per run',
    what: 'What the loop knows during one run: every candidate with its gate checks, the queued orders, and the log line the report reads afterwards.',
    where: 'reports/brain_daily/full_candidates.json · brain/pending.json · ~/Library/Logs/sachoki_paperloop.log', when: 'written 17:30, read 18:15', io: 'loop → routine + report' },

  // AGENTS
  { id: 'routine', p: 'agent', x: 1050, y: 128, w: 290, h: 96, t: '🧠 Routine (Claude) · 18:15', s: ['📗 FULL take / skip + dossier', 'fixes Brain · 1 backlog item', 'daily report + dashboard'], m: 'ROUTINE.md',
    what: 'The reasoning agent. After the 17:30 loop it reads the same candidates plus a dossier (news, insider, intel, Brain state), decides take / skip / size for the 📗 FULL book, fixes Brain-scope failures, works one backlog item and publishes the report. Hard limits: Brain files only, never research, never policy.',
    where: 'scheduled task brain-daily-routine → backend/brain/ROUTINE.md · fullbook.py · dossier.py', when: 'Mon-Fri 18:15', io: 'candidates + dossier → FULL decisions (flags) → book_full.json' },
  { id: 'resolver', p: 'agent', x: 1050, y: 232, w: 290, h: 80, t: '🎯 Answer resolver', s: ['code → confidence + sources', 'skill for what code can\'t settle'], m: 'answers.py',
    what: 'Answers every question the Brain raises (fill, catalyst, config…) with evidence: confirmed / estimate / unknown, sources, a re-check date; checkable answers become scored predictions.',
    where: 'backend/brain/answers.py · requests_auto.py · RESOLVER.md · .claude/skills/brain-question-resolver', when: '17:30 (auto-take), FULL apply, 18:15 routine', io: 'requests.json → answers + answer_ledger.json' },
  { id: 'overlays', p: 'agent', x: 1050, y: 320, w: 290, h: 80, t: '🤖 LLM overlays (optional)', s: ['critic · regime · postmortem', 'Opus final take/skip at 17:30'], m: 'agents.py · fail-open',
    what: 'Optional reasoning layers through the API: an adversarial critic per BUY, a regime annotator that may only reduce risk, a postmortem narrator, and the Opus final decider inside auto-take. Fail-open: with no key the deterministic loop stands.',
    where: 'backend/brain/agents.py · claude_client.py', when: 'inside 17:30 + on demand', io: 'allocated set → take / skip / risk notes' },

  // TOOLS
  { id: 'tools', p: 'tools', x: 1050, y: 422, w: 290, h: 128, t: '🧰 Tools · app endpoints', s: ['edge_replay: fires + Book exit', 'DuckDB stores · bars · ATR', 'earnings_feed · dossier API', 'execution audit · drift'], m: 'read-only for the loop',
    what: 'What the loop and the agents call. All through the app\'s own code and endpoints — the routine never calls a vendor API directly.',
    where: 'backend/edge_replay.py · backend/brain/*.py · /api/* in main.py', when: 'every run', io: 'questions → numbers' },

  // HUMAN + OUTPUT (right)
  { id: 'human', p: 'human', x: 1380, y: 110, w: 200, h: 160, t: '👤 Human-in-the-loop', s: ['YOU decide:', '· exit & sizing policy', '· promote / retire an edge', '· which sealed study goes', '  into the registry', '· UI changes · money'], m: 'never automated',
    what: 'Decisions the Brain may never take alone: changing the exit / sizing policy, promoting or retiring an edge, accepting a research result into the registry, anything with real money, UI changes.',
    where: 'your "ki" in chat → a commit', when: 'when you approve', io: 'proposal in the notes → your yes → change' },
  { id: 'outgate', p: 'human', x: 1380, y: 290, w: 200, h: 112, t: '🛡 Output gate', s: ['paper books only · no broker', 'Brain writes only brain/**', 'never touches research_out', 'one heavy job at a time'], m: 'hard limits',
    what: 'The hard limits in ROUTINE.md. Nothing leaves the Brain except into the two paper books and the report.',
    where: 'backend/brain/ROUTINE.md "Hard limits"', when: 'always', io: 'decisions → only paper books / report' },
  { id: 'output', p: 'human', x: 1380, y: 422, w: 200, h: 126, t: '📤 Output', s: ['📘 STRICT book', '📗 FULL book', 'Brain panel (this app)', 'Brain Daily dashboard'], m: 'what you see',
    what: 'Two paper books on the same candidates (rule book vs the routine\'s judgement), shown in the Brain panel and the Brain Daily dashboard.',
    where: 'backend/brain/book.json · book_full.json · reports/brain_daily/*.json', when: 'after 17:30 / 18:15', io: 'books → overview + dashboard' },

  // RESEARCH + STATE
  { id: 'research', p: 'human', x: 20, y: 606, w: 220, h: 160, t: '🔬 Research lab (offline)', s: ['sealed studies · Protocol v2.1', 'Book21 · purged windows', 'placebo + block bootstrap', 'SUPPORTED → you approve', '→ registry'], m: 'research_out/',
    what: 'Where edges come from. Every hypothesis is sealed before it sees outcomes, measured on 20 years with the Book exit and placebos, and only a verdict you approve enters the registry. The Brain never edits research.',
    where: 'research_out/** (sealed specs, ledger)', when: 'on request', io: 'idea → sealed spec → verdict → (your yes) → registry' },
  { id: 'registry', p: 'state', x: 290, y: 628, w: 170, h: 126, t: 'Registry', s: ['validated findings', 'edges · laws · gates · nulls', 'tiers core / watch'], m: 'findings.json',
    what: 'Everything the Brain knows: every validated edge, law, gate, discriminator and null, with tier and base rates. The loop only trades what is here.',
    where: 'backend/brain/findings.json · registry.py', when: 'read every run; written by learn / revalidate / approved research', io: 'research + learning → knowledge' },
  { id: 'books', p: 'state', x: 470, y: 628, w: 170, h: 126, t: 'Books', s: ['📘 book.json', '📗 book_full.json', 'pending orders'], m: 'paper',
    what: 'Positions, closed trades and pending orders of both paper books.',
    where: 'backend/brain/book.json · book_full.json · pending*.json', when: 'every session', io: 'fills / exits ↔ loop' },
  { id: 'memory', p: 'state', x: 650, y: 628, w: 170, h: 126, t: 'Memory', s: ['learning log (lessons)', 'requests + answers', 'answer ledger'], m: 'learning.json',
    what: 'Why the Brain changed its mind (calibrate / revalidate lessons, trade autopsies), every question and its evidence-backed answer, and the predictions waiting to be scored.',
    where: 'backend/brain/learning.json · requests.json · answer_ledger.json', when: 'appended every run', io: 'events → lessons' },
  { id: 'fulllog', p: 'state', x: 830, y: 628, w: 160, h: 126, t: 'Decision log', s: ['FULL take / skip', 'reason + flags', 'STRICT agreement'], m: 'full_log.json',
    what: 'Every FULL decision with its reason and flags — what the decision audit scores at 5 and 20 days.',
    where: 'backend/brain/full_log.json', when: '18:15', io: 'routine → audit' },

  // OBSERVABILITY
  { id: 'hb', p: 'obs', x: 40, y: 838, w: 238, h: 118, t: '🫀 Heartbeat', s: ['11:30 morning · 19:45 evening', 'nightly · data · stores · learn', 'paper loop · fills · routine'], m: 'heartbeat.py',
    what: 'Two daily checks that every step ran: nightly PASS, fresh bars, rebuilt stores, learn, paper loop, fills, the routine\'s decisions.',
    where: 'backend/brain/heartbeat.py · heartbeat.sh (launchd)', when: '11:30 + 19:45 Mon-Fri', io: 'logs → green / yellow / red' },
  { id: 'health', p: 'obs', x: 296, y: 838, w: 238, h: 118, t: '📋 Health & report', s: ['daily_report.py → 8+ files', 'System banner in the panel', 'Brain Daily dashboard'], m: 'daily_report.py',
    what: 'Builds the day\'s summary, both books, health checks, decisions, notes and positions — what the Brain panel and the dashboard show.',
    where: 'backend/brain/daily_report.py → reports/brain_daily/', when: '18:15 + ↻ rebuild', io: 'books + logs → report' },
  { id: 'drift', p: 'obs', x: 552, y: 838, w: 238, h: 118, t: '📊 Setup drift', s: ['each setup since its registry date', 'vs its own history (20-bar Book)', '🟡 weakening · 🔴 broken'], m: 'drift.py (sealed rules)',
    what: 'Is an edge decaying? Fires after the setup entered the registry vs its own pre-registration distribution, day-clustered, sealed rules. 🟡 is report-only; 🔴 needs two bad quarters.',
    where: 'backend/brain/drift.py · research_out/brain_drift_v1/spec.json', when: 'nightly', io: 'fires → status per setup' },
  { id: 'exec', p: 'obs', x: 808, y: 838, w: 238, h: 118, t: '⚙️ Execution audit', s: ['live trades vs research Book', 'fills · stops · expected win', 'drift between them'], m: 'execution_audit.py',
    what: 'Does the paper book trade what research measured? Compares each live trade with the research Book trade on the same fire.',
    where: 'backend/brain/execution_audit.py → reports/brain_daily/execution_audit.json', when: 'nightly', io: 'books + research → mismatches' },
  { id: 'evals', p: 'obs', x: 1064, y: 838, w: 238, h: 118, t: '🎯 Answer & decision evals', s: ['answer ledger vs SEC filings', 'FULL take vs skip at 5 / 20 d', 'accuracy per resolver / flag'], m: 'answers.score()',
    what: 'Scores the Brain\'s own answers (predicted report dates vs the filing) and the routine\'s judgement (what taken vs skipped candidates did).',
    where: 'backend/brain/answers.py → reports/brain_daily/answer_quality.json', when: 'every report build', io: 'predictions + outcomes → accuracy' },
  { id: 'learn', p: 'obs', x: 1320, y: 838, w: 240, h: 118, t: '🔁 Learning loop', s: ['11:00 calibrate (own trades)', 'revalidate (data) · miner', 'autopsy every close'], m: 'brain_learn.sh',
    what: 'Two-way learning: calibrate() on the books\' own closed trades, revalidate() / drift on the data, the miner, and an autopsy of every close against its base rate. Tier changes only by the Brain\'s own rules.',
    where: 'backend/brain/learn.py · miner.py · autopsy.py · brain_learn.sh (launchd 11:00)', when: '11:00 Mon-Fri', io: 'outcomes → lessons → registry tiers' },
]

// arrows: [from, to, label, kind]  kind: main (animated) | dash (feedback / async) | human
const EDGES = [
  ['data', 'ingate', '', 'main', 'M20,170 H10 V430 H20', [0, 0]],
  ['ingate', 'regime', 'fresh bars', 'main', 'M240,430 H258 V179 H290', [150, 498]],
  ['regime', 'fires', '', 'main'],
  ['fires', 'gates', '', 'main'],
  ['gates', 'rank', 'pass ×size', 'main'],
  ['rank', 'order', '', 'main'],
  ['order', 'fill', '', 'main'],
  ['fill', 'regime', 'next session', 'loop'],
  ['ctx', 'tools', 'report dates · news · insider · intel', 'dash', 'M240,303 H252 V566 H1180 V550', [560, 561]],
  ['daystate', 'routine', '', 'dash', 'M990,454 H1024 V190 H1050', [0, 0]],
  ['tools', 'routine', '', 'dash', 'M1062,422 H1042 V206 H1050', [0, 0]],
  ['routine', 'outgate', '', 'agentline', 'M1340,176 H1366 V346 H1380', [0, 0]],
  ['rank', 'outgate', '📘 STRICT orders', 'main2', 'M990,300 H1018 V574 H1370 V380 H1380', [1220, 588]],
  ['outgate', 'output', '', 'main'],
  ['human', 'policy', 'you approve policy · edges · research', 'human', 'M1480,110 V84 H640 V92', [900, 80]],
  ['research', 'registry', 'approved verdicts', 'human'],
  ['registry', 'fires', 'which setups count', 'dash', 'M375,628 V498', [382, 545]],
  ['books', 'fill', 'positions', 'dash', 'M555,628 V498', [562, 530]],
  ['learn', 'registry', 'tier changes · lessons', 'dash', 'M1440,838 V786 H375 V756', [700, 782]],
]

// what production agent stacks have that this Brain does not (yet) — honest, edit as it changes
const MISSING = [
  ['📼', 'Decision replay', 'no stored trace to re-run a past day exactly (needed for real evals)'],
  ['🧪', 'Eval set', 'FULL audit started 11-01, nothing matured yet; no fixed regression set'],
  ['🧑‍⚖️', 'Critic on FULL', 'the routine decides FULL alone; the critic only overlays STRICT'],
  ['⏱', 'Latency budget', 'vendor timeouts (Massive) stall the backend; no per-call budget'],
  ['📣', 'Your feedback', 'no way to mark a decision right / wrong from the panel'],
  ['📅', 'Confirmed calendar', 'report dates are estimates (89 % ≤ 7 d); confirmed needs a paid feed'],
]

function rel(a, b) {      // anchor points between two boxes: pick the facing sides
  const ac = { x: a.x + a.w / 2, y: a.y + a.h / 2 }, bc = { x: b.x + b.w / 2, y: b.y + b.h / 2 }
  const dx = bc.x - ac.x, dy = bc.y - ac.y
  if (Math.abs(dx) * (a.h + b.h) > Math.abs(dy) * (a.w + b.w)) {
    const s = dx > 0 ? 1 : -1
    return [{ x: s > 0 ? a.x + a.w : a.x, y: ac.y }, { x: s > 0 ? b.x : b.x + b.w, y: bc.y }, 'h']
  }
  const s = dy > 0 ? 1 : -1
  return [{ x: ac.x, y: s > 0 ? a.y + a.h : a.y }, { x: bc.x, y: s > 0 ? b.y : b.y + b.h }, 'v']
}

export default function BrainBlueprint() {
  const [ov, setOv] = useState(null)
  const [map, setMap] = useState(null)
  const [sel, setSel] = useState(null)
  useEffect(() => {
    api.brainOverview().then(d => setOv(d?.error ? null : d)).catch(() => {})
    api.brainMap().then(d => setMap(d?.error ? null : d)).catch(() => {})
  }, [])
  const byId = useMemo(() => Object.fromEntries(NODES.map(n => [n.id, n])), [])

  // live status per box: [dot colour, one line]
  const live = useMemo(() => {
    const L = {}
    const hc = Object.fromEntries((ov?.health || []).map(h => [h.check, h]))
    const lvl = h => (!h ? 'gray' : h.status === 'OK' ? 'green' : h.status === 'WARN' ? 'amber' : 'red')
    const s = (ov?.summary || [])[0] || {}
    const strict = (ov?.compare || []).find(b => b.book?.includes('STRICT')) || {}
    const full = (ov?.compare || []).find(b => b.book?.includes('FULL')) || {}
    const dr = ov?.drift || []
    const dc = k => dr.filter(r => r.status_code === k).length
    const aq = ov?.answer_quality || {}
    const k = map?.knowledge || {}
    L.data = [lvl(hc['Data freshness']), `bars up to ${s.db_session || '—'}`]
    L.ctx = [lvl(hc['Data freshness']), 'earnings feed weekly (Sat)']
    L.ingate = [ov?.heartbeat?.status === 'green' ? 'green' : ov?.heartbeat?.status ? 'amber' : 'gray', `heartbeat ${ov?.heartbeat?.mode || ''} ${ov?.heartbeat?.at?.slice(5, 16).replace('T', ' ') || ''}`]
    L.fill = [lvl(hc['Paper loop']), `${strict.open_positions ?? '—'} open · ${(hc['Paper loop']?.detail || '').replace('last run ', '')}`]
    L.order = ['green', `${(ov?.decisions || []).filter(d => d.action === 'pullback order').length} orders last run`]
    L.gates = ['green', '20 gates · abstain when blind']
    L.regime = ['green', 'risk-mult each run']
    L.fires = ['green', `${k.signal_edges ?? '—'} firing setups`]
    L.rank = ['green', '10 slots']
    L.routine = [ov?.routine_notes_at ? 'green' : 'gray', `notes ${ov?.routine_notes_at || '—'} · FULL ${full.open_positions ?? '—'} open`]
    L.resolver = [(ov?.open_questions ?? 1) === 0 ? 'green' : 'amber', `${ov?.open_questions ?? '—'} open · ✅${aq.answers?.by_confidence?.confirmed ?? 0} 🟡${aq.answers?.by_confidence?.estimate ?? 0} ⚪${aq.answers?.by_confidence?.unknown ?? 0}`]
    L.overlays = [map?.llm_on ? 'green' : 'gray', map?.llm_on ? 'API key present · fail-open' : 'off · loop unaffected']
    L.registry = ['green', `${k.total ?? '—'} findings · ${k.by_tier?.core ?? '—'} core`]
    L.books = ['green', `📘 $${Math.round(strict.equity || 0)} · 📗 $${Math.round(full.equity || 0)}`]
    L.memory = ['green', `${aq.answers?.total ?? '—'} answers · ${aq.catalyst_live?.pending ?? 0} predictions pending`]
    L.fulllog = [full.decisions_today ? 'green' : 'gray', `${aq.full_decisions?.decisions ?? '—'} decisions · ${aq.full_decisions?.days ?? '—'} days`]
    L.hb = [ov?.heartbeat?.status === 'green' ? 'green' : ov?.heartbeat?.status ? 'amber' : 'gray', `${ov?.heartbeat?.status || '—'} · ${ov?.heartbeat?.at?.slice(5, 16).replace('T', ' ') || ''}`]
    const sys = (ov?.health || []).filter(h => h.check !== 'Setup drift')
    L.health = [sys.some(h => h.status === 'FAIL') ? 'red' : sys.some(h => h.status === 'WARN') ? 'amber' : sys.length ? 'green' : 'gray', `report ${ov?.summary_at || '—'}`]
    L.drift = [dc('broken') ? 'red' : dc('weakening') ? 'amber' : dr.length ? 'green' : 'gray', `🟢${dc('healthy')} 🟡${dc('weakening')} 🔴${dc('broken')}`]
    L.exec = ['green', 'nightly']
    const bt = aq.catalyst_backtest?.sec_yoy364
    L.evals = [aq.catalyst_live?.scored ? 'green' : 'amber', bt ? `dates ${bt.within_7d_pct}% ≤7 d · live ${aq.catalyst_live?.scored ?? 0} scored` : '—']
    L.learn = [lvl(hc['Brain learn']), (hc['Brain learn']?.detail || '').replace('last run ', '')]
    L.policy = ['green', '']
    L.daystate = ['green', '']
    L.tools = ['green', '']
    return L
  }, [ov, map])

  const W = 1600, H = 1006
  const n = sel && byId[sel]

  return (
    <div className="p-3">
      <div className="rounded-lg overflow-hidden border border-slate-800" style={{ background: '#0b1220' }}>
        <svg viewBox={`0 0 ${W} ${H}`} className="w-full" style={{ display: 'block' }}>
          <defs>
            <pattern id="bpgrid" width="24" height="24" patternUnits="userSpaceOnUse">
              <path d="M24 0H0V24" fill="none" stroke="#16223a" strokeWidth="1" />
            </pattern>
            {Object.entries({ ...PLANE, gold: { c: '#facc15' } }).map(([k, v]) => (
              <marker key={k} id={`ah-${k}`} viewBox="0 0 10 10" refX="9" refY="5" markerWidth="7" markerHeight="7" orient="auto-start-reverse">
                <path d="M0 0L10 5L0 10z" fill={v.c} />
              </marker>
            ))}
            <style>{`
              .bp-t{font:600 15px ui-sans-serif,system-ui;fill:#e2e8f0}
              .bp-s{font:12px ui-sans-serif,system-ui;fill:#94a3b8}
              .bp-m{font:10.5px ui-monospace,Menlo,monospace}
              .bp-h{font:700 13px ui-monospace,Menlo,monospace;letter-spacing:1.5px}
              .bp-flow{stroke-dasharray:6 6;animation:bpflow 1.2s linear infinite}
              @keyframes bpflow{to{stroke-dashoffset:-24}}
              .bp-node{cursor:pointer}
              .bp-node:hover rect.bp-box{filter:brightness(1.35)}
            `}</style>
          </defs>
          <rect width={W} height={H} fill="url(#bpgrid)" />

          {/* title + legend */}
          <text x="24" y="44" style={{ font: '700 26px ui-sans-serif,system-ui', fill: '#f1f5f9' }}>🧠 Sachoki Brain — how it decides</text>
          <text x="24" y="70" className="bp-h" fill="#7dd3fc">DATA PLANE · DECISION LOOP · AGENTS · STATE · OBSERVABILITY</text>
          {Object.entries(PLANE).map(([k, v], i) => (
            <g key={k} transform={`translate(${880 + i * 102},30)`}>
              <rect width="14" height="14" rx="3" fill="none" stroke={v.c} strokeWidth="2" />
              <text x="20" y="12" className="bp-s">{v.name}</text>
            </g>
          ))}
          <g transform="translate(880,56)">
            <circle cx="7" cy="7" r="5" fill={DOT.green} /><text x="16" y="11" className="bp-s">live OK</text>
            <circle cx="87" cy="7" r="5" fill={DOT.amber} /><text x="96" y="11" className="bp-s">warning</text>
            <circle cx="170" cy="7" r="5" fill={DOT.red} /><text x="179" y="11" className="bp-s">failing</text>
            <circle cx="243" cy="7" r="5" fill={DOT.gray} /><text x="252" y="11" className="bp-s">idle / n.a.</text>
            <text x="340" y="11" className="bp-s">click a box →</text>
          </g>

          {/* plane frames */}
          <rect x="268" y="92" width="744" height="404" rx="12" fill="#0f1a30" stroke={PLANE.control.c} strokeWidth="1.6" />
          <text x="288" y="118" className="bp-h" fill={PLANE.control.c}>📘 STRICT DECISION LOOP · 17:30 Mon-Fri · deterministic</text>
          <text x="288" y="350" className="bp-m" fill="#64748b">serpentine: ① → ⑥ each session; ⑥ feeds ① the next day</text>
          <rect x="1034" y="92" width="322" height="316" rx="12" fill="#151230" stroke={PLANE.agent.c} strokeWidth="1.6" />
          <text x="1050" y="118" className="bp-h" fill={PLANE.agent.c}>🤖 AGENTS · reasoning on top</text>
          <rect x="1034" y="414" width="322" height="146" rx="12" fill="#0d1f24" stroke={PLANE.tools.c} strokeWidth="1.6" strokeDasharray="0" />
          <rect x="268" y="596" width="744" height="172" rx="12" fill="#1a1708" stroke={PLANE.state.c} strokeWidth="1.6" />
          <text x="288" y="618" className="bp-h" fill={PLANE.state.c}>🗄 STATE · persistent between runs</text>
          <rect x="20" y="802" width="1560" height="176" rx="12" fill="#1e0f1c" stroke={PLANE.obs.c} strokeWidth="1.6" />
          <text x="40" y="828" className="bp-h" fill={PLANE.obs.c}>🔭 OBSERVABILITY & LEARNING · every step checked, scored, fed back</text>

          {/* missing vs a production agent stack */}
          <rect x="1034" y="596" width="546" height="172" rx="12" fill="#1a1010" stroke="#fb923c" strokeWidth="1.6" strokeDasharray="6 4" />
          <text x="1050" y="618" className="bp-h" fill="#fb923c">🧩 NOT YET — vs a production agent blueprint</text>
          {MISSING.map(([ic, a, b], i) => (
            <g key={a} transform={`translate(${1050 + (i % 2) * 266},${636 + Math.floor(i / 2) * 42})`}>
              <text y="12" className="bp-s" style={{ fill: '#fdba74', fontWeight: 600 }}>{ic} {a}</text>
              <text y="28" className="bp-m" fill="#94a3b8">{b.length > 39 ? b.slice(0, 39) + '…' : b}</text>
              <title>{b}</title>
            </g>
          ))}

          {/* edges */}
          {EDGES.map(([f, t, lab, kind], i) => {
            const a = byId[f], b = byId[t]
            let d, lx, ly
            const custom = EDGES[i][4]
            if (custom) {
              d = custom; [lx, ly] = EDGES[i][5] || [0, 0]
            } else if (kind === 'loop') {           // ⑥ back up to ① along the left inner side
              d = `M${a.x + 30},${a.y} L${a.x + 30},${b.y + b.h}`
              lx = a.x + 38; ly = (a.y + b.y + b.h) / 2 + 4
            } else {
              const [p, q, o] = rel(a, b)
              const mx = (p.x + q.x) / 2, my = (p.y + q.y) / 2
              d = o === 'h' ? `M${p.x},${p.y} C${mx},${p.y} ${mx},${q.y} ${q.x},${q.y}` : `M${p.x},${p.y} C${p.x},${my} ${q.x},${my} ${q.x},${q.y}`
              lx = mx + 4; ly = my - 5
            }
            const col = kind === 'human' ? PLANE.human.c : kind === 'main' || kind === 'main2' ? '#facc15' : kind === 'loop' ? PLANE.control.c : kind === 'agentline' ? PLANE.agent.c : '#94a3b8'
            const mk = kind === 'human' ? 'human' : kind === 'main' || kind === 'main2' ? 'gold' : kind === 'loop' ? 'control' : kind === 'agentline' ? 'agent' : 'data'
            return (
              <g key={i}>
                <path d={d} fill="none" stroke={col} strokeWidth={kind === 'main' ? 2.2 : 1.5}
                  className={kind === 'main' ? 'bp-flow' : ''} strokeDasharray={kind === 'main' ? undefined : kind === 'main2' ? '2 0' : '5 5'}
                  markerEnd={`url(#ah-${mk})`} opacity={kind === 'dash' ? 0.75 : 1} />
                {lab && <text x={lx} y={ly} className="bp-m" fill={col} opacity="0.95">{lab}</text>}
              </g>
            )
          })}

          {/* nodes */}
          {NODES.map(nd => {
            const c = PLANE[nd.p].c
            const [dc, line] = live[nd.id] || ['gray', '']
            const isSel = sel === nd.id
            return (
              <g key={nd.id} className="bp-node" onClick={() => setSel(isSel ? null : nd.id)}>
                <rect className="bp-box" x={nd.x} y={nd.y} width={nd.w} height={nd.h} rx="9" fill="#111a2e"
                  stroke={c} strokeWidth={isSel ? 3 : 1.4} />
                <circle cx={nd.x + nd.w - 13} cy={nd.y + 14} r="5.5" fill={DOT[dc]}><title>{line}</title></circle>
                <text x={nd.x + 12} y={nd.y + 22} className="bp-t">{nd.t}</text>
                {nd.h < 70 && nd.m && <text x={nd.x + nd.w - 26} y={nd.y + 22} textAnchor="end" className="bp-m" fill={c}>{nd.m}</text>}
                {nd.s.map((l, j) => { const mx = Math.floor((nd.w - 22) / 6.5); return <text key={j} x={nd.x + 12} y={nd.y + 41 + j * 15} className="bp-s">{[...l].length > mx ? [...l].slice(0, mx - 1).join('') + '…' : l}</text> })}
                {(line || nd.m) && nd.h >= 70 && (
                  <text x={nd.x + 12} y={nd.y + nd.h - 9} className="bp-m" fill={c}>
                    {(line || nd.m).length > Math.floor(nd.w / 6.6) ? (line || nd.m).slice(0, Math.floor(nd.w / 6.6)) + '…' : (line || nd.m)}
                  </text>
                )}
              </g>
            )
          })}
        </svg>
      </div>

      {/* detail drawer */}
      {n && (
        <div className="mt-3 rounded-lg border bg-slate-900/70 px-4 py-3 text-sm" style={{ borderColor: PLANE[n.p].c }}>
          <div className="flex items-center gap-3 mb-1">
            <span className="font-semibold text-slate-100">{n.t}</span>
            <span className="text-[11px] px-1.5 rounded" style={{ color: PLANE[n.p].c, border: `1px solid ${PLANE[n.p].c}` }}>{PLANE[n.p].name}</span>
            <span className="text-[11px] text-slate-400">{(live[n.id] || [])[1]}</span>
            <button className="ml-auto text-slate-500 hover:text-slate-300 text-xs" onClick={() => setSel(null)}>✕</button>
          </div>
          <div className="text-slate-300 text-[13px] leading-relaxed">{n.what}</div>
          <div className="grid md:grid-cols-3 gap-2 mt-2 text-[12px]">
            <div><span className="text-slate-500">where · </span><span className="text-slate-300 font-mono text-[11px]">{n.where}</span></div>
            <div><span className="text-slate-500">when · </span><span className="text-slate-300">{n.when}</span></div>
            <div><span className="text-slate-500">in → out · </span><span className="text-slate-300">{n.io}</span></div>
          </div>
        </div>
      )}
    </div>
  )
}
