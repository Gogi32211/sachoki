import { useEffect, useMemo, useState } from 'react'
import { api } from '../api'

// 🧭 "How the Brain decides" (user 2026-11-01: "a better solution than a blueprint picture — good UX, understandable for me
// and for everyone"). Question-driven, about TODAY, plain words, details only on demand:
//   1. the day as a timeline (what ran, what it produced)
//   2. the decision funnel of the last 17:30 run (how many, and WHY each one stopped) — from reports/brain_daily/day_trace.json
//   3. "why / why not?" for any ticker
//   4. how it is built, as four plain questions
// The technical blueprint stays one tab away.

const STAGES = [
  { k: 'fired', label: 'Signals fired', hint: 'stocks where at least one validated setup fired on the last bar' },
  { k: 'considered', label: 'Considered', hint: 'minus stocks already in the book and stocks with no usable price' },
  { k: 'passed_gates', label: 'Passed the safety checks', hint: '20 checks measured on 20 years — each can stop a trade or shrink it' },
  { k: 'allocated', label: 'Got a free slot', hint: 'the book has 10 equal slots; the best-ranked candidates take the free ones' },
  { k: 'ordered', label: 'Order placed', hint: 'never buys the signal itself: waits for a dip below the signal bar and a green close (5 bars)' },
  { k: 'filled', label: 'Bought', hint: 'the dip-and-reclaim happened — a paper position is opened' },
]
const DROP_STAGES = { considered: ['held', 'no_price'], passed_gates: ['gate', 'no_edge', 'regime', 'sizing'], allocated: ['not_allocated'], ordered: ['skipped'] }
const STAGE_WORD = {
  filled: ['✅', 'bought'], ordered: ['🎯', 'order placed'], skipped: ['⏭', 'skipped'], allocated: ['🟢', 'got a slot'],
  not_allocated: ['⏸', 'no free slot'], eligible: ['🟢', 'passed checks'], gate: ['⛔', 'stopped by a safety check'],
  sizing: ['📏', 'size too small'], no_edge: ['∅', 'setup not allowed today'], regime: ['🌧', 'market says no'],
  held: ['📘', 'already owned'], no_price: ['∅', 'no price'], fired: ['⚡', 'fired'],
}
const gateName = r => String(r || '').replace(/^gate:\s*/, '').split(' — ')[0].replace(/^suppressor stack.*/, 'several small negatives together')

function Tip({ t }) {
  return <span className="ml-1 inline-flex items-center justify-center w-3.5 h-3.5 rounded-full bg-slate-700 text-[9px] text-slate-300 cursor-help align-middle" title={t}>?</span>
}

function Timeline({ ov, tr }) {
  const now = new Date(), hm = now.getHours() * 60 + now.getMinutes(), wd = now.getDay(), wk = wd >= 1 && wd <= 5
  const hc = Object.fromEntries((ov?.health || []).map(h => [h.check, h]))
  const strict = (ov?.compare || []).find(b => b.book?.includes('STRICT')) || {}
  const full = (ov?.compare || []).find(b => b.book?.includes('FULL')) || {}
  const f = tr?.funnel || {}
  const steps = [
    { at: '03:00', ic: '📥', t: 'Get the data', d: `bars up to ${(ov?.summary || [])[0]?.db_session || '—'}`, ok: hc['Nightly update']?.status },
    { at: '11:00', ic: '🔁', t: 'Learn', d: 'check its own trades + the data', ok: hc['Brain learn']?.status },
    { at: '17:30', ic: '📘', t: 'Decide by the rules', d: tr ? `${f.fired ?? 0} signals → ${f.ordered ?? 0} orders` : 'see the funnel', ok: hc['Paper loop']?.status },
    { at: '17:30', ic: '🛡', t: 'Manage open trades', d: `${strict.open_positions ?? '—'} open · stops + trailing`, ok: hc['Paper loop']?.status },
    { at: '18:15', ic: '📗', t: 'Second opinion (Claude)', d: `reads news → own take/skip · ${full.open_positions ?? 0} open`, ok: ov?.routine_notes_at ? 'OK' : undefined },
    { at: '19:45', ic: '🫀', t: 'Self-check', d: `heartbeat ${ov?.heartbeat?.status || '—'}`, ok: ov?.heartbeat?.status === 'green' ? 'OK' : ov?.heartbeat?.status ? 'WARN' : undefined },
  ]
  const toMin = s => { const [a, b] = s.split(':').map(Number); return a * 60 + b }
  const nextIdx = wk ? steps.findIndex(s => toMin(s.at) > hm) : -1
  return (
    <div className="grid grid-cols-2 md:grid-cols-6 gap-2">
      {steps.map((s, i) => {
        const done = wk && toMin(s.at) <= hm, next = i === nextIdx
        const dot = s.ok === 'OK' ? 'bg-emerald-400' : s.ok === 'WARN' ? 'bg-amber-400' : s.ok === 'FAIL' ? 'bg-red-400' : 'bg-slate-600'
        return (
          <div key={i} className={`rounded-lg border px-3 py-2 ${next ? 'border-sky-500 bg-sky-950/30' : 'border-slate-800 bg-slate-900/50'}`}>
            <div className="flex items-center gap-1.5 text-[11px] text-slate-500">
              <span className="font-mono">{s.at}</span><span className={`w-1.5 h-1.5 rounded-full ${dot}`} title={s.ok || 'no status'} />
              {next && <span className="text-sky-300">next</span>}{done && !next && <span>✓</span>}
            </div>
            <div className="text-sm text-slate-100 mt-0.5">{s.ic} {s.t}</div>
            <div className="text-[11px] text-slate-400 mt-0.5 leading-snug">{s.d}</div>
          </div>
        )
      })}
    </div>
  )
}

function Funnel({ tr, onPick, picked }) {
  if (!tr || tr.error) return (
    <div className="text-[12px] text-slate-500 rounded border border-slate-800 px-3 py-3">
      {tr?.error || 'loading the last run…'}
    </div>
  )
  const f = tr.funnel || {}, rows = tr.rows || []
  const max = Math.max(1, f.fired || 1)
  return (
    <div className="space-y-1.5">
      {STAGES.map((st, i) => {
        const n = f[st.k] ?? 0
        const drops = (DROP_STAGES[st.k] || []).flatMap(k => rows.filter(r => r.stage === k))
        const reasons = {}
        drops.forEach(r => { const k = r.stage === 'gate' ? gateName(r.reason) : (STAGE_WORD[r.stage] || [, r.stage])[1]; reasons[k] = (reasons[k] || 0) + 1 })
        const top = Object.entries(reasons).sort((a, b) => b[1] - a[1]).slice(0, 4)
        return (
          <div key={st.k}>
            {i > 0 && drops.length > 0 && (
              <button onClick={() => onPick(picked === `drop:${st.k}` ? null : `drop:${st.k}`)}
                className="ml-6 my-0.5 text-[11px] text-slate-400 hover:text-slate-200 text-left">
                ↳ <b className="text-red-300">−{drops.length}</b> stopped here: {top.map(([k, v]) => `${k} ×${v}`).join(' · ')} <span className="text-slate-600">(show)</span>
              </button>
            )}
            <button onClick={() => onPick(picked === st.k ? null : st.k)} className="w-full flex items-center gap-3 group text-left">
              <div className="w-48 shrink-0 text-[12px] text-slate-300">{st.label}<Tip t={st.hint} /></div>
              <div className="flex-1 h-7 rounded bg-slate-800/60 overflow-hidden">
                <div className={`h-full rounded flex items-center px-2 text-[12px] font-semibold ${picked === st.k ? 'bg-sky-500 text-slate-950' : 'bg-sky-700/80 text-white group-hover:bg-sky-600'}`}
                  style={{ width: `${Math.max(4, 100 * n / max)}%` }}>{n}</div>
              </div>
            </button>
          </div>
        )
      })}
      <div className="text-[11px] text-slate-500 pt-1">run {tr.built}{tr.preview ? ' · preview (no orders placed)' : ''} · data {tr.as_of} · regime ×{tr.regime?.risk_mult ?? '—'} ({tr.regime?.setups || '—'}){(tr.expired || []).length ? ` · ${tr.expired.length} old orders expired (no dip came)` : ''}</div>
    </div>
  )
}

function StageList({ tr, picked, onTicker }) {
  if (!picked || !tr?.rows) return null
  const inStage = {
    fired: () => true, considered: r => !['held', 'no_price'].includes(r.stage),
    passed_gates: r => ['eligible', 'allocated', 'not_allocated', 'ordered', 'skipped', 'filled'].includes(r.stage),
    allocated: r => ['allocated', 'ordered', 'skipped'].includes(r.stage), ordered: r => r.stage === 'ordered', filled: r => r.stage === 'filled',
  }
  const isDrop = picked.startsWith('drop:')
  const key = isDrop ? picked.slice(5) : picked
  const rows = isDrop ? tr.rows.filter(r => (DROP_STAGES[key] || []).includes(r.stage)) : tr.rows.filter(inStage[key] || (() => false))
  return (
    <div className="rounded border border-slate-800 bg-slate-900/50 px-3 py-2 max-h-72 overflow-y-auto">
      <div className="text-[11px] text-slate-400 mb-1">{isDrop ? 'stopped before' : 'at'} “{STAGES.find(s => s.k === key)?.label}” — {rows.length} stocks</div>
      <div className="space-y-0.5">
        {rows.map(r => {
          const [ic, w] = STAGE_WORD[r.stage] || ['•', r.stage]
          return (
            <div key={r.ticker} className="text-[12px] flex gap-2">
              <button className="font-bold text-sky-300 hover:underline w-14 text-left" onClick={() => onTicker(r.ticker)}>{r.ticker}</button>
              <span className="text-slate-400 w-40 shrink-0">{ic} {w}</span>
              <span className="text-slate-500 truncate" title={r.reason}>{r.stage === 'gate' ? gateName(r.reason) : r.reason}{r.edge_title ? ` · ${r.edge_title}` : ''}</span>
            </div>
          )
        })}
      </div>
    </div>
  )
}

function WhyLookup({ tr, ov, q, setQ }) {
  const t = q.trim().toUpperCase()
  const row = (tr?.rows || []).find(r => r.ticker === t)
  const pos = [...(ov?.positions || []).map(p => ({ ...p, book: '📘 STRICT' })), ...(ov?.positions_full || []).map(p => ({ ...p, book: '📗 FULL' }))].filter(p => p.ticker === t)
  const fullDec = (ov?.decisions || []).filter(d => d.ticker === t && String(d.action).startsWith('FULL'))
  const ans = (ov?.answers || []).filter(a => a.ticker === t)
  const order = ['fired', 'considered', 'passed_gates', 'allocated', 'ordered', 'filled']
  const reached = row ? ({ held: 1, no_price: 1, gate: 1, no_edge: 1, regime: 1, sizing: 1, eligible: 2, not_allocated: 2, allocated: 3, skipped: 3, ordered: 4, filled: 5 }[row.stage] ?? 0) : -1
  return (
    <div className="rounded-lg border border-slate-800 bg-slate-900/50 px-3 py-3">
      <div className="flex items-center gap-2 mb-2">
        <span className="text-sm text-slate-200">🔎 Why — or why not?</span>
        <input value={q} onChange={e => setQ(e.target.value)} placeholder="ticker, e.g. NVDA"
          className="bg-slate-800 border border-slate-700 rounded px-2 py-1 text-sm text-slate-100 w-40 uppercase" />
      </div>
      {!t && <div className="text-[12px] text-slate-500">Type any ticker — or click one in the funnel lists — to see where it stopped and why.</div>}
      {t && !row && !pos.length && (
        <div className="text-[12px] text-slate-400">{t}: no validated setup fired on it in the last run, so the Brain did not look at it. That is the most common answer — the Brain only trades the setups in its registry.</div>
      )}
      {t && row && (
        <div className="flex items-center gap-1 flex-wrap mb-2">
          {order.map((k, i) => {
            const ok = i <= reached, stop = i === reached + 1 && row.stage !== 'filled'
            return (
              <div key={k} className="flex items-center gap-1">
                <span className={`px-2 py-0.5 rounded text-[11px] ${ok ? 'bg-emerald-900 text-emerald-200' : stop ? 'bg-red-900/70 text-red-200' : 'bg-slate-800 text-slate-500'}`}>
                  {ok ? '✓' : stop ? '✗' : '·'} {STAGES[i].label}
                </span>
                {i < order.length - 1 && <span className="text-slate-600">→</span>}
              </div>
            )
          })}
        </div>
      )}
      {t && row && (
        <div className="text-[12px] text-slate-300">
          <b>{(STAGE_WORD[row.stage] || [])[0]} {(STAGE_WORD[row.stage] || [, row.stage])[1]}</b>
          {row.reason && <span className="text-slate-400"> — {row.reason}</span>}
          {row.setups?.length > 0 && <div className="text-[11px] text-slate-500 mt-0.5">setups that fired: {row.setups.join(', ')}</div>}
        </div>
      )}
      {pos.map(p => <div key={p.book} className="text-[12px] text-slate-300 mt-1">{p.book}: owned since {p.opened} at ${p.entry} · now {p.unrealized_pct != null ? `${p.unrealized_pct >= 0 ? '+' : ''}${p.unrealized_pct}%` : '—'} · stop ${Number(p.stop).toFixed(2)}</div>)}
      {fullDec.map((d, i) => <div key={i} className="text-[12px] text-violet-300 mt-1">📗 Claude's second opinion: {d.action.replace('FULL ', '')} — <span className="text-slate-400">{d.why}</span></div>)}
      {ans.map(a => <div key={a.id} className="text-[11px] text-slate-400 mt-1">❓ {a.kind}: {a.answer}</div>)}
    </div>
  )
}

const HOW = [
  { q: 'Where do the facts come from?', ic: '📥', a: ['Every night: prices and signals for every stock (1D, 1H, 15m).', 'Company report dates from the SEC, news headlines, insider buys.', 'Old or broken data is dropped before any decision.'] },
  { q: 'Who decides?', ic: '🧑‍⚖️', a: ['📘 STRICT — fixed rules only: signal → 20 safety checks → best ranked → order.', '📗 FULL — Claude reads the same list plus the news and makes its own take / skip.', 'Both are PRACTICE (paper) books — no real money, no broker.'] },
  { q: 'What protects the money?', ic: '🛡', a: ['20 safety checks, each measured on 20 years of data.', 'Every trade: 15 % hard stop, a trailing stop, out after 60 days.', '10 equal slots. Rules change only with your “yes”.'] },
  { q: 'How does it learn and check itself?', ic: '🔁', a: ['Twice a day a self-check (heartbeat); a daily report.', 'Watches every setup for decay; scores its own answers and decisions.', 'New setups come only from sealed research that you approve.'] },
]

export default function BrainExplainer() {
  const [ov, setOv] = useState(null)
  const [tr, setTr] = useState(null)
  const [picked, setPicked] = useState(null)
  const [q, setQ] = useState('')
  const [busy, setBusy] = useState(false)
  const load = (rebuild = false) => {
    if (rebuild) setBusy(true)
    api.brainDayTrace(rebuild).then(setTr).catch(e => setTr({ error: String(e?.message || e) })).finally(() => setBusy(false))
  }
  useEffect(() => {
    api.brainOverview().then(d => setOv(d?.error ? null : d)).catch(() => {})
    load(false)
  }, [])
  const s = (ov?.summary || [])[0]
  const sys = useMemo(() => (ov?.health || []).filter(h => h.check !== 'Setup drift'), [ov])
  const sysOk = sys.length && !sys.some(h => h.status !== 'OK')

  return (
    <div className="p-4 max-w-6xl text-slate-200 space-y-5">
      <div>
        <h2 className="text-lg font-semibold text-slate-100">🧭 How the Brain decides</h2>
        <p className="text-[13px] text-slate-400 mt-1 max-w-3xl leading-relaxed">
          Every weekday it scans the market, keeps only signals that 20 years of history say work, runs them through safety checks
          and places <b className="text-slate-300">practice trades</b> in two paper books. Below: what it did in the last run and why.
          <span className={`ml-2 px-1.5 rounded text-[11px] ${sysOk ? 'bg-emerald-900 text-emerald-200' : 'bg-amber-900 text-amber-200'}`}>{sysOk ? '✅ all systems ran' : '⚠️ check the Brain tab'}</span>
          {s && <span className="ml-2 text-[11px] text-slate-500">data up to {s.db_session}</span>}
        </p>
      </div>

      <section>
        <div className="text-xs font-semibold text-slate-400 mb-2">1 · THE DAY</div>
        <Timeline ov={ov} tr={tr} />
      </section>

      <section>
        <div className="flex items-center gap-3 mb-2">
          <div className="text-xs font-semibold text-slate-400">2 · THE LAST DECISION RUN — from every signal to a trade</div>
          <button onClick={() => load(true)} disabled={busy} className="text-[11px] bg-slate-800 hover:bg-slate-700 rounded px-2 py-0.5 text-slate-300"
            title="Re-run the decision pass now as a preview (no orders are placed); takes ~1 min">{busy ? 'running…' : '↻ preview now'}</button>
        </div>
        <div className="grid md:grid-cols-[1fr_380px] gap-4">
          <Funnel tr={tr} onPick={setPicked} picked={picked} />
          <div className="space-y-2">
            <StageList tr={tr} picked={picked} onTicker={tk => setQ(tk)} />
            {!picked && <div className="text-[12px] text-slate-500 rounded border border-dashed border-slate-800 px-3 py-3">Click a bar to list its stocks, or a red “stopped here” line to see who was stopped and why.</div>}
          </div>
        </div>
      </section>

      <section>
        <div className="text-xs font-semibold text-slate-400 mb-2">3 · ASK ABOUT ONE STOCK</div>
        <WhyLookup tr={tr} ov={ov} q={q} setQ={setQ} />
      </section>

      <section>
        <div className="text-xs font-semibold text-slate-400 mb-2">4 · HOW IT IS BUILT — in four questions</div>
        <div className="grid md:grid-cols-4 gap-3">
          {HOW.map(h => (
            <div key={h.q} className="rounded-lg border border-slate-800 bg-slate-900/50 px-3 py-3">
              <div className="text-sm text-slate-100 mb-1.5">{h.ic} {h.q}</div>
              <ul className="space-y-1">{h.a.map((x, i) => <li key={i} className="text-[12px] text-slate-400 leading-snug">• {x}</li>)}</ul>
            </div>
          ))}
        </div>
        <div className="text-[11px] text-slate-500 mt-2">Engineers: the full component map with files, schedules and Georgian explanations is in the “🧩 Node map” tab.</div>
      </section>
    </div>
  )
}
