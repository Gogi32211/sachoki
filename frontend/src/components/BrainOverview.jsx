import { useMemo, useState } from 'react'
import { api } from '../api'

// 🧠 Brain overview — the top of the Brain panel (user 2026-11-01: "now it is not clear what is happening").
// One read of /api/brain/overview: the routine's daily report files. Answers four questions in order:
// is the Brain healthy · how are the two paper books doing · what did it do today · what happens next.

const ST = {
  OK: { cls: 'bg-emerald-900/70 text-emerald-200 border-emerald-700', icon: '✅', label: 'all good' },
  WARN: { cls: 'bg-amber-900/60 text-amber-200 border-amber-700', icon: '⚠️', label: 'working, with warnings' },
  FAIL: { cls: 'bg-red-900/70 text-red-200 border-red-700', icon: '⛔', label: 'something is broken' },
}
const HB = { green: '🟢', amber: '🟡', yellow: '🟡', red: '🔴' }
const fmt$ = v => (v == null ? '—' : `$${Number(v).toLocaleString('en-US', { maximumFractionDigits: 0 })}`)
const sgn = v => (v == null ? '—' : `${v >= 0 ? '+' : ''}${Number(v).toFixed(2)}`)

function BookCard({ b, accent }) {
  if (!b) return null
  const up = (b.since_full_start ?? b.realized + b.unrealized) >= 0
  return (
    <div className={`rounded border ${accent} bg-slate-900/50 px-3 py-2 flex-1 min-w-[230px]`}>
      <div className="flex items-baseline justify-between">
        <span className="text-sm font-semibold text-slate-100">{b.book}</span>
        <span className={`text-lg font-bold font-mono ${b.equity >= 10000 ? 'text-emerald-300' : 'text-red-300'}`}>{fmt$(b.equity)}</span>
      </div>
      <div className="text-[11px] text-slate-400 mt-1 grid grid-cols-2 gap-x-3 gap-y-0.5">
        <span>since {b.full_start}: <b className={up ? 'text-emerald-300' : 'text-red-300'}>{sgn(b.since_full_start_pct)}%</b></span>
        <span>open now: <b className="text-slate-200">{b.open_positions}</b></span>
        <span>unrealized: <b className={b.unrealized >= 0 ? 'text-emerald-300' : 'text-red-300'}>{sgn(b.unrealized)}</b></span>
        <span>realized: <b className={b.realized >= 0 ? 'text-emerald-300' : 'text-red-300'}>{sgn(b.realized)}</b></span>
        <span>closed: <b className="text-slate-200">{b.closed_trades}</b>{b.win_rate != null && <> · win {b.win_rate}%</>}</span>
        <span>decisions today: <b className="text-slate-200">{b.decisions_today}</b></span>
      </div>
    </div>
  )
}

// mark-to-market equity of both books from history.json (one point per report day)
function BooksChart({ history }) {
  const h = (history || []).filter(r => r.equity != null)
  if (h.length < 2) return null
  const W = 640, H = 110, P = 8
  const vals = h.flatMap(r => [r.equity, r.equity_full].filter(v => v != null)).concat([10000])
  const lo = Math.min(...vals), hi = Math.max(...vals), span = (hi - lo) || 1
  const x = i => P + i * (W - 2 * P) / Math.max(1, h.length - 1)
  const y = v => H - P - (v - lo) * (H - 2 * P) / span
  const line = key => h.map((r, i) => r[key] == null ? null : `${x(i)},${y(r[key])}`).filter(Boolean).join(' ')
  return (
    <div className="rounded border border-slate-800 bg-slate-900/40 px-3 py-2">
      <div className="flex gap-4 text-[11px] text-slate-400 mb-1">
        <span className="font-semibold text-slate-300">📈 Equity, marked to market</span>
        <span><span className="inline-block w-3 h-0.5 bg-sky-400 align-middle mr-1" />📘 STRICT</span>
        <span><span className="inline-block w-3 h-0.5 bg-emerald-400 align-middle mr-1" />📗 FULL</span>
        <span className="text-slate-500">{h[0].date} → {h[h.length - 1].date}</span>
      </div>
      <svg viewBox={`0 0 ${W} ${H}`} className="w-full" style={{ maxHeight: 110 }}>
        <line x1={P} x2={W - P} y1={y(10000)} y2={y(10000)} stroke="#475569" strokeDasharray="4 3" strokeWidth="1" />
        <text x={W - P - 2} y={y(10000) - 3} textAnchor="end" fontSize="9" fill="#64748b">$10k</text>
        <polyline points={line('equity')} fill="none" stroke="#38bdf8" strokeWidth="1.8" />
        <polyline points={line('equity_full')} fill="none" stroke="#34d399" strokeWidth="1.8" />
        {h.map((r, i) => (
          <g key={i}>
            <circle cx={x(i)} cy={y(r.equity)} r="2.4" fill="#38bdf8"><title>{`${r.date} · STRICT ${fmt$(r.equity)} · open ${r.open_positions}`}</title></circle>
            {r.equity_full != null && <circle cx={x(i)} cy={y(r.equity_full)} r="2.4" fill="#34d399"><title>{`${r.date} · FULL ${fmt$(r.equity_full)}`}</title></circle>}
          </g>
        ))}
      </svg>
    </div>
  )
}

function Schedule({ schedule }) {
  const now = new Date()
  const hm = now.getHours() * 60 + now.getMinutes()
  const wd = now.getDay()                       // 0 Sun … 6 Sat — the books act Mon-Fri
  const toMin = s => { const [a, b] = s.split(':').map(Number); return a * 60 + b }
  const next = (wd >= 1 && wd <= 5) ? (schedule || []).find(s => toMin(s.at) > hm) : null
  return (
    <div className="rounded border border-slate-800 bg-slate-900/40 px-3 py-2">
      <div className="text-[11px] font-semibold text-slate-300 mb-1">🗓 Daily cycle (Tbilisi time, Mon-Fri)</div>
      <div className="space-y-0.5">
        {(schedule || []).map(s => {
          const done = wd >= 1 && wd <= 5 && toMin(s.at) <= hm
          const isNext = next && next.at === s.at
          return (
            <div key={s.at} className={`text-[11px] flex gap-2 ${isNext ? 'text-sky-300' : done ? 'text-slate-500' : 'text-slate-400'}`}>
              <span className="font-mono w-10">{s.at}</span>
              <span className="w-4">{isNext ? '▶' : done ? '✓' : '·'}</span>
              <span>{s.what}</span>
            </div>
          )
        })}
        {!(wd >= 1 && wd <= 5) && <div className="text-[11px] text-slate-500 mt-1">weekend — the books do not trade; next cycle Monday.</div>}
      </div>
    </div>
  )
}

const ACT = {
  taken: 'bg-emerald-900 text-emerald-200', 'pullback order': 'bg-sky-900 text-sky-200',
  skipped: 'bg-slate-700 text-slate-300', expired: 'bg-slate-800 text-slate-400', none: 'bg-slate-800 text-slate-500',
}


const CONF = {
  confirmed: { cls: 'bg-emerald-900 text-emerald-200', label: '✅ confirmed' },
  estimate: { cls: 'bg-amber-900/80 text-amber-200', label: '🟡 estimate' },
  unknown: { cls: 'bg-slate-700 text-slate-300', label: '⚪ unknown' },
}

// 🎯 the answer system (brain/answers.py): every answer has a confidence + sources; checkable ones are scored later
function Answers({ ov }) {
  const q = ov?.answer_quality || {}
  const a = q.answers || {}
  const bt = q.catalyst_backtest || {}
  const live = q.catalyst_live || {}
  const fd = q.full_decisions || {}
  const h5 = fd.horizons?.['5d'], h20 = fd.horizons?.['20d']
  const fmt = c => (c && c.n ? `${c.mean_pct >= 0 ? '+' : ''}${c.mean_pct}% (n ${c.n}, ${c.days} d)` : '—')
  const Hrow = ({ name, h }) => h ? (
    <div className="text-[11px] text-slate-400">
      <b className="text-slate-300">{name}</b> matured {h.matured} · pending {h.pending} ·
      take {fmt(h.take)} · skip {fmt(h.skip)}
      {h.take_minus_skip_pp != null && <> · <b className={h.take_minus_skip_pp >= 0 ? 'text-emerald-300' : 'text-red-300'}>take − skip {h.take_minus_skip_pp >= 0 ? '+' : ''}{h.take_minus_skip_pp} pp</b></>}
      {h.full_took_strict_did_not?.n > 0 && <> · FULL-only takes {fmt(h.full_took_strict_did_not)}</>}
      {h.full_skipped_strict_took?.n > 0 && <> · skipped STRICT's {fmt(h.full_skipped_strict_took)}</>}
    </div>
  ) : null
  return (
    <div className="rounded border border-slate-800 bg-slate-900/40 px-3 py-2">
      <div className="flex items-center gap-3 flex-wrap mb-1">
        <span className="text-[11px] font-semibold text-slate-300">🎯 Answers — how accurate the Brain's own answers are</span>
        <span className="text-[11px] text-slate-400">{a.total ?? 0} answered · ✅ {a.by_confidence?.confirmed ?? 0} · 🟡 {a.by_confidence?.estimate ?? 0} · ⚪ {a.by_confidence?.unknown ?? 0}{a.untagged_legacy ? ` · ${a.untagged_legacy} legacy (no evidence)` : ''} · open {ov?.open_questions ?? '—'}</span>
        <span className="text-[10px] text-slate-500">scored {q.built || '—'}</span>
      </div>
      <div className="grid md:grid-cols-2 gap-x-4 gap-y-1">
        <div>
          <div className="text-[11px] text-slate-300 font-semibold">📅 Next-report date</div>
          {bt.sec_yoy364 && <div className="text-[11px] text-slate-400">backtest {bt.since}+: <b className="text-slate-200">same quarter last year + 364 d</b> — median error {bt.sec_yoy364.median_err_d} d, <b className="text-emerald-300">{bt.sec_yoy364.within_7d_pct}% within 7 d</b> (n {bt.sec_yoy364.n?.toLocaleString()}); fallback +91 d: {bt.sec_cadence91?.within_7d_pct}%</div>}
          <div className="text-[11px] text-slate-400">live ledger: {live.predictions ?? 0} predictions · scored {live.scored ?? 0} · pending {live.pending ?? 0}{live.missed ? ` · missed ${live.missed}` : ''}
            {Object.entries(live.by_resolver || {}).map(([k, v]) => <span key={k}> · {k}: median {v.median_err_d} d, {v.within_7d_pct}% ≤7 d (n {v.n})</span>)}</div>
        </div>
        <div>
          <div className="text-[11px] text-slate-300 font-semibold">📗 FULL take / skip — what happened next</div>
          {fd.error ? <div className="text-[11px] text-red-300">{fd.error}</div> : <>
            <div className="text-[11px] text-slate-500">{fd.decisions ?? 0} decisions on {fd.days ?? 0} days · return from next open, raw %</div>
            <Hrow name="5 d" h={h5} /><Hrow name="20 d" h={h20} />
            {(fd.days ?? 0) < 20 && <div className="text-[10px] text-slate-500">&lt; 20 decision-days = anecdote, not a verdict</div>}
          </>}
        </div>
      </div>
      {(ov?.answers || []).length > 0 && (
        <details className="mt-1">
          <summary className="cursor-pointer text-[11px] text-slate-400">latest answers ({ov.answers.length}) — with their evidence</summary>
          <div className="mt-1 space-y-1">
            {ov.answers.map(r => (
              <div key={r.id} className="text-[11px] leading-snug" title={(r.sources || []).map(x => `${x.name}: ${x.ref}`).join('\n')}>
                <span className={`px-1 rounded mr-1 ${(CONF[r.confidence] || { cls: 'bg-slate-800 text-slate-500' }).cls}`}>{(CONF[r.confidence] || { label: 'legacy' }).label}</span>
                <b className="text-sky-300 mr-1">{r.ticker || r.kind}</b>
                <span className="text-slate-500 mr-1">{r.kind}{r.resolver ? ` · ${r.resolver}` : ''} · {r.answered_by} {r.answered_at?.slice(5)}</span>
                <span className="text-slate-300">{r.answer}</span>
              </div>
            ))}
          </div>
        </details>
      )}
      {(ov?.open_list || []).length > 0 && (
        <div className="mt-1 text-[11px] text-amber-300">open: {ov.open_list.map(r => `${r.ticker || ''} ${r.kind}`).join(' · ')}</div>
      )}
    </div>
  )
}

function Proposals({ ov, onChanged }) {
  const P = ov?.proposals || {}
  const open = P.open || [], ovr = Object.entries(P.overrides || {})
  const [busy, setBusy] = useState(null)
  const decide = (id, approve) => {
    setBusy(id)
    api.brainDecideProposal(id, approve).then(() => onChanged?.()).finally(() => setBusy(null))
  }
  if (!open.length && !ovr.length) return null
  return (
    <div className="rounded border border-sky-800/70 bg-sky-950/20 px-3 py-2">
      <div className="text-[11px] font-semibold text-sky-300 mb-1">🔁 წინადადებები — მონიტორებმა დაინახეს, გადაწყვეტილება შენია</div>
      {open.map(p => (
        <div key={p.id} className="py-1.5 border-t border-sky-900/40 first:border-t-0">
          <div className="text-[13px] text-slate-100">{p.ka}</div>
          <div className="text-[11px] text-slate-500 mt-0.5">{p.evidence}</div>
          <div className="mt-1 flex gap-2">
            <button disabled={busy === p.id} onClick={() => decide(p.id, true)} className="px-2 py-0.5 rounded bg-emerald-800 hover:bg-emerald-700 text-emerald-100 text-[11px]">✅ დამტკიცება</button>
            <button disabled={busy === p.id} onClick={() => decide(p.id, false)} className="px-2 py-0.5 rounded bg-slate-800 hover:bg-slate-700 text-slate-300 text-[11px]">✖ უარი</button>
            <span className="text-[10px] text-slate-500 self-center">{p.source} · {p.created}</span>
          </div>
        </div>
      ))}
      {ovr.length > 0 && <div className="text-[11px] text-slate-400 mt-1">მოქმედი ცვლილებები: {ovr.map(([k, v]) => `${k} ×${v.mult}`).join(' · ')}</div>}
    </div>
  )
}

function Weekly({ ov }) {
  if (!ov?.weekly_review) return null
  return (
    <details className="rounded border border-slate-800 bg-slate-900/40 px-3 py-2">
      <summary className="cursor-pointer text-[11px] font-semibold text-slate-300">📰 კვირის მიმოხილვა <span className="font-normal text-slate-500">· {ov.weekly_review_at}</span></summary>
      <div className="mt-2 text-[13px] text-slate-300 whitespace-pre-wrap leading-relaxed">{ov.weekly_review}</div>
    </details>
  )
}

export default function BrainOverview({ ov, onOpenChart, onRebuild, rebuilding, onAutoAnswer, answering, onChanged }) {
  const s = (ov?.summary || [])[0]
  // system health = every check except setup drift (a setup weakening is a market read, not a broken Brain — user 2026-11-01)
  const DRIFT = 'Setup drift'
  const sysChecks = (ov?.health || []).filter(h => h.check !== DRIFT)
  const sysStatus = sysChecks.some(h => h.status === 'FAIL') ? 'FAIL' : sysChecks.some(h => h.status === 'WARN') ? 'WARN' : 'OK'
  const st = ST[sysStatus]
  const strict = (ov?.compare || []).find(b => b.book?.includes('STRICT'))
  const full = (ov?.compare || []).find(b => b.book?.includes('FULL'))
  const bad = sysChecks.filter(h => h.status !== 'OK')
  const drift = ov?.drift || []
  const dCount = k => drift.filter(r => r.status_code === k).length
  const dRows = drift.filter(r => r.status_code === 'broken' || r.status_code === 'weakening')
    .sort((a, b) => (a.status_code === 'broken' ? -1 : 1) - (b.status_code === 'broken' ? -1 : 1) || (a.post_mean ?? 0) - (b.post_mean ?? 0))
  const dTone = dCount('broken') ? 'border-red-800 bg-red-950/30' : dCount('weakening') ? 'border-amber-800/60 bg-amber-950/15' : 'border-emerald-800 bg-emerald-950/20'
  const hb = ov?.heartbeat || {}
  const lastNotesDay = useMemo(() => {
    const ds = (ov?.notes || []).filter(n => n.source === 'routine').map(n => n.date).sort()
    return ds[ds.length - 1]
  }, [ov])
  const routineNotes = (ov?.notes || []).filter(n => n.source === 'routine' && n.date === lastNotesDay)
  const pos = [
    ...(ov?.positions || []).filter(p => p.ticker !== '—').map(p => ({ ...p, book: '📘' })),
    ...(ov?.positions_full || []).map(p => ({ ...p, book: '📗' })),
  ].sort((a, b) => (b.unrealized_pct ?? -99) - (a.unrealized_pct ?? -99))
  const dec = (ov?.decisions || []).filter(d => d.ticker !== '—')
  if (!ov) return <div className="text-xs text-slate-500 mb-3">loading the Brain overview…</div>

  return (
    <div className="space-y-3 mb-5">
      {/* 1 — status line */}
      <div className={`rounded border px-3 py-2 flex items-center gap-3 flex-wrap ${st.cls}`}>
        <span className="text-sm font-semibold">{st.icon} System: {st.label}</span>
        <span className="text-[11px] opacity-80">report {ov.summary_at || '—'} · data up to {s?.db_session || '—'}</span>
        <span className="text-[11px] opacity-80">routine last wrote notes {ov.routine_notes_at || '—'}</span>
        <span className="text-[11px] opacity-80">{HB[hb.status] || '⚪'} heartbeat {hb.mode || ''} {hb.at ? hb.at.slice(5, 16).replace('T', ' ') : ''}</span>
        <span className="text-[11px]">
          {ov.open_questions === 0 ? '❓ 0 open questions' : <b>❓ {ov.open_questions} open questions</b>}
        </span>
        <span className="flex-1" />
        <button onClick={onRebuild} disabled={rebuilding} className="bg-slate-800/80 hover:bg-slate-700 rounded px-2 py-0.5 text-[11px] text-slate-200"
          title="Re-run the report builder (brain/daily_report.py) so the numbers are as of right now">
          {rebuilding ? '…' : '↻ rebuild report'}
        </button>
      </div>
      {/* 1b — setups: a market read, separate from system health */}
      {drift.length > 0 && (
        <div className={`rounded border px-3 py-2 ${dTone}`}>
          <div className="flex items-center gap-3 flex-wrap">
            <span className="text-sm font-semibold text-slate-100">📊 Setups</span>
            <span className="text-[11px] text-slate-300">🟢 {dCount('healthy')} healthy · 🟡 {dCount('weakening')} weakening · 🔴 {dCount('broken')} broken
              {dCount('insufficient') + dCount('no_fires') > 0 && <> · ⚪ {dCount('insufficient') + dCount('no_fires')} too few fires</>}</span>
            <span className="text-[11px] text-slate-500">fires since each setup's registry date vs its own history (20-bar Book exit, matched control) · built {drift[0]?.built}</span>
          </div>
          {dRows.length > 0 && (
            <div className="flex flex-wrap gap-1 mt-1.5">
              {dRows.map(r => {
                const sig = r.post_hi != null && r.post_hi < 0
                return (
                  <span key={r.setup} title={`${r.title} (${r.tier}) — ${r.reason}\nhistory ${r.ref_mean} → since registry ${r.post_mean} [${r.post_lo}, ${r.post_hi}] on ${r.post_days} fire-days`}
                    className={`px-1.5 py-0.5 rounded text-[11px] ${r.status_code === 'broken' ? 'bg-red-900 text-red-200' : sig ? 'bg-amber-800 text-amber-100' : 'bg-slate-800 text-amber-200/90'}`}>
                    {r.status_code === 'broken' ? '🔴' : '🟡'} {r.title} <span className="opacity-70">{r.ref_mean?.toFixed?.(2)} → {r.post_mean?.toFixed?.(2)}</span>{sig && ' ·CI<0'}
                  </span>
                )
              })}
            </div>
          )}
          {dRows.length > 0 && <div className="text-[10px] text-slate-500 mt-1">🟡 = report only (nothing is switched off); 🔴 needs 2 quarters in a row with CI &lt; 0. Bright chip = the 95 % CI is fully below 0; dim = still inside noise.</div>}
        </div>
      )}
      {bad.length > 0 && (
        <div className="rounded border border-amber-900/50 bg-amber-950/20 px-3 py-1.5 space-y-0.5">
          {bad.map(h => (
            <div key={h.check} className="text-[11px] text-slate-300">
              <span className={h.status === 'FAIL' ? 'text-red-300' : 'text-amber-300'}>{h.status === 'FAIL' ? '⛔' : '⚠️'} {h.check}</span>
              <span className="text-slate-400"> — {h.detail}</span>
            </div>
          ))}
        </div>
      )}

      <Proposals ov={ov} onChanged={onChanged} />
      <Weekly ov={ov} />

      {/* 2 — the two paper books */}
      <div className="flex gap-3 flex-wrap">
        <BookCard b={strict} accent="border-sky-800" />
        <BookCard b={full} accent="border-emerald-800" />
      </div>
      <BooksChart history={ov.history} />

      {/* 3 — what it did today + what happens next */}
      <div className="grid md:grid-cols-2 gap-3">
        <div className="rounded border border-slate-800 bg-slate-900/40 px-3 py-2">
          <div className="text-[11px] font-semibold text-slate-300 mb-1">🧾 Last paper-loop decisions <span className="font-normal text-slate-500">({((ov.health || []).find(h => h.check === 'Paper loop')?.detail || '').replace('last run ', '') || '—'})</span></div>
          {dec.length === 0 && <div className="text-[11px] text-slate-500">no decisions in the last run</div>}
          <div className="space-y-1 max-h-56 overflow-y-auto pr-1">
            {dec.map(d => {
              const isFull = String(d.action).startsWith('FULL')
              const cls = isFull ? (String(d.action).includes('take') ? 'bg-emerald-900 text-emerald-200' : 'bg-slate-700 text-slate-300') : (ACT[d.action] || 'bg-slate-800 text-slate-300')
              return (
                <div key={d.id} className="text-[11px] leading-snug">
                  <span className={`px-1 rounded mr-1 ${cls}`}>{isFull ? '📗 ' : '📘 '}{d.action}</span>
                  <button className="font-bold text-sky-300 hover:underline mr-1" onClick={() => onOpenChart?.({ ticker: d.ticker })}>{d.ticker}</button>
                  {d.level != null && <span className="text-slate-400 font-mono mr-1">${d.level}</span>}
                  <span className="text-slate-500">{d.why}</span>
                </div>
              )
            })}
          </div>
        </div>
        <Schedule schedule={ov.schedule} />
      </div>

      {/* 4 — the routine's own notes (what it checked / fixed) */}
      {routineNotes.length > 0 && (
        <div className="rounded border border-violet-900/50 bg-violet-950/20 px-3 py-2">
          <div className="text-[11px] font-semibold text-violet-300 mb-1">🧠 Routine notes — {lastNotesDay}</div>
          <div className="space-y-0.5">
            {routineNotes.map(n => (
              <div key={n.id} className="text-[11px] text-slate-300"><span className="text-slate-500 mr-1">[{n.kind}]</span>{n.text}</div>
            ))}
          </div>
        </div>
      )}

      <Answers ov={ov} />

      {/* 5 — every open position, both books */}
      {pos.length > 0 && (
        <div>
          <div className="text-xs font-semibold text-sky-300 mb-1">OPEN POSITIONS — both books ({pos.length}) · prices as of {pos[0]?.last_date}</div>
          <div className="rounded border border-slate-800 overflow-hidden">
            <table className="w-full text-xs">
              <thead className="bg-slate-800/60 text-slate-400">
                <tr>{['', 'Ticker', 'Setup', 'Opened', 'Entry', 'Last', 'P&L', '%', 'Stop'].map(h => <th key={h} className="px-2 py-1 text-left font-medium">{h}</th>)}</tr>
              </thead>
              <tbody>
                {pos.map(p => (
                  <tr key={p.book + p.ticker} className="border-t border-slate-800 hover:bg-slate-800/40">
                    <td className="px-2 py-1">{p.book}</td>
                    <td className="px-2 py-1"><button className="font-bold text-sky-300 hover:underline" onClick={() => onOpenChart?.({ ticker: p.ticker, opened: p.opened, entry: p.entry })}>{p.ticker}</button></td>
                    <td className="px-2 py-1 text-slate-400 truncate max-w-[200px]" title={p.edge}>{p.edge}</td>
                    <td className="px-2 py-1 text-slate-500">{p.opened}</td>
                    <td className="px-2 py-1 font-mono">${p.entry}</td>
                    <td className="px-2 py-1 font-mono text-slate-300">{p.last != null ? `$${p.last}` : '—'}</td>
                    <td className={`px-2 py-1 font-mono ${(p.unrealized ?? 0) >= 0 ? 'text-emerald-300' : 'text-red-300'}`}>{sgn(p.unrealized)}</td>
                    <td className={`px-2 py-1 font-mono ${(p.unrealized_pct ?? 0) >= 0 ? 'text-emerald-300' : 'text-red-300'}`}>{p.unrealized_pct != null ? `${sgn(p.unrealized_pct)}%` : '—'}</td>
                    <td className="px-2 py-1 font-mono text-red-300/80">{p.stop != null ? `$${Number(p.stop).toFixed(2)}` : '—'}</td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        </div>
      )}

      {ov.open_questions > 0 && (
        <div className="text-[11px] text-amber-300">
          ❓ {ov.open_questions} open questions — the 17:30 loop answers them automatically;
          <button onClick={onAutoAnswer} disabled={answering} className="ml-2 bg-amber-800 hover:bg-amber-700 rounded px-2 py-0.5 text-amber-100">
            {answering ? '…' : 'answer now'}
          </button>
        </div>
      )}
    </div>
  )
}
