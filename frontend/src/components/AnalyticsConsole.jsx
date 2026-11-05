import { useEffect, useMemo, useRef, useState } from 'react'
import { api } from '../api'

// 🔬 Analytics Center — 🧪 console (phase 2, docs/analytics_brain_architecture.html N2.3).
// Build ANY combination of Superchart marks, Edge fires, path features and context; one standard report per call.
// Every evaluation is written to the trial ledger; the report is descriptive — a verdict needs the replication gate + a sealed study.

const DENSE_LABELS = {
  'C:band': ['<$21', '$21-89', '≥$89'],
  'C:rs': ['RS დაკარგული', 'RS შენარჩუნებული'],
  'C:spy': ['SPY↑ მშვიდი', 'SPY↑ ცვალებადი', 'SPY↓ მშვიდი', 'SPY↓ ცვალებადი'],
}
const QL = ['q1 (დაბალი)', 'q2', 'q3', 'q4', 'q5 (მაღალი)']
const denseOpts = (name) => DENSE_LABELS[name] || QL
const isDense = (n) => /^(P|C):/.test(n || '')
const KIND_LBL = { h5: '5 დღე', h10: '10 დღე', h20: '20 დღე', book60: 'Book 60' }
const fmt = (v, d = 2) => (v == null || Number.isNaN(v) ? '—' : `${v >= 0 ? '+' : ''}${Number(v).toFixed(d)}`)
const tone = (v) => (v == null ? 'text-slate-400' : v > 0 ? 'text-emerald-300' : v < 0 ? 'text-red-300' : 'text-slate-300')

function AtomInput({ value, onChange, placeholder }) {
  const [q, setQ] = useState(value || '')
  const [opts, setOpts] = useState([])
  const [open, setOpen] = useState(false)
  const t = useRef(null)
  useEffect(() => { setQ(value || '') }, [value])
  const look = (s) => {
    setQ(s); clearTimeout(t.current)
    t.current = setTimeout(() => api.analyticsAtoms(s, 40).then(r => { setOpts(r.atoms || []); setOpen(true) }).catch(() => {}), 200)
  }
  return (
    <div className="relative min-w-0 flex-1">
      <input value={q} onChange={e => look(e.target.value)} onFocus={() => q && look(q)} onBlur={() => setTimeout(() => setOpen(false), 150)}
        placeholder={placeholder || 'მარკი / EDGE / P: / C:'} className="w-full bg-slate-900 border border-slate-700 rounded px-2 py-1 text-[12px] text-slate-100 font-mono" />
      {open && opts.length > 0 && (
        <div className="absolute z-20 mt-1 w-full max-h-64 overflow-auto bg-slate-900 border border-slate-700 rounded shadow-lg">
          {opts.map(o => (
            <button key={o.name} onMouseDown={() => { onChange(o.name); setQ(o.name); setOpen(false) }}
              className="w-full text-left px-2 py-1 text-[12px] hover:bg-slate-800 flex gap-2">
              <span className="font-mono text-slate-100 truncate">{o.name}</span>
              <span className="text-slate-500 shrink-0">{o.family}</span>
              <span className="ml-auto text-slate-500 shrink-0">{o.kind === 'dense' ? 'dense' : `${(o.rows || 0).toLocaleString()} ბ.`}{o.hist ? ' · 20წ' : ''}{o.two_era ? ' · ⚠ 2 ეპოქა' : ''}</span>
            </button>
          ))}
        </div>
      )}
    </div>
  )
}

function TermRow({ t, onChange, onRemove }) {
  const set = (k, v) => onChange({ ...t, [k]: v })
  if (t.seq) {
    return (
      <div className="flex flex-wrap items-center gap-2 rounded border border-slate-800 bg-slate-900/40 px-2 py-2">
        <span className="text-[11px] text-sky-300 shrink-0">თანმიმდევრობა</span>
        {t.seq.map((a, i) => (
          <div key={i} className="flex items-center gap-1 min-w-[180px] flex-1">
            {i > 0 && <span className="text-slate-500">→</span>}
            <AtomInput value={a} onChange={v => set('seq', t.seq.map((x, j) => j === i ? v : x))} />
          </div>
        ))}
        <button onClick={() => set('seq', [...t.seq, ''])} className="text-[11px] text-slate-400 hover:text-slate-200">+ ბარი</button>
        <label className="text-[11px] text-slate-400">ყოველი შემდეგი ≤ <input type="number" min="1" max="10" value={t.within || 1} onChange={e => set('within', +e.target.value)} className="w-12 bg-slate-900 border border-slate-700 rounded px-1" /> ბარში</label>
        <label className="text-[11px] text-slate-400"><input type="checkbox" checked={!!t.not} onChange={e => set('not', e.target.checked)} /> არა</label>
        <button onClick={onRemove} className="ml-auto text-[11px] text-red-300/80 hover:text-red-200">✖</button>
      </div>
    )
  }
  const dense = isDense(t.atom)
  return (
    <div className="flex flex-wrap items-center gap-2 rounded border border-slate-800 bg-slate-900/40 px-2 py-2">
      <AtomInput value={t.atom} onChange={v => onChange({ ...t, atom: v, in: isDense(v) ? [0] : undefined })} />
      {dense && (
        <div className="flex flex-wrap gap-1">
          {denseOpts(t.atom).map((lbl, i) => (
            <button key={i} onClick={() => set('in', (t.in || []).includes(i) ? t.in.filter(x => x !== i) : [...(t.in || []), i])}
              className={`px-1.5 py-0.5 rounded text-[11px] border ${(t.in || []).includes(i) ? 'border-sky-500 bg-sky-900/60 text-sky-100' : 'border-slate-700 text-slate-400'}`}>{lbl}</button>
          ))}
        </div>
      )}
      <label className="text-[11px] text-slate-400">ლაგი <input type="number" min="0" max="20" value={t.lag || 0} onChange={e => set('lag', +e.target.value)} className="w-12 bg-slate-900 border border-slate-700 rounded px-1" /></label>
      {!dense && <label className="text-[11px] text-slate-400" title="ნებისმიერ ბარზე ლაგიდან ლაგ+ფანჯარამდე">ფანჯარა <input type="number" min="0" max="20" value={t.window || 0} onChange={e => set('window', +e.target.value)} className="w-12 bg-slate-900 border border-slate-700 rounded px-1" /></label>}
      <label className="text-[11px] text-slate-400"><input type="checkbox" checked={!!t.not} onChange={e => set('not', e.target.checked)} /> არა</label>
      <button onClick={onRemove} className="ml-auto text-[11px] text-red-300/80 hover:text-red-200">✖</button>
    </div>
  )
}

function Cell({ c }) {
  if (!c) return <span className="text-slate-600">—</span>
  return <span className={`font-mono ${tone(c.day_mean)}`} title={`n ${c.n} · დღე ${c.days} · CI [${fmt(c.lo)}, ${fmt(c.hi)}]`}>{fmt(c.day_mean)}<span className="text-slate-500 text-[10px]"> ({c.days})</span></span>
}

function Years({ k }) {
  const ys = Object.entries(k.years || {})
  if (!ys.length) return null
  const max = Math.max(1, ...ys.map(([, c]) => Math.abs(c.day_mean)))
  return (
    <div className="mt-2">
      <div className="text-[11px] text-slate-400 mb-1">წლების მიხედვით (დღის საშუალო; დადებითი წლები {k.years_pos}; იგივე ნიშანი მომდევნო წელს {k.same_sign_next_year ?? '—'})</div>
      <div className="flex items-end gap-[3px] h-24 border-b border-slate-700">
        {ys.map(([y, c]) => {
          const h = Math.round(Math.abs(c.day_mean) / max * 44)
          const sig = c.lo > 0 || c.hi < 0
          return (
            <div key={y} className="flex-1 min-w-[10px] flex flex-col items-center justify-end h-full relative" title={`${y}: ${fmt(c.day_mean)} [${fmt(c.lo)}, ${fmt(c.hi)}] · ${c.days} დღე`}>
              <div className="w-full flex flex-col justify-end" style={{ height: 48 }}>{c.day_mean > 0 && <div className={`w-full rounded-t ${sig ? 'bg-emerald-400' : 'bg-emerald-700'}`} style={{ height: h }} />}</div>
              <div className="w-full" style={{ height: 48 }}>{c.day_mean < 0 && <div className={`w-full rounded-b ${sig ? 'bg-red-400' : 'bg-red-800'}`} style={{ height: h }} />}</div>
            </div>
          )
        })}
      </div>
      <div className="flex gap-[3px] text-[9px] text-slate-500">{ys.map(([y]) => <div key={y} className="flex-1 min-w-[10px] text-center">{String(y).slice(2)}</div>)}</div>
    </div>
  )
}

function Report({ r }) {
  if (r.error) return <div className="text-red-300 text-[13px]">{r.error}</div>
  const ks = r.kinds || {}; const b = ks.book60 || {}; const h10 = ks.h10 || {}
  return (
    <div className="space-y-3">
      {(r.warnings || []).map((w, i) => <div key={i} className="text-[12px] px-2 py-1 rounded bg-amber-950/50 border border-amber-800 text-amber-200">⚠ {w}</div>)}
      <div className="text-[12px] text-slate-400">მოვლენა <b className="text-slate-200">{r.events.toLocaleString()}</b> · as of {r.as_of} · {r.secs} წმ · ledger <span className="font-mono">{r.trial_id}</span> · <span className="text-amber-300/80">{r.label}</span></div>
      <div className="overflow-x-auto rounded border border-slate-800">
        <table className="w-full text-[12px]">
          <thead className="text-slate-500 bg-slate-900"><tr>{['ვადა', 'n', 'დღე', 'ტიკერი', 'საშუალო', 'მედიანა', 'win %', 'დღის საშუალო', '95 % CI', 'block CI', 'placebo z'].map(h => <th key={h} className="px-2 py-1 text-left font-medium whitespace-nowrap">{h}</th>)}</tr></thead>
          <tbody>
            {Object.entries(ks).map(([k, s]) => (
              <tr key={k} className="border-t border-slate-800">
                <td className="px-2 py-1 text-slate-300">{KIND_LBL[k]}</td>
                <td className="px-2 py-1 font-mono">{s.n?.toLocaleString() ?? '—'}</td>
                <td className="px-2 py-1 font-mono">{s.days ?? '—'}</td>
                <td className="px-2 py-1 font-mono">{s.tickers ?? '—'}</td>
                <td className={`px-2 py-1 font-mono ${tone(s.mean)}`}>{fmt(s.mean)}</td>
                <td className={`px-2 py-1 font-mono ${tone(s.median)}`}>{fmt(s.median)}</td>
                <td className="px-2 py-1 font-mono">{s.win ?? '—'}</td>
                <td className={`px-2 py-1 font-mono font-semibold ${tone(s.day_mean)}`}>{fmt(s.day_mean)}</td>
                <td className="px-2 py-1 font-mono text-slate-400">{s.ci ? `[${fmt(s.ci[0])}, ${fmt(s.ci[1])}]` : '—'}</td>
                <td className="px-2 py-1 font-mono text-slate-400">{s.block_ci ? `[${fmt(s.block_ci[0])}, ${fmt(s.block_ci[1])}]` : '—'}</td>
                <td className={`px-2 py-1 font-mono ${Math.abs(s.placebo_z || 0) >= 2 ? 'text-amber-300' : 'text-slate-400'}`}>{s.placebo_z ?? '—'}</td>
              </tr>
            ))}
          </tbody>
        </table>
      </div>
      <div className="grid md:grid-cols-2 gap-3">
        {[['Book 60', b], ['10 დღე', h10]].map(([lbl, k]) => (
          <div key={lbl} className="rounded border border-slate-800 bg-slate-900/40 px-3 py-2 min-w-0">
            <div className="text-[12px] font-semibold text-slate-200">{lbl}</div>
            <Years k={k} />
            <div className="grid grid-cols-2 gap-x-4 gap-y-0.5 text-[12px] mt-2">
              {Object.entries(k.eras || {}).map(([e, c]) => <div key={e} className="flex justify-between"><span className="text-slate-400">{e}</span><Cell c={c} /></div>)}
              {Object.entries(k.spy || {}).map(([e, c]) => <div key={e} className="flex justify-between"><span className="text-slate-400">{e}</span><Cell c={c} /></div>)}
              {Object.entries(k.band || {}).map(([e, c]) => <div key={e} className="flex justify-between"><span className="text-slate-400">{e}</span><Cell c={c} /></div>)}
            </div>
          </div>
        ))}
      </div>
      {r.components && (
        <div className="overflow-x-auto rounded border border-slate-800">
          <div className="px-2 pt-2 text-[12px] font-semibold text-slate-200">კომპონენტები (Book 60, დღის საშუალო)</div>
          <table className="w-full text-[12px]">
            <thead className="text-slate-500"><tr>{['პირობა', 'მარტო', 'მის გარეშე (დანარჩენი)', 'lift შიგნით', 'lift ყველგან', 'interaction'].map(h => <th key={h} className="px-2 py-1 text-left font-medium">{h}</th>)}</tr></thead>
            <tbody>
              {Object.entries(r.components).map(([nm, c]) => (
                <tr key={nm} className="border-t border-slate-800">
                  <td className="px-2 py-1 font-mono text-slate-200">{nm}</td>
                  <td className={`px-2 py-1 font-mono ${tone(c.alone.day_mean)}`}>{fmt(c.alone.day_mean)} <span className="text-slate-500">({c.alone.days})</span></td>
                  <td className={`px-2 py-1 font-mono ${tone(c.without_it.day_mean)}`}>{fmt(c.without_it.day_mean)} <span className="text-slate-500">({c.without_it.days})</span></td>
                  <td className={`px-2 py-1 font-mono ${tone(c.lift_inside)}`}>{fmt(c.lift_inside)}</td>
                  <td className={`px-2 py-1 font-mono ${tone(c.lift_everywhere)}`}>{fmt(c.lift_everywhere)}</td>
                  <td className={`px-2 py-1 font-mono font-semibold ${tone(c.interaction)}`} title="რას ამატებს ეს პირობა სწორედ ამ კომბინაციაში, მისი საკუთარი ეფექტის გამოკლებით">{fmt(c.interaction)}</td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      )}
    </div>
  )
}

export default function AnalyticsConsole() {
  const [terms, setTerms] = useState([{ atom: '' }])
  const [from, setFrom] = useState('2004-01-01')
  const [to, setTo] = useState('2026-12-31')
  const [busy, setBusy] = useState(false)
  const [rep, setRep] = useState(null)
  const [ledger, setLedger] = useState([])
  const [status, setStatus] = useState(null)
  const load = () => { api.analyticsLedger(30).then(r => setLedger(r.trials || [])).catch(() => {}); api.analyticsStatus().then(setStatus).catch(() => {}) }
  useEffect(load, [])
  const clean = useMemo(() => terms.filter(t => (t.seq ? t.seq.filter(Boolean).length >= 2 : t.atom)).map(t => {
    const o = t.seq ? { seq: t.seq.filter(Boolean), within: t.within || 1 } : { atom: t.atom }
    if (!t.seq && isDense(t.atom)) o.in = t.in || []
    if (t.lag) o.lag = t.lag
    if (!t.seq && t.window) o.window = t.window
    if (t.not) o.not = true
    return o
  }), [terms])
  const run = () => {
    if (!clean.length) return
    setBusy(true); setRep(null)
    api.analyticsEval({ terms: clean, from, to }).then(r => { setRep(r); load() }).catch(e => setRep({ error: String(e) })).finally(() => setBusy(false))
  }
  const gates = status?.contract || {}
  return (
    <div className="p-4 text-slate-200 max-w-7xl">
      <div className="flex items-center gap-3 flex-wrap mb-1">
        <h2 className="text-base font-semibold text-slate-100">🔬 Analytics · 🧪 კონსოლი</h2>
        {['bars', 'marks', 'outcomes'].map(s => gates[s] && (
          <span key={s} className={`text-[11px] px-2 py-0.5 rounded-full ${gates[s].gate === 'PASS' ? 'bg-emerald-900/70 text-emerald-200' : 'bg-red-900/70 text-red-200'}`}
            title={`${gates[s].at}${gates[s].failed?.length ? ' · ' + gates[s].failed.join(', ') : ''}`}>{s} {gates[s].gate}</span>
        ))}
        {status?.atoms && <span className="text-[11px] text-slate-500">ატომები {status.atoms.sparse.toLocaleString()} + {status.atoms.dense} · {status.atoms.built?.slice(0, 16)}</span>}
      </div>
      <p className="text-[12px] text-slate-400 mb-3 max-w-4xl">ააწყვე ნებისმიერი კომბინაცია: Superchart-ის მარკები, Edge fire-ები, ფასის გზა (P:) და კონტექსტი (C:), ლაგით, ფანჯრით ან თანმიმდევრობით. შედეგი ერთ სტანდარტულ ფორმაში მოდის და ledger-ში იწერება. ეს აღწერაა, არა ვერდიქტი: ვერდიქტს გამეორების კარიბჭე და დალუქული ტესტი წყვეტს.</p>

      <div className="space-y-2">
        {terms.map((t, i) => <TermRow key={i} t={t} onChange={v => setTerms(terms.map((x, j) => j === i ? v : x))} onRemove={() => setTerms(terms.filter((_, j) => j !== i))} />)}
      </div>
      <div className="flex flex-wrap items-center gap-2 mt-2">
        <button onClick={() => setTerms([...terms, { atom: '' }])} className="text-[12px] px-2 py-1 rounded border border-slate-700 text-slate-300 hover:bg-slate-800">+ პირობა</button>
        <button onClick={() => setTerms([...terms, { seq: ['', ''], within: 1 }])} className="text-[12px] px-2 py-1 rounded border border-slate-700 text-slate-300 hover:bg-slate-800">+ თანმიმდევრობა</button>
        <label className="text-[12px] text-slate-400 ml-2">დან <input type="date" value={from} onChange={e => setFrom(e.target.value)} className="bg-slate-900 border border-slate-700 rounded px-1" /></label>
        <label className="text-[12px] text-slate-400">მდე <input type="date" value={to} onChange={e => setTo(e.target.value)} className="bg-slate-900 border border-slate-700 rounded px-1" /></label>
        <button onClick={run} disabled={busy || !clean.length} className="ml-auto px-3 py-1 rounded bg-sky-700 hover:bg-sky-600 disabled:opacity-50 text-[13px] text-white">{busy ? 'ითვლება…' : 'შეფასება'}</button>
      </div>

      <div className="mt-4">{rep && <Report r={rep} />}</div>

      <details className="mt-6">
        <summary className="cursor-pointer text-[12px] text-slate-400">📒 trial ledger — ბოლო შემოწმებები ({ledger.length})</summary>
        <div className="mt-2 space-y-1">
          {ledger.map((l, i) => (
            <button key={l.id + i} onClick={() => setTerms(l.terms.map(t => ({ ...t })))} className="w-full text-left text-[12px] flex gap-2 hover:bg-slate-800/50 px-1 rounded">
              <span className="text-slate-500 shrink-0">{l.at?.slice(5, 16)}</span>
              <span className="font-mono text-slate-300 truncate">{l.terms.map(t => (t.seq ? t.seq.join('→') : t.atom) + (t.lag ? `@-${t.lag}` : '') + (t.in ? `∈${JSON.stringify(t.in)}` : '') + (t.not ? '¬' : '')).join(' ∧ ')}</span>
              <span className={`ml-auto font-mono shrink-0 ${tone(l.day_mean)}`}>{fmt(l.day_mean)}</span>
              <span className="text-slate-500 shrink-0">({l.days ?? '—'} დ.)</span>
            </button>
          ))}
        </div>
      </details>
    </div>
  )
}
