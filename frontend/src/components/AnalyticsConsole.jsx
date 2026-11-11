import { Fragment, useEffect, useMemo, useRef, useState } from 'react'
import AnalyticsCanvas from './AnalyticsCanvas'
import MotionLab from './MotionLab'
import StudiesPanel from './StudiesPanel'
import { TabGuide, AnalyticsMap, TAB_HELP } from './AnalyticsGuide'
import { T } from './analyticsGlossary'
import { api } from '../api'
import { getMineJob, setMineJob } from '../lib/mineJob'
import { useAtomLabels } from '../lib/atomLabel'
import './analyticsDS.css'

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
            {[...Object.entries(ks), ...Object.entries(r.idio || {}).map(([k, s]) => [k + '_idio', s])].map(([k, s]) => (
              <tr key={k} className="border-t border-slate-800">
                <td className="px-2 py-1 text-slate-300" title={k.endsWith('_idio') ? 'იგივე მოვლენები, დღის ფაქტორების (RS, momentum, reversal, ვარდნა, ზომა, სექტორი) გამოკლებით' : ''}>{k.endsWith('_idio') ? `${KIND_LBL[k.replace('_idio', '')]} · ფაქტორის გარეშე` : KIND_LBL[k]}</td>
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

// ─────────────────────────── ⚡ quick signal check (analytics/quick_check.py) ───────────────────────────
// two modes: 🧩 Superchart signals (lake atoms grouped by their Superchart row, the same chips) and ⌨ SQL on the app's bars table.
function QuickCheck() {
  const [mode, setMode] = useState(() => { try { return localStorage.getItem('sachoki_quick_mode') || 'signals' } catch (_) { return 'signals' } })
  const set = m => { setMode(m); try { localStorage.setItem('sachoki_quick_mode', m) } catch (_) {} }
  return <div>
    <div className="flex gap-1 mb-3 text-[13px]">
      {[['signals', '🧩 Superchart-ის სიგნალები'], ['sql', '⌨ SQL (app-ის სვეტები)']].map(([k, l]) => <button key={k} onClick={() => set(k)}
        className={`px-3 py-1 rounded border ${mode === k ? 'border-sky-500 bg-sky-900/40 text-sky-100' : 'border-slate-700 text-slate-400 hover:bg-slate-800'}`}>{l}</button>)}
    </div>
    {mode === 'signals' ? <QuickSignals /> : <QuickSQL />}
  </div>
}

const QS_ROW_ORDER = ['EDGE', 'EDGE (20 წ.)', 'T/Z', 'TZ', 'L', 'L-line', 'COMBO', 'ULTRA', 'VOL', 'GAP', 'BW', 'suffix', 'RSI2', 'Wyckoff', '⚛️', 'CTX', 'GOG', 'FLY', 'PARA']
const QS_HZ = [['h5', '5 დღე'], ['h10', '10 დღე'], ['h20', '20 დღე'], ['book60', 'Book60']]
function QuickSignals() {
  const atomLabel = useAtomLabels()
  const [cat, setCat] = useState(null); const [q, setQ] = useState(''); const [openRows, setOpenRows] = useState({})
  const [terms, setTerms] = useState(() => { try { return JSON.parse(localStorage.getItem('sachoki_quick_terms') || '[]') } catch (_) { return [] } })
  const [hz, setHz] = useState(['h5', 'h10', 'h20']); const [lo, setLo] = useState('2004-01-01'); const [hi, setHi] = useState('')
  const [job, setJob] = useState(null); const [res, setRes] = useState(null); const [yearsOf, setYearsOf] = useState(null)
  useEffect(() => { api.analyticsQuickCatalogue().then(setCat).catch(() => setCat({ atoms: [], dense: [] })) }, [])
  useEffect(() => { try { localStorage.setItem('sachoki_quick_terms', JSON.stringify(terms)) } catch (_) {} }, [terms])
  const groups = useMemo(() => {
    if (!cat) return []
    const g = {}
    for (const a of cat.atoms) {
      const L = atomLabel(a.name); const row = L.row || a.family || '—'
      if (q && !(`${L.label} ${L.full} ${a.name} ${row}`.toLowerCase().includes(q.toLowerCase()))) continue
      ;(g[row] = g[row] || []).push({ ...a, L })
    }
    const rank = r => { const i = QS_ROW_ORDER.indexOf(r); return i < 0 ? 100 : i }
    return Object.entries(g).sort((a, b) => rank(a[0]) - rank(b[0]) || a[0].localeCompare(b[0]))
  }, [cat, q, atomLabel])
  const add = t => setTerms(ts => ts.some(x => x.atom === t.atom && JSON.stringify(x.in) === JSON.stringify(t.in)) ? ts : [...ts, t])
  const upd = (i, patch) => setTerms(ts => ts.map((t, j) => j === i ? { ...t, ...patch } : t))
  const del = i => setTerms(ts => ts.filter((_, j) => j !== i))
  const toggleDense = (name, v) => setTerms(ts => {
    const i = ts.findIndex(t => t.atom === name)
    if (i < 0) return [...ts, { atom: name, in: [v] }]
    const vals = ts[i].in.includes(v) ? ts[i].in.filter(x => x !== v) : [...ts[i].in, v].sort()
    return vals.length ? ts.map((t, j) => j === i ? { ...t, in: vals } : t) : ts.filter((_, j) => j !== i)
  })
  const run = () => {
    setRes(null); setYearsOf(null)
    api.analyticsQuickTermsStart(terms, hz, lo, hi || '2099-12-31').then(v => {
      if (!v.job) { setRes({ error: v.error }); return }
      const tick = async () => { try { const j = await api.analyticsJob(v.job, 5); setJob(j); if (j.state !== 'running') { setRes(j.result || { error: j.state }); return } } catch (_) {} setTimeout(tick, 700) }
      tick()
    }).catch(e => setRes({ error: String(e) }))
  }
  const busy = job?.state === 'running'
  const denseLabel = n => cat?.dense?.find(d => d.name === n)
  const termText = t => {
    if (t.in) { const d = denseLabel(t.atom); return `${d?.label || t.atom}: ${t.in.map(v => d?.values?.[v] ?? v).join(' / ')}` }
    const L = atomLabel(t.atom); return `${L.row ? L.row + ' · ' : ''}${L.label}`
  }
  const verdict = x => x.rand_p <= 5 && x.vs_day_mean > 0 ? ['✓', 'text-emerald-300', 'შემთხვევითი ასე კარგს იშვიათად აკეთებს'] : x.rand_p >= 95 && x.vs_day_mean < 0 ? ['▼', 'text-red-300', 'შემთხვევითზე სისტემურად უარესია'] : ['≈', 'text-slate-400', 'შემთხვევითისგან არ განსხვავდება']
  const H = res?.horizons || []
  return (
    <div className="text-[13px] max-w-6xl">
      <p className="text-slate-400 max-w-4xl">აირჩიე სიგნალები ისევე, როგორც Superchart-ზე ხედავ (ოჯახები = Superchart-ის ხაზები). რამდენიმე სიგნალი = ერთ ბარზე ყველა ერთად (AND). ყოველ სიგნალს შეგიძლია მისცე „არა“ ან „ბოლო N ბარში“. ყიდვა მომდევნო დღის გახსნაზე, გაყიდვა h ბარის შემდეგ დახურვაზე — ნედლი %. აქციები: ≥ $8 და ≥ $3M დღეში, 2004 → დღემდე.</p>
      <div className="mt-2 rounded border border-sky-900/60 bg-slate-900/40 p-2 min-h-[44px]">
        {!terms.length ? <span className="text-slate-500">ჯერ არაფერია არჩეული — დააჭირე სიგნალს ქვემოთ.</span> :
          <div className="flex flex-wrap gap-2">{terms.map((t, i) => <span key={i} className={`inline-flex items-center gap-1 px-2 py-0.5 rounded border ${t.not ? 'border-red-800 bg-red-950/30' : 'border-sky-700 bg-sky-950/40'}`}>
            {i > 0 && <span className="text-slate-500 text-[11px] mr-1">AND</span>}
            <span className={t.in ? 'text-amber-200' : atomLabel(t.atom).cls} title={t.atom}>{t.not ? 'არა ' : ''}{termText(t)}</span>
            {!t.in && <button onClick={() => upd(i, { not: !t.not })} className={`text-[10px] px-1 rounded border ${t.not ? 'border-red-600 text-red-200' : 'border-slate-600 text-slate-400'}`} title="ეს სიგნალი ამ ბარზე არ უნდა იყოს">არა</button>}
            {!t.in && <label className="text-[10px] text-slate-400" title="სიგნალი ამ ბარზე ან ბოლო N ბარში (1 = მხოლოდ ამ ბარზე)">ბოლო <input type="number" min={1} max={60} value={(t.window ?? 0) + 1} onChange={e => { const n = Math.max(1, Math.min(60, +e.target.value || 1)); upd(i, { window: n > 1 ? n - 1 : undefined }) }} className="w-10 bg-slate-900 border border-slate-700 rounded px-0.5" /> ბ.</label>}
            <button onClick={() => del(i)} className="text-slate-500 hover:text-red-300">✕</button></span>)}
            <button onClick={() => setTerms([])} className="text-[11px] text-slate-500 hover:text-slate-300 ml-auto">✖ გასუფთავება</button></div>}
      </div>
      <div className="flex flex-wrap items-center gap-3 mt-2 text-[12px]">
        <span className="text-slate-400">ჰორიზონტი:</span>{QS_HZ.map(([k, l]) => <label key={k} className="text-slate-300"><input type="checkbox" checked={hz.includes(k)} onChange={e => setHz(h => e.target.checked ? [...h, k] : h.filter(x => x !== k))} /> {l}</label>)}
        <label className="text-slate-400">დან <input type="date" value={lo} onChange={e => setLo(e.target.value)} className="bg-slate-900 border border-slate-700 rounded px-1" /></label>
        <label className="text-slate-400">მდე <input type="date" value={hi} onChange={e => setHi(e.target.value)} className="bg-slate-900 border border-slate-700 rounded px-1" /></label>
        <button onClick={run} disabled={busy || !terms.length || !hz.length} className="px-3 py-1 rounded bg-sky-700 hover:bg-sky-600 disabled:opacity-50 text-white">{busy ? `⚡ ითვლის… ${job.pct}%` : '⚡ შემოწმება'}</button>
        <span className="text-[11px] text-slate-500">პირველი გაშვება ≈ 20-40 წმ (მონაცემი იტვირთება), შემდეგ უფრო სწრაფი</span>
      </div>

      {res?.error && <div className="text-amber-300 mt-3">{res.error}</div>}
      {res && !res.error && <div className="mt-3 rounded border border-slate-800 p-2">
        <div className="text-slate-300"><b>{res.n.toLocaleString()}</b> სიგნალის ბარი · {res.tickers.toLocaleString()} ტიკერი · {res.first} → {res.last} <span className="text-slate-500">({res.secs} წმ)</span></div>
        <table className="mt-2 text-[13px]"><thead className="text-slate-500 text-[12px]"><tr>
          <th className="text-left pr-3 font-medium">ჰორიზონტი</th><th className="px-2 font-medium">ზრდა</th><th className="px-2 font-medium">საშუალო</th><th className="px-2 font-medium">მედიანა</th>
          <th className="px-2 font-medium" title="10 % ყველაზე ცუდი … 10 % ყველაზე კარგი">10-90 %</th><th className="px-2 font-medium" title="იმავე დღეებში ყველა აქცია (≥ $8, ≥ $3M)">იგივე დღეები</th>
          <th className="px-2 font-medium" title="სიგნალი მინუს იმავე დღის საშუალო (დღეების საშუალო) · t ≥ 2 ≈ შემთხვევით არ აიხსნება">სხვაობა (t)</th>
          <th className="px-2 font-medium" title="იმდენივე შემთხვევითი ბარი იმავე დღეებიდან: რამდენ %-ში აკეთებს იგივეს ან უკეთესს">შემთხვევითი</th><th className="px-2 font-medium">წლები +</th><th className="px-2 font-medium" title="Protocol v3: სხვაობა ≥ +0.19 და t ≥ 2, ≥ 200 დღე">v3</th><th /></tr></thead>
          <tbody>{H.map(x => { const v = x.up != null ? verdict(x) : null; return <Fragment key={x.h}><tr className="border-t border-slate-800">
            <td className="pr-3 py-1 text-slate-300">{QS_HZ.find(z => z[0] === x.h)?.[1] || x.h}</td>
            {x.up == null ? <td colSpan={10} className="text-slate-500 px-2">ცოტა მონაცემი ({x.n})</td> : <>
            <td className="px-2 text-center font-mono">{x.up}%</td><td className={`px-2 text-center font-mono ${tone(x.mean)}`}>{fmt(x.mean)}%</td><td className={`px-2 text-center font-mono ${tone(x.median)}`}>{fmt(x.median)}%</td>
            <td className="px-2 text-center font-mono text-slate-400">{fmt(x.p10, 1)} … {fmt(x.p90, 1)}</td><td className="px-2 text-center font-mono text-slate-400">{x.day_up}% · {fmt(x.day_mean)}%</td>
            <td className={`px-2 text-center font-mono ${tone(x.vs_day_mean)}`}>{fmt(x.vs_day_mean)} <span className="text-slate-500">({x.t})</span></td>
            <td className="px-2 text-center font-mono text-slate-300" title={`შემთხვევითის საშუალო ${fmt(x.rand_mean)}% (95 %: ${fmt(x.rand_lo)} … ${fmt(x.rand_hi)})`}>{x.rand_p}%</td>
            <td className="px-2 text-center"><button onClick={() => setYearsOf(yearsOf === x.h ? null : x.h)} className="underline decoration-dotted text-slate-300">{x.years_pos}</button></td>
            <td className={`px-2 text-center text-[12px] ${x.v3 === 'SUPPORTED' ? 'text-emerald-300' : x.v3 === 'WEAK' ? 'text-sky-300' : 'text-slate-500'}`}>{x.v3}</td>
            <td className={`px-2 ${v[1]}`} title={v[2]}>{v[0]}</td></>}</tr>
            {x.eras?.length > 0 && <tr><td /><td colSpan={10} className="pb-1 text-[11px] text-slate-400">ეპოქები: {x.eras.map(e => <span key={e.era} className={`mr-3 ${e.state === 'works' ? 'text-emerald-300' : e.state === 'against' ? 'text-red-300' : 'text-slate-500'}`} title={`${e.n} ბარი · ზრდა ${e.up}% · საშუალო ${fmt(e.mean)}%`}>{e.era} {fmt(e.vs_day)}{e.state === 'works' ? ' ✓' : e.state === 'against' ? ' ✗' : ''}</span>)}</td></tr>}
          </Fragment> })}</tbody></table>
        {yearsOf != null && (() => { const x = H.find(z => z.h === yearsOf); return x?.years ? <table className="mt-2 text-[12px]"><thead className="text-slate-500"><tr><th className="text-left pr-3 font-medium">წელი</th><th className="px-2 font-medium">n</th><th className="px-2 font-medium">ზრდა</th><th className="px-2 font-medium">საშუალო</th><th className="px-2 font-medium">მედიანა</th><th className="px-2 font-medium">სხვაობა</th></tr></thead>
          <tbody>{x.years.map(y => <tr key={y.year} className="border-t border-slate-800"><td className="pr-3">{y.year}</td><td className="px-2 text-center text-slate-400">{y.n}</td><td className="px-2 text-center font-mono">{y.up}%</td><td className={`px-2 text-center font-mono ${tone(y.mean)}`}>{fmt(y.mean)}%</td><td className={`px-2 text-center font-mono ${tone(y.median)}`}>{fmt(y.median)}%</td><td className={`px-2 text-center font-mono ${tone(y.vs_day)}`}>{fmt(y.vs_day)}</td></tr>)}</tbody></table> : null })()}
        <div className="text-[12px] text-slate-400 mt-2">ბოლო სიგნალები ({QS_HZ.find(z => z[0] === res.examples_h)?.[1]}): {(res.examples || []).map((e, i) => <span key={i} className="mr-3 font-mono"><span className="text-slate-200">{e.ticker}</span> {e.date.slice(2)} <span className={tone(e.ret)}>{e.ret == null ? '…' : fmt(e.ret) + '%'}</span></span>)}</div>
      </div>}

      <div className="mt-4 flex items-center gap-2">
        <input value={q} onChange={e => setQ(e.target.value)} placeholder="სიგნალის ძებნა (T1, L46, Washout, VB …)" className="w-80 bg-slate-900 border border-slate-700 rounded px-2 py-1 text-[12px]" />
        <button onClick={() => setOpenRows(Object.fromEntries(groups.map(([r]) => [r, true])))} className="text-[11px] text-slate-400 hover:text-slate-200">▾ ყველა გახსნა</button>
        <button onClick={() => setOpenRows({})} className="text-[11px] text-slate-400 hover:text-slate-200">▸ ყველა დახურვა</button>
        <span className="text-[11px] text-slate-500">{cat ? `${cat.atoms.length.toLocaleString()} სიგნალი · ${groups.length} ოჯახი` : 'იტვირთება…'}</span>
      </div>
      <div className="mt-2 rounded border border-slate-800">
        <div className="px-2 py-1.5 border-b border-slate-800"><span className="text-[12px] text-amber-200 font-semibold mr-2">კონტექსტი</span>
          {(cat?.dense || []).map(d => { const t = terms.find(x => x.atom === d.name); return <span key={d.name} className="inline-block mr-3 mb-1 text-[11px]"><span className="text-slate-400 mr-1">{d.label}:</span>
            {d.values.map((v, i) => <button key={i} onClick={() => toggleDense(d.name, i)} className={`mr-0.5 px-1 rounded border ${t?.in?.includes(i) ? 'border-amber-500 bg-amber-900/40 text-amber-100' : 'border-slate-700 text-slate-400 hover:bg-slate-800'}`}>{v}</button>)}</span> })}
          <div className="text-[10px] text-slate-500">q1 … q5 = ყველაზე დაბალი … ყველაზე მაღალი 20 % (მაგ. RSI q1 = გადაყიდული, ret 20 დ. q1 = ყველაზე დიდი ვარდნა).</div></div>
        {groups.map(([row, xs]) => { const op = q ? true : !!openRows[row]; return <div key={row} className="border-t border-slate-800 first:border-t-0">
          <button onClick={() => setOpenRows(o => ({ ...o, [row]: !o[row] }))} className="w-full text-left px-2 py-1 text-[12px] text-slate-200 hover:bg-slate-800/50"><span className="font-semibold">{op ? '▾' : '▸'} {row}</span> <span className="text-slate-500">({xs.length})</span></button>
          {op && <div className="px-2 pb-2 flex flex-wrap gap-1">{xs.sort((a, b) => b.rows - a.rows).map(a => { const on = terms.some(t => t.atom === a.name)
            return <button key={a.name} onClick={() => add({ atom: a.name })} title={`${a.L.full}\n${a.name} · ${a.rows.toLocaleString()} ბარი${a.first ? ` · ${a.first}-დან` : ''}`}
              className={`font-mono text-[11px] px-1.5 py-0.5 rounded border ${on ? 'border-sky-500 bg-sky-900/50' : 'border-slate-700 hover:bg-slate-800'} ${a.L.cls}`}>{a.L.label}{a.first && a.first >= '2021' ? <span className="text-amber-400/70 text-[9px]"> 21+</span> : null}</button> })}</div>}
        </div> })}
      </div>
    </div>
  )
}


// a WHERE condition on the 1D bars table → RAW returns (next open → close after h bars), vs same-day bars and random picks, by year.
const QC_HIST = 'sachoki_quick_hist'
const QC_EX = [["t_sig = 'T1' AND rsi_14 < 35", 'T1 + RSI < 35'], ["context_tokens LIKE '%LDP%' AND context_tokens LIKE '%BCT%'", 'CTX: LDP + BCT'],
  ["vol_bucket = 'VB' AND close > open", 'VB მწვანე ბარი'], ["l_sig = 'L46' AND z_sig IS NULL AND rsi_14 < 40", 'L46, Z-ს გარეშე, RSI < 40'], ["sig_p89 = 1", 'P89']]
function QuickSQL() {
  const [where, setWhere] = useState(() => { try { return localStorage.getItem('sachoki_quick_where') || QC_EX[0][0] } catch (_) { return QC_EX[0][0] } })
  const [h, setH] = useState('5,10,20'); const [lo, setLo] = useState('2018-01-01'); const [hi, setHi] = useState(''); const [liq, setLiq] = useState(true)
  const [job, setJob] = useState(null); const [res, setRes] = useState(null); const [cols, setCols] = useState(null); const [q, setQ] = useState(''); const [yearsOf, setYearsOf] = useState(null)
  const [hist, setHist] = useState(() => { try { return JSON.parse(localStorage.getItem(QC_HIST) || '[]') } catch (_) { return [] } })
  const ta = useRef(null)
  useEffect(() => { api.analyticsQuickColumns().then(v => setCols(v.columns || [])).catch(() => setCols([])) }, [])
  const run = () => {
    setRes(null); setYearsOf(null)
    try { localStorage.setItem('sachoki_quick_where', where); const nh = [where, ...hist.filter(x => x !== where)].slice(0, 12); setHist(nh); localStorage.setItem(QC_HIST, JSON.stringify(nh)) } catch (_) {}
    api.analyticsQuickStart(where, h, lo, hi || '2099-12-31', liq).then(v => {
      if (!v.job) { setRes({ error: v.error }); return }
      const tick = async () => {
        try { const j = await api.analyticsJob(v.job, 5); setJob(j); if (j.state !== 'running') { setRes(j.result || { error: j.state }); return } } catch (_) {}
        setTimeout(tick, 700)
      }
      tick()
    }).catch(e => setRes({ error: String(e) }))
  }
  const insert = t => { const el = ta.current; if (!el) { setWhere(w => w + t); return } const a = el.selectionStart, b = el.selectionEnd; const nw = where.slice(0, a) + t + where.slice(b); setWhere(nw); setTimeout(() => { el.focus(); el.selectionStart = el.selectionEnd = a + t.length }, 0) }
  const busy = job?.state === 'running'
  const shown = (cols || []).filter(c => !q || c.name.toLowerCase().includes(q.toLowerCase())).slice(0, 80)
  const H = res?.horizons || []
  const verdict = x => x.rand_p <= 5 && x.vs_day_mean > 0 ? ['✓', 'text-emerald-300', 'შემთხვევითი ასე კარგს იშვიათად აკეთებს'] : x.rand_p >= 95 && x.vs_day_mean < 0 ? ['▼', 'text-red-300', 'შემთხვევითზე სისტემურად უარესია'] : ['≈', 'text-slate-400', 'შემთხვევითისგან არ განსხვავდება']
  return (
    <div className="text-[13px] max-w-6xl">
      <p className="text-slate-400 max-w-4xl">დაწერე პირობა app-ის 1D ბარებზე (ისევე, როგორც SQL-ში WHERE). თითოეულ ბარზე, სადაც პირობა სრულდება: ყიდვა <b>მომდევნო დღის გახსნაზე</b>, გაყიდვა <b>h ბარის შემდეგ დახურვაზე</b>. ნედლი %, სტოპის და ბაზართან კორექციის გარეშე. შედარება: იმავე დღეების ყველა აქცია და შემთხვევითი შერჩევა.</p>
      <div className="mt-3 flex gap-3 flex-wrap items-start">
        <div className="flex-1 min-w-[420px]">
          <textarea ref={ta} value={where} onChange={e => setWhere(e.target.value)} rows={3} spellCheck={false}
            onKeyDown={e => { if ((e.metaKey || e.ctrlKey) && e.key === 'Enter') run() }}
            className="w-full font-mono text-[13px] bg-slate-900 border border-slate-700 rounded p-2 text-slate-100" placeholder="t_sig = 'T1' AND rsi_14 < 35" />
          <div className="flex flex-wrap items-center gap-2 mt-1 text-[12px]">
            <label className="text-slate-400">ჰორიზონტი <input value={h} onChange={e => setH(e.target.value)} className="w-24 bg-slate-900 border border-slate-700 rounded px-1 font-mono" /> ბარი</label>
            <label className="text-slate-400">დან <input type="date" value={lo} onChange={e => setLo(e.target.value)} className="bg-slate-900 border border-slate-700 rounded px-1" /></label>
            <label className="text-slate-400">მდე <input type="date" value={hi} onChange={e => setHi(e.target.value)} className="bg-slate-900 border border-slate-700 rounded px-1" /></label>
            <label className="text-slate-400" title="ფასი ≥ $5 და დღეში ≥ $3M ბრუნვა — პენი / არალიკვიდური აქციების გარეშე"><input type="checkbox" checked={liq} onChange={e => setLiq(e.target.checked)} /> მხოლოდ ლიკვიდური</label>
            <button onClick={run} disabled={busy || !where.trim()} className="px-3 py-1 rounded bg-sky-700 hover:bg-sky-600 disabled:opacity-50 text-white">{busy ? `⚡ ითვლის… ${job.pct}%` : '⚡ შემოწმება'}</button>
            <span className="text-[11px] text-slate-500">Cmd+Enter</span>
          </div>
          <div className="mt-2 text-[12px]"><span className="text-slate-500 mr-1">მაგალითები:</span>{QC_EX.map(([w, l]) => <button key={w} onClick={() => setWhere(w)} className="mr-1 mb-1 px-1.5 py-0.5 rounded border border-slate-700 text-slate-300 hover:bg-slate-800" title={w}>{l}</button>)}</div>
          {hist.length > 0 && <div className="mt-1 text-[12px]"><span className="text-slate-500 mr-1">ბოლო:</span>{hist.slice(0, 6).map(w => <button key={w} onClick={() => setWhere(w)} className="mr-1 mb-1 px-1.5 py-0.5 rounded border border-slate-800 text-slate-400 hover:bg-slate-800 font-mono text-[11px] max-w-[260px] truncate inline-block align-bottom" title={w}>{w}</button>)}</div>}
        </div>
        <div className="w-[300px]">
          <input value={q} onChange={e => setQ(e.target.value)} placeholder="სვეტის ძებნა (rsi, sig_, t_sig …)" className="w-full bg-slate-900 border border-slate-700 rounded px-2 py-0.5 text-[12px]" />
          <div className="mt-1 max-h-[150px] overflow-auto text-[11px] font-mono leading-5">{cols === null ? <span className="text-slate-500">…</span> : shown.map(c => <button key={c.name} onClick={() => insert(c.name)} className="mr-1 px-1 rounded text-slate-300 hover:bg-slate-800" title={`${c.type} — დააჭირე პირობაში ჩასასმელად`}>{c.name}</button>)}</div>
          <div className="text-[10px] text-slate-500 mt-1">მომავლის სვეტები (fwd_*, mfe_*, hit_*, pivot…) აკრძალულია — ისინი ნებისმიერ სიგნალს იდეალურს აჩვენებდა.</div>
        </div>
      </div>
      {res?.error && <div className="text-amber-300 mt-3">{res.error}</div>}
      {res && !res.error && <div className="mt-3">
        <div className="text-slate-300"><b>{res.n.toLocaleString()}</b> სიგნალის ბარი · {res.tickers.toLocaleString()} ტიკერი · {res.first} → {res.last}{res.liquid ? ' · მხოლოდ ლიკვიდური' : ''} <span className="text-slate-500">({res.n_bars.toLocaleString()} ბარი სულ · {res.secs} წმ)</span></div>
        <table className="mt-2 text-[13px]"><thead className="text-slate-500 text-[12px]"><tr>
          <th className="text-left pr-3 font-medium">ბარში</th><th className="px-2 font-medium">ზრდა</th><th className="px-2 font-medium">საშუალო</th><th className="px-2 font-medium">მედიანა</th>
          <th className="px-2 font-medium" title="10 % ყველაზე ცუდი … 10 % ყველაზე კარგი">10-90 %</th>
          <th className="px-2 font-medium" title="იმავე დღეებში ყველა აქცია">იგივე დღეები</th><th className="px-2 font-medium" title="სიგნალი მინუს იმავე დღის საშუალო">სხვაობა</th>
          <th className="px-2 font-medium" title="იმდენივე შემთხვევითი ბარი იმავე დღეებიდან, 200-ჯერ: რამდენ %-ში აკეთებს იგივეს ან უკეთესს">შემთხვევითი</th><th className="px-2 font-medium">წლები +</th><th /></tr></thead>
          <tbody>{H.map(x => { const v = x.up != null ? verdict(x) : null; return <tr key={x.h} className="border-t border-slate-800">
            <td className="pr-3 py-1 text-slate-300">{x.h}</td>
            {x.up == null ? <td colSpan={9} className="text-slate-500 px-2">ცოტა მონაცემი ({x.n})</td> : <>
            <td className="px-2 text-center font-mono">{x.up}%</td><td className={`px-2 text-center font-mono ${tone(x.mean)}`}>{fmt(x.mean)}%</td><td className={`px-2 text-center font-mono ${tone(x.median)}`}>{fmt(x.median)}%</td>
            <td className="px-2 text-center font-mono text-slate-400">{fmt(x.p10, 1)} … {fmt(x.p90, 1)}</td>
            <td className="px-2 text-center font-mono text-slate-400">{x.day_up}% · {fmt(x.day_mean)}%</td><td className={`px-2 text-center font-mono ${tone(x.vs_day_mean)}`}>{fmt(x.vs_day_mean)}</td>
            <td className="px-2 text-center font-mono text-slate-300" title={`შემთხვევითის საშუალო ${fmt(x.rand_mean)}% (95 %: ${fmt(x.rand_lo)} … ${fmt(x.rand_hi)})`}>{x.rand_p}%</td>
            <td className="px-2 text-center text-slate-300"><button onClick={() => setYearsOf(yearsOf === x.h ? null : x.h)} className="underline decoration-dotted">{x.years_pos}</button></td>
            <td className={`px-2 ${v[1]}`} title={v[2]}>{v[0]} {v[2]}</td></>}</tr> })}</tbody></table>
        {yearsOf != null && (() => { const x = H.find(z => z.h === yearsOf); return x?.years ? <table className="mt-2 text-[12px]"><thead className="text-slate-500"><tr><th className="text-left pr-3 font-medium">წელი ({yearsOf} ბარი)</th><th className="px-2 font-medium">n</th><th className="px-2 font-medium">ზრდა</th><th className="px-2 font-medium">საშუალო</th><th className="px-2 font-medium">მედიანა</th></tr></thead>
          <tbody>{x.years.map(y => <tr key={y.year} className="border-t border-slate-800"><td className="pr-3">{y.year}</td><td className="px-2 text-center text-slate-400">{y.n}</td><td className="px-2 text-center font-mono">{y.up}%</td><td className={`px-2 text-center font-mono ${tone(y.mean)}`}>{fmt(y.mean)}%</td><td className={`px-2 text-center font-mono ${tone(y.median)}`}>{fmt(y.median)}%</td></tr>)}</tbody></table> : null })()}
        <div className="text-[12px] text-slate-400 mt-3">ბოლო სიგნალები ({res.examples_h} ბარის შედეგი):</div>
        <table className="text-[12px] mt-1"><tbody>{(res.examples || []).map((e, i) => <tr key={i} className="border-t border-slate-800">
          <td className="pr-3 font-mono text-slate-200">{e.ticker}</td><td className="pr-3 text-slate-400">{e.date}</td><td className="pr-3 text-slate-400">ყიდვა ${e.entry}</td>
          <td className="pr-3 text-slate-400">{e.exit == null ? '— (ჯერ არ გასულა)' : `$${e.exit}`}</td><td className={`font-mono ${tone(e.ret)}`}>{e.ret == null ? '' : fmt(e.ret) + '%'}</td></tr>)}</tbody></table>
        <div className="text-[11px] text-slate-500 mt-2 max-w-4xl">როგორ წავიკითხო: „სხვაობა“ ≈ 0 და „შემთხვევითი“ 20-80 % = სიგნალი ბაზარს არ სჯობს. „შემთხვევითი“ ≤ 5 % და დადებითი სხვაობა = შემთხვევითი ასეთ შედეგს იშვიათად იძლევა. „წლები +“ აჩვენებს, ყოველ წელს მუშაობს თუ ერთ წელზე დგას. მონაცემი: app-ის 1D DB (სიგნალების უმეტესობა 2021-07-დან).</div>
      </div>}
    </div>
  )
}

// ─────────────────────────── ⛏⭐ situation miner (analytics/sit_miner.py) ───────────────────────────
// the picked saved situations combined: same bar · A → B within W bars (by lag band) · A, B → C; ranked on SELECTION, shown on CHECK.
const SITJOB = 'sachoki_sitmine_job'
const getSitJob = () => { try { return localStorage.getItem(SITJOB) } catch (_) { return null } }
const setSitJob = id => { try { id ? localStorage.setItem(SITJOB, id) : localStorage.removeItem(SITJOB) } catch (_) {} }
function SitMiner({ sits }) {
  const [sel, setSel] = useState(() => new Set(sits.map(f => f.id))); const [w, setW] = useState(120); const [mode, setMode] = useState('20y'); const [hz, setHz] = useState('book60')
  const [job, setJob] = useState(null); const [res, setRes] = useState(null); const [showWorst, setShowWorst] = useState(false); const [open, setOpen] = useState(true)
  useEffect(() => {
    let alive = true, t = null
    const tick = async () => {
      const id = getSitJob(); if (!id) return
      try {
        const v = await api.analyticsJob(id, 40); if (!alive) return
        if (v.state === 'gone') { setSitJob(null); setJob(null); return }
        setJob(v); if (v.state !== 'running') { setRes(v.result || { error: v.state === 'cancelled' ? 'შეჩერდა' : 'შეცდომა' }); return }
      } catch (_) {}
      if (alive) t = setTimeout(tick, 1500)
    }
    tick(); const h = () => { clearTimeout(t); tick() }; window.addEventListener('sachoki-sitmine-job', h)
    return () => { alive = false; clearTimeout(t); window.removeEventListener('sachoki-sitmine-job', h) }
  }, [])
  const run = () => { setRes(null); api.analyticsSitMineStart([...sel], w, mode, hz).then(v => { if (v.job) { setSitJob(v.job); window.dispatchEvent(new Event('sachoki-sitmine-job')) } else setRes({ error: v.error }) }).catch(e => setRes({ error: String(e) })) }
  const busy = job?.state === 'running'
  const toggle = id => setSel(p => { const n = new Set(p); n.has(id) ? n.delete(id) : n.add(id); return n })
  const S = res?.situations || {}
  const sName = id => <span className="font-mono text-yellow-300" title={`${id}: ${S[id]?.label || ''}${S[id] ? ` · ${S[id].on_share}% ბარებისა` : ''}`}>{id}</span>
  const combo = r => r.kind === 'single' ? <>{sName(r.parts[0])}</>
    : r.kind === 'same' ? <>{sName(r.parts[0])} <span className="text-slate-500">+</span> {sName(r.parts[1])} <span className="text-slate-500 text-[11px]">ერთ ბარზე</span></>
    : r.kind === 'seq' ? <>{sName(r.parts[0])} <span className="text-slate-500">→</span> {sName(r.parts[1])} <span className="text-slate-500 text-[11px]">{r.lag} ბარში</span></>
    : <>{sName(r.parts[0])}<span className="text-slate-500">,</span> {sName(r.parts[1])} <span className="text-slate-500">→</span> {sName(r.parts[2])} <span className="text-slate-500 text-[11px]">≤ {res.window} ბარში</span></>
  const c = x => x ? <span className={`font-mono ${tone(x.day_mean)}`} title={`[${fmt(x.ci[0])}, ${fmt(x.ci[1])}] · ${x.n} ბარი · ${x.days} დღე · ${x.tickers} ტიკერი · win ${x.win}%`}>{fmt(x.day_mean)}</span> : <span className="text-slate-600">—</span>
  const table = rows => <table className="mt-1 text-[12px] w-full"><thead className="text-slate-500 text-[11px]"><tr>
      <th className="text-left font-medium pr-2">#</th><th className="text-left font-medium pr-3">კომბინაცია</th>
      <th className="font-medium px-2" title="არჩევის ფანჯარა — აქ დალაგდა (გაბერილია)">არჩევა</th><th className="font-medium px-2" title="შემოწმების ფანჯარა — დალაგებას არ უნახავს; მხოლოდ ეს არის მტკიცებულება">შემოწმება</th>
      <th className="font-medium px-2" title="შემოწმების ფანჯრის მედიანა — უარყოფითი = ტიპური ვაჭრობა წაგებაა, საშუალოს კუდი ქმნის">მედიანა</th>
      <th className="font-medium px-2" title="წლები, როცა საშუალო დადებითი იყო (ორივე ფანჯარა)">წლები +</th>
      <th className="font-medium px-2" title="შემოწმება 20 საუკეთესო ტიკერის გარეშე — თუ ≈ 0, შედეგი რამდენიმე აქციაზე დგას">top-20-ის გარეშე</th>
      <th className="font-medium px-2" title="Fama-MacBeth შემოწმების ფანჯარაზე: ჩამოსვლის სიღრმე (dd60), ret60, RSI, ფასის ზოლი, ATR — ამის შემდეგ რამე რჩება? (t ≥ 2 ≈ კი)">FMB b (t)</th></tr></thead>
    <tbody>{rows.map((r, i) => <tr key={i} className="border-t border-slate-800">
      <td className="pr-2 text-slate-500">{i + 1}</td><td className="pr-3 py-0.5">{combo(r)}</td>
      <td className="px-2 text-center">{c(r.select)}<span className="text-slate-600 text-[10px]"> {r.select.n}</span></td>
      <td className="px-2 text-center">{c(r.check)}<span className="text-slate-600 text-[10px]"> {r.check?.n ?? ''}</span></td>
      <td className={`px-2 text-center font-mono ${tone(r.check?.median)}`}>{fmt(r.check?.median)}</td>
      <td className="px-2 text-center text-slate-300">{r.years_pos || '—'}</td>
      <td className={`px-2 text-center font-mono ${tone(r.top20_out_check)}`}>{fmt(r.top20_out_check)}</td>
      <td className="px-2 text-center font-mono text-slate-300">{r.fmb_check?.b != null ? <span className={tone(r.fmb_check.b)}>{fmt(r.fmb_check.b)} <span className="text-slate-500">({r.fmb_check.nw_t})</span></span> : '—'}</td></tr>)}</tbody></table>
  return (
    <div className="mt-3 rounded border border-amber-900/60 bg-amber-950/10 p-2">
      <button onClick={() => setOpen(!open)} className="text-[13px] text-amber-200 font-semibold">{open ? '▾' : '▸'} ⛏ სიტუაციების მაინერი <span className="text-slate-400 font-normal text-[11px]">— შენახული სიტუაციების საუკეთესო კომბინაციები</span></button>
      {open && <div className="mt-2">
        <div className="text-[11px] text-slate-400 max-w-4xl">აირჩიე სიტუაციები. მაინერი შეამოწმებს: ერთ ბარზე ერთად · A, მერე B (≤ {w} ბარში, ლაგის ზოლებით 1-5 / 6-20 / 21-60 / 61-{w}) · A და B ბოლო {w} ბარში, მერე C. შედეგი იზომება ბოლო სიტუაციის ბარიდან (ყიდვა მომდევნო გახსნაზე). დალაგდება „არჩევის“ ფანჯარაზე, მტკიცებულება მხოლოდ „შემოწმების“ ფანჯარაა.</div>
        <div className="flex flex-wrap gap-1 mt-2">{sits.map(f => <button key={f.id} onClick={() => toggle(f.id)} title={(f.words || []).map(x => `${x.ka}${x.lag ? ` ~${x.lag}დ` : ''}`).join(' ∧ ')}
          className={`text-[11px] px-1.5 py-0.5 rounded border ${sel.has(f.id) ? 'border-yellow-600 bg-yellow-900/30 text-yellow-100' : 'border-slate-700 text-slate-400 hover:bg-slate-800'}`}>{f.id}{f.name !== f.id ? ` ${f.name}` : ''} <span className="opacity-70">{(f.words || []).map(x => x.emoji).join('')}</span></button>)}</div>
        <div className="flex flex-wrap items-center gap-2 mt-2 text-[12px]">
          <button onClick={() => setSel(new Set(sits.map(f => f.id)))} className="px-2 py-0.5 rounded border border-slate-700 text-slate-300 hover:bg-slate-800">☑ ყველა</button>
          <button onClick={() => setSel(new Set())} className="px-2 py-0.5 rounded border border-slate-700 text-slate-300 hover:bg-slate-800">✖ არც ერთი</button>
          <label className="text-slate-400" title="რამდენი ბარის მანძილზე შეიძლება იყოს სიტუაციები ერთმანეთისგან (2-250)">ფანჯარა <input type="number" min={2} max={250} value={w} onChange={e => setW(e.target.value)} className="w-16 bg-slate-900 border border-slate-700 rounded px-1" /> ბარი</label>
          <select value={mode} onChange={e => setMode(e.target.value)} className="bg-slate-900 border border-slate-700 rounded px-1"><option value="20y">20 წელი (2004-14 → 2015-26)</option><option value="2021">2021+ (2021-23 → 2024-26)</option></select>
          <select value={hz} onChange={e => setHz(e.target.value)} className="bg-slate-900 border border-slate-700 rounded px-1">{Object.entries(HZ).map(([k, l]) => <option key={k} value={k}>{l}</option>)}</select>
          <button disabled={busy || sel.size < 2} onClick={run} className="px-2 py-1 rounded bg-amber-700 hover:bg-amber-600 disabled:opacity-50 text-white">{busy ? `⛏ ეძებს… ${job.pct}%` : `⛏ მაინინგი (${sel.size})`}</button>
          {sel.size > 10 && <span className="text-[11px] text-slate-500">≈ {sel.size >= 15 ? '3' : '1-2'} წუთი</span>}
        </div>
        {job && (busy || !res) && <MineProgress job={{ ...job, params: { ticker: '⭐ სიტუაციები', d: `${job.params?.sids?.length || 'ყველა'} · ${job.params?.window} ბარი`, mode: job.params?.mode, horizon: job.params?.horizon } }}
          onStop={() => api.analyticsJobCancel(job.id).then(() => window.dispatchEvent(new Event('sachoki-sitmine-job')))} onClose={() => { setSitJob(null); setJob(null) }} />}
        {res?.error && <div className="text-amber-300 mt-2">{res.error}</div>}
        {res && !res.error && <div className="mt-2">
          <div className="text-[11px] text-slate-400">{res.tested.toLocaleString()} კომბინაცია გაიზომა · {res.mode === '2021' ? '2021+' : '20 წელი'} · {HZ[res.horizon]} · ფანჯარა {res.window} ბარი · არჩევა {res.windows.select.join('..')} · შემოწმება {res.windows.check.join('..')} · {res.secs} წმ</div>
          <div className={`text-[12px] mt-1 ${res.top_check_mean > res.all_check_mean + 0.3 && res.rank_rho > 0.2 ? 'text-emerald-200' : 'text-amber-200'}`}>
            {res.top_check_mean > res.all_check_mean + 0.3 && res.rank_rho > 0.2 ? '✓' : '⚠'} რანგი შემოწმებაზე: ρ {res.rank_rho} · საუკეთესო 20-ის შემოწმება {fmt(res.top_check_mean)} vs ყველასი {fmt(res.all_check_mean)} — {res.top_check_mean > res.all_check_mean + 0.3 && res.rank_rho > 0.2 ? 'არჩევის რანგი ნაწილობრივ გადარჩა' : 'არჩევის რანგი შემოწმებაზე არ გადარჩა: სიაში მაღლა მყოფები ძირითადად შემთხვევითი პიკებია'}</div>
          <div className="text-[12px] text-slate-200 mt-2 font-semibold">▲ საუკეთესო (არჩევით)</div>{table(res.best)}
          {res.worst?.length > 0 && <><button onClick={() => setShowWorst(!showWorst)} className="text-[12px] text-slate-300 mt-2">{showWorst ? '▾' : '▸'} ▼ ყველაზე ცუდი (ვეტოს კანდიდატები)</button>{showWorst && table(res.worst)}</>}
          <div className="text-[11px] text-slate-500 mt-2 max-w-4xl">აღწერაა, არა ვერდიქტი. ნამდვილ კანდიდატს აქვს: დადებითი შემოწმება ვიწრო CI-ით, მედიანა არა ძალიან უარყოფითი, top-20-ის გარეშეც დადებითი და FMB t ≥ 2. ასეთი კომბინაცია შემდეგ candidate-audit → დალუქული ტესტით მოწმდება.</div>
        </div>}
      </div>}
    </div>
  )
}

// ─────────────────────────── 🧮 Fama-MacBeth: is the effect there above the known factors? ───────────────────────────
function FmCheck({ expr }) {
  const [job, setJob] = useState(null); const [res, setRes] = useState(null)
  const key = JSON.stringify(expr)
  useEffect(() => { setJob(null); setRes(null) }, [key])
  const start = () => {
    setRes(null)
    api.analyticsFmStart(expr).then(v => {
      if (!v.job) { setRes({ error: v.error || 'ვერ დაიწყო' }); return }
      const tick = async () => {
        try { const j = await api.analyticsJob(v.job, 5); setJob(j); if (j.state !== 'running') { setRes(j.result || { error: j.state }); return } } catch (_) {}
        setTimeout(tick, 1000)
      }
      tick()
    }).catch(e => setRes({ error: String(e) }))
  }
  const run = job?.state === 'running'
  const f = (x) => x == null ? '—' : (x > 0 ? '+' : '') + x.toFixed(2)
  const tcl = (t) => t == null ? 'text-slate-500' : Math.abs(t) >= 2 ? (t > 0 ? 'text-emerald-300' : 'text-red-300') : 'text-slate-300'
  return (
    <div className="mt-3 rounded border border-slate-800 p-2 text-[12px]">
      <div className="flex items-center gap-2 flex-wrap">
        <button onClick={start} disabled={run} className="px-2.5 py-1 rounded border border-sky-700 text-sky-200 hover:bg-sky-950/40 disabled:opacity-50">🧮 ცნობილი ფაქტორების ზემოთ</button>
        <span className="text-slate-500">ეს კომბინაცია მარტო და 9 ცნობილ ფაქტორთან ერთად (RS, მომენტუმი 12-1, 60-დღიანი ზრდა, 5-დღიანი უკუქცევა, 60-დღიან მაქსიმუმამდე მანძილი, MAX21, ATR, ფასი, ლიკვიდობა) — Fama-MacBeth, ყოველ მე-5 დღეს.</span>
      </div>
      {run && <div className="mt-1.5 text-amber-300/90">{job.pct}% · {(job.log || []).slice(-1)[0] || 'ითვლება…'}</div>}
      {res?.error && <div className="mt-1.5 text-red-300">{res.error}</div>}
      {res && !res.error && (
        <div className="mt-2">
          <table className="text-[12px]">
            <thead className="text-slate-500"><tr>{['პერიოდი', 'მარტო', 't', 'ფაქტორებით', 't', 'დღე'].map(h => <th key={h} className="px-2 py-0.5 text-left font-medium">{h}</th>)}</tr></thead>
            <tbody>{Object.entries(res.windows).map(([w, v]) => (
              <tr key={w} className="border-t border-slate-800/60">
                <td className="px-2 py-0.5 text-slate-300">{w}</td>
                <td className="px-2 py-0.5 font-mono">{f(v.alone?.coef)}</td><td className={`px-2 py-0.5 font-mono ${tcl(v.alone?.nw_t)}`}>{v.alone?.nw_t ?? '—'}</td>
                <td className="px-2 py-0.5 font-mono">{f(v.with_controls?.coef)}</td><td className={`px-2 py-0.5 font-mono ${tcl(v.with_controls?.nw_t)}`}>{v.with_controls?.nw_t ?? '—'}</td>
                <td className="px-2 py-0.5 text-slate-500">{v.with_controls?.days}</td>
              </tr>))}</tbody>
          </table>
          {res.note && <div className="mb-1 text-amber-300/90">ℹ {res.note}</div>}
          <div className="mt-1 text-slate-400">ციფრი = Book60 შედეგის (A) სხვაობა პ.პ.-ში, როცა კომბინაცია ჩნდება და როცა არა. t = Newey-West; |t| ≥ 2 შეფერილია.
            {res.absorbed_pct != null && <> ფაქტორები ეფექტის <b className="text-slate-200">{res.absorbed_pct}%</b>-ს „ჭამს“{res.absorbed_pct >= 70 ? ' — ძირითადად ცნობილი ფაქტორის ახალი სახელია.' : res.absorbed_pct <= 30 ? ' — ეფექტის უმეტესობა ახალია.' : '.'}</>}
            {' '}<span className="text-amber-300/80">აღწერაა, არა ვერდიქტი.</span> · {res.fires_sampled.toLocaleString()} მოვლენა რეგრესიაში</div>
        </div>)}
    </div>
  )
}

// ─────────────────────────── ⛏ bar miner progress + log ───────────────────────────
function MineProgress({ job, onStop, onClose }) {
  const box = useRef(null); const p = job.params || {}; const run = job.state === 'running'
  useEffect(() => { if (box.current) box.current.scrollTop = box.current.scrollHeight }, [job.log?.length])
  const st = run ? ['text-amber-300', `${job.pct}%`] : job.state === 'done' ? ['text-emerald-300', '✓ დასრულდა'] : job.state === 'cancelled' ? ['text-slate-300', '⏹ შეჩერდა'] : ['text-red-300', '✗ შეცდომა']
  return (
    <div className="mt-2 rounded border border-amber-800/60 bg-slate-950/60 p-2 text-[12px]">
      <div className="flex items-center gap-2">
        <b>⛏ {p.ticker} {p.d0 ? `${p.d0} → ` : ''}{p.d}</b><span className="text-slate-400">{p.mode === '2021' ? '2021+' : '20 წელი'}{p.horizon ? ` · ${HZ[p.horizon]}` : ''}</span>
        <span className={`font-mono ${st[0]}`}>{st[1]}</span><span className="text-slate-500">· {Math.round(job.elapsed || 0)} წმ</span>
        {run && <span className="text-[11px] text-slate-500">· სხვა გვერდზე გადასვლა ძებნას არ აჩერებს</span>}
        <span className="ml-auto" />
        {run ? <button onClick={onStop} className="px-2 py-0.5 rounded border border-red-800 text-red-200 hover:bg-red-950/40">⏹ შეჩერება</button>
             : <button onClick={onClose} className="px-2 py-0.5 rounded border border-slate-700 text-slate-400 hover:bg-slate-800">✖ დახურვა</button>}
      </div>
      <div className="h-1.5 rounded bg-slate-800 mt-1.5 overflow-hidden"><div className={`h-full transition-all ${run ? 'bg-amber-500' : job.state === 'done' ? 'bg-emerald-600' : 'bg-slate-600'}`} style={{ width: `${job.pct}%` }} /></div>
      <div ref={box} className="mt-1.5 max-h-[140px] overflow-auto font-mono text-[11px] leading-4 text-slate-400 whitespace-pre-wrap">{(job.log || []).join('\n')}</div>
    </div>
  )
}

// ─────────────────────────── ⭐ favourites + 💾 saved analyses (analytics/saved.py) ───────────────────────────
// one fetch shared by every star; any change → loadSaved() → 'sachoki-saved' re-renders all of them
let SAVED = null
const loadSaved = () => api.analyticsSaved().then(v => { SAVED = v; window.dispatchEvent(new Event('sachoki-saved')); return v })
function useSaved() {
  const [s, setS] = useState(SAVED)
  useEffect(() => {
    const h = () => setS(SAVED); window.addEventListener('sachoki-saved', h)
    if (!SAVED) loadSaved().catch(() => {})
    return () => window.removeEventListener('sachoki-saved', h)
  }, [])
  return s
}
const wKey = ws => (ws || []).map(w => `${w.id}@${w.lag || 0}`).sort().join('&')
const findSit = (s, ws) => ws.length ? s?.favourites?.find(f => f.kind === 'situation' && wKey(f.words) === wKey(ws)) : null
const findCombo = (s, terms, mode) => s?.favourites?.find(f => f.kind === 'combo' && f.mode === mode && JSON.stringify(f.terms) === JSON.stringify(terms))

function Star({ fav, make, title, disabled }) {
  const [busy, setBusy] = useState(false)
  const click = async e => {
    e.stopPropagation(); if (busy) return; setBusy(true)
    try { if (fav) await api.analyticsFavUpdate(fav.id, { delete: true }); else await api.analyticsFavAdd(make()); await loadSaved() } catch (_) {}
    setBusy(false)
  }
  return <button disabled={disabled || busy} onClick={click} aria-label={fav ? `${fav.code || fav.id} — ფავორიტიდან ამოღება` : 'ფავორიტებში შენახვა'} title={fav ? `⭐ ${fav.code || fav.id} შენახულია — დააჭირე ფავორიტებიდან ამოსაღებად` : title}
    className={`text-[12px] px-1 disabled:opacity-40 ${fav ? 'text-yellow-300' : 'text-slate-600 hover:text-yellow-300'}`}>
    {fav ? '★' : '☆'}{fav ? <span className="text-[10px] ml-0.5">{fav.code || fav.id}</span> : null}</button>
}

function SaveAnalysis({ m, savedAs }) {
  const [svd, setSvd] = useState(savedAs || null); const [err, setErr] = useState(null)
  if (svd) return <span className="text-[11px] text-yellow-200" title={`შენახულია ${svd.saved} · 📁 შენახულში`}>💾 {svd.name}</span>
  const save = async () => {
    const def = `${m.ticker} ${m.d0 ? m.d0 + ' → ' : ''}${m.d} · ${m.mode === '2021' ? '2021+' : '20 წელი'} · ${HZ[m.horizon || 'book60']}`
    const name = window.prompt('ანალიზის სახელი', def); if (name === null) return
    try { const v = await api.analyticsAnalysisSave(m, name || def); if (v.analysis) { setSvd(v.analysis); loadSaved().catch(() => {}) } else setErr(v.error) } catch (e) { setErr(String(e)) }
  }
  return <><button onClick={save} className="text-[11px] px-2 py-0.5 rounded border border-yellow-700 text-yellow-200 hover:bg-yellow-950/40" title="მთელი შედეგი (ყველა რიგი, სიტყვები, რიცხვები) ინახება 📁 შენახულში — გაიხსნება მყისიერად, ხელახალი ძებნის გარეშე, backend-ის გადატვირთვასაც უძლებს">💾 ანალიზის შენახვა</button>
    {err && <span className="text-amber-300 text-[11px]">{err}</span>}</>
}

// ─────────────────────────── ⛏ bar miner result ───────────────────────────
const dayOf =w => (w && typeof w === 'object' ? w.day : w === 'last' ? 98 : w === 'window' ? 99 : 100)
const HZ = { h5: '5 დღე', h10: '10 დღე', h20: '20 დღე', book60: 'Book60' }

// plain text tokens, no boxes (user 2026-11-06: bordered chips = "white spots", impossible to focus)
function TermChip({ t, label, alias, atomLabel, where, w }) {
  if (t.in) return <span className="inline-block text-[11px] mr-3 text-slate-400 whitespace-nowrap">{label}</span>
  const L = atomLabel(t.atom)
  return <span title={`${L.raw}${L.full !== L.label ? ` · ${L.full}` : ''}${alias?.length ? `\n👯 = ${alias.join(', ')}` : ''}`}
    className="inline-flex items-baseline gap-1 mr-3 whitespace-nowrap">
    {L.row && <span className="text-[10px] text-slate-500">{L.row}</span>}
    <span className={`font-mono font-semibold ${L.cls}`}>{L.label}</span>
    {alias?.length ? <span className="text-[10px] text-slate-500">=×{alias.length + 1}</span> : null}
    {!where ? null : w && typeof w === 'object' ? <span className="text-[10px] text-amber-300/80" title={`დიაპაზონის ${w.day}-ე დღე${w.tol ? ` (±${w.tol})` : ''} — ისტორიაში: იმავე მანძილზე ბოლო დღიდან`}>დ{w.day}{w.tol ? `±${w.tol}` : ''}</span>
      : w === 'window' || (!w && t.window) ? <span className="text-[10px] text-sky-300" title={`ბოლო ${t.window + 1} ბარიდან ერთ-ერთზე`}>≤{t.window + 1}დ</span>
      : <span className="text-[10px] text-amber-300/80" title="ბოლო დღეს">ბოლო</span>}
  </span>
}

// ─────────────────────────── 🌊 search by word (situations) ───────────────────────────
function SituationCard({ req, onClose }) {
  const [job, setJob] = useState(null); const [res, setRes] = useState(null)
  useEffect(() => {
    let alive = true, t = null
    ;(req.words ? api.analyticsWordStart(req.words.map(w => ({ id: w.id, lag: w.lag || 0 })), req.terms, req.mode) : api.analyticsSituationStart(req.sit.id, req.terms, req.mode)).then(v => {
      if (!v.job) { setRes({ error: v.error }); return }
      const tick = async () => {
        try { const j = await api.analyticsJob(v.job, 5); if (!alive) return; setJob(j); if (j.state !== 'running') { setRes(j.result || { error: j.state }); return } } catch (_) {}
        if (alive) t = setTimeout(tick, 1000)
      }
      tick()
    }).catch(e => setRes({ error: String(e) }))
    return () => { alive = false; clearTimeout(t) }
  }, [req])
  const title = req.words ? req.words.map(w => `${w.emoji} ${w.ka}${w.lag ? ` @~${w.lag}დ` : ''}`).join(' ∧ ') : `${req.sit.emoji} ${req.sit.word}`
  const G = [['situation', `${title} — სიტუაცია მარტო (ნებისმიერი სიგნალით)`], ['code', 'კომბინაცია მარტო'],
             ['code_in_situation', 'კომბინაცია ამ სიტუაციის შიგნით'], ['code_outside', 'კომბინაცია სიტუაციის გარეთ']]
  const c = x => x ? <span className={`font-mono ${tone(x.day_mean)}`} title={`[${fmt(x.ci[0])}, ${fmt(x.ci[1])}] · ${x.days} დ. · win ${x.win}%`}>{fmt(x.day_mean)}</span> : <span className="text-slate-600">—</span>
  return (
    <div className="mt-2 rounded border border-cyan-800/60 bg-cyan-950/20 p-2 text-[12px]">
      <div className="flex items-center gap-2"><b>🔎 ძებნა სიტყვებით: {title}</b>
        <span className="text-slate-400">{res?.situation?.mechanism}</span>
        <button onClick={onClose} className="ml-auto text-slate-400 hover:text-slate-200">✖</button></div>
      {!res && <div className="text-slate-400 mt-1">{job ? `${job.pct}% · ${job.log?.[job.log.length - 1] || ''}` : 'იწყება…'}</div>}
      {res?.error && <div className="text-amber-300 mt-1">{res.error}</div>}
      {res && !res.error && <>
        <div className="text-[11px] text-slate-400 mt-1">ლექსიკონი {res.dict_version || res.version}{res.dict_hash ? ` (${res.dict_hash})` : ''} · სიტუაცია = ბარი, სადაც ყველა ეს სიტყვა ჭეშმარიტია (დაკვირვებადი სტრუქტურა, t-მდე ცნობილი) ({(res.situation_share_of_universe * 100).toFixed(2)}% ყველა ბარისა){res.share_code_in_situation != null ? ` · კომბინაციის შემთხვევების ${(res.share_code_in_situation * 100).toFixed(0)}% ამ სიტუაციაშია` : ''} · შემოწმება {res.windows.check.join('..')} (არჩევა ფრჩხილებში — მაუსით)</div>
        <table className="mt-1 text-[12px]"><thead className="text-slate-500"><tr><th className="text-left pr-3 font-medium">ჯგუფი</th>{['5 დღე', '10 დღე', '20 დღე', 'Book60', 'დღე'].map(h => <th key={h} className="px-2 font-medium">{h}</th>)}</tr></thead>
          <tbody>{G.filter(([g]) => res.groups[g]).map(([g, l]) => <tr key={g} className="border-t border-slate-800">
            <td className="pr-3 py-0.5 text-slate-300">{l}</td>
            {['h5', 'h10', 'h20', 'book60'].map(k => <td key={k} className="px-2 text-center" title={`არჩევა: ${res.groups[g][k].select ? fmt(res.groups[g][k].select.day_mean) : '—'}`}>{c(res.groups[g][k].check)}</td>)}
            <td className="px-2 text-slate-500 text-center">{res.groups[g].h10.check?.days ?? '—'}</td></tr>)}</tbody></table>
        <div className="text-[11px] text-slate-500 mt-1">„სიტუაცია მარტო“ = რას იძლევა ეს სიტუაცია ისტორიაში, რომელი სიგნალიც არ უნდა ყოფილიყო. თუ კომბინაცია სიტუაციის შიგნით ბევრად ჯობს სიტუაციას მარტო, სიგნალები რეალურად ამატებენ; თუ ≈ ტოლია, კომბინაცია უბრალოდ სიტუაციას იმეორებს.</div>
      </>}
    </div>
  )
}

// 🗣 observable words of a mined code (words v1): headline + over-represented words with their lag; pick → 🔎 search
function WordsCell({ d, onSearch, ctx }) {
  const [pick, setPick] = useState(null); const saved = useSaved(); const [all, setAll] = useState(false)
  if (!d.words.length) return <span className="text-slate-500 text-[11px]" title="დაკვირვებადი სიტყვა ჩვეულებრივზე ხშირად არ ჩანს — ინახება კლასტერიზაციისთვის">❓ უცნობი</span>
  const sel = pick || d.words.slice(0, 2).map(w => w.id + '@' + w.lag)
  const selW = d.words.filter(w => sel.includes(w.id + '@' + w.lag))
  const isHead = w => d.headline && w.id === d.headline.id && w.lag === d.headline.lag
  const tog = k => setPick(sel.includes(k) ? sel.filter(x => x !== k) : [...sel, k])
  const shown = all ? d.words : d.words.slice(0, 3)
  return <div className="flex flex-wrap gap-x-3 gap-y-0.5 items-baseline max-w-[340px]">
    {shown.map(w => { const k = w.id + '@' + w.lag; const on = sel.includes(k)
      return <button key={k} onClick={() => tog(k)} aria-pressed={on} title={`${w.ka} (${w.en})${w.lag ? ` · ~${w.lag} დღით ადრე` : ' · ბოლო დღეს'} · ამ კოდში ${Math.round(w.rate * 100)}% vs ბაზარზე ${(w.base * 100).toFixed(1)}% (×${w.lift}) · დააჭირე — ძებნაში ჩართვა/ამოღება`}
        className={`text-[12px] text-left ${on ? 'text-cyan-200 underline decoration-cyan-600 underline-offset-4' : 'text-slate-400 hover:text-slate-200'} ${isHead(w) ? 'font-semibold' : ''}`}>
        {w.ka}{w.lag ? <span className="text-[10px] text-slate-500"> ~{w.lag}დ</span> : null}</button> })}
    {d.words.length > 3 && <button onClick={() => setAll(!all)} className="text-[11px] text-slate-500 hover:text-slate-300">{all ? 'ნაკლები' : `+${d.words.length - 3}`}</button>}
    <button disabled={!sel.length} onClick={() => onSearch(selW)} aria-label="ძებნა მონიშნული სიტყვებით" className="text-[12px] px-1 text-slate-500 hover:text-cyan-200 disabled:opacity-40" title="🔎 ისტორიაში ყველა დღე, სადაც მონიშნული სიტყვები ერთად იყო (ნებისმიერი სიგნალით)">🔎</button>
    {ctx && <Star fav={findSit(saved, selW)} disabled={!selW.length} make={() => ({ kind: 'situation', words: selW, mode: ctx.mode, from: ctx })}
      title="☆ მონიშნული სიტყვები სიტუაციად შენახვა (S#) — 📁 შენახულში: 🔎 ძებნა ამ კოდით შიგნით / გარეთ" />}
  </div>
}

function MineResult({ m, onUse, savedAs }) {
  const [side, setSide] = useState('best'); const atomLabel = useAtomLabels(); const [sitReq, setSitReq] = useState(null); const [dict, setDict] = useState(null); const saved = useSaved()
  const src = { ticker: m.ticker, d0: m.d0 || null, d: m.d }
  useEffect(() => { fetch('/api/analytics/situations').then(r => r.json()).then(setDict).catch(() => {}) }, [])
  const sitOf = w => dict?.situations?.find(x => x.id === w?.id)
  if (m.error) return <div className="text-amber-300 text-[12px] mt-2">{m.error}</div>
  const rows = m[side] || []
  const cell = c => c ? <><span className={`font-mono ${tone(c.day_mean)}`}>{fmt(c.day_mean)}</span> <span className="text-slate-500">[{fmt(c.ci[0])}, {fmt(c.ci[1])}] · {c.days} დ.</span></> : <span className="text-slate-600">—</span>
  return (
    <div className="mt-2 text-[12px]">
      <div className="ads-metrics mb-2">
        <div className="ads-metric"><div className="l">შემოწმდა</div><div className="v">{m.tested.toLocaleString()}</div><div className="s">{m.candidates} კანდიდატიდან · {m.secs} წმ</div></div>
        <div className="ads-metric" title="რამდენ კომბინაციას შეუნარჩუნდა ნიშანი შემოწმების ფანჯარაში (რომელიც ძებნას არ უნახავს)"><div className="l">ნიშანი შენარჩუნდა</div><div className="v">{m.replicate.best}</div><div className="s">უარესში (ვეტო) {m.replicate.worst}</div></div>
        {m.actual && <div className="ads-metric" title="რა მოხდა რეალურად ბოლო დღის შემდეგ (ჭარბი შემოსავალი, pp)"><div className="l">რეალურად შემდეგ · {HZ[m.horizon || 'book60']}</div>
          <div className={`v ${tone(m.actual[m.horizon || 'book60'])}`}>{m.actual[m.horizon || 'book60'] == null ? '…' : fmt(m.actual[m.horizon || 'book60'], 1)}</div>
          <div className="s">{['h5', 'h10', 'h20', 'book60'].filter(k => k !== (m.horizon || 'book60')).map(k => <span key={k} className="mr-2">{HZ[k]} <span className={tone(m.actual[k])}>{m.actual[k] == null ? '…' : fmt(m.actual[k], 1)}</span></span>)}</div></div>}
        <div className="ads-metric"><div className="l">{m.d0 ? 'დიაპაზონი' : 'ბარი'}</div><div className="v text-[15px]" style={{ fontSize: 'calc(17px * var(--k, 1))' }}>{m.ticker} {m.d0 ? `${m.d0} → ` : ''}{m.d}</div><div className="s">{m.mode === '2021' ? '2021+' : '20 წელი'}{m.bars ? ` · ${m.bars} ბარი` : ''}{m.tol != null && m.d0 ? ` · დღე ${m.tol ? '±' + m.tol : 'ზუსტი'}` : ''}</div></div>
      </div>
      <details className="mb-2 text-[12px] text-slate-400">
        <summary className="text-slate-400 hover:text-slate-200">ⓘ როგორ წავიკითხო ეს ცხრილი</summary>
        <div className="mt-1 max-w-4xl leading-relaxed">რამდენიც მეტი კომბინაცია შემოწმდება, მით უფრო დიდად გამოიყურება საუკეთესო <b>შემთხვევითაც</b>. ამიტომ „არჩევის“ სვეტი გაბერილია; მტკიცებულებად მხოლოდ <b>„შემოწმების“</b> სვეტი ითვლება (ის ფანჯარა, რომელიც ძებნას არ უნახავს).
          {m.mode === '2021' && <> ⚠️ 2021+ რეჟიმში ორივე ფანჯარა იმ პერიოდშია, რომელზეც აპის მარკების უმეტესობა შეიქმნა, ამიტომ შემოწმებაც ნაწილობრივ in-sample-ია.</>}
          {' '}ეს აღწერაა, არა ვერდიქტი: საბოლოო პასუხს დალუქული ტესტი იძლევა.</div>
      </details>
      {m.situations && <div className="flex flex-wrap gap-2 items-center mb-1 text-[11px]"><span className="text-slate-400">მთავარი სიტყვა ტოპ კოდებში (ლექსიკონი {m.dict_version}):</span>
        {Object.entries(m.situations).sort((a, b) => b[1] - a[1]).map(([w, n]) => <span key={w} className="text-slate-300 whitespace-nowrap">{w} <span className="text-slate-500">{n}</span></span>)}</div>}
      {sitReq && <SituationCard req={sitReq} onClose={() => setSitReq(null)} />}
      <div className="flex gap-2 items-center mb-1">
        <span className="ads-seg" role="group">{[['best', '▲ საუკეთესო'], ['worst', '▼ უარესი (ვეტო)']].map(([k, l]) => <button key={k} aria-pressed={side === k} onClick={() => setSide(k)} className={`px-2 py-0.5 ${side === k ? 'bg-slate-700 text-white' : 'text-slate-300'}`}>{l}</button>)}</span>
        <span className="text-[11px] text-slate-500 ml-2" title="ჭარბი შემოსავალი, pp (იმავე დღის მსგავს აქციებთან შედარებით) · დღის საშუალო [95 %]">{HZ[m.horizon || 'book60']} · არჩევა {m.windows.select.join('..')} · შემოწმება {m.windows.check.join('..')}</span>
        <span className="ml-auto"><SaveAnalysis key={m.ticker + m.d + (m.secs || '')} m={m} savedAs={savedAs} /></span>
      </div>
      <div className="overflow-auto rounded border border-slate-800">
        <table className="mine-table w-full text-[12px]">
          <thead className="bg-slate-900 text-slate-500"><tr>{['კომბინაცია', 'სიტყვები', 'არჩევა', 'შემოწმება', 'ნიშანი', 'შემოწმება: 5 · 10 · 20 დ · B60', 'ტიკერი', ''].map(h => <th key={h} className="px-2 py-1 text-left font-medium whitespace-nowrap">{h}</th>)}</tr></thead>
          <tbody>{rows.map((r, i) => (
            <tr key={i} className="border-t border-slate-800 hover:bg-slate-800/40">
              <td className="px-2 py-1">{r.terms.map((t, j) => j).sort((x, y) => dayOf(r.where?.[x]) - dayOf(r.where?.[y])).map(j => { const t = r.terms[j]; return <TermChip key={j} t={t} label={r.labels[j]} alias={r.aliases?.[j]} atomLabel={atomLabel} where={!!m.d0} w={r.where?.[j]} /> })}</td>
              <td className="px-2 py-1">{r.words ? <WordsCell d={r.words} ctx={{ terms: r.terms, labels: r.labels, where: r.where, mode: m.mode, src }} onSearch={ws => setSitReq({ words: ws, terms: r.terms, mode: m.mode })} /> : r.situation ? (() => { const S = r.situation; const known = S.status !== 'unknown' && sitOf(S); return <button disabled={!known}
                  onClick={() => setSitReq({ sit: sitOf(S), terms: r.terms, mode: m.mode })}
                  title={`${S.status === 'exact' ? 'ზუსტი' : S.status === 'approx' ? 'მიახლოებით' : 'უცნობი — ინახება კლასტერიზაციისთვის'} · ${S.met}/${S.total} პირობა${S.near ? ` · უახლოესი: ${S.near}` : ''}${known ? ' · დააჭირე — 🔎 ძებნა ამ სიტყვით' : ''}`}
                  className={`px-1.5 py-0.5 rounded border text-[11px] ${known ? 'border-cyan-800 text-cyan-100 hover:bg-cyan-900/40' : 'border-slate-700 text-slate-400'}`}>{S.status === 'approx' ? '≈ ' : ''}{S.emoji} {S.word}</button> })() : '—'}</td>
              <td className="px-2 py-1 whitespace-nowrap">{cell(r.select)}</td>
              <td className="px-2 py-1 whitespace-nowrap">{cell(r.check)}</td>
              <td className="px-2 py-1">{r.holds == null ? '—' : r.holds ? (r.check_ci_clear ? <span className="text-emerald-300" title="შემოწმებაში იგივე ნიშანი და CI 0-ს არ კვეთს">✓✓</span> : <span className="text-emerald-300/70" title="შემოწმებაში იგივე ნიშანი, მაგრამ CI 0-ს კვეთს">✓</span>) : <span className="text-red-300" title="შემოწმებაში ნიშანი შეიცვალა">✗</span>}</td>
              <td className="px-2 py-1 whitespace-nowrap font-mono text-[11px]">{r.horizons ? ['h5', 'h10', 'h20', 'book60'].map(k => { const c = r.horizons[k]?.check; return <span key={k} className={`mr-1.5 ${k === m.horizon ? 'underline' : ''} ${tone(c?.day_mean)}`} title={`${HZ[k]} · შემოწმება ${c ? `${fmt(c.day_mean)} [${fmt(c.ci[0])}, ${fmt(c.ci[1])}] · ${c.days} დ. · win ${c.win}%` : '—'}`}>{c ? fmt(c.day_mean, 1) : '—'}</span> }) : '—'}</td>
              <td className="px-2 py-1 text-slate-400">{r.tickers}</td>
              <td className="px-2 py-1 whitespace-nowrap"><Star fav={findCombo(saved, r.terms, m.mode)} title="☆ კომბინაციის შენახვა ფავორიტებში (C#) — 📁 შენახულში: → კონსოლში, 🔎 სიტყვებით"
                  make={() => ({ kind: 'combo', terms: r.terms, labels: r.labels, aliases: r.aliases, where: r.where, words: r.words?.words || [], mode: m.mode, horizon: m.horizon, select: r.select, check: r.check, horizons: r.horizons, tickers: r.tickers, side, src })} />{onUse && <button onClick={() => onUse(r.terms)} className="ml-2 text-[12px] text-sky-300 hover:text-sky-100 hover:underline">→ კონსოლში</button>}</td>
            </tr>))}</tbody>
        </table>
      </div>
    </div>
  )
}

// ─────────────────────────── 🔬 Superchart range → anatomy ───────────────────────────
function RangeGrid({ rg, sel, toggle, how, setHow, rangeTerm, atomLabel }) {
  const [q, setQ] = useState(''); const [only, setOnly] = useState('all')
  const n = rg.n, P = rg.path
  const rows = rg.atoms.filter(a => (!q || (a.atom + ' ' + atomLabel(a.atom).label).toLowerCase().includes(q.toLowerCase()))
    && (only === 'all' || (only === 'last' ? a.bars.includes(n - 1) : only === 'first' ? a.bars[0] === 0 : a.bars.length >= Math.max(2, Math.ceil(n / 2)))))
  const pct = v => v == null ? '—' : `${v >= 0 ? '+' : ''}${v.toFixed(1)} %`
  const cellW = n > 30 ? 'w-4' : 'w-7'
  return (
    <div className="mt-2 text-[12px]">
      <div className="rounded border border-slate-800 bg-slate-950/50 p-2 mb-2 flex flex-wrap gap-x-4 gap-y-1 items-center">
        <b>{rg.ticker} {rg.d0} → {rg.d1}</b><span className="text-slate-400">{n} ბარი · {rg.atoms.length} მარკი{rg.twins_merged ? ` (👯 ${rg.twins_merged} ტყუპი გაერთიანდა)` : ''}</span>
        {P && <><span>დიაპაზონში <b className={tone(P.ret_pct)}>{pct(P.ret_pct)}</b></span><span className="text-slate-400">მაქს. ↑ {pct(P.max_up_pct)} · ↓ {pct(P.max_dn_pct)} · ვარდნა პიკიდან {pct(P.max_dd_pct)}</span></>}
        {!rg.eligible_last && <span className="text-amber-300/80" title="ახალ ბარს 60-ბარიანი შედეგი ჯერ არ აქვს (ან ლიკვიდობის ზღვარს ვერ გადის). ისტორიულ შეფასებაზე ეს არ მოქმედებს">ⓘ ბოლო ბარი ჯერ Book21-ის სამყაროს გარეთაა</span>}
      </div>
      <div className="flex flex-wrap gap-2 items-center mb-1">
        <span className="text-slate-400">პირობა:</span>
        {[['any', `დიაპაზონში სადმე (ბოლო ${n} ბარში)`], ['last', 'ბოლო ბარზე']].map(([k, l]) => <button key={k} onClick={() => setHow(k)} className={`px-2 py-0.5 rounded border ${how === k ? 'bg-slate-700 border-slate-500 text-white' : 'border-slate-700 text-slate-300'}`}>{l}</button>)}
        <select value={only} onChange={e => setOnly(e.target.value)} className="bg-slate-900 border border-slate-700 rounded px-1 py-0.5 ml-2">
          <option value="all">ყველა მარკი</option><option value="first">აინთო პირველ ბარზე</option><option value="last">აინთო ბოლო ბარზე</option><option value="half">აინთო ≥ ნახევარ ბარზე</option>
        </select>
        <input value={q} onChange={e => setQ(e.target.value)} placeholder="ძიება" className="bg-slate-900 border border-slate-700 rounded px-2 py-0.5 w-32" />
        <span className="text-[11px] text-slate-500">{rows.length} / {rg.atoms.length} · დალაგება პირველი გამოჩენით · სტრიქონზე დაჭერა = პირობა</span>
      </div>
      <div className="overflow-auto max-h-[420px] rounded border border-slate-800">
        <table className="text-[11px] border-collapse">
          <thead className="sticky top-0 z-10 bg-slate-900 text-slate-500">
            <tr><th className="sticky left-0 bg-slate-900 px-2 py-1 text-left font-medium min-w-[220px]">მარკი</th>
              {rg.days.map((d_, i) => <th key={i} className={`${cellW} px-0 py-1 font-mono font-normal text-center ${i === n - 1 ? 'text-yellow-300' : ''}`} title={`${d_}${P ? ` · close ${P.close[i]} · მოცულობა ×${P.vol_x[i]}` : ''}`}>{n > 30 ? d_.slice(8) : d_.slice(5)}</th>)}
              <th className="px-2 font-medium">ბარი</th></tr>
            {P && <tr className="text-[10px]"><th className="sticky left-0 bg-slate-900 px-2 text-left font-normal">მოცულობა ×20 დ.</th>
              {P.vol_x.map((v, i) => <th key={i} className={`font-mono font-normal ${v >= 2 ? 'text-amber-300' : 'text-slate-500'}`}>{v == null ? '' : v.toFixed(1)}</th>)}<th /></tr>}
          </thead>
          <tbody>
            {rg.context.map(c => {
              const on = !!sel[c.atom]
              return <tr key={c.atom} className="border-t border-slate-800/60">
                <td className="sticky left-0 bg-slate-950 px-2 py-0.5"><button onClick={() => toggle(c.atom, { atom: c.atom, in: [c.values[n - 1]] })} title="პირობა = ბოლო ბარის მნიშვნელობა" className={`text-left ${on ? 'text-sky-300 font-semibold' : 'text-slate-400 hover:text-slate-200'}`}>{c.label}</button></td>
                {c.text.map((t, i) => <td key={i} className="text-center text-[10px] text-slate-500 font-mono">{n > 30 ? t.replace('q', '') : t}</td>)}<td /></tr>
            })}
            {rows.map(a => {
              const L = atomLabel(a.atom); const on = !!sel[a.atom]; const set = new Set(a.bars)
              return <tr key={a.atom} className={`border-t border-slate-800/60 ${on ? 'bg-sky-950/50' : 'hover:bg-slate-800/30'}`}>
                <td className="sticky left-0 bg-slate-950 px-2 py-0.5 whitespace-nowrap">
                  <button onClick={() => toggle(a.atom, rangeTerm(a))} title={`${a.atom}${L.full !== L.label ? ` · ${L.full}` : ''} · ${a.fires.toLocaleString()} fire 2004-26${a.alias?.length ? `\n👯 = ${a.alias.join(', ')}` : ''}${a.hist ? '' : '\n2021+ ისტორია'}`} className="text-left inline-flex items-baseline gap-1">
                    {L.row && <span className="text-[9px] uppercase text-slate-500">{L.row}</span>}
                    <span className={`font-mono font-semibold ${on ? 'text-sky-300' : L.cls}`}>{L.label}</span>
                    {a.alias?.length ? <span className="text-slate-500">=×{a.alias.length + 1}</span> : null}
                    {!a.hist && <span className="text-[9px] px-1 rounded bg-amber-900/60 text-amber-200">2021+</span>}
                  </button>
                </td>
                {rg.days.map((_, i) => <td key={i} className="text-center">{set.has(i) ? <span className={`inline-block w-2 h-2 rounded-full ${i === n - 1 ? 'bg-yellow-400' : 'bg-sky-400'}`} /> : null}</td>)}
                <td className="px-2 text-slate-400 text-center">{a.bars.length}</td>
              </tr>
            })}
          </tbody>
        </table>
      </div>
      <div className="text-[11px] text-slate-500 mt-1">ეს აღწერაა: რა აინთო დიაპაზონში. „დიაპაზონში სადმე“ პირობად იქცევა ფანჯრად (მარკი ბოლო {n} ბარიდან ერთ-ერთზე), შეფასება კი ბოლო ბარიდან იწყება (შესვლა მომდევნო გახსნაზე).</div>
    </div>
  )
}

// ─────────────────────────── 🔬 Superchart bar → console ───────────────────────────
function BarPicker({ onAdd }) {
  const atomLabel = useAtomLabels()
  const init = (() => { try { const v = JSON.parse(sessionStorage.getItem('analytics_bar') || 'null'); sessionStorage.removeItem('analytics_bar'); return v } catch (_) { return null } })()
  const [tk, setTk] = useState(init?.ticker || ''); const [d, setD] = useState(init?.d || ''); const [d0, setD0] = useState(init?.d0 || '')
  const [r, setR] = useState(null); const [rg, setRg] = useState(null); const [sel, setSel] = useState({}); const [busy, setBusy] = useState(false); const [open, setOpen] = useState(!!init)
  const load = (t = tk, dd = d, a = d0) => {
    if (!t || !dd) return; setBusy(true); setSel({})
    if (a && a < dd) { setR(null); api.analyticsRangeAtoms(t, a, dd).then(setRg).catch(e => setRg({ error: String(e) })).finally(() => setBusy(false)) }
    else { setRg(null); api.analyticsBarAtoms(t, dd).then(setR).catch(e => setR({ error: String(e) })).finally(() => setBusy(false)) }
  }
  useEffect(() => { if (init) load(init.ticker, init.d, init.d0 || '') }, [])
  const okR = r && !r.error, okRg = rg && !rg.error
  const cur = okR ? { ticker: r.ticker, d: r.d } : okRg ? { ticker: rg.ticker, d: rg.d1, d0: rg.d0 } : null   // ⛏ bar or range
  const groups = useMemo(() => {
    const g = {}; (r?.atoms || []).forEach(a => { (g[a.family] = g[a.family] || []).push(a) }); return Object.entries(g).sort((a, b) => a[0].localeCompare(b[0]))
  }, [r])
  const picked = Object.values(sel)
  const toggle = (k, term) => setSel(p => { const n = { ...p }; if (n[k]) delete n[k]; else n[k] = term; return n })
  const [mine, setMine] = useState(null); const [mode, setMode] = useState('20y'); const [job, setJob] = useState(null); const [hz, setHz] = useState('h10'); const [tol, setTol] = useState(1)
  const mBusy = job?.state === 'running'
  // ⛏ the search runs as a backend job: progress + log are polled; leaving the page does not stop it (id in localStorage)
  useEffect(() => {
    let alive = true, t = null
    const tick = async () => {
      const id = getMineJob()
      if (!id) { if (alive) setJob(null); return }
      try {
        const v = await api.analyticsJob(id, 80); if (!alive) return
        if (v.state === 'gone') { setJob(null); setMineJob(null); return }
        setJob(v); setOpen(true)
        if (v.state !== 'running') { setMine(v.result || { error: v.state === 'cancelled' ? 'ძებნა შეჩერდა' : 'შეცდომა' }); return }
      } catch (_) {}
      if (alive) t = setTimeout(tick, 1000)
    }
    tick(); const h = () => { clearTimeout(t); tick() }
    window.addEventListener('sachoki-mine-job', h)
    return () => { alive = false; clearTimeout(t); window.removeEventListener('sachoki-mine-job', h) }
  }, [])
  const runMine = () => { setMine(null); api.analyticsMineStart(cur.ticker, cur.d, mode, cur.d0 || null, hz, tol).then(v => v.job ? setMineJob(v.job) : setMine({ error: v.error })).catch(e => setMine({ error: String(e) })) }
  const closeMine = () => { setMineJob(null); setMine(null); setJob(null) }
  const [how, setHow] = useState('any')        // range: a mark counts 'any' = anywhere in the range (window), 'last' = on the last bar
  const rangeTerm = a => (how === 'last' && a.bars.includes(rg.n - 1)) ? { atom: a.atom } : { atom: a.atom, window: rg.n - 1 }
  const selectAll = () => {
    const n = {}
    if (okRg) { rg.context.forEach(c => { n[c.atom] = { atom: c.atom, in: [c.values[rg.n - 1]] } }); rg.atoms.forEach(a => { n[a.atom] = rangeTerm(a) }) }
    else { r.context.forEach(c => { n[c.atom] = { atom: c.atom, in: [c.value] } }); r.atoms.forEach(a => { n[a.atom] = { atom: a.atom } }) }
    setSel(n)
  }
  return (
    <div className="rounded border border-sky-900/60 bg-sky-950/20 p-2 mb-3">
      <button onClick={() => setOpen(!open)} className="text-[12px] text-sky-200 font-semibold">{open ? '▾' : '▸'} 🔬 ბარიდან / დიაპაზონიდან: აირჩიე მარკები ბარიდან ან დიაპაზონიდან (Superchart-ში დააჭირე ბარს, დიაპაზონისთვის მეორეზე Shift+დაჭერა)</button>
      {open && <div className="mt-2">
        <div className="flex flex-wrap gap-2 items-center text-[12px]">
          <input value={tk} onChange={e => setTk(e.target.value.toUpperCase())} placeholder="ტიკერი" className="bg-slate-900 border border-slate-700 rounded px-2 py-0.5 w-24 font-mono" />
          <label className="text-slate-500" title="დიაპაზონის დასაწყისი (არასავალდებულო). ცარიელი = ერთი ბარი">დან <input type="date" value={d0} onChange={e => setD0(e.target.value)} className="bg-slate-900 border border-slate-700 rounded px-1" /></label>
          <label className="text-slate-500">{d0 ? 'მდე' : 'ბარი'} <input type="date" value={d} onChange={e => setD(e.target.value)} className="bg-slate-900 border border-slate-700 rounded px-1" /></label>
          {d0 && <button onClick={() => setD0('')} className="text-slate-500 hover:text-slate-300" title="დიაპაზონის მოხსნა — ერთი ბარი">✖</button>}
          <button onClick={() => load()} disabled={busy} className="px-2 py-0.5 rounded border border-slate-700 hover:bg-slate-800">{busy ? '…' : 'ჩატვირთვა'}</button>
          {r && !r.error && <span className="text-slate-400">{r.ticker} {r.d}: {r.atoms.length} მარკი{r.twins_merged ? ` (👯 ${r.twins_merged} ტყუპი სახელი გაერთიანდა)` : ''}{!r.eligible && ' · ⚠️ ეს ბარი Book21-ის სავაჭრო სამყაროში არ შედის'}</span>}
        </div>
        {r?.error && <div className="text-amber-300 text-[12px] mt-1">{r.error}</div>}
        {rg?.error && <div className="text-amber-300 text-[12px] mt-1">{rg.error}</div>}
        {okRg && <RangeGrid rg={rg} sel={sel} toggle={toggle} how={how} setHow={setHow} rangeTerm={rangeTerm} atomLabel={atomLabel} />}
        {!okR && !okRg && job && <>
          <MineProgress job={job} onStop={() => api.analyticsJobCancel(job.id).then(() => window.dispatchEvent(new Event('sachoki-mine-job')))} onClose={closeMine} />
          {mine && <MineResult m={mine} onUse={terms => onAdd(terms, true)} />}
        </>}
        {(okR || okRg) && <>
          {okR && <>
          <div className="text-[11px] text-slate-500 mt-2 mb-1">დააჭირე იმას, რისი შემოწმებაც გინდა (1-3 საუკეთესოა). ყვითელი 2021+ = ისტორია მხოლოდ 2021-07-დან.</div>
          <div className="mb-2"><span className="text-[11px] text-slate-400 mr-1">კონტექსტი:</span>{r.context.map(c => {
            const k = c.atom; const on = !!sel[k]
            return <button key={k} onClick={() => toggle(k, { atom: k, in: [c.value] })} className={`text-[11px] mr-1 mb-1 px-1.5 py-0.5 rounded border ${on ? 'bg-sky-700 border-sky-500 text-white' : 'border-slate-700 text-slate-300 hover:bg-slate-800'}`}>{c.label}: {c.text}</button>
          })}</div>
          <div className="max-h-[260px] overflow-auto space-y-1">{groups.map(([fam, xs]) => (
            <div key={fam} className="text-[11px]"><span className="text-slate-500 mr-1">{fam}</span>{xs.map(a => {
              const on = !!sel[a.atom]
              return <button key={a.atom} onClick={() => toggle(a.atom, { atom: a.atom })} title={`${a.atom}${atomLabel(a.atom).full !== atomLabel(a.atom).label ? ` · ${atomLabel(a.atom).full}` : ''} · ${a.fires.toLocaleString()} fire 2004-26${a.alias?.length ? `\n👯 იგივე სიგნალი სხვა სახელით: ${a.alias.join(', ')}` : ''}`}
                className={`font-mono mr-1 mb-1 px-1.5 py-0.5 rounded border ${on ? 'bg-sky-700 border-sky-500 text-white' : a.hist ? 'border-slate-700 text-slate-200 hover:bg-slate-800' : 'border-amber-800 text-amber-200 hover:bg-amber-950/40'}`}>{atomLabel(a.atom).label}{a.alias?.length ? <span className="opacity-60"> (={a.alias.length + 1})</span> : null}</button>
            })}</div>))}</div>
          </>}
          <div className="flex gap-2 mt-2">
            <button disabled={!picked.length} onClick={() => onAdd(picked, false)} className="text-[12px] px-2 py-1 rounded bg-sky-700 hover:bg-sky-600 disabled:opacity-40 text-white">➕ კომბინაციაში ({picked.length})</button>
            <button disabled={!picked.length} onClick={() => onAdd(picked, true)} className="text-[12px] px-2 py-1 rounded border border-sky-700 text-sky-200 hover:bg-sky-900/40 disabled:opacity-40">ჩანაცვლება და შეფასება</button>
            <button onClick={selectAll} className="ml-auto text-[12px] px-2 py-1 rounded border border-slate-700 text-slate-300 hover:bg-slate-800" title={okRg ? 'კონტექსტი (ბოლო ბარის) + დიაპაზონის ყველა მარკი' : 'კონტექსტი + ყველა მარკი ამ ბარზე'}>☑ ყველას მონიშვნა</button>
            <button disabled={!picked.length} onClick={() => setSel({})} className="text-[12px] px-2 py-1 rounded border border-slate-700 text-slate-300 hover:bg-slate-800 disabled:opacity-40">✖ მონიშვნის მოხსნა</button>
          </div>
          <div className="flex flex-wrap gap-2 items-center mt-2 pt-2 border-t border-sky-900/40">
            <button onClick={runMine} disabled={mBusy} className="text-[12px] px-2 py-1 rounded bg-amber-700 hover:bg-amber-600 disabled:opacity-50 text-white">{mBusy ? `⛏ ეძებს… ${job.pct}%` : '⛏ საუკეთესო კომბინაციის ძებნა'}</button>
            <select value={mode} onChange={e => setMode(e.target.value)} className="bg-slate-900 border border-slate-700 rounded text-[12px] px-1 py-0.5">
              <option value="20y">20 წელი: არჩევა 2004-14 → შემოწმება 2015-დღემდე (მხოლოდ 20-წლიანი მარკები)</option>
              <option value="2021">2021+: არჩევა 2021-07..2023 → შემოწმება 2024-დღემდე (ყველა მარკი)</option>
            </select>
            <select value={hz} onChange={e => setHz(e.target.value)} className="bg-slate-900 border border-slate-700 rounded text-[12px] px-1 py-0.5" title="რომელი ჰორიზონტით დალაგდეს (ცხრილში ყველა ჩანს)">
              <option value="h5">შემდეგი 5 დღე</option><option value="h10">შემდეგი 10 დღე</option><option value="h20">შემდეგი 20 დღე</option><option value="book60">Book60 (სტოპით, ≤ 60 ბარი)</option>
            </select>
            {okRg && <select value={tol} onChange={e => setTol(+e.target.value)} className="bg-slate-900 border border-slate-700 rounded text-[12px] px-1 py-0.5" title="სიგნალი თავის დღეზე ზუსტად, თუ ±1 დღით">
              <option value={1}>დღე ±1</option><option value={0}>ზუსტი დღე</option>
            </select>}
            <span className="text-[11px] text-slate-500">{okRg ? `ცხრილის ყოველი ● = (სიგნალი, დღე) + „დიაპაზონში სადმე“ + ბოლო დღის კონტექსტი → 1-, 2- და 3-იანი „კოდები“ · ~2-10 წთ, ფონურ რეჟიმში` : 'ამ ბარის მარკები + კონტექსტი → ყველა 1-, 2- და 3-იანი კომბინაცია'}</span>
          </div>
          {job && <MineProgress job={job} onStop={() => api.analyticsJobCancel(job.id).then(() => window.dispatchEvent(new Event('sachoki-mine-job')))} onClose={closeMine} />}
          {mine && <MineResult m={mine} onUse={terms => onAdd(terms, true)} />}
        </>}
      </div>}
    </div>
  )
}

function Console() {
  const [terms, setTerms] = useState([{ atom: '' }])
  const [from, setFrom] = useState('2004-01-01')
  const [to, setTo] = useState('2026-12-31')
  const [busy, setBusy] = useState(false)
  const [rep, setRep] = useState(null)
  const [ledger, setLedger] = useState([])
  const [status, setStatus] = useState(null)
  const [pendingRun, setPendingRun] = useState(false)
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
  useEffect(() => { if (pendingRun && clean.length) { setPendingRun(false); run() } }, [pendingRun, clean])
  useEffect(() => {                                                    // 📁 saved → "→ კონსოლში" hands the terms over here
    try { const v = JSON.parse(sessionStorage.getItem('analytics_terms') || 'null'); sessionStorage.removeItem('analytics_terms')
      if (Array.isArray(v) && v.length) { setTerms(v.map(t => ({ ...t }))); setTimeout(() => setPendingRun(true), 0) } } catch (_) {}
  }, [])
  const gates = status?.contract || {}
  return (
    <div className="p-4 text-slate-200 w-full">
      <div className="mb-3"><TabGuide compact icon="🧪" title="კონსოლი — ნებისმიერი კომბინაციის შემოწმება" question="რა ხდება ხოლმე, როცა ჩარტზე ჩნდება X (და Y)? როგორ მოძრაობს ფასი ამის შემდეგ 5 / 10 / 20 / 60 დღეში?"
        use={['1. დაამატე პირობა: დაწერე ნიშნის სახელი (Edge სეტაპი, Superchart-ის მარკი…) ან Superchart-ზე ბარის ღილაკით „→ კონსოლი“ — ჩაამატებს იმ ბარის ყველა ნიშანს.', '2. საჭიროებისამებრ: ლაგი (X დღით ადრე), ფანჯარა, თანმიმდევრობა („ჯერ A, მერე B“), კონტექსტი (RS, SPY, ფასის ზოლი).', '3. „შეფასება“ → ანგარიში: შედეგი h5 / h10 / h20 / Book60-ზე, წლები, ეპოქები, კომპონენტები და placebo.', '4. ეს აღწერაა, არა ვერდიქტი: თუ საინტერესოა, მთხოვე დალუქული ტესტი.']}
        how={<>მონაცემი: ანალიტიკის ლეიკი 2004-26 (ყოველი აქციის ყოველი დღე). ყოველ შემთხვევაზე — რა მოხდა შემდეგ, <T k="A">A</T>-თი (მსგავს აქციებთან შედარებით). ითვლება <b>დღეები</b>, არა ტრეიდები (ერთ დღეს 100 ერთნაირი სიგნალი = 1 დღე). <T k="placebo">placebo</T> = იგივე რაოდენობის შემთხვევითი დღეები.</>} /></div>
      <div className="flex items-center gap-3 flex-wrap mb-1">
        <h2 className="text-base font-semibold text-slate-100">🔬 Analytics · 🧪 კონსოლი</h2>
        {['bars', 'marks', 'outcomes'].map(s => gates[s] && (
          <span key={s} className={`text-[11px] px-2 py-0.5 rounded-full ${gates[s].gate === 'PASS' ? 'bg-emerald-900/70 text-emerald-200' : 'bg-red-900/70 text-red-200'}`}
            title={`${gates[s].at}${gates[s].failed?.length ? ' · ' + gates[s].failed.join(', ') : ''}`}>{s} {gates[s].gate}</span>
        ))}
        {status?.atoms && <span className="text-[11px] text-slate-500">ატომები {status.atoms.sparse.toLocaleString()} + {status.atoms.dense} · {status.atoms.built?.slice(0, 16)}</span>}
      </div>
      <p className="text-[12px] text-slate-400 mb-3 max-w-4xl">ააწყვე ნებისმიერი კომბინაცია: Superchart-ის მარკები, Edge fire-ები, ფასის გზა (P:) და კონტექსტი (C:), ლაგით, ფანჯრით ან თანმიმდევრობით. შედეგი ერთ სტანდარტულ ფორმაში მოდის და ledger-ში იწერება. ეს აღწერაა, არა ვერდიქტი: ვერდიქტს გამეორების კარიბჭე და დალუქული ტესტი წყვეტს.</p>

      <BarPicker onAdd={(picked, replace) => {
        const base = replace ? [] : terms.filter(t => t.atom || t.seq)
        const next = [...base, ...picked.map(t => ({ ...t }))]; setTerms(next.length ? next : [{ atom: '' }])
        if (replace) setTimeout(() => setPendingRun(true), 0)
      }} />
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
      {rep && !rep.error && <FmCheck expr={{ terms: clean, from, to }} />}

      <details className="mt-6">
        <summary className="cursor-pointer text-[12px] text-slate-400">📒 trial ledger — ბოლო შემოწმებები ({ledger.length})</summary>
        <div className="mt-2 space-y-1">
          {ledger.filter(l => Array.isArray(l.terms)).map((l, i) => (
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


// ─────────────────────────── 🧭 tab guides (UX phase 2, user 2026-11-05) ───────────────────────────
// question → today's answer from the tab's own live data → how to use → how it is computed
const pc = p => p == null ? '—' : `${Math.round(p * 100)}%`
function gWeather(d) {
  const rows = d?.rows || []; const strong = rows.filter(r => r.p_next6_cal >= 0.65), weak = rows.filter(r => r.p_next6_cal != null && r.p_next6_cal <= 0.35)
  const top = [...rows].filter(r => r.p_next6_cal != null).sort((a, b) => b.p_next6_cal - a.p_next6_cal).slice(0, 3)
  return { icon: '🌦', title: 'სიგნალების ამინდი', question: 'რომელი სიგნალი მუშაობს ახლა და რამდენად ვენდოთ მას მომდევნო 6 თვეში?',
    answer: rows.length ? <>{d.as_of}: {rows.length} სიგნალიდან <b className="text-emerald-300">{strong.length}</b>-ს აქვს მაღალი შანსი (≥ 65 %), რომ მომდევნო 6 თვე პლიუსში იქნება; <b className="text-red-300">{weak.length}</b>-ს — დაბალი (≤ 35 %). ყველაზე ძლიერი ახლა: {top.map(r => `${r.signal} (${pc(r.p_next6_cal)})`).join(', ')}.</> : null,
    use: ['სეტაპის აღებამდე ნახე მისი „P(6 თვე > 0)“: ≥ 65 % მწვანეა, ≤ 35 % წითელი. ეს სეტაპის ზოგადი ამინდია, არა ერთი ტრეიდის გარანტია.',
          'დააჭირე სტრიქონს → გრაფიკი: რისი სჯეროდა სისტემას ყოველ თვეს (ლურჯი) და რა მოხდა რეალურად (წერტილები).',
          '„2021+“ = ისტორია მოკლეა და in-sample — ფრთხილად. „ფაქტორის გარეშე“ ბევრად დაბალია? → სიგნალი ბაზრის ტალღაზე მიდის (მაგ. RS), თავისით კი არა.',
          'win $ / avg + / avg − / PF — იგივე ფულის ენაზე: რამდენჯერ მოიგო და რამდენს.'],
    how: <>ყოველი სიგნალის ყოველი დასრულებული ტრეიდი (<T k="book60">Book60</T>, <T k="A">A</T>). ყოველი თვის ბოლოს „დონე“ ახლდება (Kalman: იწყება ოჯახის საშუალოდან და ყოველი ახალი თვით იძვრის). შემდეგ — ალბათობა, რომ მომდევნო 6 თვის საშუალო &gt; 0; ის <b>კალიბრირებულია</b>: როცა წერს 70 %, ისტორიულად ~70 % მართლდებოდა. კლასი: static = დროში არ იცვლება, variable = იცვლება. „⚔️ ჩემპიონი“ = ტურნირში გამარჯვებული მეთოდის ალბათობა.</> }
}
function gDiff(d) {
  const r = d?.rows?.[0]
  return { icon: '📅', title: 'თარიღების შედარება', question: 'რა შეიცვალა სისტემის რწმენაში ორ თარიღს შორის — და რატომ?',
    answer: d && !d.error && r ? <>{d.a} → {d.b}: {d.signals} სიგნალიდან ალბათობა გაიზარდა <b>{d.up}</b>-ზე. ყველაზე დიდი ცვლილება: <b className="font-mono">{r.signal}</b> {pc(r.p_a)} → {pc(r.p_b)} — {r.why}.</> : null,
    use: ['აირჩიე ორი თარიღი (მაგ. თვის დასაწყისი და დღეს) → „შედარება“.',
          'სვეტი „რატომ“: ცვლილება ახალი ტრეიდებიდან მოდის, ფაქტორიდან (მთელი ბაზრის ტალღა) თუ კლასის შეცვლიდან.',
          'თუ ცვლილება ფაქტორიდანაა — სიგნალი თავად არ შეცვლილა, ბაზარი შეიცვალა.'],
    how: <>ორივე თარიღზე ვიღებთ 🌦 რწმენის ბარათს — <b>მხოლოდ იმ დღემდე ცნობილი მონაცემით</b> — და ვადარებთ ალბათობას, დონეს და „ფაქტორის გარეშე“ დონეს; ვითვლით, რამდენი ახალი ტრეიდი დასრულდა შუაში. ზემოთ — ფაქტორები ორივე თარიღზე.</> }
}
function gFactors(d) {
  const ks = d?.pct ? Object.keys(d.pct) : []; const hi = ks.sort((a, b) => d.pct[b] - d.pct[a])[0], lo = ks[ks.length - 1]
  return { icon: '🧭', title: 'ფაქტორები', question: 'რას აჯილდოებს ბაზარი ახლა — ძლიერ აქციებს, დაცემულებს, ზრდილებს, მცირეებს?',
    answer: hi ? <>ბოლო 60 დღე: ყველაზე მეტად ჯილდოვდება <b>{FNAME[hi]}</b> (20 წლის <T k="pct">{d.pct[hi]}-ე პერცენტილი</T>), ყველაზე ნაკლებად — <b>{FNAME[lo]}</b> ({d.pct[lo]}-ე).</> : null,
    use: ['RS ფაქტორი მაღალია → ყველა სიგნალი, რომელიც ძლიერ აქციებზე ზის, „უკეთ მუშაობს“ ბაზრის გამო, არა სიგნალის გამო.',
          'Reversal მაღალი = ვარდნის ყიდვის პერიოდია; Momentum მაღალი = ძლიერის ყიდვის პერიოდია.',
          'პერცენტილი = რამდენად უჩვეულოა ახლანდელი მნიშვნელობა 20 წელთან შედარებით (90+ ან 10− = უჩვეულო).'],
    how: <>ყოველ დღეს ყველა აქციის <T k="book60">Book60</T> შედეგს ვხსნით 5 თვისებით — RS, momentum (60 დღე), reversal (5 დღე), ვარდნა (60 დღე), ზომა — რეგრესიით. კოეფიციენტი = რამდენს აძლევდა ბაზარი ამ თვისებას იმ დღეს; ხაზი = 60-დღიანი საშუალო. ქვემოთ — კალიბრაცია: რამდენად მართლდება 🌦-ის ალბათობები.</> }
}
function gTournament(d) {
  return { icon: '⚔️', title: 'ტურნირი', question: 'რომელ მეთოდს ვენდოთ სიგნალის მომავლის პროგნოზისთვის — და რამდენად სანდოა „P(6 თვე > 0)“?',
    answer: d?.champion ? <>ჩემპიონი: <b className="text-amber-200">{FDESC[d.champion]?.[0] || d.champion}</b>{/NOT hold/.test(d.champion_note || '') ? <> — მაგრამ უპირატესობა <b>სუსტია</b>: Kalman-თან სხვაობა {(d.champion_note.match(/p ([\d.]+)/) || [])[1] ? `p ${(d.champion_note.match(/p ([\d.]+)/))[1]}` : ''}, 5 მეთოდის შედარების კორექციის შემდეგ ზღვარს ვერ გადის. ანუ მარტივი Kalman თითქმის ისეთივე კარგია.</> : <> — {d.champion_note}</>} 🌦-ის სვეტი „⚔️ ჩემპიონი“ მის ალბათობას აჩვენებს.</> : null,
    use: ['თუ ჩემპიონი მარტივ Kalman-ს სანდოდ ვერ სჯობს, მარტივი მეთოდი საკმარისია — რთული მოდელი ტყუილად არ გვჭირდება.',
          '„ECE კალიბრ.“ ≤ 0.03 (მწვანე) = ალბათობებს შეგიძლია ენდო როგორც ალბათობებს.',
          'წლების ცხრილი: მეთოდი, რომელიც მხოლოდ ერთ ეპოქაში იგებს, სანდო არ არის.'],
    how: <>ექვსი მეთოდი ყოველი თვის ბოლოს პროგნოზირებს ყოველი სიგნალის მომდევნო 6 თვეს — <b>მხოლოდ იმ დღემდე ცნობილი მონაცემით</b> (walk-forward). ქულები: log-score / Brier / ECE. ჩემპიონი = საუკეთესო 2017-26-ზე, თუ Kalman-ს სანდოდ სჯობს (Diebold-Mariano p &lt; 0.05).</> }
}
function gDiscovery(d, S) {
  return { icon: '⛏', title: 'აღმოჩენები', question: 'არის თუ არა ახალი, ჯერ უცნობი კომბინაცია, რომელიც ნამდვილად მუშაობს (და არა შემთხვევით)?',
    answer: S ? <>ბოლო batch ({S.batch}): <b>{S.n_eval?.toLocaleString()}</b> კომბინაცია შემოწმდა → {S.candidates} კანდიდატი → <b className={S.survivors ? 'text-emerald-300' : ''}>{S.survivors} გადარჩა</b>. {S.survivors ? '' : '0 ნორმალურია: კარიბჭე მკაცრია, რომ შემთხვევითობა არ გავიდეს.'}</> : null,
    use: ['გადარჩენილი (მწვანე სტრიქონი) = კანდიდატი, არა წესი: შემდეგ — აუდიტი → დალუქული ტესტი → forward → მხოლოდ შენი ✅-ით Brain.',
          'სვეტი „შედეგი ✖“: რომელმა პირობამ მოკლა — ასე ჩანს, რატომ არ უნდა ენდო ჩვეულებრივ „backtest-ში კარგს“.',
          'არეული მონაცემის კონტროლი: იქ არაფერი უნდა გავიდეს; თუ გადის — ძრავა გაფუჭებულია.'],
    how: <>miner-ები ეძებენ მხოლოდ DISCOVER წლებში; ყოველი კანდიდატი მოწმდება წლებზე, რომლებიც არ უნახავთ (2009-22, 7 <T k="fold">პერიოდი</T>); 2023-26 დაკეტილია. 7 პირობა: გამეორება, <T k="placebo">placebo</T>, ფაქტორის გარეშე, კომპონენტები, მრავალჯერადი ტესტი, ფასის ზოლები, junk / კუდი. ნაბიჯები დეტალურად — ქვემოთ.</> }
}
function gHome(d) {
  const fw = (Array.isArray(d?.forward) ? d.forward : []).filter(x => x.status !== 'done').sort((a, b) => (a.read_on || '').localeCompare(b.read_on || ''))[0]
  return { icon: '📰', title: 'დღევანდელი რეპორტი', question: 'რა შეიცვალა დღეს და რას უნდა მივაქციო ყურადღება?',
    answer: d ? <>{d.alerts?.length ? <b className="text-amber-200">⚠️ {d.alerts.length} ალერტი</b> : <b className="text-emerald-300">✅ ალერტი არ არის</b>}{fw ? <> · უახლოესი forward წაკითხვა: <span className="font-mono">{fw.name}</span> {fw.read_on} ({fw.days_left} დღე)</> : null}{Array.isArray(d.drift) ? <> · drift: {d.drift.length} სიგნალი ცდება თავის რწმენას</> : null}.</> : null,
    use: ['ყოველ დილით 1 წუთი: ალერტები → რწმენის დიდი ცვლილებები → forward თარიღები.',
          'ალერტი = კვლევის რიგი, არა ვაჭრობის ბრძანება — ავტომატურად არაფერი იცვლება.',
          'ჯანმრთელობა წითელია? → 🧩 ნოდები ან Brain → ჯანმრთელობა.'],
    how: <>ღამის ანალიტიკის რეპორტი: რწმენის ცვლილებები (🌦), ფაქტორები (🧭), ტურნირი (⚔️), აღმოჩენა (⛏), drift (CUSUM — სიგნალი, რომელიც რამდენიმე თვე ზედიზედ ცდება თავის რწმენას) და დალუქული forward ტესტების თარიღები. დილის 08:20-ზე A1 აგენტი ამას მოკლე რეპორტად წერს.</> }
}
function gWhy(idx) {
  const sg = idx?.signals || []; const h = sg.filter(s => s.helpers > 0).length, b = sg.filter(s => s.hurters > 0).length
  return { icon: '🔍', title: 'რატომ', question: 'რატომ მუშაობს სიგნალი ზოგჯერ და ზოგჯერ არა? — რა პირობებში უკეთესია და რა პირობებში ავნებს?',
    answer: sg.length ? <>{sg.length} სიგნალიდან <b className="text-emerald-300">{h}</b>-ს აქვს მყარი „დამხმარე“ კონტექსტი, <b className="text-red-300">{b}</b>-ს — მყარი „მავნებელი“. აირჩიე სიგნალი ქვემოთ.</> : null,
    use: ['აირჩიე სიგნალი → ▲ ეხმარება / ▼ ავნებს: რა პირობებში მუშაობს უკეთ ან უარესად (მხოლოდ 20 წელს გამეორებული).',
          'ერთი წაგებული ტრეიდის ასახსნელად: ჩაწერე ტიკერი და თარიღი → „ახსნა“.',
          '🕐 ბოლო რეჟიმი — მხოლოდ იდეაა (in-sample), არა წესი; ფილტრად გამოყენებამდე დალუქული ტესტია საჭირო.'],
    how: <>ყოველ სიგნალზე ვამოწმებთ ასობით კონტექსტს (RS, SPY, ფასის ზოლი, ბოლო მოძრაობა…): რამდენად იცვლება შედეგი (<T k="A">A</T>, ფაქტორის გარეშე), როცა კონტექსტი არის vs არ არის. ახსნად ითვლება მხოლოდ ის, რაც გამეორდა: იგივე ნიშანი 2004-08-ში და ≥ 5/7 <T k="fold">პერიოდში</T>, |ეფექტი| ≥ 0.3, მრავალჯერადი ტესტის კორექციით. „წარუმატებლობის ტიპები“ = წაგებული ტრეიდების ჯგუფები მოდელის ახსნით (SHAP).</> }
}
function NodesGuide() {
  const [d, setD] = useState(null)
  useEffect(() => { api.analyticsNodes().then(setD).catch(() => {}) }, [])
  const ns = d?.nodes || []; const fail = ns.filter(n => ['fail', 'error'].includes(n.last_run?.state)).length, never = ns.filter(n => n.age_h == null).length
  const stale = ns.filter(n => n.age_h != null && n.age_h > (n.schedule === 'შაბათობით' ? 24 * 8 : 36)).length
  return <TabGuide compact icon="🧩" title="ნოდები — ანალიტიკის მანქანა" question="როგორ მუშაობს ანალიტიკის მანქანა და ყველაფერი განახლდა თუ არა?"
    answer={ns.length ? <>{ns.length} კვანძი: <b className="text-emerald-300">{ns.length - fail - stale - never} განახლებული</b> · <b className="text-amber-300">{stale} მოძველებული</b> · <b className="text-red-300">{fail} ჩავარდნილი</b>{never ? ` · ${never} ჯერ არ გაშვებულა` : ''}.</> : null}
    use={['მწვანე = რიგზეა. ყვითელი / წითელი = დააჭირე კვანძს → რა ჩავარდა და როდის.', 'წითელი ან ძველი მონაცემი → მითხარი „data-heal“ ან ნახე Brain → ჯანმრთელობა.', 'ისარი = დამოკიდებულება: თუ ზედა კვანძი ჩავარდა, ქვემოთ ყველაფერი ძველი რჩება.']}
    how={<>ყოველ ღამე (მძიმე ნაწილი — შაბათობით) ორკესტრატორი უშვებს კვანძებს დამოკიდებულების რიგით: მონაცემი → კონტრაქტის შემოწმება (⛔ კარიბჭე: FAIL აჩერებს ყველაფერს ქვემოთ) → ატომები → შედეგები → რწმენა → ტურნირი → აღმოჩენა → რეპორტი. ⚙️ მძიმე კვანძი ერთდროულად მხოლოდ ერთი ეშვება (16 GB RAM).</>} />
}

// ─────────────────────────── 🌦 belief cards (N5.1) ───────────────────────────
function BeliefChart({ signal }) {
  const [h, setH] = useState(null)
  const box = useRef(null); const [cw, setCw] = useState(900)
  useEffect(() => { setH(null); api.analyticsBelief(signal).then(setH).catch(() => {}) }, [signal])
  useEffect(() => {  // full width: the SVG is drawn in real pixels of its container, not a scaled 900-wide viewBox
    const el = box.current; if (!el) return
    const ro = new ResizeObserver(([e]) => setCw(Math.round(e.contentRect.width))); ro.observe(el); return () => ro.disconnect()
  }, [h])
  if (!h?.rows?.length) return <div className="text-[12px] text-slate-500 p-2">იტვირთება…</div>
  const rows = h.rows; const W = Math.max(600, cw), H = 220, P = 30
  const vals = rows.flatMap(r => [r.m + 1.96 * Math.sqrt(r.v), r.m - 1.96 * Math.sqrt(r.v), r.next6]).filter(v => v != null && isFinite(v))
  const lo = Math.max(Math.min(...vals, -0.5), -6), hi = Math.min(Math.max(...vals, 0.5), 6)
  const x = i => P + i * (W - 2 * P) / Math.max(1, rows.length - 1)
  const y = v => H - P - (Math.max(lo, Math.min(hi, v)) - lo) * (H - 2 * P) / (hi - lo)
  const band = rows.map((r, i) => `${x(i)},${y(r.m + 1.96 * Math.sqrt(r.v))}`).join(' ') + ' ' + rows.map((r, i) => `${x(i)},${y(r.m - 1.96 * Math.sqrt(r.v))}`).reverse().join(' ')
  const years = rows.map((r, i) => [r.as_of.slice(0, 4), i]).filter(([yy], i, a) => i === 0 || a[i - 1][0] !== yy)
  return (
    <div ref={box} className="w-full overflow-x-auto">
      <svg viewBox={`0 0 ${W} ${H}`} width={W} height={H} className="block">
        <line x1={P} x2={W - P} y1={y(0)} y2={y(0)} stroke="#475569" strokeDasharray="4 3" />
        <polygon points={band} fill="#3987e5" opacity="0.18" />
        <polyline points={rows.map((r, i) => `${x(i)},${y(r.m)}`).join(' ')} fill="none" stroke="#3987e5" strokeWidth="2" />
        {rows.map((r, i) => r.next6 != null && <circle key={i} cx={x(i)} cy={y(r.next6)} r="2.2" fill="#94a3b8" opacity="0.7"><title>{`${r.as_of}: რეალური შემდეგი 6 თვე ${fmt(r.next6)}`}</title></circle>)}
        {rows.map((r, i) => <rect key={'h' + i} x={x(i) - 2} y={P} width="4" height={H - 2 * P} fill="transparent"><title>{`${r.as_of} · დონე ${fmt(r.m)} ± ${(1.96 * Math.sqrt(r.v)).toFixed(2)} · P(6 თვე > 0) ${r.p_next6_cal != null ? (r.p_next6_cal * 100).toFixed(0) + '%' : '—'} · ${r.cls}`}</title></rect>)}
        {years.map(([yy, i]) => <text key={yy} x={x(i)} y={H - 8} fontSize="10" fill="#94a3b8" textAnchor="middle">{yy}</text>)}
        <text x={P} y={y(0) - 4} fontSize="10" fill="#94a3b8">0</text>
      </svg>
      <div className="text-[11px] text-slate-400">ლურჯი = რისი სჯეროდა სისტემას თითო თვის ბოლოს (მხოლოდ იმ დღემდე ცნობილი მონაცემით) ± 95 %; ნაცრისფერი წერტილი = რა მოხდა რეალურად შემდეგ 6 თვეში.</div>
    </div>
  )
}

function Weather() {
  const [d, setD] = useState(null); const [asOf, setAsOf] = useState(''); const [fam, setFam] = useState(''); const [q, setQ] = useState('')
  const [sort, setSort] = useState('p_next6_cal'); const [sel, setSel] = useState(null)
  useEffect(() => { api.analyticsBeliefs({ as_of: asOf, family: fam, q, sort, limit: 300 }).then(setD).catch(() => {}) }, [asOf, fam, q, sort])
  if (d?.error) return <div className="text-red-300 text-[13px]">{d.error}</div>
  const pill = p => p == null ? 'bg-slate-800 text-slate-400' : p >= 0.65 ? 'bg-emerald-800 text-emerald-100' : p >= 0.55 ? 'bg-emerald-950 text-emerald-200' : p <= 0.35 ? 'bg-red-900 text-red-100' : p <= 0.45 ? 'bg-red-950 text-red-200' : 'bg-slate-800 text-slate-300'
  return (
    <TabGuide {...gWeather(d)}><div>
      <p className="text-[12px] text-slate-400 mb-2 max-w-4xl">ყოველ სიგნალზე სისტემის რწმენა თვის ბოლოს: Kalman-ის დონე (ოჯახის საშუალოდან დაწყებული, ყოველ თვეს დასრულებული ვაჭრობებით ახლდება), ალბათობა, რომ შემდეგი 6 თვე დადებითი იქნება (კალიბრირებული), და კლასი: <b>static</b> = დროში არ იცვლება, <b>variable</b> = იცვლება. „ფაქტორის გარეშე“ = RS / momentum / სექტორის წილის გამოკლებით.</p>
      <div className="flex flex-wrap gap-2 items-center mb-2">
        <label className="text-[12px] text-slate-400">თარიღი <input type="date" value={asOf} onChange={e => setAsOf(e.target.value)} className="bg-slate-900 border border-slate-700 rounded px-1" /></label>
        <select value={fam} onChange={e => setFam(e.target.value)} className="bg-slate-900 border border-slate-700 rounded text-[12px] px-1 py-0.5"><option value="">ყველა ოჯახი</option>{(d?.families || []).map(f => <option key={f} value={f}>{f}</option>)}</select>
        <input value={q} onChange={e => setQ(e.target.value)} placeholder="ძიება" className="bg-slate-900 border border-slate-700 rounded text-[12px] px-2 py-0.5 w-40" />
        <select value={sort} onChange={e => setSort(e.target.value)} className="bg-slate-900 border border-slate-700 rounded text-[12px] px-1 py-0.5">
          <option value="p_next6_cal">P(6 თვე &gt; 0)</option><option value="m">დონე</option><option value="m_idio">დონე ფაქტორის გარეშე</option><option value="q">ცვალებადობა</option><option value="events">მოვლენები</option>
        </select>
        <span className="text-[11px] text-slate-500">სნეპშოტი {d?.as_of} · {d?.rows?.length ?? 0} სიგნალი · ისტორია {d?.snapshots?.join(' → ')}</span>
      </div>
      {sel && <div className="rounded border border-slate-800 bg-slate-900/40 p-2 mb-2"><div className="flex items-center"><b className="text-[13px] font-mono">{sel}</b><button onClick={() => setSel(null)} className="ml-auto text-[11px] text-slate-400">✖</button></div><BeliefChart signal={sel} /></div>}
      <div className="overflow-auto max-h-[560px] rounded border border-slate-800">
        <table className="w-full text-[12px]">
          <thead className="sticky top-0 bg-slate-900 text-slate-500"><tr>{['სიგნალი', 'ოჯახი', 'P(6 თვე > 0)', '⚔️ ჩემპიონი', 'დონე ± 95 %', 'ფაქტორის გარეშე', 'კლასი', 'ცვლილება / წელი', 'დღე', 'მოვლ.', 'win', 'win $', 'avg +', 'avg −', 'payoff', 'PF', '20-წლიანი'].map(h => <th key={h} title={h === 'win' ? 'აჯობა იმავე დღის მსგავს აქციებს (A > 0)' : h === 'win $' ? 'ფულით პლიუსში დაიხურა (R > 0)' : h === 'avg +' ? 'მოგებიანი ვაჭრობების საშუალო %' : h === 'avg −' ? 'წაგებიანი ვაჭრობების საშუალო %' : h === 'payoff' ? 'avg + ÷ |avg −|' : h === 'PF' ? 'profit factor: მოგებების ჯამი ÷ |წაგებების ჯამი|; > 1 = ფულით პლიუსი' : undefined} className="px-2 py-1 text-left font-medium whitespace-nowrap">{h}</th>)}</tr></thead>
          <tbody>
            {(d?.rows || []).map(r => (
              <tr key={r.signal} onClick={() => setSel(r.signal)} className={`border-t border-slate-800 hover:bg-slate-800/40 cursor-pointer ${sel === r.signal ? 'bg-slate-800/60' : ''}`}>
                <td className="px-2 py-1 font-mono text-slate-200 max-w-[260px] truncate" title={r.signal}>{r.signal}{!r.hist20 && <span className="ml-1 text-[10px] px-1 rounded bg-amber-900/70 text-amber-200" title="ისტორია მხოლოდ 2021-07-დან: ეს ის პერიოდია, რომელზეც აპის ფუნქციების უმეტესობა შეიქმნა, ამიტომ დონე in-sample-ია, სანამ forward არ დაადასტურებს">2021+</span>}{r.stale && <span className="ml-1 text-[10px] px-1 rounded bg-slate-700 text-slate-200" title="ისტორიული Edge წიგნი 2021-09-ზე მთავრდება: ამ ბარათს ახალი მონაცემი აღარ ემატება, განუსაზღვრელობა იზრდება. დღევანდელისთვის იხილე EDGEP: ვერსია">⏸ 2021-09</span>}</td>
                <td className="px-2 py-1 text-slate-400">{r.family}</td>
                <td className="px-2 py-1"><span className={`px-1.5 rounded font-mono ${pill(r.p_next6_cal)}`}>{r.p_next6_cal != null ? (r.p_next6_cal * 100).toFixed(0) + '%' : '—'}</span></td>
                <td className="px-2 py-1"><span title={`ტურნირის ჩემპიონი ${d?.champion || ''} · ანსამბლი ${r.p_ens != null ? (r.p_ens * 100).toFixed(0) + '%' : '—'}`} className={`px-1.5 rounded font-mono ${pill(r.p_champ)}`}>{r.p_champ != null ? (r.p_champ * 100).toFixed(0) + '%' : '—'}</span></td>
                <td className={`px-2 py-1 font-mono ${tone(r.m)}`}>{fmt(r.m)} <span className="text-slate-500">± {(1.96 * Math.sqrt(r.v)).toFixed(2)}</span></td>
                <td className={`px-2 py-1 font-mono ${tone(r.m_idio)}`}>{fmt(r.m_idio)}</td>
                <td className="px-2 py-1 text-slate-400">{r.cls}</td>
                <td className="px-2 py-1 font-mono text-slate-400">{Math.sqrt(12 * r.q).toFixed(2)}</td>
                <td className="px-2 py-1 font-mono text-slate-400">{r.days}</td>
                <td className="px-2 py-1 font-mono text-slate-400">{r.events?.toLocaleString()}</td>
                <td className="px-2 py-1 font-mono text-slate-400">{(r.p_win * 100).toFixed(0)}%</td>
                <td className="px-2 py-1 font-mono text-slate-400" title="ვაჭრობა ფულით პლიუსში დაიხურა (R > 0, ბაზრის ზრდის ჩათვლით); win = აჯობა იმავე დღის მსგავს აქციებს (A > 0)">{r.p_win_abs != null ? (r.p_win_abs * 100).toFixed(0) + '%' : '—'}</td>
                <td className="px-2 py-1 font-mono text-emerald-300/80">{r.avg_win != null ? '+' + r.avg_win.toFixed(1) + '%' : '—'}</td>
                <td className="px-2 py-1 font-mono text-red-300/80">{r.avg_loss != null ? r.avg_loss.toFixed(1) + '%' : '—'}</td>
                <td className="px-2 py-1 font-mono text-slate-300">{r.payoff != null ? r.payoff.toFixed(2) : '—'}</td>
                <td className={`px-2 py-1 font-mono ${r.pf == null ? 'text-slate-500' : r.pf >= 1 ? 'text-emerald-300' : 'text-red-300'}`}>{r.pf != null ? r.pf.toFixed(2) : '—'}</td>
                <td className={`px-2 py-1 font-mono ${tone(r.longrun)}`}>{fmt(r.longrun)}</td>
              </tr>
            ))}
          </tbody>
        </table>
      </div>
    </div></TabGuide>
  )
}

// ─────────────────────────── 📅 date diff ───────────────────────────
function DateDiff() {
  const [a, setA] = useState('2025-03-31'); const [b, setB] = useState(new Date().toISOString().slice(0, 10)); const [d, setD] = useState(null); const [busy, setBusy] = useState(false)
  const run = () => { setBusy(true); api.analyticsDateDiff(a, b).then(setD).finally(() => setBusy(false)) }
  useEffect(run, [])
  const FN = { rs: 'RS', mom: 'Momentum', rev: 'Reversal', dd: 'ვარდნა', size: 'ზომა' }
  return (
    <TabGuide {...gDiff(d)}><div>
      <p className="text-[12px] text-slate-400 mb-2 max-w-4xl">რისი სჯეროდა სისტემას ერთ თარიღზე და რისი სჯერა მეორეზე: ყველაზე დიდი ცვლილებები ალბათობაში და მიზეზი (რამდენი ახალი ვაჭრობა დასრულდა შუაში, ცვლილება ფაქტორიდან მოდის თუ თავად სიგნალიდან, შეიცვალა თუ არა კლასი).</p>
      <div className="flex flex-wrap gap-2 items-center mb-3">
        <label className="text-[12px] text-slate-400">A <input type="date" value={a} onChange={e => setA(e.target.value)} className="bg-slate-900 border border-slate-700 rounded px-1" /></label>
        <label className="text-[12px] text-slate-400">B <input type="date" value={b} onChange={e => setB(e.target.value)} className="bg-slate-900 border border-slate-700 rounded px-1" /></label>
        <button onClick={run} disabled={busy} className="px-3 py-1 rounded bg-sky-700 hover:bg-sky-600 text-[12px] text-white">{busy ? '…' : 'შედარება'}</button>
        {d && !d.error && <span className="text-[12px] text-slate-400">სნეპშოტები {d.a} → {d.b} · {d.signals} სიგნალი · ალბათობა გაიზარდა {d.up}-ზე</span>}
      </div>
      {d?.error && <div className="text-red-300 text-[13px]">{d.error}</div>}
      {d && !d.error && <>
        <div className="flex flex-wrap gap-3 text-[12px] mb-3">{Object.keys(FN).map(k => (
          <div key={k} className="rounded border border-slate-800 px-2 py-1"><span className="text-slate-400">{FN[k]} (60 დ.)</span> <span className={`font-mono ${tone(d.factors_a[k])}`}>{fmt(d.factors_a[k])}</span> → <span className={`font-mono ${tone(d.factors_b[k])}`}>{fmt(d.factors_b[k])}</span></div>
        ))}</div>
        <div className="overflow-x-auto rounded border border-slate-800">
          <table className="w-full text-[12px]">
            <thead className="bg-slate-900 text-slate-500"><tr>{['სიგნალი', 'ოჯახი', 'P(6 თვე) A → B', 'დონე A → B', 'ფაქტორის გარეშე A → B', 'რატომ'].map(h => <th key={h} className="px-2 py-1 text-left font-medium">{h}</th>)}</tr></thead>
            <tbody>{d.rows.map(r => (
              <tr key={r.signal} className="border-t border-slate-800">
                <td className="px-2 py-1 font-mono text-slate-200 max-w-[240px] truncate" title={r.signal}>{r.signal}</td>
                <td className="px-2 py-1 text-slate-400">{r.family}</td>
                <td className="px-2 py-1 font-mono">{(r.p_a * 100).toFixed(0)}% → <b className={tone(r.dp)}>{(r.p_b * 100).toFixed(0)}%</b></td>
                <td className="px-2 py-1 font-mono">{fmt(r.m_a)} → <span className={tone(r.m_b)}>{fmt(r.m_b)}</span></td>
                <td className="px-2 py-1 font-mono">{fmt(r.m_idio_a)} → <span className={tone(r.m_idio_b)}>{fmt(r.m_idio_b)}</span></td>
                <td className="px-2 py-1 text-slate-400">{r.why}</td>
              </tr>))}</tbody>
          </table>
        </div>
      </>}
    </div></TabGuide>
  )
}

// ─────────────────────────── 🧭 factors ───────────────────────────
const FCOL = { rs: '#3987e5', mom: '#d95926', rev: '#199e70', dd: '#c98500', size: '#d55181' }
const FNAME = { rs: 'RS', mom: 'Momentum', rev: 'Reversal (ret5)', dd: 'ვარდნა 60 დ.', size: 'ზომა' }
function Factors() {
  const [d, setD] = useState(null)
  useEffect(() => { api.analyticsFactors('book60', 60).then(setD).catch(() => {}) }, [])
  if (!d?.rows) return <div className="text-[12px] text-slate-500">იტვირთება…</div>
  const rows = d.rows; const W = 900, H = 240, P = 34
  const vals = rows.flatMap(r => Object.keys(FCOL).map(k => r[k])).filter(v => v != null)
  const lo = Math.min(...vals), hi = Math.max(...vals)
  const x = i => P + i * (W - 2 * P) / Math.max(1, rows.length - 1); const y = v => H - P - (v - lo) * (H - 2 * P) / (hi - lo || 1)
  const years = rows.map((r, i) => [r.d.slice(0, 4), i]).filter(([yy], i, a) => i === 0 || a[i - 1][0] !== yy).filter((_, i) => i % 2 === 0)
  const c = d.calibration
  return (
    <TabGuide {...gFactors(d)}><div>
      <p className="text-[12px] text-slate-400 mb-2 max-w-4xl">ფაქტორის შედეგი = რამდენს იღებდა იმ დღეს ყველა აქცია, რომელსაც ეს თვისება ჰქონდა (Book60, ყოველდღიური cross-section რეგრესია), 60-დღიანი საშუალო. მაგალითად RS-ის ზრდა ნიშნავს, რომ ბაზარი ძლიერ აქციებს აჯილდოებს; ასეთ დროს ყველა სიგნალი, რომელიც RS-ზე ზის, „უკეთ მუშაობს“ სიგნალის გამო კი არა, ფაქტორის გამო.</p>
      <div className="flex flex-wrap gap-3 mb-2">{Object.keys(FCOL).map(k => (
        <div key={k} className="text-[12px] flex items-center gap-1"><span className="inline-block w-3 h-0.5" style={{ background: FCOL[k] }} /> <span className="text-slate-300">{FNAME[k]}</span> <span className={`font-mono ${tone(d.last[k])}`}>{fmt(d.last[k])}</span> <span className="text-slate-500">({d.pct[k]}-ე პერცენტილი)</span></div>
      ))}</div>
      <div className="overflow-x-auto"><svg viewBox={`0 0 ${W} ${H}`} className="w-full min-w-[600px]" style={{ maxHeight: 260 }}>
        <line x1={P} x2={W - P} y1={y(0)} y2={y(0)} stroke="#475569" strokeDasharray="4 3" />
        {Object.keys(FCOL).map(k => <polyline key={k} fill="none" stroke={FCOL[k]} strokeWidth="1.6" points={rows.map((r, i) => r[k] == null ? null : `${x(i)},${y(r[k])}`).filter(Boolean).join(' ')} />)}
        {years.map(([yy, i]) => <text key={yy} x={x(i)} y={H - 10} fontSize="10" fill="#94a3b8" textAnchor="middle">{yy}</text>)}
        <text x={P - 4} y={y(0) + 3} fontSize="10" fill="#94a3b8" textAnchor="end">0</text>
      </svg></div>
      {c && (
        <div className="mt-4 rounded border border-slate-800 bg-slate-900/40 p-3 text-[12px]">
          <div className="font-semibold text-slate-200 mb-1">🎯 კალიბრაცია (N5.3): „P(6 თვე &gt; 0)“ რამდენად მართლდება</div>
          <div className="text-slate-400">ECE: ნედლი {c.ece_raw_test} → კალიბრირებული <b className={c.ece_cal_test <= 0.03 ? 'text-emerald-300' : 'text-amber-300'}>{c.ece_cal_test}</b> (2017-დან, კალიბრაცია ≤ 2016-ზე ისწავლა; ზღვარი ≤ 0.03) · წყვილები {c.pairs_train?.toLocaleString()} / {c.pairs_test?.toLocaleString()} · საბაზო სიხშირე {c.base_rate_test}</div>
          <table className="mt-2 text-[12px]"><thead className="text-slate-500"><tr><th className="pr-4 text-left">ბინი</th><th className="pr-4 text-left">n</th><th className="pr-4 text-left">ნაწინასწარმეტყველები</th><th className="text-left">რეალური</th></tr></thead>
            <tbody>{(c.reliability_cal_test || []).map(([b, n, p, r]) => <tr key={b}><td className="pr-4 text-slate-400">{b}</td><td className="pr-4 font-mono">{n}</td><td className="pr-4 font-mono">{(p * 100).toFixed(0)}%</td><td className="font-mono">{(r * 100).toFixed(0)}%</td></tr>)}</tbody></table>
        </div>
      )}
    </div></TabGuide>
  )
}

// ─────────────────────────── ⚔️ forecaster tournament ───────────────────────────
const FDESC = {
  F1_static: ['სტატიკური', 'სიგნალის მთელი ისტორიის საშუალო — „20 წლის ერთი ციფრი“'],
  F2_kalman: ['Kalman (ამჟამინდელი)', 'რწმენის ბარათის დონე: ოჯახის საშუალოდან იწყება და ყოველთვიურად ახლდება'],
  F3_regime: ['რეჟიმი', 'Kalman + ის შესწორება, რაც წარსულში ამავე SPY მდგომარეობაში იყო'],
  F4_factor: ['ფაქტორი', 'Kalman + ridge: დღევანდელი ფაქტორის ფონი (RS / momentum / reversal / ვარდნა / ზომა) × სიგნალის ექსპოზიცია'],
  F5_context: ['კონტექსტი (LightGBM)', 'Kalman + ხე-მოდელი ყველა ზემოთქმულზე, ყოველ იანვარს თავიდან სწავლობს'],
  F6_ensemble: ['ანსამბლი', 'წონები იმის მიხედვით, ვინ პროგნოზირებდა უკეთ ბოლო დროს (ρ = 0.97 / თვე)'],
}
const FC = { F1_static: '#94a3b8', F2_kalman: '#3987e5', F3_regime: '#c98500', F4_factor: '#199e70', F5_context: '#d55181', F6_ensemble: '#d95926' }
function Tournament() {
  const [d, setD] = useState(null); const [sig, setSig] = useState(''); const [ser, setSer] = useState(null)
  useEffect(() => { api.analyticsTournament().then(setD).catch(() => {}) }, [])
  useEffect(() => { if (sig) api.analyticsTournament(sig).then(r => setSer(r.series)).catch(() => {}) }, [sig])
  if (d?.error) return <div className="text-red-300 text-[13px]">{d.error}</div>
  if (!d?.periods) return <div className="text-[12px] text-slate-500">იტვირთება…</div>
  const per = Object.keys(d.periods)
  const wh = d.weights_history || []; const W = 900, H = 200, P = 30
  const x = i => P + i * (W - 2 * P) / Math.max(1, wh.length - 1); const y = v => H - P - v * (H - 2 * P)
  const yrs = wh.map((r, i) => [r.as_of.slice(0, 4), i]).filter(([yy], i, a) => i === 0 || a[i - 1][0] !== yy).filter((_, i) => i % 2 === 0)
  return (
    <TabGuide {...gTournament(d)}><div>
      <p className="text-[12px] text-slate-400 mb-2 max-w-4xl">ექვსი მეთოდი ყოველი თვის ბოლოს წინასწარმეტყველებს, რას მისცემს ყოველი სიგნალი შემდეგ 6 თვეში (μ ± σ). თითოეული სწავლობს <b>მხოლოდ</b> იმ წყვილებზე, რომელთა შედეგი იმ დღისთვის უკვე ცნობილი იყო (walk-forward, lookahead არ არის). ქულა: log-score (მაღალი = უკეთესი), Brier და ECE ალბათობისთვის „6 თვე &gt; 0“. ჩემპიონი = საუკეთესო 2017-26-ზე, თუ Diebold-Mariano ტესტით Kalman-ზე სანდოდ უკეთესია (p &lt; 0.05); თუ არა, Kalman რჩება.</p>
      <div className="mb-3 text-[13px]">🏆 ჩემპიონი: <b className="text-amber-200">{FDESC[d.champion]?.[0] || d.champion}</b> <span className="text-slate-500 text-[11px]">· {d.champion_note} · აგებულია {d.built}</span></div>
      {per.map(pn => (
        <div key={pn} className="mb-3">
          <div className="text-[12px] text-slate-300 mb-1 font-semibold">{pn}{pn === '2017-26' ? ' — გადამწყვეტი პერიოდი' : ' — დათბობა / შედარება'}</div>
          <div className="overflow-x-auto rounded border border-slate-800">
            <table className="w-full text-[12px]">
              <thead className="bg-slate-900 text-slate-500"><tr>{['მეთოდი', 'რას აკეთებს', 'წყვილები', 'log-score', 'Brier', 'ECE ნედლი', 'ECE კალიბრ.', 'DM t vs Kalman', 'p'].map(h => <th key={h} className="px-2 py-1 text-left font-medium whitespace-nowrap">{h}</th>)}</tr></thead>
              <tbody>{Object.entries(d.periods[pn]).map(([f, r]) => (
                <tr key={f} className={`border-t border-slate-800 ${f === d.champion ? 'bg-amber-950/30' : ''}`}>
                  <td className="px-2 py-1 whitespace-nowrap"><span className="inline-block w-2 h-2 rounded-full mr-1" style={{ background: FC[f] }} />{FDESC[f]?.[0] || f}</td>
                  <td className="px-2 py-1 text-slate-400 max-w-[380px]">{FDESC[f]?.[1]}</td>
                  <td className="px-2 py-1 font-mono text-slate-400">{r.pairs?.toLocaleString()}</td>
                  <td className="px-2 py-1 font-mono">{r.logscore}</td>
                  <td className="px-2 py-1 font-mono">{r.brier}</td>
                  <td className="px-2 py-1 font-mono text-slate-400">{r.ece}</td>
                  <td className={`px-2 py-1 font-mono ${r.ece_cal <= 0.03 ? 'text-emerald-300' : 'text-amber-300'}`}>{r.ece_cal ?? '—'}</td>
                  <td className={`px-2 py-1 font-mono ${r.dm_t > 0 ? 'text-emerald-300' : r.dm_t < 0 ? 'text-red-300' : 'text-slate-500'}`}>{r.dm_t ?? '—'}</td>
                  <td className="px-2 py-1 font-mono text-slate-400">{r.dm_p ?? '—'}</td>
                </tr>))}</tbody>
            </table>
          </div>
        </div>
      ))}
      {d.years_vs_kalman && (() => {
        const ys = Object.keys(d.years_vs_kalman.F2_kalman || {}).sort()
        return <div className="mb-3">
          <div className="text-[12px] text-slate-300 mb-1 font-semibold">წლების მიხედვით: log-score-ის მოგება Kalman-თან შედარებით (+ = უკეთესი)</div>
          <div className="overflow-x-auto rounded border border-slate-800"><table className="text-[11px]">
            <thead className="bg-slate-900 text-slate-500"><tr><th className="px-2 py-1 text-left">მეთოდი</th>{ys.map(yy => <th key={yy} className="px-1.5 py-1 font-medium">{yy.slice(2)}</th>)}</tr></thead>
            <tbody>{Object.keys(FC).filter(f => f !== 'F2_kalman').map(f => <tr key={f} className="border-t border-slate-800"><td className="px-2 py-1 whitespace-nowrap">{FDESC[f]?.[0]}</td>{ys.map(yy => { const v = d.years_vs_kalman[f]?.[yy]; return <td key={yy} className={`px-1.5 py-1 font-mono text-center ${v > 0.005 ? 'text-emerald-300' : v < -0.005 ? 'text-red-300' : 'text-slate-500'}`}>{v == null ? '' : v.toFixed(2)}</td> })}</tr>)}</tbody>
          </table></div>
        </div>
      })()}
      {wh.length > 1 && <>
        <div className="text-[12px] text-slate-300 mt-4 mb-1 font-semibold">ანსამბლის წონები დროში (ვის ენდობოდა სისტემა)</div>
        <div className="overflow-x-auto"><svg viewBox={`0 0 ${W} ${H}`} className="w-full min-w-[600px]" style={{ maxHeight: 220 }}>
          {[0, 0.5, 1].map(v => <g key={v}><line x1={P} x2={W - P} y1={y(v)} y2={y(v)} stroke="#334155" strokeDasharray="3 3" /><text x={P - 4} y={y(v) + 3} fontSize="10" fill="#94a3b8" textAnchor="end">{v}</text></g>)}
          {Object.keys(FC).filter(f => f !== 'F6_ensemble').map(f => <polyline key={f} fill="none" stroke={FC[f]} strokeWidth="1.8" points={wh.map((r, i) => `${x(i)},${y(r[f] || 0)}`).join(' ')} />)}
          {yrs.map(([yy, i]) => <text key={yy} x={x(i)} y={H - 8} fontSize="10" fill="#94a3b8" textAnchor="middle">{yy}</text>)}
        </svg></div>
      </>}
      <div className="mt-4 flex gap-2 items-center"><span className="text-[12px] text-slate-400">ერთი სიგნალის პროგნოზები vs რეალური:</span><input value={sig} onChange={e => setSig(e.target.value)} placeholder="მაგ. sig_best" className="bg-slate-900 border border-slate-700 rounded text-[12px] px-2 py-0.5 w-56 font-mono" /></div>
      {ser?.length > 0 && (() => {
        const ks = Object.keys(FC); const vs = ser.flatMap(r => [...ks.map(k => r[k]), r.y]).filter(v => v != null)
        const lo = Math.min(...vs), hi = Math.max(...vs); const xs = i => P + i * (W - 2 * P) / Math.max(1, ser.length - 1); const ys = v => H - P - (v - lo) * (H - 2 * P) / (hi - lo || 1)
        return <div className="overflow-x-auto"><svg viewBox={`0 0 ${W} ${H}`} className="w-full min-w-[600px]" style={{ maxHeight: 220 }}>
          <line x1={P} x2={W - P} y1={ys(0)} y2={ys(0)} stroke="#475569" strokeDasharray="4 3" />
          {ks.map(k => <polyline key={k} fill="none" stroke={FC[k]} strokeWidth="1.4" points={ser.map((r, i) => r[k] == null ? null : `${xs(i)},${ys(r[k])}`).filter(Boolean).join(' ')} />)}
          {ser.map((r, i) => r.y == null ? null : <circle key={i} cx={xs(i)} cy={ys(r.y)} r="2.2" fill="#e2e8f0" />)}
        </svg><div className="text-[11px] text-slate-500">თეთრი წერტილები = რეალური 6-თვიანი შედეგი; ხაზები = თითოეული მეთოდის პროგნოზი იმ თარიღზე</div></div>
      })()}
    </div></TabGuide>
  )
}

// ─────────────────────────── ⛏ discovery ───────────────────────────
const GATES = [['g1', '1 გამეორება', 'validate fold-ების ≥ 70 %-ში იგივე ნიშანი (≥ 3 fold), pooled I* ≥ +0.3'], ['g3', '3 ფაქტორის გარეშე', 'A_idio ≥ +0.2'],
  ['g4', '4 კომპონენტები', 'ყოველი ნაწილის მოხსნა ამცირებს შედეგს'], ['g6', '6 ფასის ზოლები', '≥ 2 ზოლში იგივე ნიშანი'],
  ['g7', '7 junk / კუდი', 'J0-ზე და 1/99 %-ით შეკვეცილზეც იგივე ნიშანი'], ['g2', '2 placebo', 'დროში ციკლური ძვრა 200× → p < 0.01'], ['g5', '5 მრავალჯ. ტესტი', 'Romano-Wolf p < 0.05 ყველა კანდიდატზე ერთად (block bootstrap); batch PBO ≤ 0.3']]
const MINER = { A: 'A beam', B: 'B ხეები', C: 'C თანმიმდ.' }
// how the discovery engine works — the pipeline in plain Georgian + the real-vs-shuffled funnel of the selected batch
const STEPS = [
  ['📥', 'მონაცემი', '2004-22 ყოველი აქციის ყოველი დღე: ~2,100 Superchart მარკი, Edge fire-ები, ფასის გზა, კონტექსტი. 2023-26 დაკეტილია (HOLDOUT): ძრავა მას ვერ ხედავს.'],
  ['⛏', '3 miner ეძებს', 'A: სიგნალს თითო-თითოდ უმატებს პირობას (სიღრმე ≤ 4). B: LightGBM-ის ხეებიდან წესები. C: „ჯერ A, მერე B“ თანმიმდევრობები. თითოეული მხოლოდ DISCOVER წლებში ეძებს, 7 მოძრავ ფანჯარაში.'],
  ['🚪', '7 პირობის კარიბჭე', 'ყოველი კანდიდატი მოწმდება იმ წლებზე, რომლებიც miner-ს არ უნახავს (2009-22, 7 ორწლიანი fold), და კიდევ 6 პირობით. ერთი პირობის ჩავარდნა = კანდიდატი მოკლულია.'],
  ['🧪', 'უარყოფითი კონტროლი', 'იგივე ძრავა ეშვება მონაცემზე, სადაც შედეგები ყოველი დღის შიგნით აირია. იქ არაფერი უნდა გავიდეს. თუ გადის, კარიბჭე გაფუჭებულია.'],
  ['🗡📜', 'აუდიტი → დალუქული ტესტი', 'გადარჩენილს სკეპტიკოსი (A5) ცდის მოკვლას, მერე გეგმა ილუქება და 2023-26 HOLDOUT ერთხელ იკითხება, შემდეგ forward.'],
  ['🤖', 'Brain მხოლოდ ✅-ით', 'forward-ით დადასტურებული წინადადებად მიდის. მაგალითი: S2D bear rally → HOLDOUT −1.83 → Brain ×0.5 → forward 2027-08-02.'],
]
function DiscoveryExplainer({ d, S }) {
  const real = d.funnel_cum || [], sh = d.funnel_cum_shuffled || [], SS = d.shuffled_summary
  const max = Math.max(1, ...real.map(r => r[1]))
  return (
    <div className="mb-4 space-y-3">
      <div className="grid md:grid-cols-3 lg:grid-cols-6 gap-2">{STEPS.map(([ic, t, x], i) => (
        <div key={t} className="rounded border border-slate-800 bg-slate-900/40 p-2 text-[11px] leading-snug"><div className="text-[12px] font-semibold text-slate-200 mb-1">{i + 1}. {ic} {t}</div><div className="text-slate-400">{x}</div></div>))}</div>
      {real.length > 0 && <div className="rounded border border-slate-800 p-2">
        <div className="text-[12px] font-semibold text-slate-200 mb-1">ბოლო batch სიტყვებით</div>
        <div className="text-[12px] text-slate-300 mb-2">{S.n_eval?.toLocaleString()} კომბინაცია შემოწმდა → {real[0][1]} მივიდა კარიბჭემდე → {real[1]?.[1]} გამეორდა ახალ წლებში → <b>{real[real.length - 1][1]} გადარჩა</b>.
          {sh.length > 0 && <> იგივე ძრავა არეულ მონაცემზე: {SS?.n_eval?.toLocaleString()} ცდა → {sh[1]?.[1]} გამეორდა → {sh[sh.length - 1][1]} გადარჩა. <span className="text-emerald-300">ანუ რაც რეალურ მონაცემზე გადის, ხმაური არ არის.</span></>}</div>
        <table className="text-[12px] w-full max-w-3xl"><thead className="text-slate-500"><tr><th className="text-left">ეტაპი (რიგით)</th><th className="text-left w-1/2">რეალური</th><th className="text-left">არეული (კონტროლი)</th></tr></thead>
          <tbody>{real.map(([lab, n], i) => (
            <tr key={lab}><td className="pr-3 py-0.5 text-slate-300 whitespace-nowrap">{lab}</td>
              <td className="pr-3"><div className="flex items-center gap-2"><div className="h-2.5 rounded bg-sky-600" style={{ width: `${Math.max(2, 100 * Math.sqrt(n / max))}%` }} /><span className="font-mono text-slate-200">{n}</span></div></td>
              <td className="font-mono text-slate-400">{sh[i]?.[1] ?? '—'}</td></tr>))}</tbody></table>
        <div className="text-[11px] text-slate-500 mt-1">ზოლის სიგრძე ფესვურ მასშტაბშია, რომ მცირე რიცხვებიც ჩანდეს. SPA p {S.spa_p ?? '—'} (რეალური) vs {SS?.spa_p ?? '—'} (არეული): ჯობია თუ არა საუკეთესო კანდიდატი ნულს ყველა ცდის გათვალისწინებით.</div>
      </div>}
      <div className="rounded border border-amber-800/50 bg-amber-950/20 p-2 text-[12px] text-amber-100/90">ამ ძრავამ ჯერ ერთი რეალური შედეგი მოიტანა: 11 veto, რომლებმაც placebo-ს ჩათვლით ყველა პირობა გაიარეს, Romano-Wolf-ზე კი ზღვარზე ჩავარდნენ, წავიდა დალუქულ HOLDOUT ტესტზე (VETO_HOLDOUT_V1). დადასტურდა 1: S2D bear rally (−1.83). დანარჩენი შეიძლება მხოლოდ ერთ ეპოქაში მუშაობდა (G3 ოჯახი 2022-ის შემდეგ შებრუნდა). ამიტომაა ეს ნაბიჯები: ნაპოვნი ≠ დადასტურებული.</div>
    </div>
  )
}

function Discovery() {
  const [d, setD] = useState(null); const [b, setB] = useState(''); const [only, setOnly] = useState(false)
  useEffect(() => { api.analyticsDiscovery(b).then(setD).catch(() => {}) }, [b])
  if (d?.error) return <div className="text-red-300 text-[13px]">{d.error}</div>
  if (!d) return <div className="text-[12px] text-slate-500">იტვირთება…</div>
  if (!d.batches?.length) return <div className="text-[12px] text-slate-400">აღმოჩენის batch ჯერ არ გაშვებულა.</div>
  const S = d.batches.find(x => x.batch === d.batch) || d.batches[0]
  const rows = (d.rows || []).filter(r => !only || r.survivor)
  return (
    <TabGuide {...gDiscovery(d, S)}><div>
      <p className="text-[12px] text-slate-400 mb-2 max-w-4xl">miner-ები ეძებენ კომბინაციებს ჩვენი ვარაუდების გარეშე და მხოლოდ DISCOVER ფანჯარაში (2004-დან). შემდეგ ყოველი კანდიდატი მოწმდება იმ VALIDATE წლებზე, რომლებიც miner-ს არ უნახავს (2009-22, 7 fold); 2023-26 HOLDOUT-ს არავინ ეხება. კარიბჭის 7 პირობა თანმიმდევრობით კლავს კანდიდატებს. რიცხვები = Book60 A (უჯრის საშუალოზე ზემოთ), დღის საშუალო, pp.</p>
      <div className="flex flex-wrap gap-2 items-center mb-2 text-[12px]">
        <select value={d.batch || ''} onChange={e => setB(e.target.value)} className="bg-slate-900 border border-slate-700 rounded px-1 py-0.5">{d.batches.map(x => <option key={x.batch} value={x.batch}>{x.batch}{x.shuffled ? ' (უარყოფითი კონტროლი)' : ''}</option>)}</select>
        <span className="text-slate-400">ცდები <b className="text-slate-200">{S.n_eval?.toLocaleString()}</b> · კანდიდატები <b className="text-slate-200">{S.candidates}</b> · გადარჩენილი <b className={S.survivors ? 'text-emerald-300' : 'text-slate-200'}>{S.survivors}</b> · PBO {S.pbo ?? '—'} · SPA p {S.spa_p != null ? S.spa_p.toFixed(3) : '—'} · RW {S.rw_n ?? '—'} · FDR {S.bh_n ?? '—'} · {Math.round((S.seconds || 0) / 60)} წთ</span>
        <label className="ml-2 text-slate-400"><input type="checkbox" checked={only} onChange={e => setOnly(e.target.checked)} /> მხოლოდ გადარჩენილი</label>
      </div>
      <DiscoveryExplainer d={d} S={S} />
      <div className="overflow-auto max-h-[620px] rounded border border-slate-800">
        <table className="w-full text-[12px]">
          <thead className="sticky top-0 bg-slate-900 text-slate-500"><tr>{['კომბინაცია', 'miner', 'მხარე', 'ნაპოვნია', 'validate fold-ები', 'I* (A)', 'A_idio', 'J0 / შეკვ.', 'ზოლები', 'placebo p', 'RW p', 'BH q', 'შედეგი'].map(h => <th key={h} className="px-2 py-1 text-left font-medium whitespace-nowrap">{h}</th>)}</tr></thead>
          <tbody>{rows.map(r => (
            <tr key={r.id} className={`border-t border-slate-800 ${r.survivor ? 'bg-emerald-950/40' : ''}`}>
              <td className="px-2 py-1 font-mono text-slate-200 max-w-[420px]" title={r.id}><div className="truncate">{r.label}</div></td>
              <td className="px-2 py-1 text-slate-400 whitespace-nowrap">{MINER[r.miner] || r.miner} · {r.kind}</td>
              <td className="px-2 py-1">{r.side > 0 ? <span className="text-emerald-300">▲ booster</span> : <span className="text-red-300">▼ veto</span>}</td>
              <td className="px-2 py-1 font-mono text-slate-400" title="პირველი fold, სადაც miner-მა იპოვა · რამდენ fold-ში">f{r.k0} · {r.found_in}×</td>
              <td className="px-2 py-1 font-mono whitespace-nowrap">{(r.folds_val || []).map((x, i) => <span key={i} className={`mr-1 ${x * r.side > 0 ? 'text-emerald-300' : 'text-red-300'}`}>{x == null ? '·' : x.toFixed(1)}</span>)}<span className="text-slate-500">{r.agree}/{r.n_oos}</span></td>
              <td className={`px-2 py-1 font-mono ${tone(r.Istar_A)}`}>{fmt(r.Istar_A)}</td>
              <td className={`px-2 py-1 font-mono ${tone(r.I_idio)}`}>{fmt(r.I_idio)}</td>
              <td className="px-2 py-1 font-mono text-slate-400">{r.I_J0 != null ? `${fmt(r.I_J0)} / ${fmt(r.I_wins)}` : ''}</td>
              <td className="px-2 py-1 font-mono text-slate-400">{r.bands ? Object.entries(JSON.parse(r.bands)).map(([k, v]) => `${['<21', '21-89', '≥89'][k]} ${v > 0 ? '+' : ''}${v}`).join(' · ') : ''}</td>
              <td className="px-2 py-1 font-mono text-slate-400">{r.p_placebo != null ? r.p_placebo.toFixed(3) : ''}</td>
              <td className={`px-2 py-1 font-mono ${r.rw_p != null && r.rw_p < 0.05 ? 'text-emerald-300' : 'text-slate-400'}`} title="Romano-Wolf: ალბათობა, რომ ამდენი კანდიდატიდან ერთ-ერთი შემთხვევით მიაღწევდა ამას (FWER)">{r.rw_p != null ? r.rw_p.toFixed(3) : ''}</td>
              <td className="px-2 py-1 font-mono text-slate-400" title="Benjamini-Hochberg: ცრუ აღმოჩენების მოსალოდნელი წილი ამ ზღვარზე (FDR)">{r.bh_q != null ? r.bh_q.toFixed(3) : ''}</td>
              <td className="px-2 py-1 whitespace-nowrap">{r.survivor ? <b className="text-emerald-300">✅ გადარჩა</b> : <span className="text-slate-500">✖ {GATES.find(g => g[0] === r.killed_by)?.[1] || r.killed_by}</span>}</td>
            </tr>))}</tbody>
        </table>
      </div>
    </div></TabGuide>
  )
}

// ─────────────────────────── 🏠 home (N7.3 daily report) ───────────────────────────
function Home({ onGo }) {
  const [d, setD] = useState(null); const [busy, setBusy] = useState(false)
  const load = (rb = false) => { setBusy(true); api.analyticsHome(rb).then(setD).catch(e => setD({ error: String(e) })).finally(() => setBusy(false)) }
  useEffect(() => load(false), [])
  if (d?.error) return <div className="text-red-300 text-[13px]">{d.error}</div>
  if (!d) return <div className="text-[12px] text-slate-500">იტვირთება…</div>
  const FN = { rs: 'RS', mom: 'Momentum', rev: 'Reversal', dd: 'ვარდნა', size: 'ზომა' }
  const mv = d.moves || {}; const fw = (Array.isArray(d.forward) ? d.forward : []).filter(x => x.status !== 'done'); const h = d.health || {}
  return (
    <div className="space-y-4"><AnalyticsMap onGo={onGo} /><TabGuide {...gHome(d)}><div className="space-y-4">
      <div className="flex items-center gap-3"><b className="text-slate-100 text-[14px]">ანალიტიკის დღე · {d.date}</b><span className="text-[11px] text-slate-500">აგებულია {d.built}</span>
        <button onClick={() => load(true)} disabled={busy} className="ml-auto text-[12px] px-2 py-0.5 rounded border border-slate-700 hover:bg-slate-800">{busy ? '…' : '↻ თავიდან'}</button></div>
      <div className={`rounded border p-2 text-[12px] ${d.alerts?.length ? 'border-amber-700 bg-amber-950/30' : 'border-emerald-800 bg-emerald-950/20'}`}>
        <div className="font-semibold mb-1">{d.alerts?.length ? `⚠️ ალერტები (${d.alerts.length})` : '✅ ალერტები არ არის'}</div>
        {(d.alerts || []).map((a, i) => <div key={i} className="text-slate-300">• {a}</div>)}
        <div className="text-[11px] text-slate-500 mt-1">ალერტი = კვლევის რიგი. ავტომატურად არაფერი იცვლება.</div>
      </div>
      {mv.rows && <div>
        <div className="text-[12px] text-slate-300 font-semibold mb-1">რწმენის ყველაზე დიდი ცვლილებები ({mv.a} → {mv.b})</div>
        <div className="overflow-x-auto rounded border border-slate-800"><table className="w-full text-[12px]"><tbody>{mv.rows.slice(0, 5).map(r => (
          <tr key={r.signal} className="border-t border-slate-800"><td className="px-2 py-1 font-mono text-slate-200">{r.signal}</td>
            <td className="px-2 py-1 font-mono">{(r.p_a * 100).toFixed(0)}% → <b className={tone(r.dp)}>{(r.p_b * 100).toFixed(0)}%</b></td><td className="px-2 py-1 text-slate-400">{r.why}</td></tr>))}</tbody></table></div>
      </div>}
      <div className="grid md:grid-cols-3 gap-3 text-[12px]">
        <div className="rounded border border-slate-800 p-2"><div className="font-semibold text-slate-300 mb-1">🧭 ფაქტორები (60 დღე)</div>
          {d.factors?.last && Object.keys(FN).map(k => <div key={k} className="flex justify-between"><span className="text-slate-400">{FN[k]}</span><span><span className={`font-mono ${tone(d.factors.last[k])}`}>{fmt(d.factors.last[k])}</span> <span className="text-slate-500">p{d.factors.pct[k]}</span></span></div>)}</div>
        <div className="rounded border border-slate-800 p-2"><div className="font-semibold text-slate-300 mb-1">⚔️ ტურნირი · ⛏ აღმოჩენა</div>
          {d.tournament && <div className="text-slate-400">ჩემპიონი <b className="text-amber-200">{d.tournament.champion}</b></div>}
          {d.discovery && <div className="text-slate-400">batch {d.discovery.batch} · კანდიდატები {d.discovery.candidates} · გადარჩენილი <b className="text-slate-200">{d.discovery.survivors}</b> · SPA p {d.discovery.spa_p}</div>}</div>
        <div className="rounded border border-slate-800 p-2"><div className="font-semibold text-slate-300 mb-1">🩺 ჯანმრთელობა</div>
          {Object.entries(h.contract || {}).map(([k, v]) => <div key={k} className="flex justify-between"><span className="text-slate-400">contract {k}</span><span className={v.gate === 'PASS' ? 'text-emerald-300' : 'text-red-300'}>{v.gate}</span></div>)}
          <div className="text-slate-400">ლეიკის ბოლო დღე {h.lake_last_day} · RAM {h.ram_free_pct}% · დისკი {h.disk_free_gb} GB</div></div>
      </div>
      {Array.isArray(d.drift) && d.drift.length > 0 && <div>
        <div className="text-[12px] text-slate-300 font-semibold mb-1">📉 drift: სიგნალები, რომლებიც რწმენას მკვეთრად ცდებიან (CUSUM)</div>
        <div className="flex flex-wrap gap-1">{d.drift.slice(0, 20).map(x => <span key={x.signal} className={`text-[11px] px-1.5 py-0.5 rounded border ${x.direction.startsWith('worse') ? 'border-red-800 text-red-200' : 'border-emerald-800 text-emerald-200'}`} title={`CUSUM ${x.cusum} · ბოლო 12 z ${x.mean_z_last12}`}>{x.signal} {x.direction.startsWith('worse') ? '▼' : '▲'}</span>)}</div>
      </div>}
      {fw.length > 0 && <div>
        <div className="text-[12px] text-slate-300 font-semibold mb-1">⏳ forward წაკითხვები (დალუქული; თარიღამდე სკრიპტი არ ეშვება)</div>
        <table className="text-[12px]"><tbody>{fw.map(x => <tr key={x.name}><td className="pr-4 font-mono text-slate-200">{x.name}</td><td className="pr-4 text-slate-400">{x.read_on}</td><td className={`pr-4 ${x.status === 'DUE' ? 'text-amber-300' : 'text-slate-500'}`}>{x.status} · {x.days_left} დღე</td><td className="text-slate-500 font-mono">{x.seal}</td></tr>)}</tbody></table>
      </div>}
    </div></TabGuide></div>
  )
}

// ─────────────────────────── 🔍 why (N4.4 + N5.4) ───────────────────────────
function Why() {
  const [idx, setIdx] = useState(null); const [sig, setSig] = useState(''); const [card, setCard] = useState(null)
  const [tk, setTk] = useState(''); const [dd, setDd] = useState(''); const [ex, setEx] = useState(null)
  useEffect(() => { api.analyticsWhy().then(setIdx).catch(() => {}) }, [])
  useEffect(() => { if (sig) { setCard(null); setEx(null); api.analyticsWhy(sig).then(r => setCard(r.card)).catch(() => {}) } }, [sig])
  const Ctx = ({ rows, good }) => rows?.length ? <table className="w-full text-[12px]"><thead className="text-slate-500"><tr><th className="text-left px-2">კონტექსტი</th><th className="text-left px-2">fire-ების წილი</th><th className="text-left px-2">interaction (A_idio)</th><th className="text-left px-2">A</th><th className="text-left px-2">validate fold-ები</th></tr></thead>
    <tbody>{rows.map(r => <tr key={r.label} className="border-t border-slate-800"><td className="px-2 py-1 font-mono">{r.label}</td><td className="px-2 py-1 text-slate-400">{(r.share * 100).toFixed(0)}%</td>
      <td className={`px-2 py-1 font-mono ${tone(r.I)}`}>{fmt(r.I)}</td><td className={`px-2 py-1 font-mono ${tone(r.I_A)}`}>{fmt(r.I_A)}</td>
      <td className="px-2 py-1 font-mono">{(r.folds || []).map((x, i) => <span key={i} className={`mr-1 ${x == null ? 'text-slate-600' : (x > 0) === good ? 'text-emerald-300' : 'text-red-300'}`}>{x == null ? '·' : x.toFixed(1)}</span>)} <span className="text-slate-500">{r.agree}/7</span></td></tr>)}</tbody></table>
    : <div className="text-[12px] text-slate-500">არცერთი გამეორებული კონტექსტი</div>
  return (
    <TabGuide {...gWhy(idx)}><div>
      <p className="text-[12px] text-slate-400 mb-2 max-w-4xl">რატომ მუშაობს სიგნალი ზოგ fire-ზე და ზოგზე არა. ნაჩვენებია მხოლოდ ის კონტექსტები, რომლებიც <b>გამეორდა</b>: იგივე ნიშანი 2004-08-ში და 7 validate fold-იდან ≥ 5-ში, |ეფექტი| ≥ 0.3, FDR q &lt; 0.05. დანარჩენი ახსნად არ ითვლება. ისწავლა 2004-22-ზე, HOLDOUT-ის გარეშე.</p>
      <select value={sig} onChange={e => setSig(e.target.value)} className="bg-slate-900 border border-slate-700 rounded text-[12px] px-1 py-0.5 mb-3"><option value="">აირჩიე სიგნალი…</option>
        {(idx?.signals || []).map(s => <option key={s.signal} value={s.signal}>{s.signal} · {s.helpers}▲ {s.hurters}▼ · {s.types} ტიპი{s.recent != null ? ` · 🕐 ${s.recent}` : ''}</option>)}</select>
      {card && <div className="space-y-3">
        <div className="text-[12px] text-slate-400">2004-22: {card.fires_2004_22.toLocaleString()} fire · {card.days} დღე · A {fmt(card.level_A)} · ფაქტორის გარეშე {fmt(card.level_idio)} · შემოწმდა {card.contexts_tested} კონტექსტი</div>
        <div><div className="text-[12px] font-semibold text-emerald-300 mb-1">▲ ეხმარება</div><Ctx rows={card.helpers} good={true} /></div>
        <div><div className="text-[12px] font-semibold text-red-300 mb-1">▼ ავნებს</div><Ctx rows={card.hurters} good={false} /></div>
        {card.recent && <div className="rounded border border-amber-800/60 bg-amber-950/10 p-2">
          <div className="text-[12px] font-semibold text-amber-200">🕐 ბოლო რეჟიმი {card.recent.window} · IN-SAMPLE · დაუდასტურებელი</div>
          <div className="text-[11px] text-amber-100/70 mb-2">აქ ჩანს, რა მუშაობს ბოლო წლებში: 2023-26 HOLDOUT და 2021-ის შემდეგ შექმნილი მარკებიც შედის. პირობა: |ეფექტი| ≥ 0.3, ≥ 70 % წლებში იგივე ნიშანი, FDR q &lt; 0.05. ეს <b>ახსნაში არ შედის</b> და მხოლოდ forward ტესტით დადასტურდება. {card.recent.prod_code ? `სიგნალი: ისტორიული fire-ები 2021-09-მდე + prod კოდი ${card.recent.prod_code}.` : ''} fire-ები {card.recent.fires?.toLocaleString()} · A {fmt(card.recent.level_A)}</div>
          {['helpers', 'hurters'].map(k => (card.recent[k] || []).length > 0 && <table key={k} className="w-full text-[12px] mb-2"><thead className="text-slate-500"><tr><th className="text-left px-2">{k === 'helpers' ? '▲ ეხმარება' : '▼ ავნებს'}</th><th className="text-left px-2">წილი</th><th className="text-left px-2">interaction</th><th className="text-left px-2">წლები 2017 →</th></tr></thead>
            <tbody>{card.recent[k].map(r => <tr key={r.label} className="border-t border-slate-800"><td className="px-2 py-1 font-mono">{r.label}{r.new_mark && <span className="ml-1 text-[10px] px-1 rounded bg-amber-900/70 text-amber-200">2021+</span>}</td>
              <td className="px-2 py-1 text-slate-400">{(r.share * 100).toFixed(0)}%</td><td className={`px-2 py-1 font-mono ${tone(r.I)}`}>{fmt(r.I)}</td>
              <td className="px-2 py-1 font-mono">{Object.values(r.years || {}).map((x, i) => <span key={i} className={`mr-1 ${x == null ? 'text-slate-600' : (x > 0) === (r.I > 0) ? 'text-emerald-300' : 'text-red-300'}`}>{x == null ? '·' : x.toFixed(1)}</span>)} <span className="text-slate-500">{r.agree}/{r.n_years}</span></td></tr>)}</tbody></table>)}
          {!(card.recent.helpers?.length || card.recent.hurters?.length) && <div className="text-[12px] text-slate-500">ბოლო რეჟიმშიც არცერთი მყარი კონტექსტი.</div>}
        </div>}
        {card.failure_types?.length > 0 && <div><div className="text-[12px] font-semibold text-slate-300 mb-1">წარუმატებლობის ტიპები (წაგებული fire-ების SHAP-ის კლასტერები, k = {card.k})</div>
          <table className="w-full text-[12px]"><tbody>{card.failure_types.map(t => <tr key={t.type} className="border-t border-slate-800">
            <td className="px-2 py-1 text-slate-400">{(t.share_of_failures * 100).toFixed(0)}%</td>
            <td className="px-2 py-1">{t.rule ? <span className="font-mono">{t.rule.label}</span> : <span className="text-slate-500">ზოგადი ხმაური: გამეორებული კონტექსტი არ აქვს</span>}</td>
            <td className="px-2 py-1 text-slate-400">{t.rule ? `${t.rule.replicated ? '✅' : '✖'} ${t.rule.neg_folds}/7 fold-ში უარესი` : ''}</td>
            <td className="px-2 py-1 text-slate-500 font-mono">{(t.examples || []).map(e => `${e.ticker || ''} ${e.d} (${e.A_idio})`).join(' · ')}</td></tr>)}</tbody></table></div>}
        {card.model && <div className="rounded border border-slate-800 p-2">
          <div className="text-[12px] font-semibold text-slate-300 mb-1">ერთი fire-ის ახსნა</div>
          <div className="flex gap-2 items-center text-[12px]"><input value={tk} onChange={e => setTk(e.target.value.toUpperCase())} placeholder="ტიკერი" className="bg-slate-900 border border-slate-700 rounded px-2 py-0.5 w-24 font-mono" />
            <input type="date" value={dd} onChange={e => setDd(e.target.value)} className="bg-slate-900 border border-slate-700 rounded px-1" />
            <button onClick={() => api.analyticsWhyExplain(sig, tk, dd).then(setEx)} className="px-2 py-0.5 rounded bg-sky-700 hover:bg-sky-600 text-white">ახსნა</button>
            <span className="text-slate-500">მოდელის rank IC 2017-22: {card.model.test_rank_ic_2017_22}</span></div>
          {ex && (ex.error ? <div className="text-amber-300 text-[12px] mt-1">{ex.error}</div> : <div className="mt-2 text-[12px]">
            <div className="text-slate-200">{ex.text}</div>{ex.fired_here === false && <div className="text-amber-300">⚠️ ამ ბარზე ეს სიგნალი არ ყოფილა: ახსნა ჰიპოთეტურია</div>}
          </div>)}
        </div>}
      </div>}
    </div></TabGuide>
  )
}

// ─────────────────────────── 🧩 nodes (the DAG, live) ───────────────────────────
function Nodes() {
  const [d, setD] = useState(null); const [sel, setSel] = useState(null)
  useEffect(() => { api.analyticsNodes().then(setD).catch(() => {}); const t = setInterval(() => api.analyticsNodes().then(setD).catch(() => {}), 60000); return () => clearInterval(t) }, [])
  if (d?.error) return <div className="text-red-300 text-[13px]">{d.error}</div>
  if (!d?.nodes) return <div className="text-[12px] text-slate-500">იტვირთება…</div>
  const cols = {}; d.nodes.forEach(n => { (cols[n.depth] = cols[n.depth] || []).push(n) })
  const BW = 150, BH = 46, GX = 36, GY = 14, P = 10
  const pos = {}; Object.entries(cols).forEach(([c, ns]) => ns.forEach((n, i) => { pos[n.id] = { x: P + Number(c) * (BW + GX), y: P + i * (BH + GY) } }))
  const W = P * 2 + (Math.max(...Object.keys(cols).map(Number)) + 1) * (BW + GX), H = P * 2 + Math.max(...Object.values(cols).map(v => v.length)) * (BH + GY)
  const color = n => n.last_run?.state === 'fail' || n.last_run?.state === 'error' ? '#7f1d1d' : n.age_h == null ? '#334155' : n.age_h <= (n.schedule === 'შაბათობით' ? 24 * 8 : 36) ? '#064e3b' : '#78350f'
  const S = sel && d.nodes.find(n => n.id === sel)
  return (
    <div>
      <p className="text-[12px] text-slate-400 mb-2 max-w-4xl">ანალიტიკის ცენტრის კვანძები: ისარი = დამოკიდებულება. მწვანე = ახლახან განახლდა, ყვითელი = მოძველდა, წითელი = ბოლო გაშვება ჩავარდა, ნაცრისფერი = ჯერ არ გაშვებულა. ⛔ = კარიბჭე (FAIL აჩერებს ქვემოთ ყველაფერს), ⚙️ = მძიმე (ერთდროულად მხოლოდ ერთი). დააჭირე კვანძს დეტალებისთვის. გვერდი ყოველ წუთს ახლდება.</p>
      <div className="overflow-x-auto rounded border border-slate-800 bg-slate-950/40"><svg viewBox={`0 0 ${W} ${H}`} style={{ width: W, maxWidth: 'none' }}>
        <defs><marker id="ar" markerWidth="8" markerHeight="8" refX="7" refY="4" orient="auto"><path d="M0,0 L8,4 L0,8 z" fill="#64748b" /></marker></defs>
        {d.nodes.flatMap(n => n.deps.map(dp => pos[dp] && <line key={dp + n.id} x1={pos[dp].x + BW} y1={pos[dp].y + BH / 2} x2={pos[n.id].x} y2={pos[n.id].y + BH / 2} stroke="#475569" strokeWidth="1.2" markerEnd="url(#ar)" />))}
        {d.nodes.map(n => <g key={n.id} onClick={() => setSel(n.id)} style={{ cursor: 'pointer' }}>
          <rect x={pos[n.id].x} y={pos[n.id].y} width={BW} height={BH} rx="6" fill={color(n)} stroke={sel === n.id ? '#38bdf8' : '#1e293b'} strokeWidth={sel === n.id ? 2 : 1} />
          <text x={pos[n.id].x + 8} y={pos[n.id].y + 18} fontSize="11" fill="#e2e8f0" fontFamily="monospace">{n.gate ? '⛔ ' : n.resource === 'heavy' ? '⚙️ ' : ''}{n.id}</text>
          <text x={pos[n.id].x + 8} y={pos[n.id].y + 34} fontSize="9.5" fill="#94a3b8">{n.updated ? `${n.updated.slice(5)} · ${n.age_h} სთ` : 'არ გაშვებულა'}{n.schedule === 'შაბათობით' ? ' · შაბ.' : ''}</text>
        </g>)}
      </svg></div>
      {S && <div className="mt-3 rounded border border-slate-800 bg-slate-900/40 p-3 text-[12px]">
        <div className="flex items-center gap-2"><b className="font-mono text-slate-100">{S.id}</b><span className="text-slate-400">{S.title}</span><button onClick={() => setSel(null)} className="ml-auto text-slate-400">✖</button></div>
        <div className="text-slate-200 mt-1">{S.desc}</div>
        <div className="grid sm:grid-cols-2 gap-x-6 gap-y-0.5 mt-2 text-slate-400">
          <div>დამოკიდებულია: <span className="font-mono text-slate-300">{S.deps.join(', ') || '—'}</span></div>
          <div>რესურსი: {S.resource}{S.gate ? ' · კარიბჭე' : ''} · {S.schedule}</div>
          <div>შედეგი: <span className="font-mono">{S.artifact}</span></div>
          <div>განახლდა: {S.updated || '—'} ({S.age_h ?? '—'} სთ წინ)</div>
          <div>ბოლო გაშვება (ორკესტრატორი): {S.last_run ? `${S.last_run.state} · ${S.last_run.at} · ${S.last_run.secs ?? '—'} წმ` : 'ხელით ან ჯერ არ ყოფილა'}</div>
          <div>მედიანური ხანგრძლივობა: {S.median_secs ?? '—'} წმ</div>
        </div>
      </div>}
      <div className="grid lg:grid-cols-2 gap-4 mt-4">
        <div><div className="text-[12px] font-semibold text-slate-300 mb-1">🕐 დღის განრიგი</div>
          <table className="text-[12px]"><tbody>{d.schedule.map(([t, w]) => <tr key={t}><td className="pr-3 font-mono text-slate-300 whitespace-nowrap">{t}</td><td className="text-slate-400">{w}</td></tr>)}</tbody></table></div>
        <div><div className="text-[12px] font-semibold text-slate-300 mb-1">🤖 აგენტები (Claude) და მათი skill-ები</div>
          <table className="text-[12px]"><tbody>{d.agents.map(a => <tr key={a.id} className="border-t border-slate-800"><td className="pr-2 font-mono text-sky-300">{a.id}</td><td className="pr-2 text-slate-200">{a.role}</td><td className="pr-2 font-mono text-slate-400">{a.skills}</td><td className="text-slate-500">{a.when}</td></tr>)}</tbody></table></div>
      </div>
    </div>
  )
}

// ─────────────────────────── 🌊 motion lab (L8) ───────────────────────────
const SEGN = { all: ['ყველა'], band: ['<$21', '$21-89', '≥$89'], atrq: ['ATR q1', 'ATR q2', 'ATR q3', 'ATR q4', 'ATR q5'], rs: ['RS დაკარგული', 'RS intact'] }
function Persist({ P }) {
  const [fam, setFam] = useState('all'); const [sel, setSel] = useState(null)
  if (!P?.rows?.length) return <div className="text-[12px] text-slate-500">ჯერ არ აწყობილა.</div>
  const rows = P.rows.filter(r => r.fam === fam); const segs = [...new Set(rows.map(r => r.seg))].sort()
  const Ls = [5, 20, 60], Hs = ['h5', 'h10', 'h20', 'book60']
  const cell = (L, H, sg) => rows.find(r => r.L === L && r.H === H && r.seg === sg)
  const col = ic => ic == null ? '#1e293b' : ic > 0 ? `rgba(16,185,129,${Math.min(0.85, Math.abs(ic) * 12)})` : `rgba(239,68,68,${Math.min(0.85, Math.abs(ic) * 12)})`
  const S = sel && cell(...sel)
  return (
    <div>
      <p className="text-[12px] text-slate-400 mb-2 max-w-4xl">ყოველ დღეს, ყველა აქციაზე: <b>წარსული მოძრაობა</b> (ბოლო 5 / 20 / 60 დღე) და <b>რა მოყვა</b> მომდევნო 5 / 10 / 20 დღეში ან Book60-ში (იმავე დღის მსგავს აქციებთან შედარებით). <span className="text-emerald-300">მწვანე = მოძრაობა გრძელდება</span> (ზრდილი ზრდას აგრძელებს), <span className="text-red-300">წითელი = ბრუნდება</span> (ზრდილი ეცემა, დაცემული იზრდება). რიცხვი = rank IC; ქვემოთ = ზედა vs ქვედა 20 %-ის სხვაობა pp-ში. ✓ = მყარი: 2004-08-ში და 7 ორწლიანი ფანჯრიდან ≥ 5-ში იგივე ნიშანი, |t| ≥ 3. დააჭირე უჯრას წლებისთვის.</p>
      <div className="flex gap-1 mb-2">{Object.keys(SEGN).map(f => <button key={f} onClick={() => { setFam(f); setSel(null) }} className={`text-[12px] px-2 py-0.5 rounded border ${fam === f ? 'border-sky-500 text-sky-200' : 'border-slate-700 text-slate-400'}`}>{f === 'all' ? 'ყველა' : f === 'band' ? 'ფასის ზოლი' : f === 'atrq' ? 'ATR' : 'RS'}</button>)}</div>
      <div className="flex flex-wrap gap-4">{segs.map(sg => (
        <div key={sg}>
          <div className="text-[12px] text-slate-300 mb-1">{SEGN[fam][sg]}</div>
          <table className="text-[11px] border-collapse"><thead><tr><th className="px-1 text-slate-500 text-left">წარსული ↓ / მომავალი →</th>{Hs.map(H => <th key={H} className="px-1 text-slate-500">{H}</th>)}</tr></thead>
            <tbody>{Ls.map(L => <tr key={L}><td className="px-1 text-slate-400">{L} დღე</td>{Hs.map(H => { const c = cell(L, H, sg); return (
              <td key={H} onClick={() => setSel([L, H, sg])} className="px-1.5 py-1 text-center cursor-pointer border border-slate-900" style={{ background: col(c?.ic) }}>
                <div className="font-mono text-slate-100">{c ? c.ic.toFixed(3) : '—'}{c?.replicated ? ' ✓' : ''}</div><div className="font-mono text-[10px] text-slate-200/80">{c ? `${c.spread > 0 ? '+' : ''}${c.spread.toFixed(2)}` : ''}</div></td>) })}</tr>)}</tbody></table>
        </div>))}</div>
      {S && <div className="mt-3 rounded border border-slate-800 bg-slate-900/40 p-2 text-[12px]">
        <div className="font-semibold text-slate-200">{SEGN[fam][S.seg]} · წარსული {S.L} დღე → {S.H}: IC {S.ic} (t {S.t_nw}) · სხვაობა {S.spread} pp · {S.replicated ? '✓ მყარი' : 'არამყარი'} · 2004-08 {S.ic_2004_08} · fold-ები {S.agree}/7</div>
        <div className="text-slate-400 mt-1">2023-26 (HOLDOUT, აღწერითი): {S.ic_2023_26 ?? '—'} · ბოლო 12 თვე: {S.ic_last12m}</div>
        <div className="flex items-end gap-0.5 mt-2 h-24">{Object.entries(S.years).map(([y, v]) => <div key={y} className="flex flex-col items-center justify-end h-full" title={`${y}: IC ${v} · სხვაობა ${S.years_spread?.[y]} pp`}>
          <div style={{ height: `${Math.min(100, Math.abs(v) * 900)}%`, width: 14, background: v > 0 ? '#10b981' : '#ef4444', opacity: Number(y) >= 2023 ? 0.5 : 1 }} /><div className="text-[9px] text-slate-500">{y.slice(2)}</div></div>)}</div>
        <div className="flex flex-wrap gap-3 mt-2">{Object.entries(S.by_spy || {}).map(([k, v]) => <span key={k} className="text-slate-400">{k}: <span className={`font-mono ${v > 0 ? 'text-emerald-300' : 'text-red-300'}`}>{v}</span></span>)}</div>
      </div>}
    </div>
  )
}
function Motion() {
  // 🌊 explainer layout (MotionLab, user 2026-11-05): question cards on top, the original research views live under "დეტალები"
  const [d, setD] = useState(null)
  useEffect(() => { api.analyticsMotion().then(setD).catch(() => {}) }, [])
  if (!d) return <div className="text-[12px] text-slate-500">იტვირთება…</div>
  const wait = <div className="text-[12px] text-slate-500">ჯერ არ აწყობილა.</div>
  return <MotionLab d={d} details={{
    persist: <Persist P={d.persist} />, anatomy: d.anatomy ? <Anatomy A={d.anatomy} /> : wait, life: d.life ? <Life Lf={d.life} /> : wait,
    regime: d.regime ? <Regime R={d.regime} /> : wait, stops: d.stops ? <Stops T={d.stops} /> : wait }} />
}
const STOPV = ['BOOK', 'F5', 'F8', 'F10', 'F20', 'F25', 'NONE', 'ATR2', 'ATR3', 'BE1', 'CH3']
const STOPL = { BOOK: 'Book −15 % + ATR×12', F5: '−5 %', F8: '−8 %', F10: '−10 %', F20: '−20 %', F25: '−25 %', NONE: 'სტოპის გარეშე', ATR2: '2×ATR', ATR3: '3×ATR', BE1: 'break-even +1ATR', CH3: 'chandelier 3ATR' }
function Stops({ T }) {
  const [per, setPer] = useState('VERIFY'); const U = T.uniform?.[per] || {}
  const xc = v => v == null ? '' : v > 0.1 ? 'text-emerald-300' : v < -0.1 ? 'text-red-300' : 'text-slate-300'
  const rows = Object.entries(T.grid || {})
  return (
    <div className="space-y-3 text-[12px]">
      <div className="rounded border border-amber-800 bg-amber-950/20 p-2 max-w-4xl"><b className="text-amber-200">STOP_MAP_V1 (დალუქული, {T.seal}):</b> H1 სეტაპზე მორგებული სტოპი = <b>{T.verdict?.H1}</b> (2013-21 {T.H1?.mean > 0 ? '+' : ''}{T.H1?.mean} pp, მაგრამ {Math.round((T.H1?.max_year_share || 0) * 100)} % ერთი წლიდან — 2020); H2 ATR-ზე მორგებული = <b>{T.verdict?.H2}</b>. Brain-ში არაფერი იცვლება. ყველა რიცხვი = იმავე ტრეიდზე ვარიანტი − Book (pp), შესვლა მომდევნო გახსნაზე, 60 ბარი.</div>
      <div className="flex gap-1">{['MINE', 'VERIFY', 'HOLDOUT_2022_26_prod', 'market_sample_VERIFY'].map(k => <button key={k} onClick={() => setPer(k)} className={`px-2 py-0.5 rounded border ${per === k ? 'border-sky-500 text-sky-200' : 'border-slate-700 text-slate-400'}`}>{{ MINE: '2004-12', VERIFY: '2013-21', HOLDOUT_2022_26_prod: '2022-26 (prod)', market_sample_VERIFY: 'მთელი ბაზარი 2013-21' }[k]}</button>)}</div>
      <div className="overflow-x-auto rounded border border-slate-800"><table className="w-full"><thead className="text-slate-500"><tr><th className="text-left px-2">სტოპი</th><th className="px-2">vs Book</th><th className="px-2">საშ. %</th><th className="px-2">მედიანა</th><th className="px-2">win %</th><th className="px-2">სტოპში %</th><th className="px-2">p5</th><th className="px-2">დღე</th><th className="px-2">% / დღე</th></tr></thead>
        <tbody>{STOPV.map(v => { const p = U[v] || {}; return <tr key={v} className={`border-t border-slate-800 ${v === 'BOOK' ? 'bg-sky-950/30' : ''}`}><td className="px-2 text-slate-200">{STOPL[v]}</td><td className={`px-2 text-center font-mono ${xc(p.x_vs_book)}`}>{p.x_vs_book}</td><td className="px-2 text-center font-mono">{p.mean_R}</td><td className="px-2 text-center font-mono">{p.median_R}</td><td className="px-2 text-center font-mono">{p.win_pct}</td><td className="px-2 text-center font-mono">{p.stopped_pct}</td><td className="px-2 text-center font-mono">{p.p5}</td><td className="px-2 text-center font-mono">{p.hold_mean}</td><td className="px-2 text-center font-mono">{p.R_per_hold_day}</td></tr> })}</tbody></table></div>
      <div className="text-slate-400 max-w-4xl">სეტაპის რუკა: ზედა რიცხვი 2004-12 (აქ აირჩა), ქვედა 2013-21 (შემოწმება). ✓ = არჩეული სტოპი 2004-12-ზე.</div>
      <div className="overflow-x-auto rounded border border-slate-800"><table className="w-full"><thead className="text-slate-500"><tr><th className="text-left px-2">სეტაპი</th><th className="px-2">n</th>{STOPV.slice(1).map(v => <th key={v} className="px-1">{v}</th>)}</tr></thead>
        <tbody>{rows.map(([s, g]) => { const ch = T.choice_H1?.[s] || T.choice_H2?.[s]; return <tr key={s} className="border-t border-slate-800"><td className="px-2 text-slate-200 whitespace-nowrap">{s.replace('EDGE:', '')}</td><td className="px-2 text-center text-slate-500">{g.n_mine}</td>
          {STOPV.slice(1).map(v => <td key={v} className={`px-1 text-center font-mono ${ch === v ? 'ring-1 ring-amber-400' : ''}`}><div className={xc(g.mine?.[v])}>{g.mine?.[v]}{ch === v ? ' ✓' : ''}</div><div className={`text-[10px] ${xc(g.verify?.[v])}`}>{g.verify?.[v]}</div></td>)}</tr> })}</tbody></table></div>
    </div>
  )
}
function Anatomy({ A }) {
  const [ev, setEv] = useState('UP'); const E = A.events?.[ev]
  if (!E) return <div className="text-[12px] text-slate-500">—</div>
  const yrs = Object.entries(E.base_rate_pct_by_year || {})
  return (
    <div className="space-y-3">
      <div className="flex gap-1">{Object.keys(A.events).map(k => <button key={k} onClick={() => setEv(k)} className={`text-[12px] px-2 py-0.5 rounded border ${ev === k ? 'border-sky-500 text-sky-200' : 'border-slate-700 text-slate-400'}`}>{k === 'UP' ? '🚀 დიდი ზრდა' : '📉 დიდი ვარდნა'}</button>)}</div>
      <div className="text-[12px] text-slate-300">მოვლენა: <span className="font-mono">{E.definition}</span> · 2004-22: {E.n_events_2004_22?.toLocaleString()} მოვლენა</div>
      <div><div className="text-[12px] text-slate-400 mb-1">რამდენად ხშირია (% ბარებისა) წლების მიხედვით</div>
        <div className="flex items-end gap-0.5 h-16">{yrs.map(([y, v]) => { const mx = Math.max(...yrs.map(x => x[1])); return <div key={y} className="flex flex-col items-center justify-end h-full" title={`${y}: ${v} %`}><div style={{ height: `${100 * v / mx}%`, width: 14, background: ev === 'UP' ? '#10b981' : '#ef4444' }} /><div className="text-[9px] text-slate-500">{y.slice(2)}</div></div> })}</div></div>
      <div className="rounded border border-slate-800 p-2">
        <div className="text-[12px] font-semibold text-slate-200 mb-1">✓ მყარი წინამორბედები: იმავე დღის, ფასის ზოლის და ATR-ის აქციებთან შედარებით ({E.replicated?.length || 0})</div>
        <div className="text-[11px] text-slate-500 mb-1">lift = რამდენჯერ უფრო ხშირია ეს ნიშანი მოვლენამდე, ვიდრე მსგავს აქციებში. ✓ = 2004-08-ში და 7 ორწლიანი ფანჯრიდან ≥ 5-ში იგივე მიმართულება.</div>
        <table className="w-full text-[12px]"><thead className="text-slate-500"><tr><th className="text-left px-2">ნიშანი t დღეს</th><th className="text-left px-2">lift</th><th className="text-left px-2">მოვლენამდე</th><th className="text-left px-2">მსგავსებში</th><th className="text-left px-2">fold-ები</th></tr></thead>
          <tbody>{(E.replicated || []).slice(0, 25).map(r => <tr key={r.label} className="border-t border-slate-800">
            <td className="px-2 py-1 font-mono">{r.label}</td><td className={`px-2 py-1 font-mono ${r.lift > 1 ? 'text-emerald-300' : 'text-red-300'}`}>×{r.lift}</td>
            <td className="px-2 py-1 text-slate-400">{r.p_event}%</td><td className="px-2 py-1 text-slate-400">{r.p_ctrl}%</td>
            <td className="px-2 py-1 font-mono text-slate-500">{(r.folds || []).map(x => x == null ? '·' : x.toFixed(1)).join(' ')} ({r.agree}/7)</td></tr>)}</tbody></table>
      </div>
      {E.stable_small?.length > 0 && <div className="rounded border border-slate-800 p-2">
        <div className="text-[12px] font-semibold text-slate-300 mb-1">მცირე, მაგრამ მყარი (lift 0.75-0.9 ან 1.1-1.25, ≥ 5/7 fold-ში) ({E.stable_small.length})</div>
        <div className="flex flex-wrap gap-1">{E.stable_small.slice(0, 30).map(r => <span key={r.label} className={`text-[11px] px-1.5 py-0.5 rounded border ${r.lift > 1 ? 'border-emerald-800 text-emerald-200' : 'border-red-900 text-red-200'}`} title={`fold-ები ${r.agree}/7`}>{r.label} ×{r.lift}</span>)}</div>
      </div>}
      <div className="grid md:grid-cols-2 gap-3 text-[12px]">
        <div className="rounded border border-slate-800 p-2"><div className="font-semibold text-slate-200 mb-1">🎯 წინასწარმეტყველების უნარი (2004-12 → 2013-22)</div>
          {E.auc_2013_22 != null ? <div className="text-slate-300">AUC {E.auc_2013_22} · <b>ერთი ATR ჯგუფის შიგნით: {E.auc_within_atr}</b> · ზედა 10 %: {E.top_decile?.top_decile_rate_pct}% vs საბაზო {E.top_decile?.base_rate_pct}% (×{E.top_decile?.lift})</div> : <div className="text-slate-500">მყარი წინამორბედი არ არის.</div>}
          <div className="text-[11px] text-slate-500 mt-1">AUC 0.5 = შემთხვევითი. საერთო AUC-ის დიდი ნაწილი უბრალოდ „ცვალებადი აქცია მეტს მოძრაობს“. როცა ცვალებადობა თანაბარია (ერთი ATR ჯგუფი), რჩება ~0.54: დიდი მოძრაობის დაწყების წინასწარ დანახვა ჩარტიდან თითქმის შეუძლებელია, გარდა pump / ჩამოშლის მდგომარეობისა.</div></div>
        {E.path && <div className="rounded border border-slate-800 p-2"><div className="font-semibold text-slate-200 mb-1">🛤 დროს და შემდეგ</div>
          <div className="text-slate-300">პიკამდე მედიანა {E.path.days_to_peak_median} დღე · პიკის ზრდა {E.path.peak_gain_median_pct}% · <b>{E.path.gave_back_half_within_60_pct}%</b> აბრუნებს ზრდის ნახევარს მომდევნო 60 ბარში · შემდეგი 60 ბარის მედიანა {E.path.fwd_60_after_event_median_pct}%</div></div>}
      </div>
    </div>
  )
}

function Life({ Lf }) {
  const [era, setEra] = useState('2013-22'); const [fam, setFam] = useState('all')
  const S = Lf.survival?.[fam] || {}; const W = 560, H = 180, P = 28
  const cols = ['#38bdf8', '#34d399', '#facc15', '#f472b6', '#a78bfa']
  const sh = Lf.shape || {}
  return (
    <div className="space-y-3">
      <div className="text-[12px] text-slate-400 max-w-4xl">ტრენდის „ფეხი“ იწყება 20-დღიანი მაქსიმუმის გარღვევისას და მთავრდება, როცა ფასი მაქსიმუმიდან 3 ATR-ით ჩამოვა. ეს ჩვენი exit-ის ლოგიკაა. დაუსრულებელი ფეხები სწორად ითვლება (Kaplan-Meier).</div>
      <div className="text-[12px] text-slate-300">ფეხები {sh.legs?.toLocaleString()} · სიცოცხლის მედიანა <b>{sh.median_life} ბარი</b> · პიკის მედიანა +{sh.peak_gain_median_pct}% · ბოლოს +{sh.end_gain_median_pct}% · პიკიდან უკან აბრუნებს {sh.gave_back_of_peak_median_pct}% · პიკიდან დასრულებამდე {sh.bars_peak_to_end_median} ბარი · {sh.share_end_below_start_pct}% მთავრდება საწყისზე დაბლა</div>
      <div className="flex gap-1">{['all', 'band', 'atrq', 'rs', 'spy'].map(f => <button key={f} onClick={() => setFam(f)} className={`text-[12px] px-2 py-0.5 rounded border ${fam === f ? 'border-sky-500 text-sky-200' : 'border-slate-700 text-slate-400'}`}>{f === 'all' ? 'ეპოქები' : f === 'band' ? 'ფასის ზოლი' : f === 'atrq' ? 'ATR' : f === 'rs' ? 'RS' : 'SPY'}</button>)}</div>
      <svg viewBox={`0 0 ${W} ${H}`} className="w-full max-w-2xl">
        {[0.25, 0.5, 0.75].map(v => <g key={v}><line x1={P} x2={W - 4} y1={H - P - v * (H - P - 6)} y2={H - P - v * (H - P - 6)} stroke="#1e293b" /><text x={P - 4} y={H - P - v * (H - P - 6) + 3} fontSize="9" fill="#64748b" textAnchor="end">{v}</text></g>)}
        {Object.entries(S).map(([k, arr], i) => <polyline key={k} fill="none" stroke={cols[i % 5]} strokeWidth="1.6" points={arr.map((v, d) => `${P + d * (W - P - 4) / 250},${H - P - v * (H - P - 6)}`).join(' ')} />)}
        {[0, 50, 100, 150, 200, 250].map(d => <text key={d} x={P + d * (W - P - 4) / 250} y={H - 10} fontSize="9" fill="#64748b" textAnchor="middle">{d}</text>)}
      </svg>
      <div className="flex flex-wrap gap-3 text-[11px]">{Object.keys(S).map((k, i) => <span key={k} style={{ color: cols[i % 5] }}>━ {k} (მედიანა {Lf.median_life?.[fam]?.[k] ?? '—'} ბარი)</span>)}</div>
      <div className="rounded border border-slate-800 p-2">
        <div className="text-[12px] font-semibold text-slate-200 mb-1">„დავიჭირო კიდევ?“: ფეხი, რომელიც უკვე X ბარია ცოცხალი და Y %-ითაა მოგებაში</div>
        <div className="flex gap-1 mb-1">{Object.keys(Lf.hold || {}).map(e => <button key={e} onClick={() => setEra(e)} className={`text-[11px] px-2 py-0.5 rounded border ${era === e ? 'border-sky-500 text-sky-200' : 'border-slate-700 text-slate-400'}`}>{e}</button>)}</div>
        <table className="text-[12px]"><thead className="text-slate-500"><tr><th className="text-left px-2">ასაკი</th><th className="text-left px-2">მოგება</th><th className="text-left px-2">n</th><th className="text-left px-2">20 ბარი კიდევ ცოცხალი</th><th className="text-left px-2">20 ბარის მედიანა</th><th className="text-left px-2">A_h20 (vs მსგავსები)</th></tr></thead>
          <tbody>{(Lf.hold?.[era] || []).map((r, i) => <tr key={i} className="border-t border-slate-800"><td className="px-2">{r.age}</td><td className="px-2">{r.gain}</td><td className="px-2 text-slate-500">{r.n.toLocaleString()}</td>
            <td className="px-2 font-mono">{(r.p_alive_20_more * 100).toFixed(0)}%</td><td className={`px-2 font-mono ${tone(r.fwd20_median_pct)}`}>{fmt(r.fwd20_median_pct)}%</td><td className={`px-2 font-mono ${tone(r.A_h20_mean)}`}>{fmt(r.A_h20_mean)}</td></tr>)}</tbody></table>
      </div>
    </div>
  )
}

function Regime({ R }) {
  const N = R.names || []; const [sel, setSel] = useState(null)
  const setups = Object.entries(R.setups || {})
  return (
    <div className="space-y-3 text-[12px]">
      <div className="rounded border border-sky-800 bg-sky-950/20 p-2"><b className="text-sky-200">დღეს ({R.current?.day}):</b> <span className="text-slate-200">{R.current?.state}</span> · სიგანე {(R.current?.breadth * 100).toFixed(0)}% აქციებისა EMA50-ზე მაღლა</div>
      <div className="text-slate-400 max-w-4xl">მდგომარეობა = SPY ტრენდი (EMA200) × ვოლატილობა × სიგანე (რამდენი აქციაა EMA50-ზე მაღლა; ზღვრები {R.breadth_cuts?.map(x => (x * 100).toFixed(0) + '%').join(' / ')}). ყველაფერი იმ დღის ბოლოსთვისაა ცნობილი.</div>
      <div className="overflow-x-auto rounded border border-slate-800"><table className="w-full"><thead className="text-slate-500"><tr><th className="text-left px-2">მდგომარეობა</th><th className="px-2">დღეები 2004-22</th><th className="px-2">საშ. ხანგრძლივობა</th><th className="px-2">ბაზრის 20 დღე</th><th className="px-2">დღეები 2023-26</th></tr></thead>
        <tbody>{N.map((n, i) => { const m = R.market?.[n] || {}; return <tr key={n} onClick={() => setSel(i)} className={`border-t border-slate-800 cursor-pointer hover:bg-slate-800/40 ${n === R.current?.state ? 'bg-sky-950/40' : ''}`}>
          <td className="px-2 py-1">{n}{n === R.current?.state ? ' ← დღეს' : ''}</td><td className="px-2 text-center text-slate-400">{m.days_2004_22}</td><td className="px-2 text-center font-mono">{R.expected_days?.[n] ?? '—'} დ.</td>
          <td className={`px-2 text-center font-mono ${tone(m.fwd20_mean_pct)}`}>{m.fwd20_mean_pct != null ? fmt(m.fwd20_mean_pct) + '%' : '—'}</td><td className="px-2 text-center text-slate-500">{m.days_2023_26}</td></tr> })}</tbody></table></div>
      {sel != null && <div className="rounded border border-slate-800 p-2"><div className="font-semibold text-slate-200 mb-1">{N[sel]}: საიდან სად გადადის ხვალ</div>
        <div className="flex flex-wrap gap-2">{(R.transition?.[sel] || []).map((p, j) => p >= 0.01 && <span key={j} className="text-slate-300">{N[j]} <b className="font-mono">{(p * 100).toFixed(0)}%</b></span>)}</div></div>}
      <div className="overflow-x-auto rounded border border-slate-800"><div className="px-2 pt-2 font-semibold text-slate-200">ჩვენი სეტაპები მდგომარეობების მიხედვით (A, Book60, 2004-22; ≥ 50 დღე)</div>
        <table className="text-[11px]"><thead className="text-slate-500"><tr><th className="text-left px-2">სეტაპი</th>{N.map(n => <th key={n} className="px-1 font-normal" title={n}>{n.replace('SPY', '').replace(' · სიგანე ', '/').replace(' · ', ' ')}</th>)}</tr></thead>
          <tbody>{setups.map(([s, row]) => <tr key={s} className="border-t border-slate-800"><td className="px-2 py-0.5 font-mono whitespace-nowrap">{s.replace('EDGE:', '')}</td>{N.map(n => { const c = row[n]; return <td key={n} className={`px-1 text-center font-mono ${c ? tone(c.A) : 'text-slate-700'}`} title={c ? `${c.days} დღე` : ''}>{c ? c.A.toFixed(1) : '·'}</td> })}</tr>)}</tbody></table></div>
    </div>
  )
}

// 🌊 who is in this situation today (analytics/clouds.today) — click a ticker → Superchart with this situation's ☁️ cloud on
const SECTOR_KA = { Technology: 'ტექნოლოგიები', Healthcare: 'ჯანდაცვა', Industrials: 'მრეწველობა', Financials: 'ფინანსები', Materials: 'მასალები',
  'Consumer Discretionary': 'სამომხმარებლო (არაძირითადი)', 'Consumer Staples': 'სამომხმარებლო (ძირითადი)', 'Real Estate': 'უძრავი ქონება',
  'Communication Services': 'კომუნიკაციები', Utilities: 'კომუნალური', Energy: 'ენერგეტიკა', 'Funds & Notes': 'ფონდები / ობლიგაციები / პრივილეგირებული', SPAC: 'SPAC (ცარიელი კომპანიები)' }
function TodayPanel({ f, onClose }) {
  const [r, setR] = useState(null); const [grp, setGrp] = useState('situation')
  const [bySector, setBySector] = useState(() => { try { return localStorage.getItem('sachoki_today_bysector') !== '0' } catch (_) { return true } })
  const words = f.kind === 'situation' ? f.words : (f.words || []).slice(0, 2)
  const terms = f.kind === 'situation' ? f.from?.terms : f.terms
  useEffect(() => { setR(null); api.analyticsSituationToday(words, terms).then(v => { setR(v); if (v.both) setGrp('both') }).catch(e => setR({ error: String(e) })) }, [f.id])  // eslint-disable-line react-hooks/exhaustive-deps
  const open = t => {
    try { const k = 'superchart_clouds', cur = JSON.parse(localStorage.getItem(k) || '[]'); localStorage.setItem(k, JSON.stringify([f.id, ...cur.filter(x => x !== f.id)].slice(0, 3))) } catch (_) {}
    window.dispatchEvent(new CustomEvent('sachoki-open-chart', { detail: { ticker: t } }))
  }
  const G = [['both', 'სიტუაცია + კოდი დღეს', x => x.situation && x.code], ['situation', 'მხოლოდ სიტუაცია', x => x.situation && !x.code], ['code', 'მხოლოდ კოდი', x => x.code && !x.situation]]
  const rows = r?.rows ? r.rows.filter(G.find(g => g[0] === grp)[2]) : []
  return <div className="ads-card p-3 mt-2">
    <div className="flex flex-wrap items-center gap-3">
      <b>🌊 დღეს ამ სიტუაციაში · {f.code || f.id}</b>
      <span className="text-slate-400">{words.map(w => w.ka + (w.lag ? ` ~${w.lag}დ` : '')).join(' + ')}</span>
      {r?.day && <span className="text-slate-500">ბოლო დღე {r.day} · {r.n_universe?.toLocaleString()} ტიკერიდან</span>}
      <button onClick={onClose} aria-label="დახურვა" className="ml-auto text-slate-400 hover:text-slate-200">✕</button>
    </div>
    {!r && <div className="text-slate-400 mt-2">ითვლება…</div>}
    {r?.error && <div className="text-amber-300 mt-2">{r.error}</div>}
    {r && !r.error && <>
      <div className="ads-seg mt-2" role="group">{G.filter(g => g[0] === 'situation' || terms).map(([k, l]) => { const n = k === 'both' ? r.both : k === 'situation' ? r.situation_only : r.code_only
        return <button key={k} aria-pressed={grp === k} onClick={() => setGrp(k)}>{l} · {n}</button> })}</div>
      <label className="ml-3 text-[12px] text-slate-400"><input type="checkbox" checked={bySector} onChange={e => { setBySector(e.target.checked); try { localStorage.setItem('sachoki_today_bysector', e.target.checked ? '1' : '0') } catch (_) {} }} /> 📂 სექტორებით</label>
      {!rows.length ? <div className="text-slate-500 mt-2">ამ ჯგუფში დღეს არავინაა.</div> : (() => {
        const tk = x => <button key={x.ticker} onClick={() => open(x.ticker)} title={`${x.ticker}${x.sector ? ` · ${SECTOR_KA[x.sector] || x.sector}` : ''} — Superchart-ზე ☁️ ${f.id} ღრუბლით${x.situation ? ` · ${x.streak} დღეა ამ სიტუაციაშია` : ''}`}
          className="text-left hover:text-sky-200"><span className="font-mono font-semibold">{x.ticker}</span>{x.situation && <span className="text-[11px] text-slate-500"> {x.streak}დ</span>}</button>
        if (!bySector) return <div className="flex flex-wrap gap-x-5 gap-y-1 mt-3">{rows.map(tk)}</div>
        const g = {}; rows.forEach(x => { (g[x.sector || ''] = g[x.sector || ''] || []).push(x) })
        const secs = Object.entries(g).sort((a, b) => (a[0] === '') - (b[0] === '') || b[1].length - a[1].length)
        return <div className="mt-3 space-y-2">{secs.map(([sec, xs]) => <div key={sec || '—'} className="flex gap-3">
          <div className="w-[190px] shrink-0 text-[12px] text-slate-300 pt-0.5"><b>{sec ? (SECTOR_KA[sec] || sec) : 'სექტორი უცნობია'}</b> <span className="text-slate-500">· {xs.length} ({Math.round(100 * xs.length / rows.length)}%)</span></div>
          <div className="flex flex-wrap gap-x-5 gap-y-1">{xs.map(tk)}</div></div>)}</div>
      })()}
      <div className="text-[11px] text-slate-500 mt-2">„Nდ“ = რამდენი დღეა ზედიზედ ამ სიტუაციაში. ტიკერზე დაჭერა → Superchart, ამ სიტუაციის ღრუბლით. აღწერაა, არა ყიდვის სიგნალი.</div>
    </>}
  </div>
}

// ─────────────────────────── 📁 saved: ⭐ situations · ⭐ combinations · 💾 analyses ───────────────────────────
function Saved({ onGo }) {
  const s = useSaved(); const atomLabel = useAtomLabels(); const [open, setOpen] = useState(null); const [sitReq, setSitReq] = useState(null); const [today, setToday] = useState(null)
  useEffect(() => { loadSaved().catch(() => {}) }, [])
  const toConsole = terms => { sessionStorage.setItem('analytics_terms', JSON.stringify(terms)); onGo('console') }
  const favDel = f => window.confirm(`${f.code || f.id} „${f.name}“ ამოვიღოთ ფავორიტებიდან?`) && api.analyticsFavUpdate(f.id, { delete: true }).then(loadSaved)
  const favRen = f => { const n = window.prompt('სახელი', f.name); if (n) api.analyticsFavUpdate(f.id, { name: n }).then(loadSaved) }
  const favRow = f => api.analyticsFavUpdate(f.id, { row: !f.row }).then(loadSaved)
  const anOpen = async a => { if (open?.id === a.id) return setOpen(null); const v = await api.analyticsAnalysis(a.id); if (!v.error) setOpen({ id: a.id, meta: a, result: v.result }) }
  const anDel = a => window.confirm(`ანალიზი „${a.name}“ წავშალოთ?`) && api.analyticsAnalysisUpdate(a.id, { delete: true }).then(() => { if (open?.id === a.id) setOpen(null); loadSaved() })
  const anRen = a => { const n = window.prompt('სახელი', a.name); if (n) api.analyticsAnalysisUpdate(a.id, { name: n }).then(loadSaved) }
  const wordChips = ws => (ws || []).map(w => <span key={w.id + w.lag} title={`${w.ka} (${w.en})${w.lag ? ` · ~${w.lag} დღით ადრე` : ' · ბოლო დღეს'}${w.lift ? ` · ×${w.lift}` : ''}`} className="text-[12px] mr-3 text-cyan-100 whitespace-nowrap">{w.ka}{w.lag ? <span className="text-[9px] text-slate-400"> ~{w.lag}დ</span> : null}</span>)
  const chips = (terms, labels, where, src, aliases) => (terms || []).map((t, j) => <TermChip key={j} t={t} label={labels?.[j] || t.atom} alias={aliases?.[j]} atomLabel={atomLabel} where={!!src?.d0} w={where?.[j]} />)
  const srcTxt = x => x ? `${x.ticker} ${x.d0 ? x.d0 + ' → ' : ''}${x.d}` : ''
  const btn = 'text-[11px] px-1.5 py-0.5 rounded border whitespace-nowrap'
  const sits = (s?.favourites || []).filter(f => f.kind === 'situation'), combos = (s?.favourites || []).filter(f => f.kind === 'combo'), ans = s?.analyses || []
  // S12 → S12-1, S12-2 … (user 2026-11-08: "S3 da misi Sesabamisi signali iyos S3-1, S3-2") — backend analytics/saved._link
  const codeKey = c => { const [p, k] = String(c || '').split('-'); return [p?.[0] === 'S' ? 0 : 1, parseInt(p?.slice(1)) || 0, parseInt(k) || 0] }
  const byCode = (x, y) => { const a = codeKey(x.code || x.id), b = codeKey(y.code || y.id); return a[0] - b[0] || a[1] - b[1] || a[2] - b[2] }
  const kids = id => combos.filter(c => c.parent === id).sort(byCode)
  const orphans = combos.filter(c => !c.parent || !sits.some(x => x.id === c.parent)).sort(byCode)
  const comboRow = (f, nested) => <div key={f.id} className={`flex flex-wrap items-center gap-2 px-2 py-1.5 border-t border-slate-800 first:border-t-0 ${nested ? 'pl-8 bg-slate-900/40' : ''}`}>
          <span className="font-mono text-yellow-300" title={f.code ? `ძველი სახელი ${f.id} · ეკუთვნის სიტუაციას ${f.parent}` : 'ამ კომბინაციას შენახული სიტუაცია არ შეესაბამება'}>{nested ? '↳ ' : '★ '}{f.code || f.id}</span>{![f.id, f.code].includes(f.name) && <b className="text-slate-200">{f.name}</b>}
          <span>{chips(f.terms, f.labels, f.where, f.src, f.aliases)}</span>
          {f.words?.length ? <span>{wordChips(f.words.slice(0, 4))}</span> : null}
          <span className="font-mono text-[11px]" title="შემოწმება: 5 · 10 · 20 დღე · Book60 (შენახვის მომენტში)">{['h5', 'h10', 'h20', 'book60'].map(k => { const c = f.horizons?.[k]?.check; return <span key={k} className={`mr-1.5 ${k === f.horizon ? 'underline' : ''} ${tone(c?.day_mean)}`}>{c ? fmt(c.day_mean, 1) : '—'}</span> })}</span>
          <span className="text-slate-500">{f.side === 'worst' ? '▼ ვეტო · ' : ''}{srcTxt(f.src)} · {f.mode === '2021' ? '2021+' : '20 წ.'} · {f.created}</span>
          <span className="ml-auto flex gap-1">
            {f.words?.length ? <button onClick={() => setToday(today?.id === f.id ? null : f)} className={`${btn} border-sky-700 text-sky-200 hover:bg-sky-900/40`} title="ტიკერები დღეს: კოდი და/ან მისი ორი მთავარი სიტყვა">🌊 დღეს</button> : null}
            <button onClick={() => toConsole(f.terms)} className={`${btn} border-sky-700 text-sky-200 hover:bg-sky-900/40`}>→ კონსოლში</button>
            {f.words?.length ? <button onClick={() => setSitReq({ words: f.words.slice(0, 2), terms: f.terms, mode: f.mode || '20y' })} className={`${btn} border-cyan-800 text-cyan-200 hover:bg-cyan-900/40`} title="ორი მთავარი სიტყვა: კოდი შიგნით / გარეთ">🔎</button> : null}
            <button onClick={() => favRow(f)} className={`${btn} ${f.row ? 'border-amber-600 text-amber-200 bg-amber-900/30' : 'border-slate-700 text-slate-400 hover:bg-slate-800'}`} title="Superchart-ის „⭐ ჩემი“ რიგში ჩანდეს — ყველა მონიშნული ერთ რიგშია, ერთ ბარზე დამთხვევა = ნათელი ჩიპი">📊{f.row ? ' ✓' : ''}</button>
            <button onClick={() => favRen(f)} className={`${btn} border-slate-700 text-slate-300 hover:bg-slate-800`}>✎</button>
            <button onClick={() => favDel(f)} className={`${btn} border-slate-700 text-slate-400 hover:text-red-300`}>🗑</button></span>
        </div>
  const head = (t, n, h) => <div className="flex items-baseline gap-2 mt-4 mb-1"><h3 className="text-[14px] font-semibold text-slate-100">{t} <span className="text-slate-500 font-normal">({n})</span></h3><span className="text-[11px] text-slate-500">{h}</span></div>
  return (
    <div className="text-[12px]">
      <p className="text-slate-400 max-w-4xl">აქ ინახება ის, რაც ⛏ მაინერის შედეგში ☆-ით ან 💾-ით შეინახე. მხოლოდ ანალიტიკისთვისაა (Brain ამას არ კითხულობს). ფავორიტი ჯერ კიდევ აღწერაა, არა ვერდიქტი. 📊 = Superchart-ის „⭐ ჩემი“ რიგში ჩანდეს (რამდენიც გინდა; ერთ ბარზე ორი ან მეტი = ნათელი ჩიპი).</p>
      {!s && <div className="text-slate-400 mt-2">იტვირთება…</div>}
      {sitReq && <SituationCard req={sitReq} onClose={() => setSitReq(null)} />}
      {today && <TodayPanel f={today} onClose={() => setToday(null)} />}

      {head('⭐ სიტუაციები', sits.length, 'დაკვირვებადი სტრუქტურა (სიტყვები ლაგებით) + კოდი, საიდანაც შეინახე')}
      {!sits.length ? <div className="text-slate-500">ჯერ არცერთი — მაინერის შედეგში „სიტყვების“ სვეტში ☆.</div> :
        <div className="rounded border border-slate-800">{sits.map(f => <Fragment key={f.id}><div className="flex flex-wrap items-center gap-2 px-2 py-1.5 border-t border-slate-800 first:border-t-0">
          <span className="font-mono text-yellow-300">★ {f.id}</span>{f.name !== f.id && <b className="text-slate-200">{f.name}</b>}
          {kids(f.id).length ? <span className="text-[11px] text-slate-500">{kids(f.id).length} სიგნალი ↓</span> : null}
          <span>{wordChips(f.words)}</span>
          {f.from?.terms && <span className="text-slate-500">კოდი: {chips(f.from.terms, f.from.labels, f.from.where, f.from.src)}</span>}
          <span className="text-slate-500">{srcTxt(f.from?.src)} · {f.mode === '2021' ? '2021+' : '20 წ.'} · {f.created}</span>
          <span className="ml-auto flex gap-1">
            <button onClick={() => setToday(today?.id === f.id ? null : f)} className={`${btn} border-sky-700 text-sky-200 hover:bg-sky-900/40`} title="რომელ ტიკერებს აქვს ეს სიტუაცია დღეს">🌊 დღეს</button>
            <button onClick={() => setSitReq({ words: f.words, terms: f.from?.terms, mode: f.mode || '20y' })} className={`${btn} border-cyan-800 text-cyan-200 hover:bg-cyan-900/40`} title="ისტორია: სიტუაცია მარტო · კოდი მარტო · კოდი შიგნით / გარეთ">🔎 ისტორია</button>
            <button onClick={() => favRow(f)} className={`${btn} ${f.row ? 'border-amber-600 text-amber-200 bg-amber-900/30' : 'border-slate-700 text-slate-400 hover:bg-slate-800'}`} title="Superchart-ის „⭐ ჩემი“ რიგში ჩანდეს — ყველა მონიშნული ერთ რიგშია, ერთ ბარზე დამთხვევა = ნათელი ჩიპი">📊{f.row ? ' ✓' : ''}</button>
            <button onClick={() => favRen(f)} className={`${btn} border-slate-700 text-slate-300 hover:bg-slate-800`}>✎</button>
            <button onClick={() => favDel(f)} className={`${btn} border-slate-700 text-slate-400 hover:text-red-300`}>🗑</button></span>
        </div>{kids(f.id).map(c => comboRow(c, true))}</Fragment>)}</div>}

      {sits.length > 1 && <SitMiner sits={sits} />}

      {head('⭐ კომბინაციები სიტუაციის გარეშე', orphans.length, `სიტუაციასთან მიბმული ${combos.length - orphans.length} კომბინაცია ზემოთაა, თავისი სიტუაციის ქვეშ (S12 → S12-1, S12-2)`)}
      {!orphans.length ? <div className="text-slate-500">{combos.length ? 'ყველა კომბინაცია თავისი სიტუაციის ქვეშაა ↑' : 'ჯერ არცერთი — მაინერის შედეგში „კომბინაციის“ სვეტში ☆.'}</div> :
        <div className="rounded border border-slate-800">{orphans.map(f => comboRow(f, false))}</div>}

      {head('💾 ანალიზები', ans.length, 'მთელი ⛏ შედეგი — იხსნება მყისიერად, ხელახალი ძებნის გარეშე')}
      {!ans.length ? <div className="text-slate-500">ჯერ არცერთი — მაინერის შედეგის თავზე „💾 ანალიზის შენახვა“.</div> :
        <div className="rounded border border-slate-800">{ans.map(a => <div key={a.id} className="border-t border-slate-800 first:border-t-0">
          <div className={`flex flex-wrap items-center gap-2 px-2 py-1.5 ${open?.id === a.id ? 'bg-slate-800/50' : ''}`}>
            <button onClick={() => anOpen(a)} className="text-left text-slate-100 font-semibold hover:text-sky-200">{open?.id === a.id ? '▾' : '▸'} 💾 {a.name}</button>
            <span className="text-slate-500">{a.tested?.toLocaleString()} კომბინაცია · ▲{a.best} ▼{a.worst} · {a.saved}</span>
            {a.actual && <span className="text-slate-500">რეალურად შემდეგ: {['h5', 'h10', 'h20', 'book60'].map(k => <span key={k} className={`mr-1 font-mono ${tone(a.actual[k])}`}>{a.actual[k] == null ? '…' : fmt(a.actual[k], 1)}</span>)}</span>}
            <span className="ml-auto flex gap-1">
              <button onClick={() => anRen(a)} className={`${btn} border-slate-700 text-slate-300 hover:bg-slate-800`}>✎</button>
              <button onClick={() => anDel(a)} className={`${btn} border-slate-700 text-slate-400 hover:text-red-300`}>🗑</button></span>
          </div>
          {open?.id === a.id && <div className="px-2 pb-2"><MineResult m={open.result} savedAs={open.meta} onUse={toConsole} /></div>}
        </div>)}</div>}
    </div>
  )
}

const TABS = [['home', '🏠 მთავარი'], ['console', '🧪 კონსოლი'], ['quick', '⚡ სწრაფი შემოწმება'], ['saved', '📁 შენახული'],['weather', '🌦 სიგნალების ამინდი'], ['diff', '📅 თარიღების შედარება'], ['factors', '🧭 ფაქტორები'], ['tournament', '⚔️ ტურნირი'], ['discovery', '⛏ აღმოჩენები'], ['studies', '📊 კვლევები'], ['why', '🔍 რატომ'], ['nodes', '🧩 ნოდები'], ['motion', '🌊 მოძრაობა']]
// 🎨 design system (analyticsDS.css): one type / space scale, calm surfaces, glaucoma-safe contrast. Text size A / A+ / A++,
// 📐 centred column; "კლასიკური" turns the layer off (old look). Per-viewer, localStorage.
const DS_KEY = 'analytics_ds'
const DS_K = [[1, 'A'], [1.12, 'A+'], [1.25, 'A++']]
function useDS() {
  const [a, setA] = useState(() => { try { return { on: true, k: 1, narrow: false, ...JSON.parse(localStorage.getItem(DS_KEY) || '{}') } } catch (_) { return { on: true, k: 1, narrow: false } } })
  const set = p => setA(o => { const n = { ...o, ...p }; try { localStorage.setItem(DS_KEY, JSON.stringify(n)) } catch (_) {} return n })
  return [a, set]
}
const MAIN_TABS = ['home', 'console', 'quick', 'saved', 'weather', 'discovery', 'studies']
function TabsBar({ tab, setTab, a, set }) {
  const [more, setMore] = useState(false); const ref = useRef(null)
  useEffect(() => { const h = e => { if (ref.current && !ref.current.contains(e.target)) setMore(false) }; document.addEventListener('mousedown', h); return () => document.removeEventListener('mousedown', h) }, [])
  const L = Object.fromEntries(TABS); const rest = TABS.filter(([k]) => !MAIN_TABS.includes(k)); const inRest = rest.some(([k]) => k === tab)
  if (!a.on) return <div className="flex flex-wrap gap-1 px-4 pt-3 border-b border-slate-800 items-end" role="tablist">
    {TABS.map(([k, l]) => <button key={k} role="tab" aria-selected={tab === k} title={TAB_HELP[k]?.[2]} onClick={() => setTab(k)} className={`px-3 py-1.5 text-sm -mb-px border-b-2 ${tab === k ? 'border-sky-400 text-slate-100' : 'border-transparent text-slate-400 hover:text-slate-200'}`}>{l}</button>)}
    <button onClick={() => set({ on: true })} className="ml-auto mb-1 px-2 py-0.5 rounded border border-slate-600 text-[12px] text-slate-300 hover:bg-slate-800">🎨 ახალი დიზაინი</button>
  </div>
  return <div className="ads-tabs" role="tablist">
    <span className="font-semibold mr-3 text-slate-100">🔬 ანალიტიკა</span>
    {MAIN_TABS.map(k => <button key={k} role="tab" aria-selected={tab === k} title={TAB_HELP[k]?.[2]} onClick={() => setTab(k)} className="ads-tab">{L[k]}</button>)}
    <span ref={ref} className="relative">
      <button role="tab" aria-selected={inRest} aria-haspopup="menu" aria-expanded={more} onClick={() => setMore(!more)} className="ads-tab">{inRest ? L[tab] : 'მეტი'} ▾</button>
      {more && <div className="ads-menu" role="menu">{rest.map(([k, l]) => <button key={k} role="menuitem" aria-selected={tab === k} onClick={() => { setTab(k); setMore(false) }} title={TAB_HELP[k]?.[2]}>{l}</button>)}</div>}
    </span>
    <span className="ml-auto flex items-center gap-2">
      <span className="ads-seg" role="group" aria-label="ტექსტის ზომა">{DS_K.map(([k, l]) => <button key={l} aria-pressed={a.k === k} onClick={() => set({ k })} aria-label={`ტექსტის ზომა ${l}`}>{l}</button>)}</span>
      <span className="ads-seg"><button aria-pressed={a.narrow} onClick={() => set({ narrow: !a.narrow })} title="შინაარსი ეკრანის ცენტრში, ვიწრო სვეტად">📐 ცენტრში</button></span>
      <button onClick={() => set({ on: false })} className="text-[11px] text-slate-500 hover:text-slate-300" title="ძველი სახე">კლასიკური</button>
    </span>
  </div>
}

export default function AnalyticsConsole() {
  const [tab, setTab] = useState('console'); const [a, setA] = useDS()
  return (
    <div className={a.on ? `ads${a.narrow ? ' ads-narrow' : ''}` : ''} style={a.on ? { '--k': a.k } : undefined}>
      <TabsBar tab={tab} setTab={setTab} a={a} set={setA} />
      <div className="ads-body">
      {tab === 'console' && <Console />}
      {tab === 'nodes' && <div className="px-4 pt-4"><NodesGuide /></div>}
      {tab === 'nodes' && <AnalyticsCanvas />}
      {tab === 'studies' && <StudiesPanel />}
      {tab !== 'console' && tab !== 'nodes' && tab !== 'studies' && <div className="p-4 text-slate-200 w-full">{tab === 'weather' ? <Weather /> : tab === 'diff' ? <DateDiff /> : tab === 'tournament' ? <Tournament /> : tab === 'discovery' ? <Discovery /> : tab === 'home' ? <Home onGo={setTab} /> : tab === 'why' ? <Why /> : tab === 'motion' ? <Motion /> : tab === 'saved' ? <Saved onGo={setTab} /> : tab === 'quick' ? <QuickCheck /> : <Factors />}</div>}
      </div>
    </div>
  )
}
