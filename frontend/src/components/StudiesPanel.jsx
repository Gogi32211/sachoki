import { useEffect, useMemo, useState } from 'react'
import { api } from '../api'

// 📊 კვლევები (user 2026-11-07: "statistikis warmoeba unda movifiqrot kargad" → (ბ) a tab): every sealed study in the ledger, and
// one standard card per study — KPIs incl. R² / signal-to-noise, ladders over the three windows (colour AND dash, glaucoma),
// years with bear years marked, outcome distributions (box: p5-p95, quartiles, median, mean), tables. Cards come from
// research_out/<dir>/card.json (research_out/protocol_v2/cards.py); studies without one show spec + RESULT.md.
const SER = [{ c: '#6ea8f5', d: '' }, { c: '#f39a63', d: '7 5' }, { c: '#a3a29b', d: '2 4' }]
const POS = '#4fc49a', NEG = '#a3a29b', MARK = '#e8706f'
const sgn = v => (v == null || Number.isNaN(v) ? '—' : `${v > 0 ? '+' : ''}${(+v).toFixed(2)}`)
const numCls = s => (/^\+\d/.test(s) ? 'text-emerald-300' : /^[−-]\d/.test(s) ? 'text-rose-300' : '')

function verdictOf(s) {
  if (s.card_verdict) return { t: s.card_verdict, c: (/SUPPORTED|PASS|✓/.test(s.card_verdict) || /^[1-9]\d*\//.test(s.card_verdict)) ? 'text-emerald-300' : 'text-md-on-surface-var' }
  const v = Object.values(s.verdicts || {})
  if (!v.length) return { t: s.forward ? 'forward' : '—', c: 'text-md-on-surface-var' }
  return { t: v.some(x => /STOP|NULL|FAIL/.test(x)) ? 'NULL' : v[0], c: 'text-md-on-surface-var' }
}

function Lines({ ch }) {
  const W = 640, H = 230, L = 46, R = 12, T = 12, B = 34
  const vals = ch.series.flatMap(s => s.values).filter(v => v != null)
  const m = Math.max(0.2, ...vals.map(Math.abs)) * 1.15
  const x = i => L + (i + 0.5) * (W - L - R) / ch.x.length, y = v => T + (m - v) / (2 * m) * (H - T - B)
  const ticks = [-m, -m / 2, 0, m / 2, m].map(v => Math.round(v * 10) / 10)
  return (
    <div>
      <div className="flex gap-4 text-xs text-md-on-surface-var mb-1">{ch.series.map((s, i) =>
        <span key={s.name} className="flex items-center gap-1.5"><svg width="22" height="8"><line x1="0" y1="4" x2="22" y2="4" stroke={SER[i % 3].c} strokeWidth="2.5" strokeDasharray={SER[i % 3].d} /></svg>{s.name}</span>)}</div>
      <svg viewBox={`0 0 ${W} ${H}`} className="w-full" role="img" aria-label={ch.title}>
        {ticks.map(t => <g key={t}><line x1={L} x2={W - R} y1={y(t)} y2={y(t)} stroke={t === 0 ? '#6b6a64' : '#2c2c2a'} strokeWidth={t === 0 ? 1.2 : 1} />
          <text x={L - 6} y={y(t) + 4} textAnchor="end" fontSize="12" fill="#a3a29b">{t > 0 ? '+' : ''}{t}</text></g>)}
        {ch.x.map((lab, i) => <text key={lab} x={x(i)} y={H - 12} textAnchor="middle" fontSize="12" fill="#a3a29b">{lab}</text>)}
        {ch.series.map((s, k) => {
          const pts = s.values.map((v, i) => (v == null ? null : [x(i), y(v)])).filter(Boolean)
          return <g key={s.name}>
            <polyline points={pts.map(p => p.join(',')).join(' ')} fill="none" stroke={SER[k % 3].c} strokeWidth="2.2" strokeDasharray={SER[k % 3].d} strokeLinejoin="round" />
            {s.values.map((v, i) => v == null ? null : <circle key={i} cx={x(i)} cy={y(v)} r="4" fill={SER[k % 3].c}><title>{`${s.name} · ${ch.x[i]}: ${sgn(v)} ${ch.unit || ''}`}</title></circle>)}
          </g>
        })}
      </svg>
    </div>
  )
}

function Bars({ ch }) {
  const W = 640, H = 200, L = 46, R = 8, T = 10, B = 40
  const vals = ch.values.filter(v => v != null), m = Math.max(0.2, ...vals.map(Math.abs)) * 1.15
  const n = ch.x.length, bw = Math.min(18, (W - L - R) / n * 0.7)
  const x = i => L + (i + 0.5) * (W - L - R) / n, y = v => T + (m - v) / (2 * m) * (H - T - B)
  return (
    <div>
      {ch.marks?.some(Boolean) && <div className="text-xs text-md-on-surface-var mb-1 flex items-center gap-1.5"><span style={{ width: 8, height: 8, borderRadius: 4, background: MARK, display: 'inline-block' }} />{ch.mark_label}</div>}
      <svg viewBox={`0 0 ${W} ${H}`} className="w-full" role="img" aria-label={ch.title}>
        <line x1={L} x2={W - R} y1={y(0)} y2={y(0)} stroke="#6b6a64" />
        {[-m / 2, m / 2].map(t => <text key={t} x={L - 6} y={y(t) + 4} textAnchor="end" fontSize="12" fill="#a3a29b">{t > 0 ? '+' : ''}{(Math.round(t * 10) / 10)}</text>)}
        {ch.values.map((v, i) => v == null ? null : <g key={i}>
          <rect x={x(i) - bw / 2} y={Math.min(y(v), y(0))} width={bw} height={Math.max(1, Math.abs(y(v) - y(0)))} rx="3" fill={v >= 0 ? POS : NEG}><title>{`${ch.x[i]}: ${sgn(v)} ${ch.unit || ''}${ch.marks?.[i] ? ' · ' + ch.mark_label : ''}`}</title></rect>
          {ch.marks?.[i] && <circle cx={x(i)} cy={H - 30} r="3.5" fill={MARK} />}
        </g>)}
        {ch.x.map((lab, i) => (n <= 12 || i % 2 === 0) && <text key={lab} x={x(i)} y={H - 10} textAnchor="middle" fontSize="11" fill="#a3a29b">{lab.length === 4 ? `'${lab.slice(2)}` : lab}</text>)}
      </svg>
    </div>
  )
}

function Box({ ch }) {
  const W = 640, rowH = 58, L = 130, R = 16, H = ch.groups.length * rowH + 30
  const lo = Math.min(...ch.groups.map(g => g.p5)), hi = Math.max(...ch.groups.map(g => g.p95)), pad = (hi - lo) * 0.05
  const x = v => L + (v - lo + pad) / (hi - lo + 2 * pad) * (W - L - R)
  return (
    <svg viewBox={`0 0 ${W} ${H}`} className="w-full" role="img" aria-label={ch.title}>
      <line x1={x(0)} x2={x(0)} y1={4} y2={H - 24} stroke="#6b6a64" strokeDasharray="3 3" />
      <text x={x(0)} y={H - 8} textAnchor="middle" fontSize="12" fill="#a3a29b">0</text>
      {[lo, hi].map(t => <text key={t} x={x(t)} y={H - 8} textAnchor="middle" fontSize="12" fill="#a3a29b">{t > 0 ? '+' : ''}{t.toFixed(0)}</text>)}
      {ch.groups.map((g, i) => {
        const cy = 18 + i * rowH
        return <g key={g.name}>
          <text x={0} y={cy + 4} fontSize="13" fill="#e4e3dc">{g.name}</text>
          <text x={L} y={cy + 25} fontSize="11" fill="#a3a29b">{`n ${g.n.toLocaleString()} · საშ. ${sgn(g.mean)} · მედ. ${sgn(g.p50)}${g.mean_wo_top1 != null ? ` · ზედა 1 %-ის გარეშე ${sgn(g.mean_wo_top1)}` : ''}`}</text>
          <line x1={x(g.p5)} x2={x(g.p95)} y1={cy} y2={cy} stroke="#8a8982" strokeWidth="1.5" />
          <rect x={x(g.p25)} y={cy - 9} width={x(g.p75) - x(g.p25)} height="18" rx="3" fill="#3a4a63" stroke="#6ea8f5" strokeWidth="1" />
          <line x1={x(g.p50)} x2={x(g.p50)} y1={cy - 9} y2={cy + 9} stroke="#e4e3dc" strokeWidth="2" />
          <circle cx={x(g.mean)} cy={cy} r="4.5" fill="#f39a63"><title>{`საშუალო ${sgn(g.mean)}${g.mean_wo_top1 != null ? ` · ზედა 1 %-ის გარეშე ${sgn(g.mean_wo_top1)}` : ''}`}</title></circle>
        </g>
      })}
    </svg>
  )
}

function Table({ ch }) {
  const txt = ch.cols.length === 2
  return (
    <div className="overflow-x-auto">
      <table className="w-full text-sm">
        <thead><tr className="text-xs text-md-on-surface-var text-left">{ch.cols.map((c, i) => <th key={i} className={`py-1.5 pr-3 font-normal ${i ? 'text-right' : ''}`}>{c}</th>)}</tr></thead>
        <tbody>{ch.rows.map((r, i) => <tr key={i} className="border-t border-md-outline-var">{r.map((v, j) =>
          <td key={j} className={`py-1.5 pr-3 align-top ${j && !txt ? 'text-right font-mono' : ''} ${j && !txt ? numCls(String(v)) : ''} ${!j && txt ? 'text-md-on-surface-var whitespace-nowrap' : ''}`}>{v}</td>)}</tr>)}</tbody>
      </table>
    </div>
  )
}

const KIND = { lines: Lines, bars: Bars, box: Box, table: Table }
const TONE = { good: 'text-emerald-300', bad: 'text-rose-300', neutral: 'text-md-on-surface' }

function Card({ c }) {
  const [q, setQ] = useState(false)
  if (c.error) return <div className="p-4 text-md-on-surface-var">{c.error}</div>
  return (
    <div className="flex flex-col gap-4">
      <div>
        <div className="flex flex-wrap items-baseline gap-3">
          <span className="text-lg font-semibold">{c.name}</span>
          {c.verdict && <span className="text-sm text-md-on-surface-var">{c.verdict}</span>}
          <span className="text-xs text-md-on-surface-var ml-auto">{c.sealed}{c.seal ? ` · seal ${c.seal}` : ''}</span>
        </div>
        {c.summary && <div className="mt-1 text-[15px] leading-relaxed">{c.summary}</div>}
        {c.question && <button onClick={() => setQ(!q)} className="mt-1 text-xs text-md-primary hover:underline">{q ? 'კითხვის დამალვა' : 'წინასწარ ჩაწერილი კითხვა'}</button>}
        {q && <div className="mt-1 text-sm text-md-on-surface-var leading-relaxed">{typeof c.question === 'string' ? c.question : JSON.stringify(c.question)}</div>}
      </div>
      {c.kpis?.length > 0 && <div className="grid gap-3" style={{ gridTemplateColumns: 'repeat(auto-fit, minmax(150px, 1fr))' }}>
        {c.kpis.map(k => <div key={k.label} className="rounded-lg bg-md-surface-con px-3 py-2.5">
          <div className="text-xs text-md-on-surface-var">{k.label}</div>
          <div className={`text-xl font-medium ${TONE[k.tone] || ''}`}>{k.value}</div>
        </div>)}
      </div>}
      {c.r2 != null && <div className="text-xs text-md-on-surface-var leading-relaxed">
        R² {(c.r2 * 100).toFixed(3)} % — ჯგუფი ცალკეული აქციის 60-დღიანი შედეგის ამდენ წილს ხსნის. ეფექტი რეალურია, მაგრამ ერთ ტრეიდში ხმაური ყველაფერს ფარავს; ფულს მოაქვს ბევრი ტრეიდი, არა ერთი.
      </div>}
      {(c.charts || []).map((ch, i) => {
        const C = KIND[ch.kind]
        return C ? <div key={i} className="rounded-xl bg-md-surface-con px-4 py-3"><div className="text-sm text-md-on-surface-var mb-2">{ch.title}</div><C ch={ch} /></div> : null
      })}
      {c.notes?.length > 0 && <ul className="text-sm text-md-on-surface-var list-disc pl-5">{c.notes.map((n, i) => <li key={i}>{n}</li>)}</ul>}
      {c.result_md && !c.fallback && <details className="rounded-xl bg-md-surface-con px-4 py-3">
        <summary className="cursor-pointer text-sm text-md-on-surface-var">სრული ანგარიში ({c.result_md_name || 'RESULT.md'})</summary>
        <pre className="mt-2 whitespace-pre-wrap text-sm leading-relaxed font-sans">{c.result_md}</pre>
      </details>}
      {c.fallback && <div className="rounded-xl bg-md-surface-con px-4 py-3">
        <div className="text-xs text-md-on-surface-var mb-2">ამ კვლევას ჯერ ბარათი არ აქვს — RESULT.md:</div>
        <pre className="whitespace-pre-wrap text-sm leading-relaxed font-sans">{c.result_md || 'RESULT.md არ არის (forward ტესტი ჯერ არ წაკითხულა ან კვლევა დაუსრულებელია).'}</pre>
      </div>}
    </div>
  )
}

export default function StudiesPanel() {
  const [list, setList] = useState(null)
  const [sel, setSel] = useState(null)
  const [card, setCard] = useState(null)
  const [q, setQ] = useState('')
  const [only, setOnly] = useState('all')
  useEffect(() => { api.analyticsStudies().then(v => { setList(v.studies || []); const f = (v.studies || []).find(s => s.card); if (f) setSel(f.dir) }).catch(() => setList([])) }, [])
  useEffect(() => { if (sel) { setCard(null); api.analyticsStudy(sel).then(setCard).catch(e => setCard({ error: String(e) })) } }, [sel])
  const rows = useMemo(() => {
    const s = q.trim().toLowerCase()
    return (list || []).filter(x => (!s || x.name?.toLowerCase().includes(s) || x.question?.toLowerCase().includes(s))
      && (only === 'all' || (only === 'card' && x.card) || (only === 'pass' && (x.pass > 0 || x.weak > 0)) || (only === 'fwd' && x.forward)))
  }, [list, q, only])
  return (
    <div className="flex gap-4 p-4 text-sm text-md-on-surface min-h-full bg-md-surface">
      <div className="w-[360px] shrink-0 flex flex-col gap-3">
        <div className="text-base font-semibold">📊 კვლევები</div>
        <div className="flex flex-wrap gap-2 text-xs">
          <input value={q} onChange={e => setQ(e.target.value)} placeholder="ძებნა…" className="flex-1 min-w-[120px] bg-md-surface border border-md-outline-var rounded-lg px-2 py-1" />
          <select value={only} onChange={e => setOnly(e.target.value)} className="bg-md-surface border border-md-outline-var rounded-lg px-2 py-1">
            <option value="all">ყველა</option><option value="card">ბარათით</option><option value="pass">გავიდა / WEAK</option><option value="fwd">forward</option>
          </select>
        </div>
        <div className="text-xs text-md-on-surface-var">{list ? `${rows.length} / ${list.length} კვლევა · ბარათით ${list.filter(x => x.card).length}` : 'იტვირთება…'}</div>
        <div className="rounded-xl bg-md-surface-con overflow-auto max-h-[calc(100vh-200px)]">
          {rows.map(s => {
            const v = verdictOf(s)
            return <button key={s.dir} onClick={() => setSel(s.dir)} className={`w-full text-left px-3 py-2 border-t border-md-outline-var first:border-t-0 ${sel === s.dir ? 'bg-md-primary-container' : 'hover:bg-md-surface-high'}`}>
              <div className="flex items-center gap-2">
                <span className="font-mono text-[13px] truncate flex-1">{s.card ? '📊 ' : ''}{s.name}</span>
                <span className={`text-xs ${v.c}`}>{v.t}</span>
              </div>
              <div className="text-xs text-md-on-surface-var">{s.sealed}{s.k ? ` · k ${s.k}` : ''}</div>
            </button>
          })}
        </div>
      </div>
      <div className="flex-1 min-w-0 max-w-[900px]">
        {!sel ? <div className="text-md-on-surface-var p-4">აირჩიე კვლევა მარცხნივ.</div> : !card ? <div className="text-md-on-surface-var p-4">იტვირთება…</div> : <Card c={card} />}
      </div>
    </div>
  )
}
