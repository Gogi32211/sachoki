import { useEffect, useMemo, useRef, useState } from 'react'
import { api } from '../api'

// ☁️ Superchart situation clouds (user 2026-11-06). Saved ⭐ situations (📁 Analytics → შენახული) become shaded clouds over the
// days their observable words held on this ticker; when saved with a code, its fires are ▲ (coloured = inside, grey = outside).
// Many saved situations → one "☁️ სიტუაციები ▾" picker (search, "open today on this ticker" filter, zone counts for THIS ticker)
// and only the active ones (≤ 8) as compact chips on the bar. Descriptive structure, not a buy signal.
// ∑ (user 2026-11-07: "as many as possible — where they coincide"): with ≥ 2 active, "∑ ≥K" draws each situation as a thin
// lane on top and shades only the days where ≥ K of them hold together. Whether overlap pays is a test, not a given.
export const COLORS = [
  { fill: 'rgba(45,212,191,0.13)', edge: '#2dd4bf' },
  { fill: 'rgba(167,139,250,0.14)', edge: '#a78bfa' },
  { fill: 'rgba(251,191,36,0.12)', edge: '#fbbf24' },
  { fill: 'rgba(251,113,133,0.13)', edge: '#fb7185' },
  { fill: 'rgba(56,189,248,0.13)', edge: '#38bdf8' },
  { fill: 'rgba(163,230,53,0.12)', edge: '#a3e635' },
  { fill: 'rgba(251,146,60,0.13)', edge: '#fb923c' },
  { fill: 'rgba(232,121,249,0.13)', edge: '#e879f9' },
]
const KEY = 'superchart_clouds'
const KMIN = 'superchart_clouds_min'
const MAX = 8
const load = () => { try { return JSON.parse(localStorage.getItem(KEY) || '[]') } catch (_) { return [] } }
const loadMin = () => { try { return +localStorage.getItem(KMIN) || 0 } catch (_) { return 0 } }
export const wordsOf = f => (f.kind === 'situation' ? f.words : (f.words || []).slice(0, 2))
export const termsOf = f => (f.kind === 'situation' ? f.from?.terms : f.terms)
export const nameOf = f => (f.name && f.name !== f.id ? f.name : wordsOf(f).map(w => w.ka).join(' + '))

// shared with ☁️ SituationScanPanel: zones + code fires of the picked saved situations on one ticker → chart clouds / ▲ marks
export function useSituationZones(ticker, picked, intraday) {
  const [res, setRes] = useState({})
  const key = picked.map(f => f.id).join(',')
  useEffect(() => {
    if (intraday || !ticker || !picked.length) { setRes({}); return }
    let alive = true
    Promise.all(picked.map(f => api.analyticsSituationZones(ticker, wordsOf(f), termsOf(f)).then(r => [f.id, r]).catch(e => [f.id, { error: String(e) }])))
      .then(rs => { if (alive) setRes(Object.fromEntries(rs)) })
    return () => { alive = false }
  }, [key, ticker, intraday])  // eslint-disable-line react-hooks/exhaustive-deps
  return res
}

export function buildClouds(picked, res) {
  const clouds = [], fires = new Map()
  picked.forEach((f, i) => {
    const id = f.id, r = res[id], c = COLORS[i % COLORS.length]
    if (!r || r.error) return
    r.zones.forEach(z => clouds.push({ start: z.start, end: z.end, color: c.fill, edge: c.edge, label: `${id} · ${z.n}დ`, lane: i }))
    // one ▲ per day and code: situations saved on the same code share it ("S12+S13"); coloured if inside any of their zones
    const tk = JSON.stringify(termsOf(f) || null)
    r.fires.forEach(fr => {
      const k = `${fr.d}|${tk}`, g = fires.get(k) || { time: fr.d, ids: [], inside: null }
      g.ids.push(id); if (fr.inside && !g.inside) g.inside = c.edge
      fires.set(k, g)
    })
  })
  const marks = [...fires.values()].map(g => ({ time: g.time, color: g.inside || '#94a3b8', text: g.ids.join('+') }))
  return { clouds: clouds.length ? clouds : null, marks: marks.length ? marks : null }
}

export default function SituationCloudBar({ ticker, intraday, onChange }) {
  const [favs, setFavs] = useState(null)
  const [sel, setSel] = useState(load)
  const [sum, setSum] = useState({})          // every id → {zones, open, last} on this ticker (picker)
  const [open, setOpen] = useState(false)
  const [q, setQ] = useState('')
  const [onlyOpen, setOnlyOpen] = useState(false)
  const [kmin, setKmin] = useState(loadMin)   // 0 = every cloud full height · K = ∑ overlap ≥ K
  const box = useRef(null)
  useEffect(() => {
    const h = () => api.analyticsSaved().then(v => setFavs((v.favourites || []).filter(f => f.words?.length))).catch(() => setFavs([]))
    h(); window.addEventListener('focus', h); return () => window.removeEventListener('focus', h)
  }, [])
  useEffect(() => { try { localStorage.setItem(KEY, JSON.stringify(sel)) } catch (_) {} }, [sel])
  useEffect(() => { try { localStorage.setItem(KMIN, String(kmin)) } catch (_) {} }, [kmin])
  useEffect(() => {
    const h = e => { if (box.current && !box.current.contains(e.target)) setOpen(false) }
    document.addEventListener('mousedown', h); return () => document.removeEventListener('mousedown', h)
  }, [])
  // active clouds (zones + code fires)
  const picked = useMemo(() => (favs ? sel.map(id => favs.find(f => f.id === id)).filter(Boolean) : []), [favs, sel])
  const res = useSituationZones(ticker, picked, intraday)
  // picker counts for this ticker — fetched when the picker opens
  useEffect(() => {
    if (!open || !favs?.length || intraday || !ticker) return
    let alive = true; setSum({})
    api.analyticsSituationSummary(ticker, favs.map(f => ({ id: f.id, words: wordsOf(f) })))
      .then(v => { if (alive) setSum(Object.fromEntries((v.rows || []).map(r => [r.id, r]))) }).catch(() => {})
    return () => { alive = false }
  }, [open, favs, ticker, intraday])
  useEffect(() => {
    const { clouds, marks } = buildClouds(picked, res)
    const k = sel.length >= 2 ? Math.min(kmin, sel.length) : 0
    onChange?.({ clouds, marks, min: k })
  }, [res, picked, kmin])  // eslint-disable-line react-hooks/exhaustive-deps

  const list = useMemo(() => {
    const s = q.trim().toLowerCase()
    return (favs || []).filter(f => !s || `${f.id} ${f.name || ''} ${wordsOf(f).map(w => `${w.ka} ${w.en || ''}`).join(' ')}`.toLowerCase().includes(s))
      .filter(f => !onlyOpen || sum[f.id]?.open)
      .sort((a, b) => (sel.includes(b.id) - sel.includes(a.id)) || ((sum[b.id]?.open ? 1 : 0) - (sum[a.id]?.open ? 1 : 0)) || a.id.localeCompare(b.id, undefined, { numeric: true }))
  }, [favs, q, onlyOpen, sum, sel])

  if (!favs) return null
  const tog = id => setSel(s => s.includes(id) ? s.filter(x => x !== id) : (s.length >= MAX ? [...s.slice(1), id] : [...s, id]))
  const goSaved = () => { window.dispatchEvent(new CustomEvent('sachoki-open-tab', { detail: 'analytics' })) }
  const swatch = (on, c) => <span className="shrink-0" style={{ width: 10, height: 10, borderRadius: 3, background: on ? c.edge : 'transparent', border: `1.5px solid ${on ? c.edge : '#5b5b70'}` }} />
  const nOpen = Object.values(sum).filter(r => r.open).length

  return (
    <div ref={box} className="relative flex flex-wrap items-center gap-x-2 gap-y-1 px-1 text-xs">
      <button onClick={() => !intraday && setOpen(!open)} aria-expanded={open} aria-haspopup="dialog" disabled={intraday}
        title={intraday ? 'ღრუბლები მხოლოდ 1D-ზე' : 'შენახული სიტუაციები (ანალიტიკა → 📁 შენახული) — ღრუბელი = დღეები, როცა ეს სტრუქტურა იყო ამ ტიკერზე'}
        className={`inline-flex items-center gap-1.5 px-2.5 py-1 rounded-lg border ${open ? 'bg-md-primary-container text-md-on-primary-container border-md-primary-container' : 'bg-md-surface border-md-outline-var text-md-on-surface hover:border-md-outline'} disabled:opacity-50`}>
        ☁️ სიტუაციები{sel.length ? <span className="text-md-on-surface-var">· {sel.length}</span> : null}{favs.length ? <span className="text-md-on-surface-var">/ {favs.length}</span> : null} ▾
      </button>
      {intraday && <span className="text-md-on-surface-var">მხოლოდ 1D-ზე</span>}
      {!intraday && sel.length >= 2 && <span className="inline-flex items-center rounded-lg border border-md-outline-var overflow-hidden"
        title={'ყველა = თითო ღრუბელი მთელ სიმაღლეზე\n∑ ≥K = თითო სიტუაცია ზემოთ წვრილ ზოლად, დაჩრდილულია მხოლოდ დღეები, როცა ≥K სიტუაცია ერთად მოქმედებს\n(თანხვედრა ჯერ ტესტია — ამ პროექტში მრავალი თანხვედრა ხშირად არ ძლიერდებოდა)'}>
        {[0, ...Array.from({ length: sel.length - 1 }, (_, j) => j + 2)].map(k => {
          const on = (kmin >= 2 ? Math.min(kmin, sel.length) : 0) === k
          return <button key={k} onClick={() => setKmin(k)} aria-pressed={on}
            className={`px-2 py-1 ${on ? 'bg-md-primary-container text-md-on-primary-container' : 'text-md-on-surface-var hover:text-md-on-surface'}`}>{k ? `∑≥${k}` : 'ყველა'}</button>
        })}
      </span>}
      {!intraday && sel.map((id, i) => {
        const f = favs.find(x => x.id === id); if (!f) return null
        const r = res[id], c = COLORS[i % COLORS.length]
        return <span key={id} className="inline-flex items-center gap-1.5 pl-2 pr-1 py-0.5 rounded-lg bg-md-surface-con border border-md-outline-var"
          title={`${id}: ${wordsOf(f).map(w => `${w.ka}${w.lag ? ` ~${w.lag}დ` : ''}`).join(' ∧ ')}${termsOf(f) ? `\n▲ ${id} ფერადი = კოდი ზონის შიგნით · ▲ ${id} ნაცრისფერი = ზონის გარეთ` : ''}`}>
          {swatch(true, c)}<span className="font-mono text-md-on-surface">{id}</span>
          <span className="max-w-[160px] truncate text-md-on-surface-var">{nameOf(f)}</span>
          {r && !r.error && <span className="text-md-on-surface-var whitespace-nowrap">· {r.zones.length} ზონა{r.fires.length ? ` · ▲ კოდი ${r.fires_in}/${r.fires.length} შიგნით` : ''}{r.open && <span className="ml-1" style={{ color: c.edge }}>● ღიაა</span>}</span>}
          {!r && <span className="text-md-on-surface-var">…</span>}
          {r?.error && <span className="text-amber-300 max-w-[220px] truncate" title={r.error}>· {r.error}</span>}
          <button onClick={() => tog(id)} aria-label={`${id} გამორთვა`} className="px-1 text-md-on-surface-var hover:text-md-on-surface">✕</button>
        </span>
      })}

      {open && <div role="dialog" aria-label="სიტუაციების არჩევა" className="absolute left-0 top-full mt-1.5 z-40 w-[440px] max-w-[92vw] rounded-xl border border-md-outline-var bg-md-surface-high shadow-2xl p-2">
        <div className="flex items-center gap-2 mb-2">
          <input autoFocus value={q} onChange={e => setQ(e.target.value)} placeholder="ძებნა: სახელი, სიტყვა, S1…"
            className="flex-1 bg-md-surface border border-md-outline-var rounded-lg px-2.5 py-1.5 text-xs text-md-on-surface focus:outline-none focus:border-md-primary" />
          <button onClick={() => setOnlyOpen(!onlyOpen)} aria-pressed={onlyOpen} title="მხოლოდ ის სიტუაციები, რომლებიც ამ ტიკერზე დღესაც გრძელდება"
            className={`px-2 py-1.5 rounded-lg border whitespace-nowrap ${onlyOpen ? 'bg-md-primary-container text-md-on-primary-container border-md-primary-container' : 'border-md-outline-var text-md-on-surface-var hover:text-md-on-surface'}`}>● ღია დღეს{Object.keys(sum).length ? ` · ${nOpen}` : ''}</button>
        </div>
        <div className="text-[11px] text-md-on-surface-var px-1 mb-1">{ticker} · ერთდროულად მაქს. {MAX} · {sel.length} ჩართული</div>
        <div className="max-h-[320px] overflow-auto">
          {!list.length && <div className="px-2 py-3 text-md-on-surface-var">{favs.length ? 'ვერაფერი მოიძებნა' : 'შენახული სიტუაცია ჯერ არ არის'}</div>}
          {list.map(f => {
            const i = sel.indexOf(f.id), on = i >= 0, c = COLORS[(on ? i : sel.length) % COLORS.length], s = sum[f.id]
            return <button key={f.id} onClick={() => tog(f.id)} aria-pressed={on}
              className={`w-full flex items-start gap-2.5 text-left px-2 py-1.5 rounded-lg ${on ? 'bg-md-surface-highest' : 'hover:bg-md-surface-con'}`}>
              <span className="mt-1">{swatch(on, c)}</span>
              <span className="flex-1 min-w-0">
                <span className="flex items-baseline gap-2"><span className="font-mono text-md-on-surface">{f.id}</span>
                  <span className="truncate text-md-on-surface">{f.name && f.name !== f.id ? f.name : wordsOf(f).map(w => `${w.ka}${w.lag ? ` ~${w.lag}დ` : ''}`).join(' + ')}</span></span>
                <span className="block truncate text-[11px] text-md-on-surface-var">{f.name && f.name !== f.id ? wordsOf(f).map(w => `${w.ka}${w.lag ? ` ~${w.lag}დ` : ''}`).join(' + ') + ' · ' : ''}{f.kind === 'combo' ? 'კომბინაცია' : 'სიტუაცია'}{termsOf(f) ? ' + კოდი (▲)' : ''}{f.from?.src?.ticker || f.src?.ticker ? ` · ${f.from?.src?.ticker || f.src?.ticker}-დან` : ''}</span>
              </span>
              <span className="shrink-0 text-right text-[11px] text-md-on-surface-var whitespace-nowrap">
                {s ? (s.error ? '—' : <>{s.zones} ზონა{s.open ? <span className="block text-md-positive">● ღიაა დღეს</span> : s.last ? <span className="block">ბოლო {s.last}</span> : null}</>) : '…'}
              </span>
            </button>
          })}
        </div>
        <div className="flex items-center justify-between border-t border-md-outline-var mt-2 pt-2 px-1 text-[11px] text-md-on-surface-var">
          <span>ახალი სიტუაცია: ანალიტიკა → ⛏ შედეგი → ☆</span>
          <button onClick={goSaved} className="text-md-primary hover:underline">📁 შენახული →</button>
        </div>
      </div>}
    </div>
  )
}
