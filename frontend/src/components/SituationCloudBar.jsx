import { useEffect, useState } from 'react'
import { api } from '../api'

// ☁️ Superchart situation clouds (user 2026-11-06). Pick saved ⭐ situations (📁 Analytics → შენახული); each becomes a shaded
// cloud over the days its observable words held on this ticker, and — when it was saved together with a code — that code's
// fires appear as ▲ (coloured = inside a cloud, grey = outside). Up to 3 at once. Descriptive structure, not a buy signal.
const COLORS = [
  { fill: 'rgba(45,212,191,0.13)', edge: '#2dd4bf' },
  { fill: 'rgba(167,139,250,0.14)', edge: '#a78bfa' },
  { fill: 'rgba(251,191,36,0.12)', edge: '#fbbf24' },
]
const KEY = 'superchart_clouds'
const load = () => { try { return JSON.parse(localStorage.getItem(KEY) || '[]') } catch (_) { return [] } }

export default function SituationCloudBar({ ticker, intraday, onChange }) {
  const [favs, setFavs] = useState(null)
  const [sel, setSel] = useState(load)
  const [res, setRes] = useState({})
  useEffect(() => { api.analyticsSaved().then(v => setFavs((v.favourites || []).filter(f => f.words?.length))).catch(() => setFavs([])) }, [])
  useEffect(() => { try { localStorage.setItem(KEY, JSON.stringify(sel)) } catch (_) {} }, [sel])
  useEffect(() => {
    if (!favs || intraday || !ticker) { setRes({}); return }
    let alive = true
    const picked = sel.map(id => favs.find(f => f.id === id)).filter(Boolean)
    Promise.all(picked.map(f => {
      const words = f.kind === 'situation' ? f.words : f.words.slice(0, 2)
      const terms = f.kind === 'situation' ? f.from?.terms : f.terms
      return api.analyticsSituationZones(ticker, words, terms).then(r => [f.id, r]).catch(e => [f.id, { error: String(e) }])
    })).then(rs => { if (alive) setRes(Object.fromEntries(rs)) })
    return () => { alive = false }
  }, [favs, sel, ticker, intraday])
  useEffect(() => {
    const clouds = [], marks = []
    sel.forEach((id, i) => {
      const r = res[id], c = COLORS[i % COLORS.length]
      if (!r || r.error) return
      r.zones.forEach(z => clouds.push({ start: z.start, end: z.end, color: c.fill, edge: c.edge, label: `${id} · ${z.n}დ` }))
      r.fires.forEach(f => marks.push({ time: f.d, color: f.inside ? c.edge : '#64748b', text: f.inside ? id : '' }))
    })
    onChange?.({ clouds: clouds.length ? clouds : null, marks: marks.length ? marks : null })
  }, [res, sel])  // eslint-disable-line react-hooks/exhaustive-deps

  if (!favs) return null
  const tog = id => setSel(s => s.includes(id) ? s.filter(x => x !== id) : [...s, id].slice(-3))
  return (
    <div className="flex flex-wrap items-center gap-x-3 gap-y-1 px-1 text-[13px]">
      <span className="text-md-on-surface-var" title="შენახული სიტუაციები (ანალიტიკა → 📁 შენახული). ღრუბელი = დღეები, როცა ეს დაკვირვებადი სტრუქტურა იყო ამ ტიკერზე; ▲ = კოდის გასროლა (ფერადი — ღრუბლის შიგნით, ნაცრისფერი — გარეთ). აღწერაა, არა ყიდვის სიგნალი.">☁️ სიტუაცია</span>
      {intraday && <span className="text-md-on-surface-var/70">მხოლოდ 1D-ზე</span>}
      {!favs.length && <span className="text-md-on-surface-var/70">ჯერ არცერთი — ანალიტიკაში ⛏ შედეგის „სიტყვების“ სვეტში ☆</span>}
      {!intraday && favs.map(f => {
        const i = sel.indexOf(f.id), on = i >= 0, c = COLORS[(on ? i : 0) % COLORS.length], r = res[f.id]
        const title = `${f.id}${f.name !== f.id ? ' · ' + f.name : ''}: ${(f.kind === 'situation' ? f.words : f.words.slice(0, 2)).map(w => `${w.ka}${w.lag ? ` ~${w.lag}დ` : ''}`).join(' ∧ ')}`
        return <button key={f.id} onClick={() => tog(f.id)} aria-pressed={on} title={title}
          className={`inline-flex items-center gap-1.5 ${on ? 'text-white' : 'text-md-on-surface-var hover:text-white'}`}>
          <span style={{ width: 10, height: 10, borderRadius: 3, background: on ? c.edge : 'transparent', border: `1.5px solid ${on ? c.edge : '#64748b'}` }} />
          <span className="font-mono">{f.id}</span>
          <span className="max-w-[220px] truncate">{(f.kind === 'situation' ? f.words : f.words.slice(0, 2)).map(w => w.ka).join(' + ')}</span>
          {on && r && !r.error && <span className="text-md-on-surface-var/80">· {r.zones.length} ზონა{r.fires.length ? ` · კოდი ${r.fires_in}/${r.fires.length} შიგნით` : ''}{r.open ? ' · ღიაა' : ''}</span>}
          {on && r?.error && <span className="text-amber-300">· {r.error}</span>}
        </button>
      })}
    </div>
  )
}
