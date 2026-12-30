// Possible reason of a move + how much it is discussed (backend/catalyst.py, 2026-12-30). Plain text, no boxes. Times are New York.
import { useEffect, useReducer, useState } from 'react'
import { api } from '../api'
import { catalyst, catalystOf, buzzDir, noReason, requestCatalyst, subscribeCatalyst, BIG } from '../catalystStore'

const DIR = { new: ['ახალი', 'text-emerald-300'], up: ['↑', 'text-emerald-300'], down: ['↓', 'text-rose-300'] }
const SECTOR = { Technology: 'ტექნოლოგია', Healthcare: 'ჯანდაცვა', Industrials: 'მრეწველობა', Financials: 'ფინანსები', Materials: 'მასალები', Energy: 'ენერგეტიკა', Utilities: 'კომუნალური',
  'Consumer Discretionary': 'არააუცილებელი მოხმარება', 'Consumer Staples': 'აუცილებელი მოხმარება', 'Real Estate': 'უძრავი ქონება', 'Communication Services': 'კომუნიკაციები' }
const clock = (t, session) => t.slice(0, 10) === session ? t.slice(11) : `${t.slice(8, 10)}.${t.slice(5, 7)} ${t.slice(11)}`
const short = (e) => e.k === 'halt' ? (e.r ? 'შეჩერდა' : 'პაუზა') : e.k === 'sec' ? `SEC ${e.x.split(':')[0]}` : 'სიახლე'
const pct = (now, old) => old ? Math.round(100 * (now / old - 1)) : null
const signed = (p) => `${p > 0 ? '+' : ''}${p} %`
const lag = (d) => `SEC-ის საბუთები ღამით ემატება, ბოლო: ${d?.sec_to ?? '—'}. სიახლეები: ${d?.times?.news ?? '—'}, შეჩერებები: ${d?.times?.halts ?? '—'} (ნიუ-იორკის დრო).`

export function WhyCell({ ticker, change }) {
  const d = catalyst(), w = catalystOf(ticker)?.w ?? []
  if (!w.length) {
    return noReason(ticker, change)
      ? <td className="px-2 py-1 text-left text-xs text-amber-300" title={`მოძრაობა ${BIG} %-ზე მეტია, მაგრამ უფასო წყაროებში მიზეზი არ ჩანს. ${lag(d)}`}>არ ჩანს</td>
      : <td className="px-2 py-1 text-left text-xs text-gray-600">—</td>
  }
  const e = w.find(x => x.r) ?? w[0]
  return (
    <td className={`px-2 py-1 text-left text-xs whitespace-nowrap ${e.r ? 'text-sky-200' : 'text-slate-400'}`}
      title={[...w.map(x => `${clock(x.t, d.session)} · ${x.x}`), w.some(x => x.r) ? '' : 'პაუზა მოძრაობის შედეგია, მიზეზი არ ჩანს.', lag(d)].filter(Boolean).join('\n')}>
      {short(e)} {clock(e.t, d.session)}{w.length > 1 ? ` +${w.length - 1}` : ''}
    </td>
  )
}

export function BuzzCell({ ticker }) {
  const b = catalystOf(ticker)?.b
  if (!b) return <td className="px-2 py-1 text-right font-mono text-xs text-gray-600">—</td>
  const dir = b[3] ? null : DIR[buzzDir(b)]
  return (
    <td className={`px-2 py-1 text-right font-mono text-xs whitespace-nowrap ${b[3] ? 'text-gray-500' : dir ? dir[1] : 'text-slate-300'}`}
      title={`ბოლო 24 საათში ${b[0]} ხსენება, წინა 24 საათში ${b[1] ?? 0}.${b[3] ? ' ეს სიტყვა ხშირად სხვა რამეს ნიშნავს, რიცხვი არასანდოა.' : ''}`}>
      {b[0]}{b[3] ? '?' : dir ? ` ${dir[0]}` : ''}
    </td>
  )
}

// one line over the Ultra table: where the discussion grows and where it falls
export function SectorBuzz() {
  const [, force] = useReducer(x => x + 1, 0)
  useEffect(() => subscribeCatalyst(force), [])
  const s = catalyst()?.sectors
  if (!s?.rows?.length) return null
  const all = pct(...s.total)
  return (
    <div className="flex flex-wrap items-baseline gap-x-4 gap-y-1 px-4 py-2 text-sm text-slate-300 border-b border-white/[0.07]"
      title="ხსენებები Reddit-ზე ბოლო 24 საათში, სექტორებად. ფერი აჩვენებს ცვლილებას საერთო ცვლილებასთან შედარებით: მწვანე მეტად გაიზარდა, ვარდისფერი მეტად შემცირდა.">
      <span className="text-slate-400">💬 განხილვა სექტორებში{all == null ? ' (ცვლილება გამოჩნდება პირველი 24 საათის შემდეგ)' : ` · სულ ${signed(all)}`}:</span>
      {s.rows.map(([name, now, old, top]) => {
        const p = pct(now, old), gap = p == null || all == null || Math.max(now, old) < 20 ? 0 : p - all
        return (
          <span key={name} title={`ყველაზე მეტად: ${top.map(([t, n]) => `${t} ${n}`).join(', ')}`} className={gap >= 25 ? 'text-emerald-300' : gap <= -25 ? 'text-rose-300' : ''}>
            {SECTOR[name] ?? name} <span className="font-mono">{now}</span>{p != null && ` ${signed(p)}`}
          </span>
        )
      })}
    </div>
  )
}

// Superchart: "why is it moving" and the discussion of this ticker and of its sector
export function CatalystLine({ ticker, change }) {
  const [d, setD] = useState(null)
  const [liveMove, setLive] = useState(null)      // today's move from the live prices: the last stored bar can be yesterday's
  useEffect(() => {
    let live = true
    setD(null); setLive(null)
    const load = () => fetch(`/api/catalyst/${encodeURIComponent(ticker)}`).then(r => r.json()).then(x => { if (live && !x.error) setD(x) }).catch(() => {})
    if (ticker) {
      load()
      api.premarket([ticker]).then(x => { const q = x?.data?.[ticker.toUpperCase()]; if (live) setLive(q?.rt_chg_pct ?? q?.pm_chg_pct ?? null) }).catch(() => {})
    }
    requestCatalyst()
    const id = setInterval(load, 5 * 60 * 1000)
    return () => { live = false; clearInterval(id) }
  }, [ticker])
  if (!d || d.ticker !== ticker?.toUpperCase()) return null
  const w = d.w ?? [], b = d.b, dir = b && !b[3] && DIR[buzzDir(b)], move = liveMove ?? change, big = Math.abs(move ?? 0) >= BIG, sb = d.sector_buzz
  const sp = sb && pct(sb[1], sb[2]), docs = (d.filings ?? []).filter(f => !w.some(e => e.k === 'sec' && e.t === f.t))
  return (
    <div className="px-1 mb-1 text-sm text-slate-200 leading-relaxed">
      <div title={lag(d)}>
        <span className="text-slate-400">რატომ მოძრაობს: </span>
        {w.map((e, i) => (
          <span key={i} className={e.r ? 'text-sky-200' : 'text-slate-300'}>
            {i > 0 && ' · '}<span className="font-mono">{clock(e.t, d.session)}</span> {e.u && /^https?:\/\//.test(e.u) ? <a href={e.u} target="_blank" rel="noopener noreferrer" className="underline">{e.x}</a> : e.x}
          </span>
        ))}
        {!w.some(e => e.r) && (big || w.length > 0) && <span className="text-amber-300">{w.length > 0 && ' · '}მიზეზი არ ჩანს</span>}
        {!w.length && !big && <span className="text-slate-400">წინა დახურვის შემდეგ ახალი არაფერია</span>}
      </div>
      <div>
        <span className="text-slate-400">💬 განხილვა 24 საათში: </span>
        {b ? <span className={dir ? dir[1] : ''}><span className="font-mono">{b[0]}</span> (წინა 24 საათში {b[1] ?? 0}){dir ? ` ${dir[0]}` : ''}{b[3] ? ' · არასანდოა, სიტყვა სხვა რამესაც ნიშნავს' : ''}</span> : 'არ ახსენებენ'}
        {sb && <span className="text-slate-300"> · სექტორი {SECTOR[sb[0]] ?? sb[0]} <span className="font-mono">{sb[1]}</span>{sp != null && ` ${signed(sp)}`}</span>}
        {docs.length > 0 && <span className="text-slate-400" title={docs.map(f => `${f.t} · ${f.form}: ${f.x}`).join('\n')}> · ბოლო საბუთი {docs[0].t.slice(8, 10)}.{docs[0].t.slice(5, 7)} {docs[0].form}: {docs[0].x}</span>}
      </div>
    </div>
  )
}
