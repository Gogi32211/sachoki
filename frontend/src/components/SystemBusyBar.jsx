import { useEffect, useState } from 'react'

// ⏳ one quiet line under the top bar on EVERY page while heavy work runs (user 2026-11-11): the nightly update and its
// stage, the 1D delta progress, other heavy processes, or "backend not answering". Reads /api/system/busy (async, file
// reads only). Polls only while the tab is visible, so a page left open at night adds no load.
const BASE = import.meta.env.VITE_API_URL || ''

function fmtEta(s) {
  if (!s || s <= 0) return ''
  const m = Math.round(s / 60)
  return m >= 60 ? `~${Math.floor(m / 60)} სთ ${m % 60} წთ` : `~${m} წთ`
}

export default function SystemBusyBar() {
  const [s, setS] = useState(null)          // last status
  const [down, setDown] = useState(0)       // consecutive failed polls
  useEffect(() => {
    let alive = true, t = null
    const tick = async () => {
      if (!document.hidden) {
        const ac = new AbortController(); const to = setTimeout(() => ac.abort(), 8000)
        try {
          const r = await fetch(BASE + '/api/system/busy', { signal: ac.signal })
          if (r.status === 404) { alive && (setS(null), setDown(0)) }       // older backend: stay silent
          else if (r.ok) { const v = await r.json(); alive && (setS(v), setDown(0)) }
          else alive && setDown(d => d + 1)
        } catch (_) { alive && setDown(d => d + 1) }
        clearTimeout(to)
      }
      if (alive) t = setTimeout(tick, 15000)
    }
    tick()
    const vis = () => { if (!document.hidden) { clearTimeout(t); tick() } }
    document.addEventListener('visibilitychange', vis)
    return () => { alive = false; clearTimeout(t); document.removeEventListener('visibilitychange', vis) }
  }, [])

  let text = null, tone = 'text-amber-200/90'
  if (down >= 2) {
    text = '⚠ ბექენდი არ პასუხობს — სავარაუდოდ მძიმე პროცესი მიდის (მაგ. ღამის განახლება). გვერდი თავისით აღდგება, როცა დაბრუნდება.'
    tone = 'text-red-200/90'
  } else if (s?.busy) {
    const parts = []
    if (s.nightly) {
      const at = new Date(s.nightly.started * 1000).toTimeString().slice(0, 5)
      parts.push(`⏳ ღამის განახლება მიდის (${at}-დან) — ${s.nightly.stage}`)
    }
    const d = s.delta
    if (d?.total) parts.push(`1D ${d.current_universe || ''} ${d.done.toLocaleString()}/${d.total.toLocaleString()} (${Math.round(d.pct)} %) ${fmtEta(d.eta_seconds)}`)
    const other = (s.procs || []).filter(p => p !== '1D delta worker')
    if (other.length) parts.push((s.nightly ? '' : '⏳ ') + other.join(', '))
    if (s.jobs?.length) parts.push(`⛏ ${s.jobs.map(j => j.kind).join(', ')}`)
    if (s.swap_gb >= 2) parts.push(`swap ${s.swap_gb} GB`)
    text = parts.join(' · ') + ' — აპი ამ დროს შეიძლება ნელა მუშაობდეს.'
  }
  if (!text) return null
  return (
    <div className={`px-3 md:px-4 py-1 text-[12px] leading-snug border-b border-white/5 bg-md-surface-high/60 ${tone}`} role="status">
      {text}
    </div>
  )
}
