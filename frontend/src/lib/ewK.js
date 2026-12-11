// 〽️ EW swing size (2026-12-11, user "orive varianti gaakete da asarchvad mqondes 2 atr da 3 atr"): one shared choice for the
// Superchart row, the chart button and the Ultra column / filters — localStorage + a window event keep every open view in step.
import { useEffect, useState } from 'react'

const KEY = 'sc_ew_k'
export const readEwK = () => { try { return Number(localStorage.getItem(KEY)) === 3 ? 3 : 2 } catch { return 2 } }

export function useEwK() {
  const [k, setK] = useState(readEwK)
  useEffect(() => {
    const f = (e) => setK(e.detail === 3 ? 3 : 2)
    window.addEventListener('ew-k', f)
    return () => window.removeEventListener('ew-k', f)
  }, [])
  const pick = (v) => {
    try { localStorage.setItem(KEY, String(v)) } catch { /* private mode */ }
    window.dispatchEvent(new CustomEvent('ew-k', { detail: v }))
  }
  return [k, pick]
}
