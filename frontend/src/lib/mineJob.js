// ⛏ bar-miner background job: the id lives in localStorage so the job survives page switches (it runs in the backend)
export const MINE_KEY = 'analytics_mine_job'
export const getMineJob = () => { try { return localStorage.getItem(MINE_KEY) || null } catch (_) { return null } }
export const setMineJob = id => { try { id ? localStorage.setItem(MINE_KEY, id) : localStorage.removeItem(MINE_KEY) } catch (_) {} ; window.dispatchEvent(new Event('sachoki-mine-job')) }
