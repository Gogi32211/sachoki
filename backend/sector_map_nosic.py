"""sector_map_nosic.py — tickers EDGAR knows but with NO SIC code (2026-11-08): investment companies. Split by what they file
(SEC submissions, recent forms): 10-K/10-Q = business development company → Financials (GICS puts BDCs in Financials);
N-CSR / N-PORT = closed-end fund → 'Funds & Notes' (display map only, blank in sector_map.json → RS vs SPY).
Also: SIC 'Blank Checks' → SPAC (display), SIC 09 fishing → Consumer Staples (agriculture rule), OZK = FDIC-filing bank →
Financials. Other odd SICs (6794 patent owners / franchisors, 8744 facility support) stay blank — no exact rule.
Run after sector_map_edgar.py and sector_map_delisted.py; writes data/sector_map_nosic.json."""
import json, time, collections
from sector_map_edgar import fetch, D


def main():
    m = json.load(open(f'{D}/sector_map.json')); x = json.load(open(f'{D}/sector_map_ext.json')); e = json.load(open(f'{D}/sector_map_edgar.json'))
    res = {}
    for k in [k for k, v in m.items() if not v and k in e]:
        o = e[k]
        if o['sic']:
            if o['sic_desc'] == 'Blank Checks': x[k] = 'SPAC'; res[k] = 'SPAC (Blank Checks)'
            elif o['sic_desc'].startswith('Fishing'): m[k] = x[k] = 'Consumer Staples'; res[k] = 'Staples (SIC 09 = agriculture rule)'
            else: res[k] = 'left blank: ' + o['sic_desc']
            continue
        j = fetch(f"https://data.sec.gov/submissions/CIK{int(o['cik']):010d}.json") or {}; time.sleep(0.13)
        forms = collections.Counter(j.get('filings', {}).get('recent', {}).get('form', []))
        if k == 'OZK': m[k] = x[k] = 'Financials'; res[k] = 'bank (FDIC filer)'
        elif forms.get('10-K', 0) + forms.get('10-Q', 0) > 0: m[k] = x[k] = 'Financials'; res[k] = 'BDC → Financials (files 10-K/10-Q)'
        elif sum(forms.get(f, 0) for f in ('N-CSR', 'N-CSRS', 'N-PORT-P', 'NPORT-P')) > 0: x[k] = 'Funds & Notes'; res[k] = 'closed-end fund (N-CSR)'
        else: res[k] = 'left blank: ' + ','.join(list(forms)[:4])
    json.dump(m, open(f'{D}/sector_map.json', 'w'), indent=0, sort_keys=True); json.dump(x, open(f'{D}/sector_map_ext.json', 'w'), indent=0, sort_keys=True)
    json.dump(res, open(f'{D}/sector_map_nosic.json', 'w'), indent=1, sort_keys=True)
    print(collections.Counter(v.split(':')[0] for v in res.values()))


if __name__ == "__main__":
    main()
