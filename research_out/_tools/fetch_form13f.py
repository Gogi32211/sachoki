"""Download all SEC Form 13F structured data sets (2013Q2 →) listed on the SEC page into source_data/sec/form13f. Resumable; 1 request / 2 s."""
import os, re, sys, time, requests
sys.path.insert(0, "/Users/sachoki/Desktop/sachoki-desktop/backend")
from sec_contact import sec_user_agent  # noqa: E402
OUT = "/Volumes/QUANT_RESEARCH/source_data/sec/form13f"; os.makedirs(OUT, exist_ok=True); UA = {"User-Agent": sec_user_agent()}
page = requests.get("https://www.sec.gov/data-research/sec-markets-data/form-13f-data-sets", headers=UA, timeout=60).text
links = sorted(set(re.findall(r'href="([^"]+13f[^"]*\.zip)"', page, re.I))); print("files", len(links), flush=True)
for u in links:
    fn = f"{OUT}/{u.rsplit('/', 1)[1]}"
    if os.path.exists(fn) and os.path.getsize(fn) > 1e6: continue
    for k in range(3):
        try:
            r = requests.get("https://www.sec.gov" + u, headers=UA, timeout=600)
            if r.status_code == 200:
                open(fn + ".part", "wb").write(r.content); os.replace(fn + ".part", fn); print("ok", os.path.basename(fn), round(len(r.content) / 1e6), "MB", flush=True); break
            print("http", r.status_code, u, flush=True)
        except Exception as e:
            print("err", type(e).__name__, u, flush=True)
        time.sleep(10)
    time.sleep(2)
print("done", len(os.listdir(OUT)), flush=True)
