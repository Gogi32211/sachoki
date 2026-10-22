"""sector_map_fill.py — fill blank sectors in data/sector_map.json (2026-10-22, user: "Fill blank sectors").

WHY THEY WERE BLANK. data/sector_map.json (built 2026-07-13 from Massive reference SIC codes) maps a
ticker to one of the 11 sector names the 🏆RS gate turns into a sector ETF (edge_replay._prep S2E,
main._RS_S2E). 1,759 of 4,956 entries were "". Three causes:
  1. data_massive._sic_to_sector() had HOLES — whole SIC families mapped to "" although Massive did
     return a SIC code: REITs (6798), medical instruments (3841-3851), construction (1500-1799),
     wholesale trade (50xx/51xx), advertising (731x), royalty trusts (6792/6795), ... — 76 distinct
     SIC descriptions among the blanks. Fixed in data_massive too, so future fetches agree.
  2. No SIC at all (funds, ETPs, many ADRs/preferreds) and SPACs ("Blank Checks") — no operating
     sector exists, so they stay "" and keep the SPY fallback. Deliberate.
  3. Not in data/ticker_info_cache.json at all — nothing local to go on; stays "".

SOURCE. Local only: data/ticker_info_cache.json, whose `industry` field IS Massive's sic_description
(data_massive._massive_reference). No vendor call, no yfinance. Where the cache already carries a
sector (its own _sic_to_sector covered the code), that sector is used as-is.

MAPPING. INDUSTRY_TO_SECTOR below, one line per SEC SIC description, reviewed by hand against the
GICS sector the typical constituent sits in (e.g. homebuilders → Consumer Discretionary, trading
distributors → Industrials, metals service centers → Materials, measuring instruments → Technology).
"Patent Owners & Lessors" is too heterogeneous and stays blank.

OUTPUT. data/sector_map.json replaced atomically; the previous file is kept as
data/sector_map.pre_fill_2026-10-22.json. Prints counts. Re-runnable (idempotent).
NB the running backend caches the map (edge_replay._RS_REF, main._RS_CACHE): it takes effect on the
next backend restart / frame rebuild.
"""
import json, os, shutil
from collections import Counter

HERE = os.path.dirname(os.path.abspath(__file__))
DATA = os.path.join(HERE, "..", "data")
MAP = os.path.join(DATA, "sector_map.json")
BACKUP = os.path.join(DATA, "sector_map.pre_fill_2026-10-22.json")
INFO = os.path.join(DATA, "ticker_info_cache.json")

HC, RE, CD, CS, IN, TE, CO, EN, MA, FI = ("Healthcare", "Real Estate", "Consumer Discretionary", "Consumer Staples",
                                          "Industrials", "Technology", "Communication Services", "Energy",
                                          "Materials", "Financials")
INDUSTRY_TO_SECTOR = {
    "Real Estate Investment Trusts": RE,
    "Surgical & Medical Instruments & Apparatus": HC,
    "Orthopedic, Prosthetic & Surgical Appliances & Supplies": HC,
    "Electromedical & Electrotherapeutic Apparatus": HC,
    "X-Ray Apparatus & Tubes & Related Irradiation Apparatus": HC,
    "Dental Equipment & Supplies": HC,
    "Ophthalmic Goods": HC,
    "Laboratory Apparatus & Furniture": HC,
    "Wholesale-Drugs, Proprietaries & Druggists' Sundries": HC,
    "Services-Educational Services": CD,
    "Services-Child Day Care Services": CD,
    "Services-Automotive Repair, Services & Parking": CD,
    "Operative Builders": CD,
    "General Bldg Contractors - Residential Bldgs": CD,
    "Sporting & Athletic Goods, Nec": CD,
    "Games, Toys & Children'S Vehicles (No Dolls & Bicycles)": CD,
    "Dolls & Stuffed Toys": CD,
    "Jewelry, Silverware & Plated Ware": CD,
    "Watches, Clocks, Clockwork Operated Devices/Parts": CD,
    "Photographic Equipment & Supplies": CD,
    "Wholesale-Motor Vehicles & Motor Vehicle Parts & Supplies": CD,
    "Wholesale-Motor Vehicle Supplies & New Parts": CD,
    "Wholesale-Jewelry, Watches, Precious Stones & Metals": CD,
    "Wholesale-Apparel, Piece Goods & Notions": CD,
    "Wholesale-Groceries, General Line": CS,
    "Wholesale-Groceries & Related Products": CS,
    "Wholesale-Farm Product Raw Materials": CS,
    "Wholesale-Beer, Wine & Distilled Alcoholic Beverages": CS,
    "Wholesale-Miscellaneous Nondurable Goods": CS,
    "Services-Help Supply Services": IN,
    "Services-Employment Agencies": IN,
    "General Bldg Contractors - Nonresidential Bldgs": IN,
    "Construction - Special Trade Contractors": IN,
    "Heavy Construction Other Than Bldg Const - Contractors": IN,
    "Water, Sewer, Pipeline, Comm & Power Line Construction": IN,
    "Electrical Work": IN,
    "Auto Controls For Regulating Residential & Comml Environments": IN,
    "Services-Equipment Rental & Leasing, Nec": IN,
    "Services-Miscellaneous Equipment Rental & Leasing": IN,
    "Services-To Dwellings & Other Buildings": IN,
    "Services-Consumer Credit Reporting, Collection Agencies": IN,
    "Services-Mailing, Reproduction, Commercial Art & Photography": IN,
    "Services-Legal Services": IN,
    "Miscellaneous Manufacturing Industries": IN,
    "Wholesale-Machinery, Equipment & Supplies": IN,
    "Wholesale-Industrial Machinery & Equipment": IN,
    "Wholesale-Durable Goods, Nec": IN,
    "Wholesale-Durable Goods": IN,
    "Wholesale-Misc Durable Goods": IN,
    "Wholesale-Hardware": IN,
    "Wholesale-Hardware & Plumbing & Heating Equipment & Supplies": IN,
    "Wholesale-Professional & Commercial Equipment & Supplies": IN,
    "Wholesale-Lumber & Other Construction Materials": IN,
    "Wholesale-Lumber, Plywood, Millwork & Wood Panels": IN,
    "Industrial Instruments For Measurement, Display, And Control": TE,
    "Measuring & Controlling Devices, Nec": TE,
    "Totalizing Fluid Meters & Counting Devices": TE,
    "Wholesale-Computers & Peripheral Equipment & Software": TE,
    "Wholesale-Electronic Parts & Equipment, Nec": TE,
    "Services-Advertising": CO,
    "Services-Advertising Agencies": CO,
    "Services-Direct Mail Advertising Services": CO,
    "Services-Motion Picture Theaters": CO,
    "Services-Video Tape Rental": CO,
    "Oil Royalty Traders": EN,
    "Mineral Royalty Traders": EN,
    "Miscellaneous Products Of Petroleum & Coal": EN,
    "Wholesale-Petroleum & Petroleum Products (No Bulk Stations)": EN,
    "Wholesale-Petroleum Bulk Stations & Terminals": EN,
    "Wholesale-Metals Service Centers & Offices": MA,
    "Wholesale-Metals & Minerals (No Petroleum)": MA,
    "Wholesale-Chemicals & Allied Products": MA,
    "Investors, Nec": FI,
    "Electric Services": "Utilities",
}
STAY_BLANK = {"", "Blank Checks", "Patent Owners & Lessors"}
VALID = {HC, RE, CD, CS, IN, TE, CO, EN, MA, FI, "Utilities"}


def main():
    m = json.load(open(MAP))
    info = json.load(open(INFO))
    g = lambda t: (info[t][0] if isinstance(info[t], list) else info[t]) or {}
    out, how = dict(m), Counter()
    unmapped = Counter()
    for t, s in m.items():
        if s:
            continue
        if t not in info:
            how["not in ticker_info (stays blank)"] += 1
            continue
        sec = (g(t).get("sector") or "").strip()
        ind = (g(t).get("industry") or "").strip()
        if sec in VALID:
            out[t] = sec; how["sector from ticker_info"] += 1
        elif ind in INDUSTRY_TO_SECTOR:
            out[t] = INDUSTRY_TO_SECTOR[ind]; how["industry → sector map"] += 1
        elif ind in STAY_BLANK:
            how[f"stays blank: {ind or 'no SIC'}"] += 1
        else:
            unmapped[ind] += 1; how["unmapped industry (stays blank)"] += 1
    if not os.path.exists(BACKUP):
        shutil.copy2(MAP, BACKUP)
    tmp = MAP + ".tmp"
    with open(tmp, "w") as f:
        json.dump(out, f)
    os.replace(tmp, MAP)
    before = sum(1 for s in m.values() if not s); after = sum(1 for s in out.values() if not s)
    print(f"blank before {before} → after {after} (filled {before - after}) · backup {os.path.basename(BACKUP)}")
    for k, v in how.most_common():
        print(f"  {v:5d}  {k}")
    if unmapped:
        print("  unmapped:", dict(unmapped))
    print("  filled by sector:", dict(Counter(out[t] for t in m if not m[t] and out[t]).most_common()))


if __name__ == "__main__":
    main()
