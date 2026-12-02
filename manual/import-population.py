"""
Population of every region (Bund/Länder/Kreise/Gemeinden in DE, Österreich/Länder/Bezirke/
Gemeinden in AT) into the Directus `population` table, one row per region and Stichtag.

The frontend reads population only from this table (klimadashboard-core
`$lib/utils/population.ts`); `regions.population` is deprecated.

Convention: `period` is the real Stichtag.
  - AT: 1.1. of the year ("Bevölkerung zu Jahresbeginn")         → YYYY-01-01
  - DE: 31.12. of the year (Fortschreibung des Bevölkerungsstandes) → YYYY-12-31
        plus the latest quarter from the Gemeindeverzeichnis       → e.g. 2025-06-30
The frontend counts a row for the calendar year of its Stichtag (latest Stichtag wins).

Sources — see `load_at()` / `load_de()` for details.

Idempotent: rows are matched on (region, period); changed values are updated, nothing is
deleted. Regions are matched by `code` (AGS / Gemeindekennziffer) within the country.

  python3 manual/import-population.py at                 # dry-run
  python3 manual/import-population.py at --write
  python3 manual/import-population.py de --write
"""

import os
import csv
import json
import argparse
import urllib.parse
import urllib.request
from collections import defaultdict

HERE = os.path.dirname(os.path.abspath(__file__))
ENV_FILE = os.path.join(HERE, "..", ".env")
DATA_DIR = os.path.join(HERE, "population")


def load_env():
    env = {}
    with open(ENV_FILE, encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if line and not line.startswith("#") and "=" in line:
                k, v = line.split("=", 1)
                env[k.strip()] = v.strip().strip("'\"")
    return env


ENV = load_env()
API = ENV["DIRECTUS_API_URL"].rstrip("/")
TOKEN = ENV["DIRECTUS_API_TOKEN"]


def api(method, path, params=None, body=None):
    url = f"{API}/{path}"
    if params:
        url += "?" + urllib.parse.urlencode(params)
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(url, data=data, method=method, headers={
        "Authorization": f"Bearer {TOKEN}", "Content-Type": "application/json"})
    with urllib.request.urlopen(req, timeout=300) as r:
        raw = r.read()
    return json.loads(raw)["data"] if raw else None


def regions_by_code(country):
    rows = api("GET", "items/regions", {
        "filter": json.dumps({"country": {"_eq": country}}),
        "fields": "id,code,code_short,layer,name", "limit": "-1"})
    out = {}
    for r in rows:
        code = (r["code"] or "").strip()
        if country == "DE" and r["layer"] == "municipality":
            code = (r["code_short"] or "").strip()  # 8-digit AGS (code is the 12-digit ARS)
        if r["layer"] == "country":
            code = country
        if code:
            out[(r["layer"], code)] = r
    return out


def existing_rows(region_ids):
    out = {}
    ids = sorted(region_ids)
    for i in range(0, len(ids), 150):
        rows = api("GET", "items/population", {
            "filter": json.dumps({"region": {"_in": ids[i:i + 150]}}),
            "fields": "id,region,period,value,source", "limit": "-1"})
        for r in rows:
            out[(r["region"], r["period"][:10])] = r
    return out


# --------------------------------------------------------------------------- AT

AT_ODS_CSV = os.path.join(DATA_DIR, "at", "Bev_Zeitreihe_Jahresbeginn_Gebietseinheiten.csv")
AT_SOURCE = "Statistik Austria, Bevölkerung zu Jahresbeginn (Gebietsstand 2026), CC BY 4.0"
AT_UPDATE = "2026-06-29"


def load_at():
    """
    Statistik Austria, "Bevölkerung zu Jahresbeginn seit 01.01.2002 nach administrativen
    Gebietseinheiten" (sheet "Insgesamt", exported to CSV):
    https://www.statistik.at/fileadmin/pages/405/Bev_Zeitreihe_Jahresbeginn_Gebietseinheiten.ods
    Same numbers as OGD_bevstandjbab2002_BevStand_YYYY. Current Gebietsstand, 1.1.2002–1.1.2026.

    Gemeinden come from the "Gemeinden (LAU 2)" section (Wien = 90001), the 23 Wiener
    Gemeindebezirke (municipalities 90101–92301 in our DB) from the Bezirk section (901–923).
    Bezirke = sum of their Gemeinden (Wien 900 = 90001), Länder and Österreich likewise.
    Before 2002 only Österreich and the Länder exist (already in the table since 1982).
    """
    section = None
    gem, wbez = {}, {}
    years = None
    with open(AT_ODS_CSV, encoding="utf-8") as f:
        for row in csv.reader(f, delimiter=";"):
            if not row or not row[0]:
                continue
            if row[0] == "Gebietseinheit":
                years = [int(c[-4:]) for c in row[2:] if c]
                continue
            if row[0].startswith("Politische Bezirke"):
                section = "bezirke"
                continue
            if row[0].startswith("Gemeinden"):
                section = "gemeinden"
                continue
            if not row[0].isdigit() or len(row) < 3:
                continue
            values = {y: int(v) for y, v in zip(years, row[2:]) if v.strip()}
            if section == "gemeinden" and len(row[0]) == 5:
                gem[row[0]] = values
            elif section == "bezirke" and row[0].startswith("9") and len(row[0]) == 3:
                wbez[row[0] + "01"] = values

    wanted = defaultdict(dict)  # (layer, code) -> {period: value}

    def add(layer, code, values):
        for y, v in values.items():
            p = f"{y}-01-01"
            wanted[(layer, code)][p] = wanted[(layer, code)].get(p, 0) + v

    for code, values in gem.items():
        add("municipality", code, values)
        add("district", code[:3], values)
        add("state", code[:1], values)
        add("country", "AT", values)
    for code, values in wbez.items():
        add("municipality", code, values)
    return wanted, defaultdict(lambda: AT_SOURCE), AT_UPDATE


# --------------------------------------------------------------------------- DE

DE_DIR = os.path.join(DATA_DIR, "de")
DE_GV_CSV = os.path.join(DE_DIR, "gv_gemeinden.csv")
DE_UPDATE = "2026-10-01"
DE_SOURCE_GV = "Destatis, Gemeindeverzeichnis (GV-ISys) 31.12., Gebietsstand des Jahres, dl-de/by-2-0"
DE_SOURCE_RDB_GEM = "Regionaldatenbank Deutschland, Tabelle 12411-01-01-5 (31.12.), dl-de/by-2-0"
DE_SOURCE_RDB_KREIS = "Regionaldatenbank Deutschland, Tabelle 12411-01-01-4 (31.12.), dl-de/by-2-0"
DE_SOURCE_GV_SUM = "Destatis, Gemeindeverzeichnis 31.12., Summe der Gemeinden, dl-de/by-2-0"


def read_rdb(path):
    """Regionaldatenbank flat CSV (ffcsv, UTF-8) → {(code, year): total}"""
    totals, parts = {}, defaultdict(int)
    with open(path, encoding="utf-8") as f:
        for row in csv.DictReader(f, delimiter=";"):
            v = (row.get("value") or "").strip()
            if not v.isdigit():
                continue
            key = (row["1_variable_attribute_code"], int(row["time"][:4]))
            if row.get("2_variable_attribute_code"):
                parts[key] += int(v)
            else:
                totals[key] = int(v)
    for key, v in parts.items():
        totals.setdefault(key, v)
    return totals


def load_de():
    """
    Germany, population at 31.12., each year on its own Gebietsstand (no official series on
    today's Gebietsstand exists). Regions are matched by today's code, so a Gemeinde only gets
    years in which its AGS existed, and a series can jump where municipalities were merged.

    Gemeinden (by 8-digit AGS = regions.code_short):
      - Destatis Gemeindeverzeichnis, annual 31.12. extracts 1990–2025:
        https://www.destatis.de/DE/Themen/Laender-Regionen/Regionales/Gemeindeverzeichnis/
        Administrativ/Archiv/GVAuszugJ/3112YYYY_Auszug_GV.xlsx (Satzart 60), parsed to
        population/de/gv_gemeinden.csv (year, ags, pop).
      - Regionaldatenbank 12411-01-01-5 for 2011, 2016, 2022, 2023: the GV archive files of
        those years are not revised to the Zensus basis (2011, 2022/23) or miss values (2016 NRW).
        Files population/de/rdb_12411-01-01-5_YYYY.ffcsv (anonymous web download).
    Kreise, Länder, Bund:
      - Regionaldatenbank 12411-01-01-4, 1995–2025 (Bund = "DG"), Zensus-revised.
      - 1990–1994: sum of the Gemeinden in the GV files by AGS prefix. Kreise only where the
        1994 sum is within 3 % of the 1995 Regionaldatenbank value (territorial continuity;
        the East German Kreisreformen changed most Kreise there).
    Note the census breaks: 2011 (Zensus 2011) and 2022 (Zensus 2022).
    """
    wanted = defaultdict(dict)
    sources = {}

    def put(layer, code, year, value, source):
        if value and value > 0:
            wanted[(layer, code)][f"{year}-12-31"] = value
            sources[((layer, code), f"{year}-12-31")] = source

    gv = defaultdict(dict)  # year -> ags -> pop
    with open(DE_GV_CSV, encoding="utf-8") as f:
        for row in csv.DictReader(f):
            if row["pop"].strip().isdigit():
                gv[int(row["year"])][row["ags"]] = int(row["pop"])

    rdb_gem = {}
    for name in sorted(os.listdir(DE_DIR)):
        if name.startswith("rdb_12411-01-01-5_"):
            for (ags, year), v in read_rdb(os.path.join(DE_DIR, name)).items():
                rdb_gem.setdefault(year, {})[ags] = v
    print("Regionaldatenbank Gemeinde years:", sorted(rdb_gem))

    for year, rows in gv.items():
        if year in rdb_gem:
            continue
        for ags, v in rows.items():
            put("municipality", ags, year, v, DE_SOURCE_GV)
    for year, rows in rdb_gem.items():
        for ags, v in rows.items():
            if len(ags) == 8:
                put("municipality", ags, year, v, DE_SOURCE_RDB_GEM)

    kreise = {}
    for name in sorted(os.listdir(DE_DIR)):
        if name.startswith("rdb_12411-01-01-4_"):
            kreise.update(read_rdb(os.path.join(DE_DIR, name)))
    for (code, year), v in kreise.items():
        if code == "DG":
            put("country", "DE", year, v, DE_SOURCE_RDB_KREIS)
        elif len(code) == 2:
            put("state", code, year, v, DE_SOURCE_RDB_KREIS)
        elif len(code) == 5:
            put("district", code, year, v, DE_SOURCE_RDB_KREIS)

    first_rdb = min(y for _, y in kreise)
    for year in sorted(y for y in gv if y < first_rdb):
        sums = defaultdict(int)
        for ags, v in gv[year].items():
            sums[("country", "DE")] += v
            sums[("state", ags[:2])] += v
            sums[("district", ags[:5])] += v
        for (layer, code), v in sums.items():
            if layer == "district":
                ref = kreise.get((code, first_rdb))
                last_gv = sum(p for a, p in gv[first_rdb - 1].items() if a[:5] == code)
                if not ref or abs(last_gv / ref - 1) > 0.03:
                    continue
            put(layer, code, year, v, DE_SOURCE_GV_SUM)

    return wanted, sources, DE_UPDATE


# --------------------------------------------------------------------------- main

def main():
    p = argparse.ArgumentParser()
    p.add_argument("country", choices=["at", "de"])
    p.add_argument("--write", action="store_true", help="apply changes (default: dry-run)")
    p.add_argument("--from-year", type=int, default=1990)
    args = p.parse_args()
    country = args.country.upper()

    wanted, sources, update = load_at() if country == "AT" else load_de()
    regions = regions_by_code(country)

    missing_in_db = sorted(k for k in wanted if k not in regions)
    without_data = sorted(k for k in regions if k not in wanted)
    print(f"source regions {len(wanted)} · db regions {len(regions)}")
    print(f"not in db ({len(missing_in_db)}): {missing_in_db[:20]}")
    print(f"db regions without data ({len(without_data)}): "
          f"{[(k, regions[k]['name']) for k in without_data[:20]]}")

    current = existing_rows({regions[k]["id"] for k in wanted if k in regions})
    create, change, same = [], [], 0
    big_diffs = []
    for key, series in wanted.items():
        region = regions.get(key)
        if not region:
            continue
        for period, value in series.items():
            if int(period[:4]) < args.from_year:
                continue
            item = {"region": region["id"], "period": period, "value": value,
                    "source": sources[(key, period)], "update": update}
            old = current.get((region["id"], period))
            if not old:
                create.append(item)
            elif old["value"] != value:
                change.append((old["id"], item))
                if old["value"] and abs(value / old["value"] - 1) > 0.005:
                    big_diffs.append((region["name"], period, old["value"], value))
            else:
                same += 1
    print(f"create {len(create)} · update {len(change)} · unchanged {same}")
    for d in big_diffs[:30]:
        print("  >0.5% change:", d)

    if not args.write:
        print("dry-run, nothing written (use --write)")
        return
    for i in range(0, len(create), 1000):
        api("POST", "items/population", body=create[i:i + 1000])
        print(f"  created {min(i + 1000, len(create))}/{len(create)}")
    for id_, item in change:
        api("PATCH", f"items/population/{id_}", body=item)
    print("done")


if __name__ == "__main__":
    main()
