"""
Import the final energy consumption (Endenergieverbrauch) of a BISKO energy and
GHG balance into `energy_final_consumption`.

Input: a CSV (or .xlsx, first sheet) in the long format of
manual/bisko-metropolregion-nuernberg/README.md. Only `metric = energy` rows
(MWh, witterungsbereinigt) are used:
- sector view:  sector rows with an empty carrier (Sektorsumme)
- carrier view: `gesamt` rows per carrier (incl. treibstoff_fossil/_biogen, so
  both views add up to the same total per year)
- matrix: the carrier × sector cells, as carrier rows with `sector` set (the
  rows of the two views above have no sector)
Both views and the matrix are checked against the `gesamt` total (<= 0.1 %).

Categories (code, label, colour, sort) live in `energy_final_consumption_category`;
missing ones are created from CATEGORIES below, existing ones are left as edited
in Directus.

Idempotent: rows are matched on (region, year, category, sector); changed values
are updated, rows of the region no longer in the file are deleted. Adds the
`sector` field (M2O to the category table) if it is missing.

  python3 manual/import-final-energy-consumption.py                     # dry-run, EMN
  python3 manual/import-final-energy-consumption.py --write
  python3 manual/import-final-energy-consumption.py --file x.csv --region <uuid> --source "..." --update 2027-02-01
"""

import os
import csv
import json
import argparse
import urllib.parse
import urllib.request
from collections import defaultdict

HERE = os.path.dirname(os.path.abspath(__file__))
DEFAULT_FILE = os.path.join(HERE, "bisko-metropolregion-nuernberg", "bilanz-2022.csv")
ENV_FILE = os.path.join(HERE, "..", ".env")

COLLECTION = "energy_final_consumption"
CATEGORY_COLLECTION = "energy_final_consumption_category"
METRO_ID = "28a44176-b4e4-441e-9566-335366666fb9"  # Metropolregion Nürnberg
DEFAULT_SOURCE = "Energie- und THG-Bilanz Metropolregion Nürnberg (BISKO)"
DEFAULT_UPDATE = "2024-05-01T12:00:00"  # report published May 2024
NOTE = "witterungsbereinigt"
SUM_TOLERANCE = 0.001

# code -> (dimension, label, colour, sort); only used to create missing categories
CATEGORIES = {
    "haushalte": ("sector", "Haushalte", "#4880A8", 1),
    "ghdi": ("sector", "Gewerbe, Handel, Dienstleistungen, Industrie", "#20AA82", 2),
    "verkehr": ("sector", "Verkehr", "#F5AF4A", 3),
    "strom": ("carrier", "Strom", "#F5C33B", 10),
    "erdgas": ("carrier", "Erdgas", "#4880A8", 11),
    "fernwaerme": ("carrier", "Fernwärme", "#B7693D", 12),
    "heizoel": ("carrier", "Heizöl", "#373949", 13),
    "kohle": ("carrier", "Kohle", "#8C8C8C", 14),
    "umweltwaerme": ("carrier", "Wärmepumpen", "#7CAFBA", 15),
    "ee_waerme": ("carrier", "Erneuerbare Wärme", "#65987D", 16),
    "treibstoff_fossil": ("carrier", "Kraftstoffe (fossil)", "#A63D40", 17),
    "treibstoff_biogen": ("carrier", "Kraftstoffe (biogen)", "#D9A5A0", 18),
}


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
        "Authorization": f"Bearer {TOKEN}",
        "Content-Type": "application/json",
    })
    with urllib.request.urlopen(req, timeout=60) as r:
        raw = r.read()
    return json.loads(raw)["data"] if raw else None


def read_energy(path):
    """{(year, sector, carrier): MWh} of the energy rows."""
    if path.lower().endswith(".xlsx"):
        import openpyxl  # only needed for Excel input
        ws = openpyxl.load_workbook(path, data_only=True).worksheets[0]
        it = ws.iter_rows(values_only=True)
        header = [str(h).strip() for h in next(it)]
        rows = [dict(zip(header, r)) for r in it if any(c not in (None, "") for c in r)]
    else:
        with open(path, newline="", encoding="utf-8-sig") as f:
            rows = list(csv.DictReader(f))
    out = {}
    for r in rows:
        r = {k: ("" if v is None else str(v).strip()) for k, v in r.items()}
        if r["metric"].lower() != "energy":
            continue
        if r.get("unit") and r["unit"] != "MWh":
            raise SystemExit(f"unit {r['unit']!r} != 'MWh' in {r}")
        key = (int(float(r["year"])), r["sector"].lower(), r.get("carrier", "").lower())
        if key in out:
            raise SystemExit(f"duplicate {key}")
        out[key] = float(r["value"])
    return out


def build_items(energy, region, source, update):
    years = sorted({y for y, _, _ in energy})
    items, errors = [], []
    for year in years:
        total = energy.get((year, "gesamt", ""))
        views = {"sector": {}, "carrier": {}}
        matrix = {}
        for (y, sector, carrier), value in energy.items():
            if y != year:
                continue
            if sector != "gesamt" and not carrier:
                views["sector"][sector] = value
            elif sector == "gesamt" and carrier:
                views["carrier"][carrier] = value
            elif sector != "gesamt" and carrier:
                matrix[(sector, carrier)] = value
        if total and matrix and abs(sum(matrix.values()) - total) > total * SUM_TOLERANCE:
            errors.append(f"{year}: matrix sum {sum(matrix.values()):.0f} != gesamt {total:.0f}")
        for (sector, carrier), value in matrix.items():
            items.append({"region": region, "year": year, "category": carrier, "sector": sector,
                          "value": round(value, 3), "source": source, "update": update, "note": NOTE})
        for dimension, values in views.items():
            for code in values:
                if CATEGORIES.get(code, (None,))[0] != dimension:
                    errors.append(f"{year}: unknown {dimension} {code!r}")
            if total and values and abs(sum(values.values()) - total) > total * SUM_TOLERANCE:
                errors.append(f"{year}: {dimension} sum {sum(values.values()):.0f} != gesamt {total:.0f}")
            for code, value in values.items():
                items.append({"region": region, "year": year, "category": code, "sector": None,
                              "value": round(value, 3), "source": source, "update": update, "note": NOTE})
    return items, errors


def ensure_categories(codes, write):
    existing = {c["code"] for c in api("GET", f"items/{CATEGORY_COLLECTION}", {"fields": "code", "limit": -1})}
    missing = [c for c in sorted(codes) if c not in existing]
    for code in missing:
        dimension, label, color, sort = CATEGORIES[code]
        print(f"  + category {code} ({dimension}, {label}, {color})")
        if write:
            api("POST", f"items/{CATEGORY_COLLECTION}",
                body={"code": code, "dimension": dimension, "label": label, "color": color, "sort": sort})


def ensure_sector_field(write):
    if any(f["field"] == "sector" for f in api("GET", f"fields/{COLLECTION}")):
        return
    print(f"  + field {COLLECTION}.sector")
    if not write:
        return
    api("POST", f"fields/{COLLECTION}", body={
        "field": "sector", "type": "string",
        "meta": {"interface": "select-dropdown-m2o", "special": ["m2o"], "width": "half",
                 "options": {"template": "{{label}}"},
                 "note": "Matrix rows: the sector of a carrier value. Empty for the sector and carrier totals"},
        "schema": {"is_nullable": True, "is_indexed": True}})
    api("POST", "relations", body={"collection": COLLECTION, "field": "sector",
                                   "related_collection": CATEGORY_COLLECTION,
                                   "schema": {"on_delete": "SET NULL"}})


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--file", default=DEFAULT_FILE)
    p.add_argument("--region", default=METRO_ID, help="regions.id")
    p.add_argument("--source", default=DEFAULT_SOURCE)
    p.add_argument("--update", default=DEFAULT_UPDATE, help="update date of the balance (ISO)")
    p.add_argument("--write", action="store_true", help="apply changes (default: dry-run)")
    args = p.parse_args()

    items, errors = build_items(read_energy(args.file), args.region, args.source, args.update)
    if errors:
        raise SystemExit("Errors:\n  " + "\n  ".join(errors))
    print(f"{len(items)} rows from {os.path.basename(args.file)} for region {args.region}")
    ensure_categories({i["category"] for i in items}, args.write)
    ensure_sector_field(args.write)
    has_sector = any(f["field"] == "sector" for f in api("GET", f"fields/{COLLECTION}"))

    current = api("GET", f"items/{COLLECTION}", {
        "filter": json.dumps({"region": {"_eq": args.region}}),
        "fields": "id,year,category,value,source,update,note" + (",sector" if has_sector else ""),
        "limit": -1,
    })
    by_key = defaultdict(list)
    for row in current:
        by_key[(row["year"], row["category"], row.get("sector"))].append(row)

    creates, updates, deletes = [], [], []
    for item in items:
        rows = by_key.pop((item["year"], item["category"], item["sector"]), [])
        if not rows:
            creates.append(item)
            continue
        row, extra = rows[0], rows[1:]
        deletes += [r["id"] for r in extra]
        changed = {k: item[k] for k in ("value", "source", "note")
                   if (float(row[k]) if k == "value" and row[k] is not None else row[k]) != item[k]}
        if (row["update"] or "")[:10] != item["update"][:10]:
            changed["update"] = item["update"]
        if changed:
            updates.append((row["id"], changed))
    deletes += [r["id"] for rows in by_key.values() for r in rows]

    print(f"create {len(creates)}, update {len(updates)}, delete {len(deletes)}")
    for row_id, changed in updates[:10]:
        print(f"  ~ {row_id}: {changed}")
    if not args.write:
        print("dry-run, nothing written (use --write)")
        return
    for i in range(0, len(creates), 200):
        api("POST", f"items/{COLLECTION}", body=creates[i:i + 200])
    for row_id, changed in updates:
        api("PATCH", f"items/{COLLECTION}/{row_id}", body=changed)
    if deletes:
        api("DELETE", f"items/{COLLECTION}", body=deletes)
    print("done")


if __name__ == "__main__":
    main()
