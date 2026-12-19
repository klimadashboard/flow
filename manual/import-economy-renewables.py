"""
Import regional economic figures of renewable energies into `economy_renewables`
(one row per region, year, indicator, category and scenario).

Indicators:
  employment            gross employment per technology (GWS 2026 for the
                        Bertelsmann Stiftung), 16 states + Germany, 2016–2025
  employment_per_1000   the same per 1,000 employees (last year only)
  value_added           regional value added by wind and PV per Kreis, Mio. Euro
                        (BI, IÖW & IW Consult 2026), 2023 and 2033, scenario
                        minimum (Mindestwert) or potential (Potenzial)

Sources are the long CSVs the charts used to read from Directus files (ids below,
or --jobs / --value-added for local files): region, country, period, category,
value, unit, source, update. Categories like wind_minimum or wind_per_1000 are
split into category + scenario / indicator.

Creates the collection (public read) if missing. Idempotent: rows are matched on
(region, year, indicator, category, scenario); rows of an indicator that are no
longer in its file are deleted.

  python3 manual/import-economy-renewables.py            # dry-run
  python3 manual/import-economy-renewables.py --write
"""

import argparse
import csv
import io
import re
import urllib.request

from directus_tables import API, ensure_collection, field, region_field, region_ids, sync

COLLECTION = "economy_renewables"
JOBS_FILE = "270021f7-7c6d-4c9c-ba7a-d8e5a4d2f70c"
VALUE_ADDED_FILE = "2bc42ed5-0d0d-4ef0-8ac3-364de105d526"

FIELDS = [
    region_field(),
    field("country", "string", indexed=True),
    field("year", "integer", indexed=True, nullable=False),
    field("indicator", "string", indexed=True, nullable=False,
          note="employment, employment_per_1000, value_added"),
    field("category", "string", nullable=False,
          note="Technology: wind, solar, pv_rooftop, pv_groundmounted, hydro, ambient_heat, biomass, total"),
    field("scenario", "string", note="value_added: minimum (Mindestwert) or potential"),
    field("value", "decimal", nullable=False, precision=(16, 3)),
    field("unit", "string"),
    field("source", "string", width="full"),
    field("update", "date"),
]


def read(path_or_id):
    if path_or_id.endswith(".csv"):
        with open(path_or_id, encoding="utf-8-sig") as f:
            return list(csv.DictReader(f))
    with urllib.request.urlopen(f"{API}/assets/{path_or_id}", timeout=120) as r:
        return list(csv.DictReader(io.StringIO(r.read().decode("utf-8-sig"))))


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--write", action="store_true")
    ap.add_argument("--jobs", default=JOBS_FILE, help="CSV path or Directus file id")
    ap.add_argument("--value-added", default=VALUE_ADDED_FILE, help="CSV path or Directus file id")
    args = ap.parse_args()

    known = {r["id"] for r in region_ids()}
    rows, skipped = [], set()

    def add(r, indicator, category, scenario):
        if r["region"] not in known:
            skipped.add(r["region"])
            return
        rows.append({
            "region": r["region"], "country": r.get("country") or "DE", "year": int(r["period"]),
            "indicator": indicator, "category": category, "scenario": scenario,
            "value": float(r["value"]), "unit": r.get("unit") or None,
            "source": r.get("source") or None, "update": r.get("update") or None,
        })

    for r in read(args.jobs):
        if not r.get("value"):
            continue
        m = re.fullmatch(r"(.+)_per_1000", r["category"])
        add(r, "employment_per_1000" if m else "employment", m.group(1) if m else r["category"], None)

    for r in read(args.value_added):
        m = re.fullmatch(r"(wind|pv_rooftop|pv_groundmounted|total)_(minimum|potential)", r["category"])
        if not m or not r.get("value"):
            continue
        add(r, "value_added", m.group(1), m.group(2))

    if skipped:
        print(f"{len(skipped)} region ids not in regions, skipped: {sorted(skipped)[:5]}")
    print(f"{len(rows)} rows")
    if args.write:
        ensure_collection(COLLECTION, "work",
                          "Economic figures of renewable energies per region and year: employment "
                          "(GWS), regional value added (BI, IÖW & IW Consult). "
                          "Import: klimadashboard-flow/manual/import-economy-renewables.py", FIELDS)
    sync(COLLECTION, rows, ["region", "year", "indicator", "category", "scenario"], write=args.write)


if __name__ == "__main__":
    main()
