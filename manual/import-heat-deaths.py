"""
Import estimates of heat-related deaths into `health_heat_deaths` (one row per
region, year and period).

  DE  Robert Koch-Institut, HeatRelatedDeaths_Germany_<date>.csv: Germany and the
      16 states, whole year, with population and rates per 100,000
  AT  AGES, hitzetote_oesterreich.csv: Austria and the 9 states, June–September

The source files name regions ("Bayern", "Österreich"); they are matched to
regions.id by name among the country and its states. Values are the publisher's
(expected value and 95 % prediction interval, rates as published).

Creates the collection (public read) if missing. Idempotent: rows are matched on
(region, year, period); rows of a country no longer in its file are deleted.

  python3 manual/import-heat-deaths.py                          # dry-run, both files from Directus
  python3 manual/import-heat-deaths.py --write
  python3 manual/import-heat-deaths.py --de new.csv --write     # newer RKI file
"""

import argparse
import csv
import io
import urllib.request

from directus_tables import API, ensure_collection, field, region_field, region_ids, sync

COLLECTION = "health_heat_deaths"
FILES = {
    "DE": ("e5eb29a4-6c13-445e-8f01-bbf5f01c52ca", "Robert Koch-Institut"),
    "AT": ("2c72c169-3538-48b1-80c2-2d22e9faaddf", "AGES"),
}

FIELDS = [
    region_field(),
    field("country", "string", indexed=True),
    field("year", "integer", indexed=True, nullable=False),
    field("period", "string", note="Part of the year the estimate covers (Jun-Sep); empty = whole year"),
    field("value", "float", nullable=False, note="Expected number of heat-related deaths"),
    field("lower", "float", note="Lower limit of the 95 % prediction interval"),
    field("upper", "float", note="Upper limit of the 95 % prediction interval"),
    field("population", "integer"),
    field("value_per_100000", "float"),
    field("lower_per_100000", "float"),
    field("upper_per_100000", "float"),
    field("source", "string"),
    field("update", "date"),
]


def read(path_or_id):
    if path_or_id.endswith(".csv"):
        with open(path_or_id, encoding="utf-8-sig") as f:
            text = f.read()
    else:
        with urllib.request.urlopen(f"{API}/assets/{path_or_id}", timeout=120) as r:
            text = r.read().decode("utf-8-sig")
    return list(csv.DictReader(io.StringIO(text), delimiter=";"))


def num(v, cast=float):
    v = (v or "").strip().replace(",", ".")
    return cast(float(v)) if v else None


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--write", action="store_true")
    ap.add_argument("--de", default=FILES["DE"][0], help="CSV path or Directus file id")
    ap.add_argument("--at", default=FILES["AT"][0], help="CSV path or Directus file id")
    args = ap.parse_args()

    rows, missing = [], set()
    for country, file in (("DE", args.de), ("AT", args.at)):
        regions = {r["name"]: r["id"] for r in region_ids(country) if r["layer"] in ("country", "state")}
        update_all = None
        source_rows = read(file)
        # The AT file dates only its first row
        for r in source_rows:
            update_all = update_all or (r.get("Update") or "").strip() or None
        for r in source_rows:
            region = regions.get(r["Region"].strip())
            if not region:
                missing.add(f"{country}: {r['Region']}")
                continue
            rows.append({
                "region": region, "country": country, "year": int(r["Year"]),
                "period": (r.get("Period") or "").strip() or None,
                "value": num(r["ExpectedValue"]),
                "lower": num(r.get("LowerPredictionLimit")),
                "upper": num(r.get("UpperPredictionLimit")),
                "population": num(r.get("Population"), int),
                "value_per_100000": num(r.get("ExpectedValuePer100000")),
                "lower_per_100000": num(r.get("LowerPredictionLimitPer100000")),
                "upper_per_100000": num(r.get("UpperPredictionLimitPer100000")),
                "source": FILES[country][1],
                "update": (r.get("Update") or "").strip() or update_all,
            })
    if missing:
        raise SystemExit(f"regions not found: {sorted(missing)}")
    print(f"{len(rows)} rows")
    if args.write:
        ensure_collection(COLLECTION, "thermostat",
                          "Estimated heat-related deaths per region and year (RKI for Germany, AGES for "
                          "Austria). Import: klimadashboard-flow/manual/import-heat-deaths.py", FIELDS)
    sync(COLLECTION, rows, ["region", "year", "period"], write=args.write)


if __name__ == "__main__":
    main()
