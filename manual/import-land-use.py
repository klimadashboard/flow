"""
Import the Flächenerhebung (land use by type of actual use, in ha) per region
and year into `land_use_data` (one row per region, year and category), the
classic long format of emissions_data.

Sources (long CSVs, region = regions.id):
  - land_use-destatis-suv.csv          total, settlement, transport (Destatis)
  - land_use-mining.csv                mining (Regionalstatistik 33111-02-01-5)
  - land_use-settlement-uses.csv       residential, industry, other_settlement
                                       (Regionalstatistik 33111-02-01-5, -02-02-5)
By default they are read from their Directus files (the ids below); --dir reads
local copies with the same names.

Corrections for known errors in the source are applied here, so the charts get
corrected values; affected rows carry the explanation in `note` (CORRECTIONS).

Creates the collection (indexed region/year/category, public read) if missing.
Idempotent: rows are matched on (region, year, category).

  python3 manual/import-land-use.py            # dry-run
  python3 manual/import-land-use.py --write
  python3 manual/import-land-use.py --dir ~/Downloads/land-use --write
"""

import argparse
import csv
import io
import os
import urllib.request

from directus_tables import API, ensure_collection, field, region_field, region_ids, sync

COLLECTION = "land_use_data"
FILES = {
    "land_use-destatis-suv.csv": "a313aa9b-a7ab-4ed6-8f2f-e81658f1b077",
    "land_use-mining.csv": "9c9f61f1-af16-4f57-af54-16142dc01e80",
    "land_use-settlement-uses.csv": "0c42af8e-b192-4282-8ee7-55794ba20c3d",
}
DESTATIS = "Statistisches Bundesamt (Destatis), Flächenerhebung nach Art der tatsächlichen Nutzung"
REGIONALSTATISTIK = "Regionalstatistik (Statistische Ämter des Bundes und der Länder), 33111"
CATEGORIES = {"total", "settlement", "transport", "mining", "residential", "industry", "other_settlement"}
COUNTRY_DE = "3d5acf1a-8120-44d1-966b-62c21fa5d331"

CORRECTIONS = [
    {
        # Grafenwöhr: the Bayerisches Landesamt für Statistik revised 2014–2021 (corrected reports
        # A5111C 2018–2021, "korrigierte Fassung vom 12.12.2023"); Destatis still has the old
        # values. The offset is −1,853 ha in 2017–2021, all in "Fläche besonderer funktionaler
        # Prägung" (other_settlement); 2016 was not republished and is assumed equal.
        "regions": ["4131197d-2724-433a-96d2-4e386a4519ad",  # Lkr. Neustadt a.d. Waldnaab
                    "faacc2ea-6e8a-47c8-a3c4-71bc58d26b09",  # Bayern
                    COUNTRY_DE],
        "categories": ["settlement", "other_settlement"],
        "years": [2016, 2017, 2018, 2019, 2020, 2021],
        "delta": -1853,
        "note": "Werte bis 2021 bereinigt: Teile des Truppenübungsplatzes Grafenwöhr (Lkr. Neustadt "
                "a.d. Waldnaab) waren fälschlich als Siedlungsfläche erfasst. Korrektur nach dem "
                "Bayerischen Landesamt für Statistik, für 2016 geschätzt.",
    }
]

FIELDS = [
    region_field(),
    field("country", "string", width="half", indexed=True),
    field("year", "integer", indexed=True, nullable=False),
    field("category", "string", indexed=True, nullable=False,
          note="total, settlement, transport, mining, residential, industry, other_settlement"),
    field("value", "decimal", nullable=False, precision=(16, 3), note="Area in ha"),
    field("unit", "string"),
    field("source", "string", width="full"),
    field("update", "date"),
    field("note", "text", width="full", note="Corrections of the source applied to this value"),
]


def read(name, folder):
    if folder:
        with open(os.path.join(os.path.expanduser(folder), name), encoding="utf-8-sig") as f:
            return list(csv.DictReader(f))
    with urllib.request.urlopen(f"{API}/assets/{FILES[name]}", timeout=600) as r:
        return list(csv.DictReader(io.StringIO(r.read().decode("utf-8-sig"))))


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--write", action="store_true")
    ap.add_argument("--dir", help="folder with local copies of the CSVs")
    args = ap.parse_args()

    known = {r["id"]: r for r in region_ids()}
    rows, skipped = {}, set()
    for name in FILES:
        for r in read(name, args.dir):
            cat = r["category"]
            if cat not in CATEGORIES or not r.get("value"):
                continue
            if r["region"] not in known:
                skipped.add(r["region"])
                continue
            key = (r["region"], int(r["period"]), cat)
            rows[key] = {
                "region": r["region"],
                "country": r.get("country") or known[r["region"]]["country"] or "DE",
                "year": int(r["period"]),
                "category": cat,
                "value": float(r["value"]),
                "unit": r.get("unit") or "ha",
                "source": DESTATIS if "destatis" in name else REGIONALSTATISTIK,
                "update": r.get("update") or None,
                "note": None,
            }
    for c in CORRECTIONS:
        for region in c["regions"]:
            for year in c["years"]:
                for cat in c["categories"]:
                    row = rows.get((region, year, cat))
                    if row:
                        row["value"] += c["delta"]
                        row["note"] = c["note"]
    if skipped:
        print(f"{len(skipped)} region ids not in regions, skipped: {sorted(skipped)[:5]} …")
    print(f"{len(rows)} rows")

    if args.write:
        ensure_collection(COLLECTION, "landscape",
                          "Land use (Flächenerhebung) per region, year and category, in ha. "
                          "Import: klimadashboard-flow/manual/import-land-use.py", FIELDS,
                          accountability=None)
    sync(COLLECTION, list(rows.values()), ["region", "year", "category"], write=args.write)


if __name__ == "__main__":
    main()
