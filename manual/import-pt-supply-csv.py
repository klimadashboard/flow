"""
Sync public transport supply from a long CSV into `transport_pt_supply`
(created by import-pt-supply-vgn.py, with the lookup table transport_modes).

CSV columns: year, value, type, mode, region, operator, source, update
(value absolute, e.g. seat-km). Default: the VGN file the ptSupply chart used to
read from Directus files (Platzkilometer_VGN_2019-2025.csv).

Rows are matched on (region, year, mode, type, operator); only rows of the
operators in the file are touched, other operators' rows stay.

  python3 manual/import-pt-supply-csv.py                 # dry-run
  python3 manual/import-pt-supply-csv.py --write
  python3 manual/import-pt-supply-csv.py --csv x.csv --write
"""

import argparse
import csv
import io
import urllib.request

from directus_tables import API, sync

COLLECTION = "transport_pt_supply"
DEFAULT_FILE = "daa93383-c0d1-4fcb-a37f-703fac3d6450"


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--write", action="store_true")
    ap.add_argument("--csv", default=DEFAULT_FILE, help="CSV path or Directus file id")
    args = ap.parse_args()

    if args.csv.endswith(".csv"):
        with open(args.csv, encoding="utf-8-sig") as f:
            source = list(csv.DictReader(f))
    else:
        with urllib.request.urlopen(f"{API}/assets/{args.csv}", timeout=60) as r:
            source = list(csv.DictReader(io.StringIO(r.read().decode("utf-8-sig"))))

    rows = [{
        "region": r["region"], "year": int(r["year"]), "mode": r["mode"], "type": r["type"],
        "operator": r["operator"] or None, "value": float(r["value"]),
        "source": r.get("source") or None, "update": r.get("update") or None,
    } for r in source if r.get("value")]
    operators = sorted({r["operator"] for r in rows if r["operator"]})
    print(f"{len(rows)} rows, operators {operators}")
    sync(COLLECTION, rows, ["region", "year", "mode", "type", "operator"],
         filter_={"operator": {"_in": operators}}, write=args.write)


if __name__ == "__main__":
    main()
