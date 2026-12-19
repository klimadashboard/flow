# BISKO-Bilanz Metropolregion Nürnberg

Energie- und THG-Bilanz der Europäischen Metropolregion Nürnberg (EMN) für den
Klimapakt-Monitoring-Dashboard. Import: `manual/import-bisko-metropolregion-nuernberg.py`.

## Dateien

| Datei | Inhalt |
|---|---|
| `template.csv` | leere Vorlage (Kopfzeile + Beispielzeilen) für neue Bilanzen |
| `bilanz-2022.csv` | Bilanz 1990–2022, aus dem PDF befüllt (Anhang 7.3) |

Quelle `bilanz-2022.csv`: „Energie- und Treibhausgasbilanz der Metropolregion Nürnberg 2022“
(Seitz, Mai 2024, Klimapakt2030plus),
<https://www.klimapakt2030plus.de/fileadmin/media/mediathek-klimaschutz/downloads/studien/2022-Energie-und-Treibhausgasbilanz_EMN_Web.pdf>.
Die Werte stammen aus den Tabellen in Kap. 7.3 (`pdftotext -layout`), nicht aus Grafiken.

## Format (eine Zeile pro Wert, „long“)

| Spalte | Werte |
|---|---|
| `year` | Bilanzjahr, z. B. `2023` |
| `sector` | `haushalte` · `ghdi` · `verkehr` · `kommunal` (falls separat ausgewiesen) · `gesamt` |
| `carrier` | leer = Summe des Sektors; sonst `strom` · `erdgas` · `fernwaerme` · `heizoel` · `kohle` · `umweltwaerme` · `ee_waerme` · `treibstoff_fossil` · `treibstoff_biogen` |
| `metric` | `emissions` (t CO2e) · `energy` (MWh Endenergie) · `emissions_per_capita` · `energy_per_capita` |
| `value` | Zahl ohne Tausenderpunkt, Dezimalpunkt `.` (`27559215`, `7.6`) |
| `unit` | `t CO2e` · `MWh` · `t CO2e/EW` · `MWh/EW` (wird geprüft) |
| `note` | frei, z. B. Tabellen-/Seitenverweis |

Statt CSV geht auch eine `.xlsx` mit denselben Spalten im ersten Blatt.

Regeln:
- witterungsbereinigt, BISKO-Emissionsfaktoren (Strom: regionaler EMN-Faktor wie im Bericht)
- energetische Emissionen; nicht-energetische Landwirtschaft gehört **nicht** in `emissions`
  (im Bericht nur als Grafik, Abb. 28/29, und nicht Teil des Zielpfads)
- `gesamt`-Zeilen dienen nur der Kontrolle: das Skript bricht ab, wenn die Sektorsumme mehr als
  0,1 % vom Gesamtwert abweicht
- `energy` je Sektor × Energieträger wird bisher nur geprüft, nicht importiert (Karte 2 „Endenergie“,
  Ablage noch offen)

## Was in Directus landet (`emissions_data`, region = Metropolregion Nürnberg)

| sector | category | Label / Farbe |
|---|---|---|
| `haushalte` | `bisko_wohnen` (vorhanden, wie Stuttgart) | Wohnen / #4880A8 |
| `ghdi` | `bisko_ghdi` (neu) | Gewerbe, Handel, Dienstleistungen, Industrie / #373949 |
| `verkehr` | `bisko_verkehr` (vorhanden) | Verkehr / #F5AF4A |
| `kommunal` | `bisko_staedtliegenschaften` (vorhanden) | Städtische Liegenschaften |

Alle Zeilen: `type = 'BISKO'`, `gas = 'THG'`, `scenario = 'historical'`, `country = 'DE'`,
`source = 'Energie- und THG-Bilanz Metropolregion Nürnberg'`, `update` = `--update`.

Klimaziele (`source = 'climate-target'`, `category = 'total'`), berechnet aus dem 1990-Wert:

| year | value | type |
|---|---|---|
| 2030 | 35 % von 1990 (−65 %) | – |
| 2040 | 5 % von 1990 (−95 % = Klimaneutralität) | `net-zero` |

Beide mit `scenario = 'reduction-vs-1990'`: daran erkennt der Chart, dass er die Ziele als
Reduktion gegenüber 1990 beschriften soll.

Keine `base-year`-Zeile: dieser Typ bedeutet im Chart „Emissionsreduktion nach Sektor“ das
Bezugsjahr; ohne ihn gilt das erste Datenjahr (1990) – genau der Klimapakt-Bezug.

## Update (BISKO 2023–2025, erwartet Jan/Feb 2027)

1. `template.csv` kopieren, z. B. nach `bilanz-2025.csv`, und **alle** Jahre ab 1990 eintragen
   (das Skript ersetzt den kompletten Bestand der Quelle; alte Jahre, die fehlen, werden gelöscht)
2. `python3 manual/import-bisko-metropolregion-nuernberg.py --file manual/bisko-metropolregion-nuernberg/bilanz-2025.csv --update 2027-02-01`
   (Dry-Run: zeigt Neu/Geändert/Gelöscht)
3. mit `--write` anwenden
