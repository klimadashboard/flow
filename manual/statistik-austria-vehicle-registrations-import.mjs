// Imports new vehicle registrations in Austria (Statistik Austria, Kfz-Statistik) into the Directus collection
// `vehicle_registrations` – passenger cars, trucks, buses and all other vehicle classes in one long-format table.
//
// Inputs (built from the Statistik Austria .ods files with the build scripts in the Neuzulassungen folder):
//   new_car_registrations_austria.csv             Pkw, Austria, monthly + year_to_date, with plug-in split
//                                                  (Fahrzeug-Neuzulassungen, Tabelle 2)
//   new_vehicle_registrations_by_fuel_austria.csv all vehicle classes, Austria + federal states
//                                                  (Kfz-Neuzulassungen nach Bundesland und Kraftstoffart bzw. Energiequelle)
// Austria / passenger cars are taken from the first file only (identical numbers, but with plug-in split), so nothing is stored twice.
//
// Usage (from the repository root):
//   node manual/statistik-austria-vehicle-registrations-import.mjs <folder with the two CSVs> [--dry-run]
// The collection is created if it does not exist; all rows of the two sources are replaced on every run.
import { join } from 'node:path';
import { client, readSemicolonCsv, int, str, F, REGION_RELATION } from '../lib/directus.mjs';

const COLLECTION = 'vehicle_registrations';
const AUSTRIA = '3373d6d8-5fa2-4d5a-ac0b-790e69982f81';
const SOURCE_CARS = 'Statistik Austria, Kfz-Statistik: Fahrzeug-Neuzulassungen, Tabelle 2';
const SOURCE_STATES = 'Statistik Austria, Kfz-Statistik: Kfz-Neuzulassungen nach Bundesland und Kraftstoffart bzw. Energiequelle';

const DEFINITION = {
	collection: COLLECTION,
	icon: 'directions_car',
	note: 'New vehicle registrations in Austria by vehicle class and fuel type (Statistik Austria). Imported with flow/manual/statistik-austria-vehicle-registrations-import.mjs',
	fields: [
		F.id(),
		F.region(),
		F.date('date', 'first day of the month'),
		F.integer('year'),
		F.integer('month', '1–12'),
		F.string('vehicle_class', 'passenger_car_m1, truck_n1, truck_n2, truck_n3, semi_trailer_tractor, bus_m2_m3, …'),
		F.string('fuel_type', 'petrol, diesel, electric, petrol_hybrid, petrol_plugin_hybrid, …'),
		F.string('parent_fuel_type', 'only for plug-in hybrids: the hybrid category they are part of (do not add up)', true),
		F.string('period', 'month = this month, year_to_date = January up to this month'),
		F.integer('value', 'number of vehicles', true),
		F.string('unit'),
		F.string('source')
	],
	relations: [REGION_RELATION]
};

const args = process.argv.slice(2);
const dryRun = args.includes('--dry-run');
const folder = args.find((a) => !a.startsWith('--'));
if (!folder) {
	console.error('Usage: node manual/statistik-austria-vehicle-registrations-import.mjs <folder> [--dry-run]');
	process.exit(1);
}

// ---------- build rows ----------
const rows = [];
for (const r of readSemicolonCsv(join(folder, 'new_car_registrations_austria.csv'))) {
	rows.push({
		region: r.region,
		date: r.date,
		year: int(r.year),
		month: int(r.month),
		vehicle_class: 'passenger_car_m1',
		fuel_type: r.fuel_type,
		parent_fuel_type: str(r.parent_fuel_type),
		period: r.period,
		value: int(r.value),
		unit: 'vehicles',
		source: SOURCE_CARS
	});
}
let skipped = 0;
for (const r of readSemicolonCsv(join(folder, 'new_vehicle_registrations_by_fuel_austria.csv'))) {
	// Austria / passenger cars come from Tabelle 2 (same numbers, but with the plug-in split)
	if (r.region === AUSTRIA && r.vehicle_class === 'passenger_car_m1') {
		skipped++;
		continue;
	}
	rows.push({
		region: r.region,
		date: r.date,
		year: int(r.year),
		month: int(r.month),
		vehicle_class: r.vehicle_class,
		fuel_type: r.fuel_type,
		parent_fuel_type: null,
		period: r.period,
		value: int(r.value),
		unit: 'vehicles',
		source: SOURCE_STATES
	});
}

// ---------- checks ----------
const key = (r) => [r.region, r.year, r.month, r.period, r.vehicle_class, r.fuel_type].join('|');
const seen = new Set();
for (const r of rows) {
	if (seen.has(key(r))) throw new Error(`duplicate row ${key(r)}`);
	seen.add(key(r));
	if (!/^\d{4}-\d{2}-01$/.test(r.date)) throw new Error(`bad date ${r.date}`);
}
const classes = [...new Set(rows.map((r) => r.vehicle_class))];
const years = [...new Set(rows.map((r) => r.year))].sort();
console.log(`${COLLECTION}: ${rows.length} rows (${skipped} duplicate Austria/Pkw rows of the state file left out)`);
console.log(`  years ${years.join(', ')} · ${classes.length} vehicle classes · regions ${new Set(rows.map((r) => r.region)).size}`);

if (dryRun) {
	console.log('  dry run – nothing written. Example row:', rows[0]);
	process.exit(0);
}

// ---------- write ----------
const directus = client();
await directus.ensureCollection(DEFINITION);
await directus.ensurePublicRead(COLLECTION);
await directus.deleteWhere(COLLECTION, { source: { _in: [SOURCE_CARS, SOURCE_STATES] } });
await directus.insert(COLLECTION, rows);
console.log('done');
