// Imports road traffic accidents with personal injury in Austria (Statistik Austria, Statistik der Straßenverkehrsunfälle)
// into the Directus collection `road_accidents`: accidents, injured and killed persons – long time series for Austria
// (1961–) and breakdowns by federal state, transport mode, age group and accidents involving trucks/buses.
//
// Input: road_accidents_austria.csv, built from STATreport__<year>__Tabellenteil.ods with
//        build_road_accidents.mjs in the Verkehrsunfälle folder (see its README for the tables used).
//
// Usage (from the repository root):
//   node manual/statistik-austria-road-accidents-import.mjs <path to road_accidents_austria.csv> [--dry-run]
// The collection is created if it does not exist; all rows of this source are replaced on every run.
import { client, readSemicolonCsv, int, str, F, REGION_RELATION } from '../lib/directus.mjs';

const COLLECTION = 'road_accidents';
const SOURCE = 'Statistik Austria, Statistik der Straßenverkehrsunfälle';

const DEFINITION = {
	collection: COLLECTION,
	icon: 'car_crash',
	note: 'Road traffic accidents with personal injury in Austria: accidents, injured, killed (Statistik Austria, STATreport table annex). Imported with flow/manual/statistik-austria-road-accidents-import.mjs',
	fields: [
		F.id(),
		F.region(),
		F.integer('year'),
		F.string('breakdown', 'total, federal_state, transport_mode, age_group'),
		F.string('category', 'transport mode or age group; total otherwise'),
		F.string('accident_involving', 'heavy_truck, light_truck, bus: casualties of accidents involving such a vehicle (subset, do not add up)', true),
		F.string('measure', 'accidents, injured, killed'),
		F.integer('value', 'empty = not available', true),
		F.string('unit', 'accidents or persons'),
		F.string('source')
	],
	relations: [REGION_RELATION]
};

const args = process.argv.slice(2);
const dryRun = args.includes('--dry-run');
const file = args.find((a) => !a.startsWith('--'));
if (!file) {
	console.error('Usage: node manual/statistik-austria-road-accidents-import.mjs <road_accidents_austria.csv> [--dry-run]');
	process.exit(1);
}

const rows = readSemicolonCsv(file).map((r) => ({
	region: r.region,
	year: int(r.year),
	breakdown: r.breakdown,
	category: r.category,
	accident_involving: str(r.accident_involving),
	measure: r.measure,
	value: int(r.value),
	unit: r.unit,
	source: SOURCE
}));

const key = (r) => [r.region, r.year, r.breakdown, r.category, r.accident_involving, r.measure].join('|');
const seen = new Set();
for (const r of rows) {
	if (seen.has(key(r))) throw new Error(`duplicate row ${key(r)}`);
	seen.add(key(r));
}
const years = rows.map((r) => r.year);
console.log(`${COLLECTION}: ${rows.length} rows, years ${Math.min(...years)}–${Math.max(...years)}`);
for (const b of new Set(rows.map((r) => r.breakdown + (r.accident_involving ? ` (involving ${r.accident_involving})` : '')))) {
	console.log(`  ${b}: ${rows.filter((r) => r.breakdown + (r.accident_involving ? ` (involving ${r.accident_involving})` : '') === b).length}`);
}

if (dryRun) {
	console.log('  dry run – nothing written. Example row:', rows[0]);
	process.exit(0);
}

const directus = client();
await directus.ensureCollection(DEFINITION);
await directus.ensurePublicRead(COLLECTION);
await directus.deleteWhere(COLLECTION, { source: { _eq: SOURCE } });
await directus.insert(COLLECTION, rows);
console.log('done');
