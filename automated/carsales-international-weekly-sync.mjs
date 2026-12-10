// Twice-weekly sync of new passenger car registrations by fuel type for ~60 countries/regions into the Directus
// collection `car_registrations_international`.
//
// Source: Robbie Andrew, "Collected vehicle registration data" (CC BY 4.0), updated monthly
//   https://robbieandrew.github.io/carsales/  –  data/all_carsales_monthly.csv ("YYYYMM","Country","Fuel","Value")
//
// - Austria is left out: it comes from Statistik Austria (collection `vehicle_registrations`, identical numbers).
// - Source variants are left out ("… including used", "California CNCDA", "Nepal Comtrade", "Spain ANFAC", "United Kingdom SMMT").
// - Fuel names are converted to the snake_case keys used in `vehicle_registrations` where they mean the same
//   (BatteryElectric → electric, PluginHybrid → plugin_hybrid, …). Categories differ per country, e.g. China only has
//   internal_combustion / plugin_hybrid / electric.
// - Only countries whose data changed (row count or sum of values) are replaced, so a run without new data writes nothing.
//
// Usage (from the repository root; crontab on the data server: every Monday and Thursday 06:00):
//   node automated/carsales-international-weekly-sync.mjs [--dry-run] [--file local.csv]
//   0 6 * * 1,4  cd /path/to/flow && node automated/carsales-international-weekly-sync.mjs >> logs/carsales.log 2>&1
import { readFileSync } from 'node:fs';
import { client, F } from '../lib/directus.mjs';

const COLLECTION = 'car_registrations_international';
const DATA_URL = 'https://robbieandrew.github.io/carsales/data/all_carsales_monthly.csv';
const SOURCE = 'Robbie Andrew, Collected vehicle registration data (CC BY 4.0)';

// source name → state code (ISO 3166-1 alpha-2; ISO 3166-2 for California; own codes for aggregates)
const STATES = {
	Albania: 'AL', Australia: 'AU', Belgium: 'BE', Brazil: 'BR', Bulgaria: 'BG', California: 'US-CA', Canada: 'CA',
	Chile: 'CL', China: 'CN', Colombia: 'CO', Croatia: 'HR', Cyprus: 'CY', Czechia: 'CZ', Denmark: 'DK', Ecuador: 'EC',
	Estonia: 'EE', 'EUROPEAN UNION': 'EU', 'EU + EFTA + UK': 'EU_EFTA_UK', Finland: 'FI', France: 'FR', Germany: 'DE',
	Greece: 'GR', Hungary: 'HU', Iceland: 'IS', India: 'IN', Indonesia: 'ID', Ireland: 'IE', Israel: 'IL', Italy: 'IT',
	Japan: 'JP', Latvia: 'LV', Lithuania: 'LT', Luxembourg: 'LU', Malaysia: 'MY', Malta: 'MT', Mexico: 'MX', Nepal: 'NP',
	Netherlands: 'NL', 'New Zealand': 'NZ', Norway: 'NO', Peru: 'PE', Poland: 'PL', Portugal: 'PT', Romania: 'RO',
	Singapore: 'SG', Slovakia: 'SK', Slovenia: 'SI', 'South Korea': 'KR', Spain: 'ES', Sweden: 'SE', Switzerland: 'CH',
	Taiwan: 'TW', Thailand: 'TH', Turkey: 'TR', USA: 'US', Ukraine: 'UA', 'United Kingdom': 'GB', Uruguay: 'UY', Vietnam: 'VN'
	// Austria intentionally missing (→ vehicle_registrations)
};

const FUELS = {
	BatteryElectric: 'electric',
	PluginHybrid: 'plugin_hybrid',
	NonPluginHybrid: 'non_plugin_hybrid',
	Hybrid: 'hybrid', // countries that do not separate plug-in and non-plug-in hybrids
	MildHybrid: 'mild_hybrid',
	Petrol: 'petrol',
	PetrolBlend: 'petrol_blend',
	Diesel: 'diesel',
	ICE: 'internal_combustion', // petrol + diesel + other combustion, not separated
	Ethanol: 'ethanol',
	Ethanol_Petrol: 'ethanol_petrol',
	LPG: 'lpg',
	LPG_LPGBlend: 'lpg',
	Hydrogen: 'hydrogen',
	Others: 'other',
	ZEV: 'zero_emission'
};

export const DEFINITION = {
	collection: COLLECTION,
	icon: 'public',
	note: 'New passenger car registrations by fuel type, international (Robbie Andrew, CC BY 4.0), without Austria. Synced weekly by flow/automated/carsales-international-weekly-sync.mjs',
	fields: [
		F.id(),
		F.string('state', 'country code (ISO 3166-1 alpha-2), US-CA = California, EU = European Union, EU_EFTA_UK = EU + EFTA + UK'),
		F.date('date', 'first day of the month'),
		F.integer('year'),
		F.integer('month', '1–12'),
		F.string('fuel_type', 'electric, plugin_hybrid, non_plugin_hybrid, hybrid, petrol, diesel, internal_combustion, …'),
		F.integer('value', 'number of new passenger cars'),
		F.string('unit'),
		F.string('source')
	]
};

/** parses the long-format file into rows; values of source fuels mapped to the same key are added up */
export function parse(text) {
	const acc = new Map();
	const unknownFuels = new Set();
	for (const line of text.split(/\r?\n/)) {
		const m = /^(\d{6}),"([^"]*)","([^"]*)",(.*)$/.exec(line);
		if (!m) continue;
		const state = STATES[m[2]];
		if (!state) continue;
		const fuel = FUELS[m[3]];
		if (!fuel) {
			unknownFuels.add(m[3]);
			continue;
		}
		const value = Math.round(Number(m[4]));
		if (!Number.isFinite(value)) continue;
		const year = Number(m[1].slice(0, 4));
		const month = Number(m[1].slice(4));
		const k = `${state}|${year}|${month}|${fuel}`;
		const r = acc.get(k) ?? { state, date: `${year}-${String(month).padStart(2, '0')}-01`, year, month, fuel_type: fuel, value: 0, unit: 'vehicles', source: SOURCE };
		r.value += value;
		acc.set(k, r);
	}
	if (unknownFuels.size) throw new Error('unknown fuel types in source – add them to FUELS: ' + [...unknownFuels].join(', '));
	return [...acc.values()];
}

const signature = (rows) => {
	const s = new Map();
	for (const r of rows) {
		const x = s.get(r.state) ?? { count: 0, sum: 0, last: '' };
		x.count++;
		x.sum += r.value;
		if (r.date > x.last) x.last = r.date;
		s.set(r.state, x);
	}
	return s;
};

// ---------- main ----------
const args = process.argv.slice(2);
const dryRun = args.includes('--dry-run');
const fileIdx = args.indexOf('--file');
async function download() {
	const res = await fetch(DATA_URL);
	if (!res.ok) throw new Error(`download failed: HTTP ${res.status} ${DATA_URL}`);
	return res.text();
}
const text = fileIdx >= 0 ? readFileSync(args[fileIdx + 1], 'utf8') : await download();

const rows = parse(text);
const source = signature(rows);
console.log(`${new Date().toISOString()} ${COLLECTION}: ${rows.length} rows for ${source.size} states in the source`);

// guard against a broken or truncated download: such a source would otherwise delete the missing states below
const MIN_STATES = 40;
if (source.size < MIN_STATES) {
	throw new Error(`only ${source.size} states in the source (expected at least ${MIN_STATES}) – aborting, nothing written`);
}

if (dryRun) {
	for (const [state, x] of [...source].slice(0, 8)) console.log(`  ${state}: ${x.count} rows, latest ${x.last}`);
	console.log('  dry run – nothing written. Example row:', rows[0]);
	process.exit(0);
}

const directus = client();
await directus.ensureCollection(DEFINITION);
await directus.ensurePublicRead(COLLECTION);

// current state in Directus: row count and sum per state
const current = new Map(
	((await directus.request('GET', `/items/${COLLECTION}?aggregate[count]=id&aggregate[sum]=value&groupBy[]=state&limit=-1`)) ?? []).map((r) => [
		r.state,
		{ count: Number(r.count?.id ?? r.count ?? 0), sum: Number(r.sum?.value ?? 0) }
	])
);

// a state whose row count drops sharply is more likely a broken source than a real revision
for (const [state, x] of source) {
	const c = current.get(state);
	if (c && x.count < c.count * 0.8) {
		throw new Error(`${state}: ${c.count} rows in Directus but only ${x.count} in the source – aborting, nothing written`);
	}
}
const removed = [...current.keys()].filter((state) => !source.has(state));
if (removed.length > 3) {
	throw new Error(`${removed.length} states missing from the source (${removed.join(', ')}) – aborting, nothing written`);
}

let changed = 0;
for (const [state, x] of source) {
	const c = current.get(state);
	if (c && c.count === x.count && c.sum === x.sum) continue;
	await directus.deleteWhere(COLLECTION, { state: { _eq: state } });
	await directus.insert(COLLECTION, rows.filter((r) => r.state === state));
	console.log(`  ${state}: updated (${c ? `${c.count} → ${x.count} rows` : `new, ${x.count} rows`}, latest ${x.last})`);
	changed++;
}
// states no longer in the source
for (const state of current.keys()) {
	if (source.has(state)) continue;
	await directus.deleteWhere(COLLECTION, { state: { _eq: state } });
	console.log(`  ${state}: removed (no longer in source)`);
	changed++;
}
console.log(changed ? `done, ${changed} states updated` : 'no new data');
