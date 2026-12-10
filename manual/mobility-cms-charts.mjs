// Creates / updates the chart entries of the mobility page in the Directus collection `charts`
// (type custom: title, heading, source, options – German translation), so they are stored in Directus and
// only need to be placed on the page.
//
// - creates the new charts emissionsFederalStatesExplorer, newRegistrationsOverview, bevShareInternational
//   (or updates them – incl. site "at" – if an entry with the same custom_sveltestring already exists)
// - updates the German heading of the existing chart "Erneuerbare Energie & Verkehr" to an always up-to-date placeholder text
//   ONLY RUN THIS PART AFTER THE NEW CORE CODE IS DEPLOYED (the live site does not know the placeholders before) –
//   use --skip-renewable before the deploy
//
// Usage (from the repository root):
//   node manual/mobility-cms-charts.mjs --dry-run   # shows what would be written
//   node manual/mobility-cms-charts.mjs
// At the end the chart IDs are printed – use them in the block_chart blocks of the page.
import { client } from '../lib/directus.mjs';

// klimadashboard.at (the mobility page has site "at")
const SITE = 'at';
const STATISTIK_KFZ = 'https://www.statistik.at/statistiken/tourismus-und-verkehr/fahrzeuge/kfz-neuzulassungen';
const CARSALES = 'https://robbieandrew.github.io/carsales/';
const a = (href, text) => `<a href="${href}" target="_blank" rel="noopener">${text}</a>`;

const NEW_CHARTS = [
	{
		custom_sveltestring: 'emissionsFederalStatesExplorer',
		options: { sector: 'traffic' },
		title: 'Verkehrsemissionen in den Bundesländern',
		heading: 'Wie entwickeln sich die Verkehrsemissionen in den Bundesländern?',
		source: '<p>Umweltbundesamt, Bundesländer Luftschadstoff-Inventur (BLI 2025), 1990–2023; Bevölkerung: Statistik Austria</p>'
	},
	{
		custom_sveltestring: 'newRegistrationsOverview',
		options: null,
		title: 'Neuzulassungen nach Antriebsart',
		// {{vehicleType}} = Autos / Lkw / Busse, set by the chart for the selected view
		heading: 'Wie viele neue {{vehicleType}} fahren elektrisch?',
		source: `<p>Statistik Austria, Kfz-Statistik: ${a(STATISTIK_KFZ, 'Kfz-Neuzulassungen')} (Pkw: Fahrzeug-Neuzulassungen, Tabelle 2; Lkw und Busse: Kfz-Neuzulassungen nach Bundesland und Kraftstoffart bzw. Energiequelle)</p>`
	},
	{
		custom_sveltestring: 'bevShareInternational',
		options: null,
		title: 'E-Auto-Anteil an den Neuzulassungen im Vergleich',
		heading: 'Aber China: Fast jedes zweite neue Auto fährt rein elektrisch',
		source: `<p>${a(CARSALES, 'Robbie Andrew, Collected vehicle registration data')} (CC BY 4.0); Österreich: ${a(STATISTIK_KFZ, 'Statistik Austria, Kfz-Statistik')}</p>`
	}
];

const RENEWABLE_ID = '75e77120-2292-4c82-bf8e-763b6551fcb4';
const RENEWABLE_HEADING = 'Österreich {{latestYear}}: {{latestValue}} % erneuerbarer Anteil am Energieverbrauch im Verkehr';

const dryRun = process.argv.includes('--dry-run');
const directus = client({ dryRun });

if (dryRun) {
	for (const c of NEW_CHARTS) console.log(`would create/update ${c.custom_sveltestring}:`, { ...c });
	console.log(`would set heading (de) of ${RENEWABLE_ID}: "${RENEWABLE_HEADING}"`);
	console.log('dry run – nothing written.');
	process.exit(0);
}

await directus.checkLogin();
const ids = {};
for (const c of NEW_CHARTS) {
	const existing = await directus.request(
		'GET',
		`/items/charts?filter[custom_sveltestring][_eq]=${c.custom_sveltestring}&fields=id,translations.id,translations.languages_code&limit=1`
	);
	const translation = { languages_code: 'de', title: c.title, heading: c.heading, source: c.source };
	if (existing?.length) {
		const chart = existing[0];
		const de = chart.translations?.find((t) => t.languages_code === 'de');
		await directus.request('PATCH', `/items/charts/${chart.id}`, {
			site: SITE,
			options: c.options,
			translations: de ? { update: [{ id: de.id, ...translation }] } : { create: [translation] }
		});
		ids[c.custom_sveltestring] = chart.id;
		console.log(`  updated ${c.custom_sveltestring} (${chart.id})`);
	} else {
		const created = await directus.request('POST', '/items/charts', {
			status: 'published',
			type: 'custom',
			custom_sveltestring: c.custom_sveltestring,
			site: SITE,
			options: c.options,
			translations: [translation]
		});
		ids[c.custom_sveltestring] = created.id;
		console.log(`  created ${c.custom_sveltestring} (${created.id})`);
	}
}

// renewable chart: German heading with placeholders (only after the deploy)
if (process.argv.includes('--skip-renewable')) {
	console.log('  renewable heading left unchanged (--skip-renewable)');
	console.log('\nChart IDs for the page blocks:');
	for (const [name, id] of Object.entries(ids)) console.log(`  ${name}: ${id}`);
	process.exit(0);
}
const renewable = await directus.request('GET', `/items/charts/${RENEWABLE_ID}?fields=translations.id,translations.languages_code`);
const de = renewable?.translations?.find((t) => t.languages_code === 'de');
if (de) {
	await directus.request('PATCH', `/items/charts/${RENEWABLE_ID}`, { translations: { update: [{ id: de.id, heading: RENEWABLE_HEADING }] } });
	console.log(`  updated heading (de) of ${RENEWABLE_ID}`);
}

console.log('\nChart IDs for the page blocks:');
for (const [name, id] of Object.entries(ids)) console.log(`  ${name}: ${id}`);
