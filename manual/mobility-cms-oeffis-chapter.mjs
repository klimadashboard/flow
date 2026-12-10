// Adds the chapter "Öffis" to the CMS page "mobilitaet" (site at), right before the chapter "Energie":
//   1. rich-text block with <h2 id="oeffis" title="Öffis"> (→ entry in the floating chapter menu) + intro, de/en
//   2. chart block with the ÖROK public transport map (Erreichbarkeit & Intervall im Öffentlichen Nahverkehr)
// The blocks after it move down by two. Running it again changes nothing (checks for the chart / the heading).
//
// Usage (from the repository root):
//   node manual/mobility-cms-oeffis-chapter.mjs [--dry-run]
import { client } from '../lib/directus.mjs';

const SITE = 'at';
const SLUG = 'mobilitaet';
const OEROK_CHART = 'b3301d53-24e0-4171-be78-75882f602fe8';

const TEXT = {
	de: '<h2 id="oeffis" title="Öffis">Die Alternativen</h2>\n<p>Das klimafreundlichste Auto ist das, das gar nicht fahren muss. Öffis, Rad und Fußwege funktionieren aber nur, wenn das Angebot da ist – und das ist in Österreich sehr ungleich verteilt. Hier am Beispiel der Öffis dargestellt:</p>',
	en: '<h2 id="oeffis" title="Öffis">The alternatives</h2>\n<p>The most climate-friendly car is the one that doesn\'t need to be driven. But public transport, cycling and walking only work where the service exists – and in Austria it is very unevenly distributed. Here is the example of public transport:</p>'
};

const dryRun = process.argv.includes('--dry-run');
const directus = client({ dryRun });

const pageQuery =
	`/items/pages?filter[site][_eq]=${SITE}&filter[translations][slug][_eq]=${SLUG}&limit=1` +
	'&fields=id,blocks.id,blocks.sort,blocks.collection,' +
	'blocks.item:block_chart.charts.chart,blocks.item:block_richtext.translations.content';

// read the page (public read is enough for the dry run)
const pages = dryRun
	? (await (await fetch(directus.url + pageQuery)).json()).data
	: (await directus.checkLogin(), await directus.request('GET', pageQuery));
const page = pages?.[0];
if (!page) throw new Error(`page "${SLUG}" (site ${SITE}) not found`);

const blocks = [...page.blocks].sort((a, b) => a.sort - b.sort);
const describe = (b) =>
	b.collection === 'block_chart'
		? `chart ${b.item?.charts?.map((c) => c.chart.slice(0, 8)).join(', ')}`
		: b.collection === 'block_richtext'
			? `text ${/<h2[^>]*id="([^"]+)"/.exec(b.item?.translations?.[0]?.content ?? '')?.[1] ?? ''}`
			: b.collection;
console.log(`page ${page.id}, ${blocks.length} blocks:`);
for (const b of blocks) console.log(`  ${String(b.sort).padStart(2)}  ${describe(b)}`);

const hasChart = blocks.some((b) => b.item?.charts?.some((c) => c.chart === OEROK_CHART));
const hasHeading = blocks.some((b) => b.item?.translations?.some((t) => /id="oeffis"/.test(t.content ?? '')));
if (hasChart || hasHeading) {
	console.log(`already there (ÖROK chart: ${hasChart}, heading "oeffis": ${hasHeading}) – nothing to do`);
	process.exit(0);
}

const energy = blocks.find((b) => b.item?.translations?.some((t) => /id="energie"/.test(t.content ?? '')));
if (!energy) throw new Error('chapter "energie" not found on the page');
const at = energy.sort;

const change = {
	blocks: {
		create: [
			{
				collection: 'block_richtext',
				sort: at,
				item: { translations: Object.entries(TEXT).map(([languages_code, content]) => ({ languages_code, content })) }
			},
			{ collection: 'block_chart', sort: at + 1, item: { charts: [{ chart: OEROK_CHART }] } }
		],
		update: blocks.filter((b) => b.sort >= at).map((b) => ({ id: b.id, sort: b.sort + 2 })),
		delete: []
	}
};

console.log(`\ninsert at position ${at}: text "oeffis" (de/en), chart ${OEROK_CHART.slice(0, 8)} (ÖROK)`);
console.log(`move ${change.blocks.update.length} blocks down by two`);
if (dryRun) {
	console.log('dry run – nothing written');
	process.exit(0);
}

await directus.request('PATCH', `/items/pages/${page.id}`, change);
console.log('done');
