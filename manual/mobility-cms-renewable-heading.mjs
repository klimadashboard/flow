// Sets the German heading of the chart "Erneuerbare Energie & Verkehr" (75e77120-…) in Directus.
//
// Before the new core code is deployed, use a fixed text (the live site does not know the placeholders yet):
//   node manual/mobility-cms-renewable-heading.mjs
// After the deploy, switch to the self-updating placeholder version:
//   node manual/mobility-cms-renewable-heading.mjs --placeholders
import { client } from '../lib/directus.mjs';

const CHART_ID = '75e77120-2292-4c82-bf8e-763b6551fcb4';
const FIXED = 'Österreich 2024: 14,6 % erneuerbarer Anteil am Energieverbrauch im Verkehr';
const PLACEHOLDERS = 'Österreich {{latestYear}}: {{latestValue}} % erneuerbarer Anteil am Energieverbrauch im Verkehr';

const heading = process.argv.includes('--placeholders') ? PLACEHOLDERS : FIXED;
const directus = client();
await directus.checkLogin();
const chart = await directus.request('GET', `/items/charts/${CHART_ID}?fields=translations.id,translations.languages_code`);
const de = chart?.translations?.find((t) => t.languages_code === 'de');
if (!de) throw new Error('German translation not found');
await directus.request('PATCH', `/items/charts/${CHART_ID}`, { translations: { update: [{ id: de.id, heading }] } });
console.log(`heading (de) set to: ${heading}`);
