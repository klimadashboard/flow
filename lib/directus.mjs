// Small Directus REST helper for the mobility import scripts (Node 18+, no dependencies).
// Credentials come from the environment / a .env file in the repository root, like the other flow scripts:
//   DIRECTUS_API_URL    e.g. https://base.klimadashboard.org
//   DIRECTUS_API_TOKEN  static token of a user that may create collections and write items
import { readFileSync, existsSync } from 'node:fs';
import { join, dirname } from 'node:path';
import { fileURLToPath } from 'node:url';

// ---------- .env (minimal loader like python-dotenv: does not overwrite variables that are already set) ----------
// tolerates a BOM, "export KEY=…", quotes, spaces around "=", trailing spaces and "# comments" after unquoted values
export const envInfo = { file: null, fromEnvironment: [] };
export function loadEnv() {
	let dir = dirname(fileURLToPath(import.meta.url));
	for (let i = 0; i < 4; i++) {
		const file = join(dir, '.env');
		if (existsSync(file)) {
			envInfo.file = file;
			for (const line of readFileSync(file, 'utf8').replace(/^﻿/, '').split(/\r?\n/)) {
				const m = /^\s*(?:export\s+)?([A-Za-z0-9_]+)\s*=\s*(.*)$/.exec(line);
				if (!m) continue;
				let value = m[2].trim();
				const q = /^(["'])(.*)\1$/.exec(value);
				if (q) value = q[2];
				else value = value.replace(/\s+#.*$/, '').trim();
				if (process.env[m[1]] == null) process.env[m[1]] = value;
				else if (process.env[m[1]] !== value) envInfo.fromEnvironment.push(m[1]);
			}
			return;
		}
		dir = dirname(dir);
	}
}

export function client({ dryRun = false } = {}) {
	loadEnv();
	const url = (process.env.DIRECTUS_API_URL || 'https://base.klimadashboard.org').trim().replace(/\/+$/, '').replace(/\/items$/, '');
	const token = (process.env.DIRECTUS_API_TOKEN || '').trim();
	if (!dryRun && !token) throw new Error('DIRECTUS_API_TOKEN is not set (see .env.example)');
	// diagnostics without revealing the token
	const tokenOrigin = envInfo.fromEnvironment.includes('DIRECTUS_API_TOKEN')
		? 'environment variable (differs from .env!)'
		: envInfo.file
			? envInfo.file
			: 'environment variable';
	console.log(`  Directus: ${url} · token from ${tokenOrigin} · ${token.length} characters`);

	async function request(method, path, body) {
		const res = await fetch(url + path, {
			method,
			headers: { Authorization: `Bearer ${token}`, 'Content-Type': 'application/json' },
			body: body === undefined ? undefined : JSON.stringify(body)
		});
		const text = await res.text();
		const json = text ? JSON.parse(text) : null;
		if (!res.ok) {
			const msg = json?.errors?.map((e) => e.message).join('; ') || text;
			const err = new Error(`${method} ${path}: HTTP ${res.status} ${msg}`);
			err.status = res.status;
			throw err;
		}
		return json?.data;
	}

	return {
		url,
		request,

		/** checks the token before anything else is done */
		async checkLogin() {
			try {
				const me = await request('GET', '/users/me?fields=email,role.name,role.admin_access');
				console.log(`  logged in as ${me?.email ?? '?'}${me?.role?.name ? ` (role ${me.role.name})` : ''}`);
			} catch (e) {
				if (e.status === 401) {
					throw new Error(
						`Directus rejected the token (401) at ${url}. Check DIRECTUS_API_TOKEN / DIRECTUS_API_URL in ${envInfo.file ?? '.env'}: ` +
							`static token of the user (Directus → user profile → Token), saved with "Save", no quotes/spaces; ` +
							`and that no other DIRECTUS_API_TOKEN is set in the environment.`
					);
				}
				throw e;
			}
		},

		/** creates the collection with its fields if it does not exist yet; adds missing fields otherwise */
		async ensureCollection(def) {
			if (!this._checked) {
				await this.checkLogin();
				this._checked = true;
			}
			let exists = true;
			try {
				await request('GET', `/collections/${def.collection}`);
			} catch (e) {
				if (e.status === 403 || e.status === 404) exists = false;
				else throw e;
			}
			if (!exists) {
				await request('POST', '/collections', {
					collection: def.collection,
					meta: { icon: def.icon ?? 'table_chart', note: def.note ?? null, sort_field: null },
					schema: { name: def.collection },
					fields: def.fields
				});
				console.log(`  created collection ${def.collection}`);
			} else {
				const existing = new Set(((await request('GET', `/fields/${def.collection}`)) ?? []).map((f) => f.field));
				for (const f of def.fields) {
					if (existing.has(f.field)) continue;
					await request('POST', `/fields/${def.collection}`, f);
					console.log(`  added field ${def.collection}.${f.field}`);
				}
			}
			for (const rel of def.relations ?? []) {
				try {
					await request('POST', '/relations', { collection: def.collection, ...rel });
					console.log(`  created relation ${def.collection}.${rel.field} → ${rel.related_collection}`);
				} catch (e) {
					// already exists → fine
					if (!/already|exists|unique/i.test(e.message)) throw e;
				}
			}
		},

		/** gives the public policy (Directus 11) or the public role (Directus 10) read access, like the other data collections */
		async ensurePublicRead(collection) {
			let policy = null;
			try {
				const policies = await request('GET', '/policies?fields=id,name&limit=-1');
				policy = policies?.find((p) => p.name === '$t:public_label' || /^public$/i.test(p.name))?.id ?? null;
			} catch {
				policy = null; // Directus 10: no policies
			}
			const filter = policy ? `filter[policy][_eq]=${policy}` : 'filter[role][_null]=true';
			const existing = await request('GET', `/permissions?${filter}&filter[collection][_eq]=${collection}&filter[action][_eq]=read&fields=id`);
			if (existing?.length) return;
			await request('POST', '/permissions', {
				...(policy ? { policy } : { role: null }),
				collection,
				action: 'read',
				fields: ['*'],
				permissions: {},
				validation: {}
			});
			console.log(`  granted public read on ${collection}`);
		},

		/** deletes all items matching the filter (or all items without filter) */
		async deleteWhere(collection, filter = {}) {
			await request('DELETE', `/items/${collection}`, { query: { filter, limit: -1 } });
		},

		/** inserts rows in batches */
		async insert(collection, rows, batchSize = 500) {
			for (let i = 0; i < rows.length; i += batchSize) {
				await request('POST', `/items/${collection}`, rows.slice(i, i + batchSize));
				process.stdout.write(`\r  ${collection}: ${Math.min(i + batchSize, rows.length)} / ${rows.length}`);
			}
			if (rows.length) process.stdout.write('\n');
		}
	};
}

// ---------- CSV (semicolon, as written by the build scripts) ----------
export function readSemicolonCsv(file) {
	const [head, ...lines] = readFileSync(file, 'utf8').replace(/^﻿/, '').trim().split(/\r?\n/);
	const cols = head.split(';');
	return lines.map((l) => {
		const v = l.split(';');
		return Object.fromEntries(cols.map((c, i) => [c, v[i] ?? '']));
	});
}

export const int = (v) => (v === '' || v == null ? null : Number.parseInt(v, 10));
export const str = (v) => (v === '' || v == null ? null : String(v));

// ---------- field definitions ----------
export const F = {
	id: () => ({
		field: 'id',
		type: 'integer',
		meta: { hidden: true, readonly: true, interface: 'input' },
		schema: { is_primary_key: true, has_auto_increment: true }
	}),
	region: () => ({
		field: 'region',
		type: 'uuid',
		meta: { interface: 'select-dropdown-m2o', special: ['m2o'], note: 'Klimadashboard region (regions table)' },
		schema: { is_nullable: false }
	}),
	string: (field, note, nullable = false) => ({
		field,
		type: 'string',
		meta: { interface: 'input', note: note ?? null },
		schema: { is_nullable: nullable }
	}),
	integer: (field, note, nullable = false) => ({
		field,
		type: 'integer',
		meta: { interface: 'input', note: note ?? null },
		schema: { is_nullable: nullable }
	}),
	date: (field, note) => ({ field, type: 'date', meta: { interface: 'datetime', note: note ?? null }, schema: { is_nullable: false } })
};
export const REGION_RELATION = { field: 'region', related_collection: 'regions', schema: { on_delete: 'NO ACTION' } };
