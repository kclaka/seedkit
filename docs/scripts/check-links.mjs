// Check every internal link and #anchor in the built site.
// usage: node scripts/check-links.mjs [dist]   (reads DOCS_BASE like the build)
import { readdirSync, readFileSync, statSync, existsSync } from 'node:fs';
import { join, relative, sep } from 'node:path';

const dist = process.argv[2] ?? 'dist';
const base = (process.env.DOCS_BASE ?? '/').replace(/\/+$/, '');

const files = [];
const walk = (dir) => {
	for (const name of readdirSync(dir)) {
		const path = join(dir, name);
		if (statSync(path).isDirectory()) walk(path);
		else if (name.endsWith('.html')) files.push(path);
	}
};
walk(dist);

const urlOf = (file) =>
	`${base}/${relative(dist, file).split(sep).join('/')}`.replace(/index\.html$/, '');
const pages = new Map(files.map((file) => [urlOf(file), readFileSync(file, 'utf8')]));
const ids = new Map(
	[...pages].map(([url, html]) => [url, new Set([...html.matchAll(/\sid="([^"]+)"/g)].map((m) => m[1]))]),
);

const decode = (s) => s.replaceAll('&amp;', '&').replaceAll('&#38;', '&');
let problems = 0;
let checked = 0;
for (const [url, html] of pages) {
	for (const [, raw] of html.matchAll(/<a\s[^>]*href="([^"]+)"/g)) {
		const href = decode(raw);
		if (/^(mailto:|https?:)/.test(href) && !href.includes('kclaka.github.io')) continue;
		const target = new URL(href, `http://site${url}`);
		if (!['site', 'kclaka.github.io'].includes(target.host)) continue;
		checked++;
		const path = decodeURIComponent(target.pathname);
		if (path !== base && !path.startsWith(`${base}/`)) {
			console.log(`outside base: ${url} -> ${href}`);
			problems++;
		} else if (pages.has(path)) {
			const fragment = target.hash.slice(1);
			if (fragment && !ids.get(path).has(decodeURIComponent(fragment))) {
				console.log(`missing anchor: ${url} -> ${href}`);
				problems++;
			}
		} else if (!existsSync(join(dist, path.slice(base.length)))) {
			console.log(`missing page: ${url} -> ${href}`);
			problems++;
		}
	}
}
console.log(`${pages.size} pages, ${checked} internal links, ${problems} problems`);
process.exit(problems ? 1 : 0);
