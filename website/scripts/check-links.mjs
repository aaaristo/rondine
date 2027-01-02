// Checks the built site: every link, image and asset of the site has to exist under the base path, with its
// anchor, and nothing may be loaded from another server.
import { existsSync, readFileSync, readdirSync, statSync } from 'node:fs';
import { fileURLToPath } from 'node:url';
import { BASE, SITE } from '../site.config.mjs';

const dist = fileURLToPath(new URL('../dist', import.meta.url));
const files = readdirSync(dist, { recursive: true }).filter((f) => statSync(`${dist}/${f}`).isFile());
const errors = [];
const idCache = new Map();

const decode = (s) => s.replace(/&amp;|&#38;|&#x26;/g, '&').replace(/&#39;|&#x27;/g, "'").replace(/&quot;/g, '"');
const attributes = (tag) => Object.fromEntries([...tag.matchAll(/([a-zA-Z:-]+)=(?:"([^"]*)"|'([^']*)')/g)].map((m) => [m[1], decode(m[2] ?? m[3])]));
const tags = (html) =>
	html.replace(/<!--[\s\S]*?-->/g, '').replace(/(<(script|style)\b[^>]*>)[\s\S]*?<\/\2>/g, '$1').match(/<[a-zA-Z][^>]*?(?:(?:"[^"]*"|'[^']*')[^>]*?)*>/g) ?? [];

function ids(file) {
	if (!idCache.has(file)) {
		idCache.set(file, new Set(tags(readFileSync(`${dist}/${file}`, 'utf8')).map((t) => attributes(t).id).filter(Boolean)));
	}
	return idCache.get(file);
}

/** The anchors of a Markdown file, as the website numbers them. */
function markdownIds(file) {
	let fence = false;
	const seen = new Set();
	for (const line of readFileSync(`${dist}/${file}`, 'utf8').split('\n')) {
		if (line.startsWith('```')) fence = !fence;
		const heading = !fence && line.match(/^#{1,6} (.*)/)?.[1];
		if (!heading) continue;
		const slug = heading.replace(/\[([^\]]*)\]\([^)]*\)/g, '$1').toLowerCase().replace(/[^\p{L}\p{N} _-]/gu, '').replace(/ /g, '-');
		let unique = slug;
		for (let n = 1; seen.has(unique); n++) unique = `${slug}-${n}`;
		seen.add(unique);
	}
	return seen;
}

/** Checks one link of `from`, which is served at `base` + `from`. */
function check(from, link) {
	const page = new URL(`${SITE}${BASE}/${from.replace(/index\.html$/, '')}`);
	let url;
	try {
		url = new URL(link, page);
	} catch {
		return errors.push(`${from}: not an address: ${link}`);
	}
	if (url.origin !== SITE) return;
	if (!url.pathname.startsWith(`${BASE}/`)) return errors.push(`${from}: outside ${BASE}/: ${link}`);
	let file = decodeURIComponent(url.pathname.slice(BASE.length + 1));
	if (file === '' || file.endsWith('/')) file += 'index.html';
	if (!existsSync(`${dist}/${file}`) || !statSync(`${dist}/${file}`).isFile()) return errors.push(`${from}: missing: ${link}`);
	const anchor = decodeURIComponent(url.hash.slice(1));
	if (!anchor || anchor === '_top') return;
	const found = file.endsWith('.html') ? ids(file) : markdownIds(file);
	if (!found.has(anchor)) errors.push(`${from}: no such anchor: ${link}`);
}

for (const file of files) {
	const text = () => readFileSync(`${dist}/${file}`, 'utf8');
	if (file.endsWith('.html')) {
		for (const tag of tags(text())) {
			const name = tag.match(/^<([a-zA-Z0-9-]+)/)[1].toLowerCase();
			const a = attributes(tag);
			// the page for missing pages names an address of its own that doesn't exist
			if (file === '404.html' && a.rel === 'canonical') continue;
			const loaded = name === 'link' ? (/canonical|alternate|sitemap/.test(a.rel ?? '') ? null : a.href) : a.src;
			if (loaded && /^(https?:)?\/\//.test(loaded)) errors.push(`${file}: loads from another server: ${loaded}`);
			for (const link of [a.href, a.src]) if (link && !/^(data|mailto):/.test(link)) check(file, link);
		}
	} else if (file.endsWith('.css')) {
		for (const [, link] of text().matchAll(/url\(\s*["']?([^"')]+)/g)) {
			if (/^(https?:)?\/\//.test(link)) errors.push(`${file}: loads from another server: ${link}`);
			else if (!link.startsWith('data:') && !link.startsWith('#')) check(file, link);
		}
	} else if (file.endsWith('.md') || file === 'llms.txt') {
		// links in code blocks and code are not links
		const prose = text().replace(/^```[\s\S]*?^```/gm, '').replace(/`[^`\n]*`/g, '');
		for (const [, link] of prose.matchAll(/\]\(([^)\s]+)\)/g)) check(file, link);
	}
}

if (errors.length) {
	console.error([...new Set(errors)].join('\n'));
	console.error(`\n${errors.length} broken links`);
	process.exit(1);
}
console.log(`links: ${files.filter((f) => f.endsWith('.html')).length} pages checked, none broken`);
