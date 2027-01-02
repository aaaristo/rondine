// The Markdown version of a page, for coding agents: the source of the page, with the parts that only
// work in a website written as plain Markdown, and with full addresses.
import { BASE, SITE } from '../site.config.mjs';

export const pageUrl = (id) => `${SITE}${BASE}/${id === 'index' ? '' : `${id}/`}`;
export const markdownPath = (id) => `${BASE}/${id}.md`;
export const markdownUrl = (id) => SITE + markdownPath(id);

const attribute = (tag, name) => tag.match(new RegExp(`${name}="([^"]*)"`))?.[1] ?? '';

function link(href) {
	if (/^(https?:|mailto:|#)/.test(href)) return href;
	const [path, hash] = href.split('#');
	const clean = path.replace(/^(\.\.\/|\/)+|\/$/g, '');
	const url = /\.[a-z]+$/.test(clean) ? `${SITE}${BASE}/${clean}` : markdownUrl(clean || 'index');
	return hash ? `${url}#${hash}` : url;
}

function plain(line) {
	if (/^import .* from /.test(line)) return null;
	return line
		.replace(/<TabItem [^>]*>/g, (tag) => `**${attribute(tag, 'label')}:**`)
		.replace(/<LinkCard [^>]*\/>/g, (tag) => `- [${attribute(tag, 'title')}](${attribute(tag, 'href')}): ${attribute(tag, 'description')}`)
		.replace(/<Card [^>]*>/g, (tag) => `**${attribute(tag, 'title')}**`)
		.replace(/<\/?(Tabs|TabItem|Card|CardGrid)\b[^>]*>/g, '')
		.replace(/<img [^>]*\/?>/g, (tag) => (attribute(tag, 'alt') ? `![${attribute(tag, 'alt')}](${attribute(tag, 'src')})` : ''))
		.replace(/\]\(([^)\s]+)\)/g, (_, href) => `](${link(href)})`);
}

export function toMarkdown(entry) {
	let fence = false;
	const lines = [];
	for (const raw of (entry.body ?? '').split('\n')) {
		// text in code blocks stays as it is; tabs indent them
		const line = raw.replace(/^\t+/, '');
		if (line.startsWith('```')) {
			fence = !fence;
			lines.push(line);
		} else if (fence) {
			lines.push(line);
		} else {
			const out = plain(line);
			if (out !== null) lines.push(out);
		}
	}
	const text = lines.join('\n').replace(/\n{3,}/g, '\n\n').trim();
	const about = entry.data.description ? `${entry.data.description}\n\n` : '';
	return `# ${entry.data.title}\n\n${about}${text}\n`;
}
