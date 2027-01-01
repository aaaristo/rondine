// Takes pages and images from files of the repository at build time, so that they can't go out of date.
// What this writes is listed in `.gitignore`.
import { copyFileSync, mkdirSync, readFileSync, writeFileSync } from 'node:fs';
import { fileURLToPath } from 'node:url';
import { REPO } from '../site.config.mjs';

const website = fileURLToPath(new URL('..', import.meta.url));
const repo = fileURLToPath(new URL('../..', import.meta.url));

/** A page made from a Markdown file of the repository, without its first heading. */
function page(source, target, frontmatter, note) {
	let text = readFileSync(repo + source, 'utf8').replace(/^# .*\n/, '');
	// an empty "Unreleased" section says nothing
	text = text.replace(/^## \[Unreleased\]\n\s*(?=^## )/m, '');
	// links to files of the repository would be broken here
	text = text.replace(/\]\((?!https?:|#|mailto:)([^)\s]+)\)/g, `](${REPO}/blob/main/$1)`);
	const head = Object.entries({ ...frontmatter, editUrl: `${REPO}/edit/main/${source}` })
		.map(([key, value]) => `${key}: ${JSON.stringify(value)}`)
		.join('\n');
	const out = `${website}src/content/docs/${target}`;
	mkdirSync(out.slice(0, out.lastIndexOf('/')), { recursive: true });
	writeFileSync(out, `---\n${head}\n---\n\n${note}\n${text}`);
}

function generate() {
	page(
		'CHANGELOG.md',
		'look-up/changelog.md',
		{ title: 'Changelog', description: 'What changed in each version of Rondine.' },
		`This page is built from [\`CHANGELOG.md\`](${REPO}/blob/main/CHANGELOG.md).\n`,
	);
	page(
		'AGENTS.md',
		'agents/agents-md.md',
		{ title: 'AGENTS.md', description: 'The rules and the whole API of Rondine on one page, written for coding agents.' },
		`This page is built from [\`AGENTS.md\`](${REPO}/blob/main/AGENTS.md). To read the file itself, use\nhttps://raw.githubusercontent.com/aaaristo/rondine/main/AGENTS.md\n`,
	);
	mkdirSync(`${website}public`, { recursive: true });
	for (const [from, to] of [
		['assets/logo/rondine-icon-small.svg', 'favicon.svg'],
		['assets/limits.svg', 'limits.svg'],
		['assets/limits-dark.svg', 'limits-dark.svg'],
	]) {
		copyFileSync(repo + from, `${website}public/${to}`);
	}
}

export function repoFiles() {
	return { name: 'repo-files', hooks: { 'astro:config:setup': generate } };
}
