// An index of the site for language models, see https://llmstxt.org.
import type { APIRoute } from 'astro';
import { getCollection } from 'astro:content';
import { sidebar } from '../../sidebar.mjs';
import { markdownUrl } from '../markdown.mjs';

export const GET: APIRoute = async () => {
	const pages = new Map((await getCollection('docs')).map((entry) => [entry.id, entry]));
	const listed = new Set<string>();
	const line = (id: string) => {
		const entry = pages.get(id);
		if (!entry) throw new Error(`sidebar.mjs names the page \`${id}\`, which doesn't exist`);
		listed.add(id);
		return `- [${entry.data.title}](${markdownUrl(id)}): ${entry.data.description}`;
	};
	const out = [
		'# Rondine',
		'',
		'> A Rust framework: one app runs on AWS, Azure, Google Cloud, Cloudflare and locally. Rondine is young and its API can still change.',
		'',
		'Before writing code for an app that uses Rondine, read AGENTS.md: it has the rules, the whole API and the mistakes to avoid.',
		'',
		'## Start here',
		'',
		line('index'),
		line('agents/agents-md'),
	];
	for (const group of sidebar) {
		const ids = group.items.filter((id) => id !== 'agents/agents-md');
		out.push('', `## ${group.label}`, '', ...ids.map(line));
	}
	const missing = [...pages.keys()].filter((id) => !listed.has(id) && id !== '404');
	if (missing.length) throw new Error(`pages missing from sidebar.mjs: ${missing.join(', ')}`);
	return new Response(out.join('\n') + '\n', { headers: { 'content-type': 'text/plain; charset=utf-8' } });
};
