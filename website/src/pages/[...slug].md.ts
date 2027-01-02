// `/<page>.md` for every page.
import type { APIRoute, GetStaticPaths } from 'astro';
import { getCollection } from 'astro:content';
import { toMarkdown } from '../markdown.mjs';

export const getStaticPaths: GetStaticPaths = async () =>
	(await getCollection('docs')).map((entry) => ({ params: { slug: entry.id }, props: { entry } }));

export const GET: APIRoute = ({ props }) =>
	new Response(toMarkdown(props.entry), { headers: { 'content-type': 'text/markdown; charset=utf-8' } });
