// Markdown links to pages and files of this site start with `/`. This puts the base path in front.
export function baseLinks(base) {
	const withBase = (value) =>
		typeof value === 'string' && value.startsWith('/') && !value.startsWith('//') && !value.startsWith(`${base}/`)
			? base + value
			: null;
	return {
		name: 'base-links',
		element: {
			filter: ['a', 'img'],
			visit(node, ctx) {
				const key = node.tagName === 'img' ? 'src' : 'href';
				const value = withBase(node.properties?.[key]);
				if (value) ctx.setProperty(node, key, value);
			},
		},
	};
}
