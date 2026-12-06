// Prefix the site base (e.g. "/seedkit") to root-relative links written in
// Markdown, so pages can link to "/guides/locales/" and keep working when the
// site is served from a subpath or moves to its own domain.
export function rehypeBaseLinks(base = '/') {
	const prefix = base.replace(/\/+$/, '');
	return () => (tree) => {
		if (!prefix) return;
		const walk = (node) => {
			if (node.type === 'element' && node.tagName === 'a') {
				const href = node.properties?.href;
				if (typeof href === 'string' && href.startsWith('/') && !href.startsWith('//')) {
					if (href !== prefix && !href.startsWith(`${prefix}/`)) {
						node.properties.href = prefix + href;
					}
				}
			}
			for (const child of node.children ?? []) walk(child);
		};
		walk(tree);
	};
}
