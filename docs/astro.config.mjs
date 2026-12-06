// @ts-check
import { defineConfig } from 'astro/config';
import starlight from '@astrojs/starlight';
import { rehypeBaseLinks } from './src/plugins/rehype-base-links.mjs';
import { author } from './src/author.mjs';

// GitHub Pages serves the site at https://kclaka.github.io/seedkit/ until a
// custom domain is set up. The deploy workflow sets both variables; with a
// custom domain, set DOCS_SITE to it and DOCS_BASE to "/".
const site = process.env.DOCS_SITE ?? 'https://kclaka.github.io';
const base = process.env.DOCS_BASE ?? '/';
// The social preview card, as an absolute URL.
const ogImage = new URL(`${base.replace(/\/$/, '')}/og.png`, site).href;

export default defineConfig({
	site,
	base,
	trailingSlash: 'always',
	markdown: {
		rehypePlugins: [rehypeBaseLinks(base)],
	},
	integrations: [
		starlight({
			title: 'SeedKit',
			description:
				'Generate realistic, constraint-safe seed data for PostgreSQL, MySQL, and SQLite.',
			logo: { src: './src/assets/logo.svg' },
			favicon: '/favicon.svg',
			social: [
				{ icon: 'github', label: 'GitHub', href: 'https://github.com/kclaka/seedkit' },
				{ icon: 'heart', label: 'Sponsor SeedKit', href: author.sponsors },
			],
			head: [
				{ tag: 'meta', attrs: { name: 'author', content: author.name } },
				// Ties the site to the developer's GitHub profile.
				{ tag: 'link', attrs: { rel: 'me', href: author.github } },
				{ tag: 'meta', attrs: { property: 'og:image', content: ogImage } },
				{ tag: 'meta', attrs: { property: 'og:image:width', content: '1200' } },
				{ tag: 'meta', attrs: { property: 'og:image:height', content: '630' } },
				{
					tag: 'meta',
					attrs: {
						property: 'og:image:alt',
						content: `SeedKit: seed data that passes every constraint. Developed by ${author.name}.`,
					},
				},
				{ tag: 'meta', attrs: { name: 'twitter:image', content: ogImage } },
			],
			editLink: { baseUrl: 'https://github.com/kclaka/seedkit/edit/main/docs/' },
			lastUpdated: true,
			customCss: [
				'@fontsource-variable/ibm-plex-sans',
				'@fontsource/ibm-plex-mono/400.css',
				'@fontsource/ibm-plex-mono/500.css',
				'./src/styles/theme.css',
			],
			components: {
				Hero: './src/components/Hero.astro',
				Footer: './src/components/Footer.astro',
			},
			sidebar: [
				{
					label: 'Start here',
					items: [
						{ label: 'Installation', slug: 'start/installation' },
						{ label: 'Quick start', slug: 'start/quick-start' },
						{ label: 'How it works', slug: 'start/how-it-works' },
					],
				},
				{
					label: 'Guides',
					items: [
						{ label: 'Configuration file', slug: 'guides/configuration' },
						{ label: 'Column generators', slug: 'guides/column-generators' },
						{ label: 'Locales', slug: 'guides/locales' },
						{ label: 'Schema files', slug: 'guides/schema-files' },
						{ label: 'Output formats', slug: 'guides/output-formats' },
						{ label: 'Lock files', slug: 'guides/lock-files' },
						{ label: 'Resetting a database', slug: 'guides/reset' },
						{ label: 'Scenarios', slug: 'guides/scenarios' },
						{ label: 'Seeding existing rows', slug: 'guides/existing-rows' },
						{ label: 'Production sampling', slug: 'guides/sampling' },
						{ label: 'AI classification', slug: 'guides/ai-classification' },
						{ label: 'Continuous integration', slug: 'guides/ci' },
					],
				},
				{
					label: 'Reference',
					items: [
						{
							label: 'Commands',
							items: [
								{ label: 'Overview', slug: 'reference/cli' },
								{ label: 'generate', slug: 'reference/cli/generate' },
								{ label: 'preview', slug: 'reference/cli/preview' },
								{ label: 'reset', slug: 'reference/cli/reset' },
								{ label: 'introspect', slug: 'reference/cli/introspect' },
								{ label: 'check', slug: 'reference/cli/check' },
								{ label: 'graph', slug: 'reference/cli/graph' },
								{ label: 'sample', slug: 'reference/cli/sample' },
							],
						},
						{ label: 'seedkit.toml', slug: 'reference/configuration' },
						{ label: 'Semantic types', slug: 'reference/semantic-types' },
						{ label: 'Databases and types', slug: 'reference/databases' },
					],
				},
			],
		}),
	],
});
