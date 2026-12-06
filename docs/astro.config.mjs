// @ts-check
import { defineConfig } from 'astro/config';
import starlight from '@astrojs/starlight';
import { rehypeBaseLinks } from './src/plugins/rehype-base-links.mjs';

// GitHub Pages serves the site at https://kclaka.github.io/seedkit/ until a
// custom domain is set up. The deploy workflow sets both variables; with a
// custom domain, set DOCS_SITE to it and DOCS_BASE to "/".
const site = process.env.DOCS_SITE ?? 'https://kclaka.github.io';
const base = process.env.DOCS_BASE ?? '/';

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
			social: [{ icon: 'github', label: 'GitHub', href: 'https://github.com/kclaka/seedkit' }],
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
			},
			expressiveCode: {
				themes: ['github-dark-default', 'github-light'],
				// Shell commands get a plain frame (still with a copy button)
				// instead of a fake terminal window.
				defaultProps: {
					overridesByLang: { 'bash,sh,shell,shellscript,zsh': { frame: 'code' } },
				},
				styleOverrides: {
					borderRadius: '6px',
					borderColor: ({ theme }) => (theme.type === 'dark' ? '#2e3d38' : '#c3d0ca'),
					codeBackground: ({ theme }) => (theme.type === 'dark' ? '#0e1613' : '#f2f6f4'),
					codeFontFamily: "'IBM Plex Mono', ui-monospace, monospace",
					uiFontFamily: "'IBM Plex Sans Variable', system-ui, sans-serif",
					frames: {
						frameBoxShadowCssValue: 'none',
						editorTabBarBackground: ({ theme }) =>
							theme.type === 'dark' ? '#1b2723' : '#e6eeea',
						editorActiveTabBackground: ({ theme }) =>
							theme.type === 'dark' ? '#0e1613' : '#f2f6f4',
						editorActiveTabIndicatorTopColor: ({ theme }) =>
							theme.type === 'dark' ? '#4fb487' : '#23744f',
						editorActiveTabIndicatorBottomColor: 'transparent',
					},
				},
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
