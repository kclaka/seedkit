// Expressive Code settings live here so the <Code> component can use them.
import { defineEcConfig } from '@astrojs/starlight/expressive-code';

export default defineEcConfig({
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
			});
