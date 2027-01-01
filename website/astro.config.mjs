// @ts-check
import { satteri } from '@astrojs/markdown-satteri';
import starlight from '@astrojs/starlight';
import { defineConfig, passthroughImageService } from 'astro/config';
import { baseLinks } from './scripts/base-links.mjs';
import { repoFiles } from './scripts/repo-files.mjs';
import { sidebar } from './sidebar.mjs';
import { BASE, REPO, SITE } from './site.config.mjs';

export default defineConfig({
	site: SITE,
	base: BASE,
	trailingSlash: 'always',
	// no image processing, so that no native package is needed
	image: { service: passthroughImageService() },
	markdown: { processor: satteri({ hastPlugins: [baseLinks(BASE)] }) },
	integrations: [
		repoFiles(),
		starlight({
			title: 'Rondine',
			description: 'A Rust framework: one app runs on AWS, Azure, Google Cloud, Cloudflare and locally.',
			logo: {
				light: '../assets/logo/rondine-logo.svg',
				dark: '../assets/logo/rondine-logo-dark.svg',
				replacesTitle: true,
			},
			favicon: '/favicon.svg',
			social: [{ icon: 'github', label: 'GitHub', href: REPO }],
			editLink: { baseUrl: `${REPO}/edit/main/website/` },
			customCss: ['./src/styles/theme.css'],
			components: {
				Head: './src/components/Head.astro',
				PageTitle: './src/components/PageTitle.astro',
			},
			sidebar,
		}),
	],
});
