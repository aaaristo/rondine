# The documentation website

Made with [Starlight](https://starlight.astro.build), served at https://aaaristo.github.io/rondine/.

```sh
npm ci
npm run dev       # while writing
npm run build     # builds dist/ and checks its links
npm run preview   # serves dist/
```

- Pages are in `src/content/docs`. Add a new one to `sidebar.mjs` too; the build fails if you don't.
- Link to other pages from `/`, such as `/build/tables/`. The build puts the base path in front.
- The address of the site is in `site.config.mjs`.
- The changelog and `AGENTS.md` pages are made from the files of the repository at build time. Don't edit them here.
- For a step that differs between clouds use `<Tabs syncKey="cloud">` in an `.mdx` page.
- `src/markdown.mjs` makes the Markdown version of each page. It knows the components used today.
