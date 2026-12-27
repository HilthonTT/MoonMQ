# MoonMQ website

The documentation site: Next.js (static export), MDX and Tailwind CSS.

```sh
npm install
npm run dev        # http://localhost:3000
npm run lint       # type check
npm run build      # static site in out/
```

- Pages come from `docs/*.mdx` and `CONTRIBUTING.md` in the repository root. Edit those, not the site.
- `lib/navigation.ts` lists the pages and their order.
- `lib/mdx.tsx` compiles a page, turns GitHub alerts into callouts and maps links between files to site routes.
- `app/globals.css` holds the colours for both themes and the styles for long-form text.
- `components/site/logo.tsx` has the same geometry as `assets/logo.svg`. The social image is rendered from `assets/social-preview.html` by `make social-preview`.
- Pushing to `main` deploys to GitHub Pages through `.github/workflows/website.yml`. Set `NEXT_PUBLIC_BASE_PATH` when serving from a sub-path.
