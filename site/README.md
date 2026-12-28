# fyrr website

The homepage is plain HTML/CSS/JavaScript. Documentation uses Fumadocs,
Next.js and TypeScript, exported as static files. Neither needs a backend.
The single source for documentation remains the repository's `docs/*.md`.

## Build and preview

Use Bun 1.4.4 (recorded in `package.json`) and a Node.js version supported by the site dependencies:

```sh
cd site
bun install --frozen-lockfile
bun run build
bun run typecheck
bun run preview
```

The deployable directory is `site/dist`. Preview uses the actual Cloudflare
Workers Static Assets runtime at `http://localhost:8486`, including its HTML
routing, compression, headers, redirects and 404 handling.

The build copies `../docs/`, exports Fumadocs and search, adds the homepage,
the use-cases page, the blog and the 404 page, and checks links,
anchors, assets and navigation coverage. Links outside `docs/` point to GitHub.
It also writes `robots.txt`, `sitemap.xml` and `llms.txt` from the docs
navigation, so a new docs page is listed in all three.

## Cloudflare Workers deployment

Use **Workers Static Assets** on the free plan. Connect the GitHub repository
in Cloudflare, leave the root directory at the repository root, and set:

| Setting | Value |
| --- | --- |
| Project name | `fyrr` |
| Build command | `bun install --cwd site --frozen-lockfile && bun run --cwd site build` |
| Deploy command | `bun run --cwd site deploy` |
| Preview command | `bun run --cwd site deploy:preview` |
| Production branch | `main` |
| Build variable | `BUN_VERSION=1.4.4` |

`wrangler.jsonc` serves `dist/` as static assets. Cloudflare handles deploys;
`.github/workflows/site.yml` checks builds, types and dependency advisories.
For a manual deploy from `site/`, run `bun run build && bun run deploy`.

## Verification

With the preview server running:

```sh
bun run verify:browser
bun run audit
```

The audit command temporarily excludes only `GHSA-fc5q-39xc-vjpf` in
`picomatch` (ReDoS through repeated single-branch extglob patterns). No
published version fixes it. Fumadocs and tinyglobby use it with
repository-controlled build-time glob patterns, rather than patterns from
site visitors. Remove the exception once a patched compatible version is
available, and reassess it if glob patterns can come from untrusted input.

It also excludes `GHSA-4x64-245j-54h4`, `GHSA-2xp8-p559-r942` and
`GHSA-9j36-46c5-8qff` in `css-what` (selector injection and stack exhaustion
on crafted selectors). The fix is `css-what` 8.1.0, but `cheerio-select` 2.1.0,
the newest release, requires `css-what` ^6. Only `scripts/check-links.ts` uses
cheerio, with fixed selectors written in the repository, at build time. Remove
these exceptions once cheerio depends on a fixed `css-what`, and reassess them
if selectors can come from untrusted input.

For the same reason it excludes `GHSA-42h4-gpjh-8xhf`, `GHSA-qx47-vpjg-465w`,
`GHSA-f3vc-4w2g-4762`, `GHSA-5pwf-qwq7-cwxj`, `GHSA-pvqx-4ghw-x6gp` and
`GHSA-67qx-9g9r-35qr` in `domutils` (excessive CPU use and stack exhaustion on
deeply nested or very wide documents). The fix is `domutils` 4.1.0, but cheerio
1.2.0 and `cheerio-select` 2.1.0, the newest releases, require `domutils` ^3 and
fail with version 4. The link checker reads only pages that the same build
exported. Remove these exceptions once `bun.lock` holds no `domutils` older than
4.1.0, and reassess them if the link checker reads documents from elsewhere.

Every other advisory remains fatal.

The browser check visits every docs page, the use-cases page and the blog on
desktop and phone, checks for horizontal overflow and browser errors, and exercises
search, result navigation, redirected URLs, the desktop table of contents and
exact code copying. Install Chromium once with
`bunx playwright install chromium`; `CHROME_PATH` can select another binary.

## Source layout

| Path | Content |
| --- | --- |
| `src/base.css` | Styles of every page: tokens, font, header, headings, buttons, call to action and footer. Pages add only their own layout |
| `src/screens.css` | Styles the homepage, the use-cases page and the blog share: large type on flat colours |
| `src/head.html`, `src/header.html`, `src/cta.html`, `src/footer.html` | Shared charset/viewport/favicon, header, call to action and footer markup |
| `src/site.js` | Shared reveal, footer sea and lighthouse |
| `lib/site.ts` | Assembles the shared pieces for the static pages (`scripts/finalize.ts`) and the docs layout |
| `src/page.html` | Homepage |
| `src/use-cases.html` | Use-cases page |
| `src/blog.html` | Blog: the list of posts, newest first |
| `src/blog/*.html` | Posts. A file becomes `/blog/<its name>`; add it to the list in `src/blog.html` and register its figures in `../docs/figures.toml` |
| `data/homepage-runs.json` | The measured runs behind the homepage's table, published as `/homepage-runs.json` |
| `src/*.js` | Procedural map, coasts, fog and homepage interactions |
| `src/404.html` | Custom 404 page |
| `app/docs/`, `components/mdx.tsx` | Fumadocs navigation and page components |
| `app/api/search/route.ts` | Build-time static search index export |
| `app/global.css` | Docs theme matching the black and yellow site palette |
| `lib/navigation.ts` | Documentation ordering and introductory lines |
| `scripts/prepare.ts` | Markdown collection preparation and repository links |
| `scripts/finalize.ts` | Static homepage and hosting files |
| `scripts/check-links.ts` | Exported link, anchor and asset validation |

Keep the homepage's procedural map, copy and responsive layout. The site uses
one dark palette, with no light-theme variant.
Documentation code blocks use build-time Shiki highlighting and copy the
original text. Never commit `.content/`, `.source/`, `.next/` or `dist/`.
