import { createHash } from 'node:crypto';
import { gzipSync, brotliCompressSync, constants } from 'node:zlib';
import { cp, mkdir, readFile, rm, writeFile } from 'node:fs/promises';
import { readResults, verifyEvidenceArchive, assertPublishable, escape, headlineVerdict, renderScoreboard, renderStories, renderSupportingDetails, renderFeatures, renderSections, renderProducts, renderMethodology, renderControls, renderDetailView, clientResults, renderProvenance } from '../lib/compare';
import { head, renderHeader, renderEnd, footer, siteScripts, logo } from '../lib/site';
import { navigation, origin } from '../lib/navigation';

const comparison = await readResults();
if (process.env.SITE_ALLOW_DRAFT_COMPARE !== '1') assertPublishable(comparison);
await verifyEvidenceArchive(comparison);

await rm('dist', { recursive: true, force: true });
await cp('out', 'dist', { recursive: true });
const read = (name: string) => readFile(`src/${name}`, 'utf8');
// Every static page gets the same head, style, fonts, header, footer and shared scripts.
const style = await read('base.css') + await readFile('.content/geist-sans.css', 'utf8');
async function page(template: string, root: string, current: Parameters<typeof renderHeader>[1], ending: 'end' | 'footer', scripts: string[]) {
  let html = await read(template);
  const parts: [string, string][] = [['<!--HEAD-->', head], ['/*BASE*/', style], ['<!--HEADER-->', renderHeader(root, current)],
    [ending === 'end' ? '<!--END-->' : '<!--FOOTER-->', ending === 'end' ? renderEnd(root) : footer],
    ['<!--SCRIPTS-->', [...siteScripts, ...await Promise.all(scripts.map(read))].map(code => `<script>\n${code}</script>\n`).join('')]];
  for (const [marker, value] of parts) {
    if (html.split(marker).length !== 2) throw new Error(`${template} needs exactly one ${marker}`);
    html = html.replace(marker, () => value);
  }
  return html;
}
const runs = await readFile('data/homepage-runs.json', 'utf8');
await writeFile('dist/index.html', (await page('page.html', '', undefined, 'end', ['chart.js', 'live.js', 'page.js', 'table.js', 'coast.js']))
  .replace('/*RUNS*/', () => JSON.stringify(JSON.parse(runs))));
await mkdir('dist/compare', { recursive: true });
if (comparison.benchmark.evidence_archive) {
  const archive = comparison.benchmark.evidence_archive as { url: string };
  await mkdir('dist/compare/evidence', { recursive: true });
  await cp(`data/evidence/${archive.url.split('/').at(-1)}`, `dist${archive.url}`);
}
const notebook = JSON.stringify({ version: 1,
  html: renderDetailView(comparison) + `<div id="results">${renderSections(comparison, 'detail-')}</div>`,
  provenance: renderProvenance(comparison), systems: clientResults(comparison).systems,
});
const notebookHash = createHash('sha256').update(notebook).digest('hex').slice(0, 12);
const notebookPath = `/compare/notebook-${notebookHash}.json`;
const notebookGzip = gzipSync(notebook, { level: 9 });
await writeFile(`dist${notebookPath}`, notebook);
const initialData = { ...clientResults(comparison, true), notebook: { url: notebookPath } };
const measuredReview = !comparison.synthetic_design_preview && comparison.systems.some(system => Object.values(system.metrics).some(metric => metric.status === 'measured'));
const compare = (await page('compare.html', '/', 'compare', 'end', ['chart.js', 'live.js', 'compare.js']))
  .replace('/*COMPARE*/', await read('compare.css'))
  .replace('<!--NOTICE-->', comparison.draft ? `<aside class="draft-notice" aria-label="Data status"><div class="wrap"><span>${measuredReview ? 'PRELIMINARY MEASURED RESULTS · Owner review pending' : 'PRELIMINARY / PLACEHOLDER DATA · EnterpriseRAG results pending'}</span><a href="#methodology">Read the method ↗</a></div></aside>` : '')
  .replace('<!--ROBOTS-->', comparison.draft ? '<meta name="robots" content="noindex,nofollow">' : '')
  .replace('<!--VERDICT-->', escape(headlineVerdict(comparison)))
  .replace('<!--COMPARISON-SCOPE-->', 'Compared where measured. <a href="#methodology">Scope &amp; caveats ↘</a>')
  .replace('<!--SYNTHETIC-->', comparison.synthetic_design_preview ? '<div class="synthetic-watermark">SYNTHETIC DESIGN PREVIEW<br><small>INVENTED VALUES · NO BENCHMARK CLAIMS</small></div>' : '')
  .replace('<!--SCOREBOARD-->', renderScoreboard(comparison))
  .replace('<!--STORIES-->', renderStories(comparison))
  .replace('<!--SUPPORTING-->', renderSupportingDetails(comparison))
  .replace('<!--FEATURES-->', renderFeatures(comparison))
  .replace('<!--NAV-->', '<a href="#overview">Overview</a>' + (comparison.website.stories ?? []).map(story => `<a href="#${escape(story.id)}">${escape(comparison.website.groups.find(group => group.id === story.group)?.label ?? story.group)}</a>`).join('') + '<a href="#products">Trade-offs</a><a href="#details">Details</a><a href="#methodology">Method</a>')
  .replace('<!--SECTIONS-->', '')
  .replace('<!--CONTROLS-->', renderControls(comparison))
  .replace('<!--DETAIL-->', '<div id="notebook-status" role="status"><p id="notebook-message" class="note">The detailed notebook loads when opened.</p><button type="button" class="btn" id="notebook-retry" hidden>Retry loading</button><noscript><p><a href="/compare/results.json">Download the full results JSON</a> to inspect all measurements.</p></noscript></div><div id="notebook-body"></div>')
  .replace('<!--DATA-->', `<script type="application/json" id="compare-data">${JSON.stringify(initialData).replaceAll('<', '\\u003c')}</script>`)
  .replace('<!--PRODUCTS-->', renderProducts(comparison))
  .replace('<!--METHODOLOGY-->', renderMethodology(comparison, true));
const bytes = Buffer.from(compare);
const htmlGzip = gzipSync(bytes, { level: 9 });
const htmlBrotli = brotliCompressSync(bytes, { params: { [constants.BROTLI_PARAM_QUALITY]: 5 } });
if (bytes.length > 500_000 || htmlGzip.length > 96_000) throw new Error('Comparison first response exceeds its 500 KB HTML / 96 KB gzip budget. Keep detailed data deferred.');
await writeFile('dist/compare/index.html', compare);
console.log(`Comparison HTML: ${bytes.length} bytes; gzip ${htmlGzip.length}; brotli ${htmlBrotli.length}. Inline chart data: ${Buffer.byteLength(JSON.stringify(initialData))} bytes. Notebook on demand: ${notebookGzip.length} gzip bytes; HTTP Brotli/gzip negotiated by the static asset runtime.`);

await writeFile('dist/homepage-runs.json', runs);
await writeFile('dist/compare/results.json', JSON.stringify(comparison, null, 2) + '\n');
await mkdir('dist/compare/runs', { recursive: true });
for (const system of comparison.systems) {
  const run = { ...comparison, systems: [system], details: comparison.details?.map(row => ({ ...row, results: row.results[system.id] ? { [system.id]: row.results[system.id] } : {} })) };
  run.details = run.details?.filter(row => (row.variant ?? 'default') === (system.variant ?? 'default'));
  await writeFile(`dist/compare/runs/${system.id}--${system.variant ?? 'default'}.json`, JSON.stringify(run, null, 2) + '\n');
}
await writeFile('dist/404.html', await page('404.html', '/', undefined, 'footer', []));
await writeFile('dist/use-cases.html', await page('use-cases.html', '/', 'use-cases', 'end', ['chart.js', 'live.js', 'fog.js', 'ships.js']));
// The README banner is not part of the site: scripts/render-pictures.mjs photographs .banner/index.html.
await mkdir('.banner', { recursive: true });
await writeFile('.banner/index.html', (await read('banner.html')).replace('<!--HEAD-->', () => head).replace('/*BASE*/', () => style)
  .replace('<!--LOGO-->', () => logo).replace('<!--SCRIPTS-->', () => (['chart.js', 'live.js'].map(name => `<script src="${name}"></script>`).join('\n'))));
await cp('src/chart.js', '.banner/chart.js');
await cp('src/live.js', '.banner/live.js');
await cp('src/og.png', 'dist/og.png');
await cp('src/art', 'dist/art', { recursive: true });
await cp('src/fonts', 'dist/fonts', { recursive: true });
await cp('src/_headers', 'dist/_headers');
// What crawlers and agents read first: robots.txt, the sitemap and llms.txt, from the same navigation as the docs.
const docsPages = navigation.flatMap(([group, items]) => items.map(([file, title, description]) =>
  ({ group, title, description, url: `${origin}/docs/${file.replace(/\/?README\.md$/, '').replace(/\.md$/, '')}` })));
const pages = [`${origin}/`, `${origin}/use-cases`, ...(comparison.draft ? [] : [`${origin}/compare`]), ...docsPages.map(doc => doc.url)];
await writeFile('dist/robots.txt', `User-agent: *\nAllow: /\n\nSitemap: ${origin}/sitemap.xml\n`);
await writeFile('dist/sitemap.xml', `<?xml version="1.0" encoding="UTF-8"?>\n<urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">\n${pages.map(url => `<url><loc>${url}</loc></url>`).join('\n')}\n</urlset>\n`);
await writeFile('dist/llms.txt', [
  '# fyrr',
  '',
  '> Blazing-fast, serverless context layer for software factories and AI agents. No database. Just a bucket. fyrr indexes a company\'s docs, chats, tickets and code into one S3 bucket and serves them over MCP (search, fetch, list_filters, aggregate), filtered by each caller\'s permissions before ranking. Open source, Apache-2.0.',
  '',
  'Used by one person\'s coding agent, a team sharing one index, a whole company behind its login, and software factories: fleets of unattended coding agents that each run their own reader on the same bucket.',
  '',
  '## Overview',
  '',
  `- [Use cases](${origin}/use-cases): from one laptop to the whole company, software factories and agent builders`,
  ...(comparison.draft ? [] : [`- [Compare](${origin}/compare): measured retrieval quality, latency, ingest and cost against self-hosted alternatives`]),
  '- [Source code](https://github.com/fyrr-ai/fyrr): the repository, changelog and issues',
  ...navigation.flatMap(([group]) => ['', `## ${group}`, '', ...docsPages.filter(doc => doc.group === group).map(doc => `- [${doc.title}](${doc.url}): ${doc.description}`)]),
  '',
].join('\n'));
await cp('node_modules/geist/LICENSE.txt', 'dist/OFL-Geist.txt');
const redirects = [
  ['/docs', '/docs/quickstart'],
  ['/docs/', '/docs/quickstart'],
  ['/docs/connectors/index.html', '/docs/connectors'],
];
await writeFile('dist/_redirects', redirects.map(([from, to]) => `${from} ${to} 301`).join('\n') + '\n');
// Plain static preview servers do not interpret Cloudflare's _redirects.
for (const [from, to] of [redirects[1], redirects[2]]) {
  const file = from.endsWith('/') ? `${from}index.html` : from;
  await mkdir(`dist${file.slice(0, file.lastIndexOf('/'))}`, { recursive: true });
  await writeFile(`dist${file}`, `<!doctype html><html lang="en"><head><meta charset="utf-8"><meta http-equiv="refresh" content="0;url=${to}"><title>fyrr docs</title></head><body><a href="${to}">Continue to documentation</a></body></html>`);
}
console.log('Static site written to dist/');
