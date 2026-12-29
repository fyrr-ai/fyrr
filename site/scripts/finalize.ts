import { cp, mkdir, readdir, readFile, rm, writeFile } from 'node:fs/promises';
import { head, renderHeader, renderEnd, footer, siteScripts, logo } from '../lib/site';
import { navigation, origin } from '../lib/navigation';

await rm('dist', { recursive: true, force: true });
await cp('out', 'dist', { recursive: true });
const read = (name: string) => readFile(`src/${name}`, 'utf8');
// Every static page gets the same head, style, header, footer and shared scripts, and its font inside the page: neither text nor chart waits for a request.
const style = await read('base.css');
const geist = await readFile('.content/geist-sans.css', 'utf8');
const familjen = `@font-face { font-family: Familjen; src: url(data:font/woff2;base64,${await readFile('src/fonts/familjen.woff2', 'base64')}) format('woff2'); font-weight: 400 700; font-display: block; }\n`;
const screens = familjen + await read('screens.css');   // large type on flat colours
async function page(template: string, root: string, current: Parameters<typeof renderHeader>[1], ending: 'end' | 'footer', scripts: string[], font = geist) {
  let html = await read(template);
  const parts: [string, string][] = [['<!--HEAD-->', head], ['/*BASE*/', style + font], ['<!--HEADER-->', renderHeader(root, current)],
    [ending === 'end' ? '<!--END-->' : '<!--FOOTER-->', ending === 'end' ? renderEnd(root) : footer],
    ['<!--SCRIPTS-->', [...siteScripts, ...await Promise.all(scripts.map(read))].map(code => `<script>\n${code}</script>\n`).join('')]];
  for (const [marker, value] of parts) {
    if (html.split(marker).length !== 2) throw new Error(`${template} needs exactly one ${marker}`);
    html = html.replace(marker, () => value);
  }
  return html;
}
const runs = await readFile('data/homepage-runs.json', 'utf8');
await writeFile('dist/index.html', (await page('page.html', '', undefined, 'end', ['chart.js', 'live.js', 'page.js', 'table.js', 'coast.js'], screens))
  .replace('/*RUNS*/', () => JSON.stringify(JSON.parse(runs))));
await writeFile('dist/homepage-runs.json', runs);
await writeFile('dist/404.html', await page('404.html', '/', undefined, 'footer', []));
await writeFile('dist/use-cases.html', await page('use-cases.html', '/', 'use-cases', 'end', ['chart.js', 'coast.js'], screens));
// The blog: its list of posts, and every post of src/blog under its file name.
const posts = (await readdir('src/blog')).map(file => `blog/${file}`);
await mkdir('dist/blog', { recursive: true });
await writeFile('dist/blog.html', await page('blog.html', '/', 'blog', 'end', [], screens));
const article = screens + await read('post.css');
for (const file of posts) await writeFile(`dist/${file}`, await page(file, '/', 'blog', 'end', [], article));
// The README banner is not part of the site: scripts/render-pictures.mjs photographs .banner/index.html.
await mkdir('.banner', { recursive: true });
await writeFile('.banner/index.html', (await read('banner.html')).replace('<!--HEAD-->', () => head).replace('/*BASE*/', () => style + geist)
  .replace('<!--LOGO-->', () => logo).replace('<!--SCRIPTS-->', () => (['chart.js', 'live.js'].map(name => `<script src="${name}"></script>`).join('\n'))));
await cp('src/chart.js', '.banner/chart.js');
await cp('src/live.js', '.banner/live.js');
await cp('src/og.png', 'dist/og.png');
await cp('src/art', 'dist/art', { recursive: true });
await cp('src/fonts/OFL-Familjen.txt', 'dist/OFL-Familjen.txt');
await cp('src/_headers', 'dist/_headers');
// What crawlers and agents read first: robots.txt, the sitemap and llms.txt, from the same navigation as the docs.
const docsPages = navigation.flatMap(([group, items]) => items.map(([file, title, description]) =>
  ({ group, title, description, url: `${origin}/docs/${file.replace(/\/?README\.md$/, '').replace(/\.md$/, '')}` })));
const pages = [`${origin}/`, `${origin}/use-cases`, ...['blog.html', ...posts].map(file => `${origin}/${file.slice(0, -5)}`), ...docsPages.map(doc => doc.url)];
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
  `- [Use cases](${origin}/use-cases): company-wide search, context for coding agents, software factories, chat over documents, search in your own app and in-house setups, with example questions by team`,
  `- [Blog](${origin}/blog): how fyrr works and what we measured`,
  '- [Source code](https://github.com/fyrr-ai/fyrr): the repository, changelog and issues',
  ...navigation.flatMap(([group]) => ['', `## ${group}`, '', ...docsPages.filter(doc => doc.group === group).map(doc => `- [${doc.title}](${doc.url}): ${doc.description}`)]),
  '',
].join('\n'));
await cp('node_modules/geist/LICENSE.txt', 'dist/OFL-Geist.txt');
const redirects = [
  ['/docs', '/docs/quickstart'],
  ['/docs/', '/docs/quickstart'],
  ['/docs/connectors/index.html', '/docs/connectors'],
  // The comparison page is gone, links to it are not.
  ['/compare', '/#numbers'],
  ['/compare/*', '/#numbers'],
];
await writeFile('dist/_redirects', redirects.map(([from, to]) => `${from} ${to} 301`).join('\n') + '\n');
// Plain static preview servers do not interpret Cloudflare's _redirects.
for (const [from, to] of [redirects[1], redirects[2]]) {
  const file = from.endsWith('/') ? `${from}index.html` : from;
  await mkdir(`dist${file.slice(0, file.lastIndexOf('/'))}`, { recursive: true });
  await writeFile(`dist${file}`, `<!doctype html><html lang="en"><head><meta charset="utf-8"><meta http-equiv="refresh" content="0;url=${to}"><title>fyrr docs</title></head><body><a href="${to}">Continue to documentation</a></body></html>`);
}
console.log('Static site written to dist/');
