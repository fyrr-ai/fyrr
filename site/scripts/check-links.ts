import { readFile, readdir } from 'node:fs/promises';
import path from 'node:path';
import { load } from 'cheerio';
import { origin } from '../lib/navigation';

async function walk(dir: string): Promise<string[]> {
  return (await Promise.all((await readdir(dir, { withFileTypes: true })).map(entry => entry.isDirectory()
    ? walk(path.join(dir, entry.name)) : [path.join(dir, entry.name)]))).flat();
}
// Every exported file by its public path. Only these files can satisfy a local link.
const exported = new Set((await walk('dist')).map(file => path.relative('dist', file).split(path.sep).join('/')));
const pages = new Map<string, ReturnType<typeof load>>();
for (const file of exported) if (file.endsWith('.html')) pages.set(file, load(await readFile(path.join('dist', file), 'utf8')));
// The static asset host serves dir/index.html at /dir/ and name.html at /name, on the
// production origin: a link that resolves to that origin, however written, is local.
const pageUrl = (file: string) => new URL(`/${file.replace(/(^|\/)index\.html$/, '$1').replace(/\.html$/, '')}`, origin);
const targets = new Map<string, string | undefined>();
function resolve(pathname: string) {
  if (!targets.has(pathname)) {
    const file = decodeURIComponent(pathname).slice(1);
    // With auto-trailing-slash, /name/ also redirects to a sibling name.html, unless
    // an extensionless file `name` exists: then the host answers 404.
    const sibling = file.slice(0, -1);
    const candidates = file === '' ? ['index.html'] : file.endsWith('/')
      ? [`${file}index.html`, ...(exported.has(sibling) ? [] : [`${sibling}.html`])] : [file, `${file}.html`, `${file}/index.html`];
    targets.set(pathname, candidates.find(candidate => exported.has(candidate)));
  }
  return targets.get(pathname);
}
const anchors = new Map<string, Set<string>>();
function ids(file: string) {
  if (!anchors.has(file)) {
    const $ = pages.get(file)!;
    anchors.set(file, new Set($('[id]').toArray().map(node => $(node).attr('id')!)));
  }
  return anchors.get(file)!;
}
let checked = 0, fragments = 0;
const errors: string[] = [];
for (const [file, $] of pages) {
  const base = pageUrl(file);
  for (const el of $('a[href], img[src], script[src], link[rel="stylesheet"][href]').toArray()) {
    const url = $(el).attr('href') ?? $(el).attr('src')!;
    if (!url) continue;
    try {
      const resolved = new URL(url, base);
      // Another origin, or another scheme (mailto:, data:), is external. The URL parser
      // also turns some relative-looking strings into another host.
      if (resolved.origin !== base.origin) continue;
      checked++;
      const target = resolve(resolved.pathname);
      if (!target) errors.push(`${file}: missing file ${url}`);
      else if (resolved.hash.length > 1 && pages.has(target)) {
        fragments++;
        if (!ids(target).has(decodeURIComponent(resolved.hash.slice(1)))) errors.push(`${file}: missing anchor ${url}`);
      }
    } catch { errors.push(`${file}: malformed URL ${url}`); }
  }
}
if (errors.length) throw new Error(errors.join('\n'));
console.log(`Checked ${pages.size} HTML pages and ${checked} local links/assets against ${targets.size} distinct paths and ${fragments} fragments in ${anchors.size} target pages; 0 errors`);
