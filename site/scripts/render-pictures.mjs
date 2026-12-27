// Renders the pictures of the README and the link preview from what `bun run build` made. The sea chart
// (src/banner.html, built into .banner/) gives docs/assets/banner.png and src/og.png, published as /og.png.
// The homepage in dist/ gives one picture for each part the README explains.
import { chromium } from 'playwright';
import { pathToFileURL } from 'node:url';

const browser = await chromium.launch({ executablePath: process.env.CHROME_PATH, args: ['--no-sandbox'] });
try {
  await Promise.all([['', 1280, 520, '../docs/assets/banner.png'], ['?og', 1200, 630, 'src/og.png']].map(async ([query, width, height, path]) => {
    const page = await browser.newPage({ viewport: { width, height }, deviceScaleFactor: 2 });
    await page.goto(pathToFileURL('.banner/index.html').href + query);
    await page.waitForSelector('html[data-ready="true"]');
    await page.waitForTimeout(7000);   // the ships sail clear of the names
    await page.screenshot({ path });
  }));

  const page = await browser.newPage({ viewport: { width: 1000, height: 900 }, deviceScaleFactor: 2 });
  await page.route('http://dist/**', route => route.fulfill({ path: 'dist' + new URL(route.request().url()).pathname }));
  await page.goto('http://dist/index.html', { waitUntil: 'networkidle' });
  await page.addStyleTag({ content: 'header.header, .screen > canvas, h2, .tiles + p { visibility: hidden !important }' });
  for (const [name, first, last] of [['access', '.ask', '.access > .no'], ['system', '.arch', '.arch'], ['teams', '.setups', '.setups'], ['connectors', '.tiles', '.tiles']]) {
    const clip = await page.evaluate(([first, last]) => {
      const top = document.querySelector(first).getBoundingClientRect().top + scrollY - 40;
      return { x: 0, y: top, width: innerWidth, height: document.querySelector(last).getBoundingClientRect().bottom + scrollY + 40 - top };
    }, [first, last]);
    await page.screenshot({ path: `../docs/assets/${name}.png`, clip, fullPage: true });
  }
} finally { await browser.close(); }
