import { chromium } from 'playwright';
import assert from 'node:assert/strict';
import { navigation } from '../lib/navigation.ts';

const base = process.env.SITE_URL ?? 'http://127.0.0.1:8486';
const browser = await chromium.launch({ executablePath: process.env.CHROME_PATH, args: ['--no-sandbox'] });
try {
  for (const width of [1440, 390]) {
    const context = await browser.newContext({ viewport: { width, height: 900 }, permissions: ['clipboard-read', 'clipboard-write'] });
    const page = await context.newPage();
    page.setDefaultTimeout(15_000);
    page.setDefaultNavigationTimeout(Number(process.env.SITE_BROWSER_TIMEOUT_MS ?? 30_000));
    const errors = [];
    page.on('pageerror', error => errors.push(error.message));
    page.on('console', message => { if (message.type() === 'error') errors.push(message.text()); });
    for (const [, entries] of navigation) for (const [file] of entries) {
      const url = file.replace(/README\.md$/, 'index.md').replace(/\.md$/, '').replace(/\/index$/, '');
      const response = await page.goto(`${base}/docs/${url}`);
      assert.equal(response.status(), 200, url);
      await page.locator('h1').waitFor();
      await page.waitForTimeout(100);
      assert(await page.evaluate(() => document.documentElement.scrollWidth <= innerWidth), `Overflow: ${url} at ${width}`);
    }
    await page.goto(`${base}/docs/operations/`);
    await page.waitForURL('**/docs/operations');
    await page.goto(`${base}/docs/connectors/index.html`);
    await page.waitForURL('**/docs/connectors');
    await page.goto(`${base}/docs/quickstart.html`);
    await page.waitForURL('**/docs/quickstart');
    await page.locator('.band__title').evaluateAll(elements => Promise.all(elements.flatMap(element => element.getAnimations().map(animation => animation.finished))));
    await page.screenshot({ path: `${process.env.REPORT_DIR ?? '../target'}/fumadocs-quickstart-${width}.png` });
    if (width >= 992) {
      const firstHeading = page.locator('.toc a').first();
      const headingUrl = new URL(await firstHeading.getAttribute('href'), page.url());
      const headingId = decodeURIComponent(headingUrl.hash.slice(1));
      assert(headingId, 'The table of contents links to a heading');
      await firstHeading.click();
      await page.waitForURL(headingUrl.href);
      await page.waitForFunction(id => {
        const top = document.getElementById(id).getBoundingClientRect().top;
        return top >= 48 && top < 160;
      }, headingId);
    }
    if (width < 992) {
      const toggle = page.locator('button[aria-controls="docs-nav"]');
      assert.equal(await toggle.getAttribute('aria-expanded'), 'false');
      await toggle.click();
      assert.equal(await toggle.getAttribute('aria-expanded'), 'true');
    }
    await page.getByRole('button', { name: /^Search docs/ }).click();
    // An unauthored character must use the original full variable font.
    const fullFont = page.waitForResponse(response => response.url().endsWith('/geist-sans-full.woff2'));
    await page.getByRole('combobox').fill('naïve'); // 'é' is authored (docs/tuning.md) since #278
    assert.equal((await fullFont).status(), 200);
    await page.evaluate(async () => { await document.fonts.ready; });
    await page.getByRole('combobox').fill('permissions');
    const result = page.getByRole('dialog').getByRole('option').filter({ hasText: /GitHub/ }).first();
    await result.waitFor();
    await result.click();
    await page.waitForURL('**/docs/connectors/github*');
    await page.goto(`${base}/docs/configuration`);
    const block = page.locator('figure.shiki').first();
    const expectedCode = await block.locator('pre code').textContent();
    await page.evaluate(() => navigator.clipboard.writeText(''));
    await block.getByRole('button', { name: /copy/i }).click();
    const copiedCode = await page.evaluate(() => navigator.clipboard.readText());
    assert.equal(copiedCode.trimEnd(), expectedCode.trimEnd(), 'Copy keeps the exact code text');
    await page.screenshot({ path: `${process.env.REPORT_DIR ?? '../target'}/fumadocs-${width}.png` });
    // Each ship picture runs only on screen: it must still draw once scrolled into view.
    // Pending ship frames are counted by wrapping requestAnimationFrame; a ship loop's
    // frame function is the one that draws sprites or slips.
    await page.addInitScript(() => {
      const pending = window.__shipFrames = new Set(), request = requestAnimationFrame.bind(window), cancel = cancelAnimationFrame.bind(window);
      window.requestAnimationFrame = callback => {
        const id = request(now => { pending.delete(id); callback(now); });
        if (/drawSprite|slips\.forEach/.test(String(callback))) pending.add(id);
        return id;
      };
      window.cancelAnimationFrame = id => { pending.delete(id); cancel(id); };
    });
    // whileVisible starts a picture 100 px before it scrolls in, so it is already moving.
    const loops = () => page.evaluate(() => ({ pending: window.__shipFrames.size, near: [...document.querySelectorAll('.step__sea')].filter(canvas => {
      const box = canvas.getBoundingClientRect();
      return !document.hidden && box.bottom > -100 && box.top < innerHeight + 100;
    }).length }));
    const settled = async where => {
      await page.waitForTimeout(300);
      const { pending, near } = await loops();
      assert.equal(pending, near, `${where} at ${width}: ${pending} ship loops for ${near} pictures in view`);
    };
    await page.goto(`${base}/use-cases`);
    const ships = await page.locator('.step__sea').count();
    assert(ships > 0, 'The use-cases page has ship pictures');
    for (let index = 0; index < ships; index++) {
      await page.locator('.step__sea').nth(index).scrollIntoViewIfNeeded();
      await page.waitForFunction(index => {
        const canvas = document.querySelectorAll('.step__sea')[index];
        const pixels = canvas.width && canvas.getContext('2d').getImageData(0, 0, canvas.width, canvas.height).data;
        return pixels && pixels.some((value, offset) => offset % 4 === 3 && value > 0);
      }, index);
    }
    // The first picture is now far above the viewport: its loop is suspended, so it does not change.
    const firstPicture = () => page.evaluate(() => { const canvas = document.querySelector('.step__sea'); return canvas.toDataURL(); });
    const before = await firstPicture();
    await page.waitForTimeout(500);
    assert.equal(await firstPicture(), before, `An offscreen ship picture kept drawing at ${width}`);
    await settled('Scrolled to the last picture');
    // Back in view, the first picture runs again, as one loop.
    await page.evaluate(() => document.querySelector('.step__sea').scrollIntoView({ block: 'center' }));
    await page.waitForFunction(before => document.querySelector('.step__sea').toDataURL() !== before, before, { timeout: 500 })
      .catch(() => assert.fail(`The first ship picture did not move again at ${width}`));
    await settled('Back at the first picture');
    // A hidden tab runs no ship loop; shown again, each picture in view runs one.
    const visibility = hidden => page.evaluate(hidden => {
      Object.defineProperty(document, 'hidden', { configurable: true, get: () => hidden });
      document.dispatchEvent(new Event('visibilitychange'));
    }, hidden);
    await visibility(true);
    await settled('Hidden tab');
    assert.equal((await loops()).pending, 0, `Ship loops run in a hidden tab at ${width}`);
    await visibility(false);
    await settled('Shown tab');
    assert(await page.evaluate(() => document.documentElement.scrollWidth <= innerWidth), `Overflow: use-cases at ${width}`);
    assert.deepEqual(errors, [], `Browser errors at ${width}`);
    await context.close();
    console.log(`${width}px: ${navigation.reduce((count, [, entries]) => count + entries.length, 0)} docs pages, legacy URL, Unicode font loading, search, result navigation, ${width >= 992 ? 'desktop table of contents, ' : ''}exact code copying, ${ships} ship pictures passed`);
  }
} finally { await browser.close(); }
