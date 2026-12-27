/* coast.js — where a coloured screen meets a black one: a coast in the grain of the map, 2 CSS px a dot.
   Blue is sea: its lines roll to the shore and a ship sails past the text. Red and yellow are land, drawn once. */
(function () {
  'use strict';
  const { makeNoise, BAYER } = chartGrain;
  const BLUE = 0xffc8341c, RED = 0xff1c26cd, SAND = 0xff5deaff;   // ABGR, as ImageData stores them
  const DEEP = 52;   // the depth lines end this many dots from the shore
  const clamp = (v, lo, hi) => Math.max(lo, Math.min(hi, v));
  const dither = (x, y) => (BAYER[(y & 7) * 8 + (x & 7)] + .5) / 64;

  /* canvas: where to draw; up: the colour lies below the coast, not above it; room(): CSS px free for it;
     ink: the colour of land, none for sea; low: how far inland the ground turns solid; ship: the text one sails around */
  function coast(canvas, { up, room, seed, ink, low = 1, ship }) {
    const ctx = canvas.getContext('2d'), noise = makeNoise(seed), fbm = noise.fbm, grain = (x, y) => fbm(x, y, 1);
    let w = 0, h = 0, rows = 0, image, pixels, dist, high, edge, depth;
    let last = 0, raf = 0, boat = null, text = null;

    /* Row k counts from the coloured screen. dist: dots to the shore, negative inside the colour. */
    function shape() {
      const middle = ink ? rows * .56 : Math.min(56, rows * .4), reach = Math.min(44, rows * .3);
      const inside = new Uint8Array(w * rows);
      high = new Float32Array(w * rows);
      dist = new Float32Array(w * rows).fill(1e9);
      for (let k = 0, i = 0; k < rows; k++) for (let x = 0; x < w; x++, i++) {
        high[i] = (middle - k) / reach + 3.4 * (fbm(x / 120, k / 90, 5) - .5) + 1.1 * (fbm(x / 26 + 50, k / 22 + 9, 4) - .5);
        inside[i] = k < Math.min(5, rows / 8) || high[i] > 0 ? 1 : 0;
      }
      const near = (i, j, step) => { if (dist[j] + step < dist[i]) dist[i] = dist[j] + step; };
      for (let k = 0, i = 0; k < rows; k++) for (let x = 0; x < w; x++, i++) {
        const other = j => inside[j] !== inside[i];
        if (x && other(i - 1) || k && other(i - w) || x + 1 < w && other(i + 1) || k + 1 < rows && other(i + w)) dist[i] = .5;
        if (x) near(i, i - 1, 1);
        if (k) { near(i, i - w, 1); if (x) near(i, i - w - 1, 1.4); if (x + 1 < w) near(i, i - w + 1, 1.4); }
      }
      for (let i = w * rows - 1; i >= 0; i--) {
        const x = i % w, below = i + w < w * rows;
        if (x + 1 < w) near(i, i + 1, 1);
        if (below) { near(i, i + w, 1); if (x + 1 < w) near(i, i + w + 1, 1.4); if (x) near(i, i + w - 1, 1.4); }
      }
      for (let i = 0; i < dist.length; i++) if (inside[i]) dist[i] = -dist[i];
    }

    /* Land like on the map: a broken shore line, thin dots, height lines, then the full colour. */
    function ground() {
      const step = (i, by) => Math.floor(high[i] / .3) !== Math.floor(high[i + by] / .3);
      for (let k = 0, i = 0; k < rows; k++) for (let x = 0; x < w; x++, i++) {
        const y = up ? rows - 1 - k : k, inland = -dist[i], patch = fbm(x / 19, k / 14 + 7, 3) - .5;
        const solid = Math.max((inland - 14 * low + patch * 22 * low) / (26 * low), (4 * low + 46 * low * fbm(x / 34, 5, 4) ** 1.8 - k) / (9 * low));
        const thick = inland > 0 ? .2 + .2 * Math.min(1, inland / 16) + .8 * clamp(solid, 0, 1) + patch * .5 : (.22 + patch * .4) * Math.exp(inland / 5);
        const line = inland > 0 && x + 1 < w && k + 1 < rows && (inland < 1 && patch > -.12 || inland > 2 && (step(i, 1) || step(i, w)));
        if (line || thick > dither(x, y) * .6 + grain(x + 911, k) * .4 || grain(x, k + 77) > k / (12 * low)) pixels[y * w + x] = ink;
      }
      ctx.putImageData(image, 0, 0);
    }

    /* Sea. edge: a dot is blue while its value is below the swell of the moment; depth: phase of its depth line, -1 where that is broken. */
    function water() {
      edge = new Float32Array(w * rows);
      depth = new Float32Array(w * rows);
      for (let k = 0, i = 0; k < rows; k++) for (let x = 0; x < w; x++, i++) {
        const y = up ? rows - 1 - k : k, soft = 11 + 44 * fbm(x / 75, k / 60 + 4, 3) ** 1.7, patch = 2.2 * (fbm(x / 17, k / 13 + 7, 3) - .5);
        const tail = Math.max(0, 30 - rows + k) / 9, g = clamp(dither(x, y) * .42 + grain(x + 911, k) * .58, .004, .996);
        const cut = g > .5 ? Math.log((1 - g) * 2) / 1.5 : -Math.log(g * 2) / 1.5;
        edge[i] = grain(x, k + 77) > k / 14 ? -99 : dist[i] - (cut + patch - tail) * soft;
        const drawn = dist[i] > 7 && dist[i] < DEEP && tail < 2 && fbm(x / 24, k / 15 + 2, 3) > .47 + dist[i] / 420 && (x + y) % 8 < 5;
        depth[i] = drawn ? dist[i] + 16 * fbm(x / 70, k / 50, 2) : -1;
      }
    }
    function draw(now, dt) {
      const t = now / 1000, roll = t * 3.2;
      ctx.clearRect(0, 0, w, h);
      pixels.fill(0);
      for (let k = 0, i = 0; k < rows; k++) for (let x = 0; x < w; x++, i++) {
        const swell = Math.abs(edge[i]) < 5.6 ? 3.2 * Math.sin(t * .8 + x * .035 + k * .06) + 2.4 * Math.sin(t * .5 - x * .021 + k * .03 + 2) : 0;
        if (edge[i] < swell || depth[i] > 0 && (depth[i] + roll) % 14 < 1) pixels[(up ? rows - 1 - k : k) * w + x] = BLUE;
      }
      ctx.putImageData(image, 0, up ? h - rows : 0);
      if (boat) sail(t, dt);
    }

    /* How far a ship at x, y is from anything it may not touch: the edges of the screen, the coast, the text. */
    function free(x, y) {
      const k = h - 1 - Math.round(y), shore = k < rows ? dist[k * w + clamp(Math.round(x), 0, w - 1)] : DEEP;
      const aside = Math.max(text.left - x, x - text.right, text.top - y, y - 10 - text.bottom);
      return Math.min(x - 10, w - 10 - x, y - 38, shore - 6, aside - 10);
    }
    /* It starts at the left edge, in the free lane, rather below the text than above it. */
    function launch() {
      const a = ship.getBoundingClientRect(), b = canvas.getBoundingClientRect();
      text = { left: (a.left - b.left) / 2, right: (a.right - b.left) / 2, top: (a.top - b.top) / 2, bottom: (a.bottom - b.top) / 2 };
      let best = -Infinity, lane = h / 2;
      for (let y = 40; y < h; y += 3) {
        let room = 34;
        for (let x = 46; x < 88; x += 6) room = Math.min(room, free(x, y));
        room += y / h * 8;
        if (room > best) { best = room; lane = y; }
      }
      boat = { x: 18, y: lane, heading: 0, wake: [], at: 0, turn: 9 };
    }
    /* Like the ships of the map: straight on until something is ahead, then the nearest free course; now and then it changes its mind. */
    function sail(t, dt) {
      const b = boat, ahead = a => free(b.x + Math.cos(a) * 14, b.y + Math.sin(a) * 14), point = Math.PI / 8;
      b.turn -= dt;
      if (b.turn < 0) { b.turn = 4 + Math.random() * 7; b.heading += Math.random() < .5 ? -point : point; }
      if (dt && ahead(b.heading) < 0) {
        let a = b.heading;
        for (let i = 1; i < 16 && ahead(a) < 0; i++) a = b.heading + (i % 2 ? 1 : -1) * Math.ceil(i / 2) * point;
        b.heading = a;
      }
      b.x += Math.cos(b.heading) * 11 * dt;
      b.y += Math.sin(b.heading) * 11 * dt;
      if (dt && t - b.at > .5) { b.wake.push([b.x, b.y + 4, t]); b.at = t; if (b.wake.length > 18) b.wake.shift(); }
      ctx.fillStyle = '#1c34c8';
      for (const [x, y, at] of b.wake) if (t - at < 9) ctx.fillRect(Math.round(x), Math.round(y), 1, 1);
      ctx.fillStyle = '#ffea5d';
      drawShip(ctx, Math.round(b.x - 7), Math.round(b.y - 7), Math.cos(b.heading) < 0);
    }

    function resize() {
      const width = Math.ceil(innerWidth / 2), space = Math.floor(clamp(room() / 2, 24 * low, 150)), height = ship ? Math.ceil(canvas.parentElement.offsetHeight / 2) : space;
      if (width === w && height === h && space === rows) return;
      w = canvas.width = width; h = canvas.height = height; rows = space;
      canvas.style.width = w * 2 + 'px';
      canvas.style.height = h * 2 + 'px';
      image = ctx.createImageData(w, rows);
      pixels = new Uint32Array(image.data.buffer);
      shape();
      if (ink) return ground();
      water();
      if (ship) launch();
      draw(last, 0);
    }
    function frame(now) {
      raf = requestAnimationFrame(frame);
      if (now - last < 66) return;
      const dt = Math.min(.1, (now - last) / 1000);
      last = now;
      draw(now, dt);
    }
    resize();
    addEventListener('resize', resize);
    document.fonts.ready.then(resize);   // the text decides how much room there is
    if (ink) return;
    /* The sea moves only on screen; every time half of it comes back, the ship starts again. */
    let away = true;
    new IntersectionObserver(entries => {
      const entry = entries[entries.length - 1];
      cancelAnimationFrame(raf);
      if (!entry.isIntersecting) { away = true; return; }
      raf = requestAnimationFrame(frame);
      if (ship && away && entry.intersectionRatio > .5) { away = false; launch(); }
    }, { threshold: [0, .01, .5, .6] }).observe(canvas);
  }

  /* A canvas in a screen: .bottom lies at its lower edge, the other at the upper one; it fills half of the black there, the rest stays empty.
     data-ink is the colour of land, without it the coast is sea; data-ship: a ship sails past the text, so the sea may come closer. */
  const top = el => el.getBoundingClientRect().top, bottom = el => el.getBoundingClientRect().bottom;
  const coasts = [...document.querySelectorAll('.screen > canvas')].map(canvas => {
    const screen = canvas.parentElement, { seed, ink } = canvas.dataset, up = canvas.matches('.bottom'), ship = 'ship' in canvas.dataset && screen.querySelector('p');
    const above = () => (top(screen.querySelector('h2, p')) - top(screen)) / 2, below = () => bottom(screen) - bottom(screen.lastElementChild);
    return [canvas, { up, seed: Number(seed), ink: ink && RED, ship, room: () => !up ? above() : ship ? below() - 24 : below() / 2 }];
  });
  document.querySelectorAll('.sand canvas').forEach((canvas, i) => coasts.push([canvas, { up: i % 2 === 0, seed: 5 + i * 13, ink: SAND, low: .25, room: () => canvas.parentElement.clientHeight / 2 }]));
  Promise.resolve(window.mapDrawn).then(async () => {   // after the map of the homepage, and one at a time, so scrolling stays smooth
    for (const [canvas, options] of coasts) { coast(canvas, options); await new Promise(next => setTimeout(next, 0)); }
  });
})();
