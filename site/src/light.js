/* light.js — the lighthouse of the homepage: its light goes from island to island and finds a document on each.
   A sheet in /art holds the scene in the dark, the same scene in the light, then the tower and the document. */
(function (global) {
  'use strict';

  /* tower: width, height, left, top; isles: middle x, middle y, radius, top of the hill. All in dots, from the script that draws the sheets */
  const WIDE = { src: '/art/light.png', w: 700, h: 232, tower: [48, 112, 326, 28], isles: [[138, 88, 52, 56], [226, 176, 46, 152], [474, 178, 50, 151], [562, 84, 62, 40]] };
  const SMALL = { src: '/art/light-phone.png', w: 200, h: 232, tower: [48, 112, 76, 21], isles: [[38, 72, 27, 53], [44, 178, 28, 162], [154, 182, 30, 164], [160, 66, 30, 40]] };
  const DOCUMENT_W = 13, DOCUMENT_H = 16;
  const YELLOW = 0xff5deaff;                     // #ffea5d as the bytes of an image
  const STOP = 3, REST = 1.9;                    // seconds from one island to the next, and how much of it the light stands still
  const FPS_INTERVAL = 66;

  const BAYER = [
     0, 32,  8, 40,  2, 34, 10, 42,
    48, 16, 56, 24, 50, 18, 58, 26,
    12, 44,  4, 36, 14, 46,  6, 38,
    60, 28, 52, 20, 62, 30, 54, 22,
     3, 35, 11, 43,  1, 33,  9, 41,
    51, 19, 59, 27, 49, 17, 57, 25,
    15, 47,  7, 39, 13, 45,  5, 37,
    63, 31, 55, 23, 61, 29, 53, 21,
  ];

  function load(scene) {
    const sheet = scene.sheet = new Image(), { w, h, tower, isles } = scene;
    sheet.onload = () => {
      const canvas = document.createElement('canvas');
      canvas.width = w; canvas.height = 2 * h;
      const ctx = canvas.getContext('2d');
      ctx.drawImage(sheet, 0, 0);
      scene.dark = new Uint32Array(ctx.getImageData(0, 0, w, h).data.buffer);
      scene.lit = new Uint32Array(ctx.getImageData(0, h, w, h).data.buffer);
      scene.x = tower[2] + tower[0] / 2;
      scene.y = tower[3] + tower[1] - 6;
      /* the ground is seen from the side: twice as wide as it is deep */
      scene.stops = isles.map(([x, y, radius, top]) => ({ x, top, wide: radius * 1.45, angle: Math.atan2(y - scene.y, (x - scene.x) / 2), far: Math.hypot(y - scene.y, (x - scene.x) / 2) }));
    };
    sheet.src = scene.src;
  }

  function draw(ctx, scene, t) {
    const { w, h, tower, dark, lit, stops } = scene, image = ctx.createImageData(w, h), out = new Uint32Array(image.data.buffer);
    const at = t % STOP, n = Math.floor(t / STOP) % stops.length, from = stops[n], to = stops[(n + 1) % stops.length];
    let turn = from.angle - to.angle, k = Math.max(0, at - REST) / (STOP - REST);
    k = k * k * (3 - 2 * k);
    if (turn < 0) turn += 2 * Math.PI;           // always the same way round
    const mix = (a, b) => a + (b - a) * k, angle = from.angle - turn * k, far = mix(from.far, to.far), wide = mix(from.wide, to.wide), deep = wide * .62;
    const x = scene.x + 2 * Math.cos(angle) * far, y = scene.y + Math.sin(angle) * far + wide * .1;       // a little lower, so the name is lit too
    const lampY = tower[3] + 16, dx = (x - scene.x) / wide, dy = (y - lampY) / deep, away = dx * dx + dy * dy - 1;
    for (let r = 0, i = 0; r < h; r++) for (let c = 0; c < w; c++, i++) {
      const threshold = (BAYER[(r & 7) * 8 + (c & 7)] + .5) / 64;
      const spot = ((c - x) / wide) ** 2 + ((r - y) / deep) ** 2, home = ((c - scene.x) / 54) ** 2 + ((r - scene.y) / 28) ** 2;
      out[i] = (1.1 - spot) * 4 > threshold || (1 - home) * 1.4 > threshold ? lit[i] : dark[i];
      if (spot < 1) continue;
      /* the beam: the lit ellipse, shrinking on its way back to the lamp */
      const px = (c - scene.x) / wide, py = (r - lampY) / deep, dot = px * dx + py * dy, along = dot / away;
      if (along > 0 && along < 1 && dot * along > px * px + py * py && .36 - .28 * along > threshold) out[i] = YELLOW;
    }
    ctx.putImageData(image, 0, 0);
    ctx.drawImage(scene.sheet, 0, 2 * h, tower[0], tower[1], tower[2], tower[3], tower[0], tower[1]);
    if (at > .2 && at < REST) ctx.drawImage(scene.sheet, tower[0], 2 * h, DOCUMENT_W, DOCUMENT_H, from.x - 6, from.top - DOCUMENT_H - (at > .33 ? 3 : 0), DOCUMENT_W, DOCUMENT_H);
  }

  function startLight(canvas) {
    const ctx = canvas.getContext('2d'), small = matchMedia('(max-width: 1099px)'), still = matchMedia('(prefers-reduced-motion: reduce)');
    let raf = 0, last = 0;
    function frame(now) {
      raf = requestAnimationFrame(frame);
      if (now - last < FPS_INTERVAL) return;
      last = now;
      const scene = small.matches ? SMALL : WIDE;
      if (!scene.sheet) load(scene);
      if (!scene.stops) return;
      if (canvas.width !== scene.w) { canvas.width = scene.w; canvas.height = scene.h; }
      draw(ctx, scene, still.matches ? 1 : now / 1000);
    }
    raf = requestAnimationFrame(frame);
    return () => cancelAnimationFrame(raf);
  }

  global.startLight = startLight;
})(window);
