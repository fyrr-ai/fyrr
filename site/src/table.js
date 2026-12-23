/* table.js — five products at the size the reader sets. Two sliders move every figure of the table. */
(function () {
  'use strict';
  const GIB = 2 ** 30, MINUTE = 60, HOUR = 3600, DAY = 86400;

  /* Our runs of 19 to 23 December 2026 at 1 thousand, 10 thousand, 100 thousand and 1 million documents.
     null: not run, lies between two runs; negative: an estimate past the largest run; 0: no basis for an estimate.
     ready: seconds to index; one, eight: ms of a repeated search with 1 and 8 clients; mem: GB when idle; data: GB stored;
     peak: GiB at the busiest moment, which sets the size of the machine. */
  const PRODUCTS = [
    { name: 'fyrr', services: 1, ready: [1.6, 9.2, 108, 1171], one: [5.8, 9.1, 11.7, 15.4], eight: [13, 15, 27, 34], mem: [.09, .1, .12, .4], data: [.004, .04, .4, 3.9] },
    { name: 'Onyx', services: 12, ready: [62, 383, null, 48810], one: [50, 56, null, 68], eight: [165, 178, null, 197], mem: [9.7, 10, null, 18], data: [.09, .29, null, 9.3], peak: [11.3, 11.3, null, 20.8] },
    { name: 'PipesHub', services: 6, ready: [98, 892, 11301, -31 * HOUR], one: [103, 110, 140, 0], eight: [333, 333, 440, 0], mem: [6, 7, 7.4, -19], data: [.92, 2.6, 19.4, -155], peak: [6.8, 7.5, 10.6, -22] },
    { name: 'Dify', services: 15, ready: [301, 2999, null, -302400], one: [40, 27, 0, 0], eight: [170, 149, 0, 0], mem: [3.8, 4.1, null, -21], data: [.27, .8, null, -59], peak: [3.9, 5.5, null, -20] },
    { name: 'RAGFlow', services: 6, ready: [1023, 10802, null, -1029600], one: [239, 476, 0, 0], eight: [663, 990, 0, 0], mem: [6, 6.1, null, -6.2], data: [1.4, 2.6, null, -134], peak: [6.1, 6.2, null, -7] },
  ];

  /* The value at 10^(3 + t) documents, t from 0 to 3: along a line on the log scale, or, for memory, along a line per document. */
  function at(runs, t, perDocument) {
    const known = runs.map((v, i) => [i, v]).filter(run => run[1] !== null);
    const k = Math.max(0, known.findIndex(run => run[0] >= t)), [bi, b] = known[k], [ai, a] = known[Math.max(0, k - 1)];
    if (!b || !a) return 0;
    if (bi === ai || bi === t) return b;
    const f = perDocument ? (10 ** t - 10 ** ai) / (10 ** bi - 10 ** ai) : (t - ai) / (bi - ai);
    const v = perDocument ? Math.abs(a) + (Math.abs(b) - Math.abs(a)) * f : Math.abs(a) * (Math.abs(b) / Math.abs(a)) ** f;
    return b < 0 ? -v : v;
  }

  /* USD a month, AWS eu-central-1 on demand, 1% of the documents change every day. fyrr: the model of site/data/compare-results.json.
     The others: one machine with their peak memory, a quarter more and 1 GiB for the system. */
  const MACHINES = [[4, .0432], [8, .0864], [16, .1728], [32, .3456], [64, .5472]];   // GiB, USD an hour
  function price(product, x) {
    const { docs, asks, t } = x, shared = asks * 131072 / GIB * .09 + docs * .3 * 7.4149092e-5 + asks / 1000 * .00224856;   // answers sent out, embeddings of changes and of questions
    if (!product.peak) {
      const run = 12 + .5583333333 * (60 + .00035 * docs) / 67, disk = 21 + Math.max(0, (docs - 20000) * .13137435913 / 20000);
      return 730 * .0432 + run * .087 + 2 * disk * .0952 + (730 + run) * .005 + docs * .26274871826 / 20000 * .0245 + (2 * asks + 100000) * 4.3e-7 + .054 + shared;
    }
    const need = Math.abs(at(product.peak, t, true)) * 1.25 + 1, hour = MACHINES.find(machine => machine[0] >= need)[1];
    return 730 * (hour + .005) + (30 + 1.5 * Math.abs(at(product.data, t))) * .0952 + shared;
  }

  const two = v => +v.toPrecision(2);
  const time = v => v < 59.5 ? two(v) + ' s' : v < 59.5 * MINUTE ? two(v / MINUTE) + ' min' : v < 2 * DAY ? two(v / HOUR) + ' h' : two(v / DAY) + ' days';
  const size = v => v < .95 ? Math.max(1, two(v * 1000)) + ' MB' : two(v) + ' GB';
  const ms = v => two(v) + ' ms';
  /* full: the value whose bar fills the column; without it the largest of the moment does */
  const COLUMNS = [
    { name: 'Price/month', value: price, show: v => '$' + Math.round(v), full: 330 },
    { name: 'One search', value: (p, x) => at(p.one, x.t), show: ms, full: 480 },
    { name: '8 at once', value: (p, x) => at(p.eight, x.t), show: ms, full: 1000 },
    { name: 'Memory', value: (p, x) => at(p.mem, x.t, true), show: size, full: 21 },
    { name: 'Indexing', value: (p, x) => at(p.ready, x.t), show: time },
    { name: 'Storage', value: (p, x) => at(p.data, x.t), show: size },
  ];

  const docs = document.getElementById('docs'), asks = document.getElementById('asks'), runs = document.querySelector('.runs');
  const phone = matchMedia('(max-width: 860px)');
  let cells = [];   // by column, then by product

  /* phones get two tables of three columns */
  function build() {
    const half = phone.matches ? 3 : COLUMNS.length, parts = [];
    for (let i = 0; i < COLUMNS.length; i += half) parts.push(COLUMNS.slice(i, i + half));
    runs.innerHTML = parts.map(columns => `<table><thead><tr><td></td>${columns.map(c => `<th scope="col">${c.name}</th>`).join('')}</tr></thead><tbody>${
      PRODUCTS.map(p => `<tr><th scope="row">${p.name}<small>${p.services} service${p.services > 1 ? 's' : ''}</small></th>${'<td><span></span><i></i></td>'.repeat(columns.length)}</tr>`).join('')}</tbody></table>`).join('');
    const bodies = runs.querySelectorAll('tbody');
    cells = COLUMNS.map((_, k) => PRODUCTS.map((_, i) => bodies[Math.floor(k / half)].rows[i].cells[k % half + 1]));
    update();
  }

  /* close to one of our runs a slider lands on it */
  const snap = v => { const run = Math.round(v / 100) * 100; return Math.abs(v - run) < 4 ? run : v; };
  function update() {
    const t = snap(+docs.value) / 100, x = { t, docs: two(10 ** (3 + t)), asks: two(10 ** (4 + snap(+asks.value) / 100)) };
    for (const input of [docs, asks]) {
      const text = x[input.id].toLocaleString('en');
      input.previousElementSibling.textContent = text;
      input.setAttribute('aria-valuetext', text);
    }
    COLUMNS.forEach((column, k) => {
      const values = PRODUCTS.map(p => column.value(p, x)), full = column.full || Math.max(...values.map(Math.abs));
      values.forEach((v, i) => {
        const cell = cells[k][i];
        cell.className = v ? v < 0 ? 'guess' : '' : 'none';
        cell.firstChild.textContent = v ? (v < 0 ? '~' : '') + column.show(Math.abs(v)) : 'not run';
        cell.lastChild.style.setProperty('--w', Math.min(100, Math.abs(v) / full * 100).toFixed(1) + '%');
      });
    });
  }
  docs.oninput = asks.oninput = update;
  phone.addEventListener('change', build);
  build();
})();
