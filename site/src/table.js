/* table.js — five products at the size the reader sets. Two sliders move every figure of the table. */
(function () {
  'use strict';
  const GIB = 2 ** 30, MINUTE = 60, HOUR = 3600, DAY = 86400;

  /* The build puts site/data/homepage-runs.json here. */
  const RUNS = /*RUNS*/;

  /* A value at 1 thousand, 10 thousand, 100 thousand and 1 million documents. null: not run, lies between two runs;
     negative: an estimate, or a timing from a busy machine; 0: no basis for an estimate. */
  const values = (product, read, timing) => [1e3, 1e4, 1e5, 1e6].map(documents => {
    const run = product.runs.find(run => run.documents === documents);
    if (run) return timing && run.busy_host ? -read(run) : read(run);
    return documents < 1e6 ? null : product.estimate && !read.search ? -read(product.estimate) : 0;
  });
  const search = clients => Object.assign(run => run[`repeat_c${clients}_ms`].p50, { search: true });
  const PRODUCTS = RUNS.products.map(product => {
    const peak = values(product, run => run.peak_memory_bytes / GIB);
    /* a machine that took a larger run is large enough for a smaller one */
    for (let i = 2; i >= 0; i--) if (peak[i] !== null) peak[i] = Math.min(peak[i], ...peak.slice(i + 1).filter(Boolean).map(Math.abs));
    return { name: product.name, services: product.services, peak,
      ready: values(product, run => run.index_seconds, true), one: values(product, search(1), true), eight: values(product, search(8), true),
      mem: values(product, run => run.idle_memory_bytes / 1e9), data: values(product, run => run.stored_bytes / 1e9) };
  });

  /* The value at 10^(3 + t) documents, t from 0 to 3: along a line on the log scale, or, for memory, along a line per document. */
  function at(runs, t, perDocument) {
    const known = runs.map((v, i) => [i, v]).filter(run => run[1] !== null);
    const k = Math.max(0, known.findIndex(run => run[0] >= t)), [bi, b] = known[k], [ai, a] = known[Math.max(0, k - 1)];
    if (!b || !a) return 0;
    if (bi === ai || bi === t) return b;
    const f = perDocument ? (10 ** t - 10 ** ai) / (10 ** bi - 10 ** ai) : (t - ai) / (bi - ai);
    const v = perDocument ? Math.abs(a) + (Math.abs(b) - Math.abs(a)) * f : Math.abs(a) * (Math.abs(b) / Math.abs(a)) ** f;
    return a < 0 || b < 0 ? -v : v;
  }

  /* USD a month, AWS eu-central-1 on demand, 1% of the documents change every day. One rule for all: the smallest machine that holds
     the peak memory, a quarter more and 1 GiB for the system, with a public address and a disk. fyrr also pays for its bucket. */
  const MACHINES = [[2, .0216], [4, .0432], [8, .0864], [16, .1728], [32, .3456], [64, .5472]];   // GiB, USD an hour
  function price(product, { docs, asks, t }) {
    const need = Math.abs(at(product.peak, t, true)) * 1.25 + 1, stored = Math.abs(at(product.data, t));
    const machine = 730 * (MACHINES.find(machine => machine[0] >= need)[1] + .005) + (30 + 1.5 * stored) * .0952;
    const bucket = product.name === 'fyrr' ? stored * .0245 + (2 * asks + 100000) * 4.3e-7 + .054 : 0;
    return machine + bucket + asks * 131072 / GIB * .09 + docs * .3 * 7.4149092e-5 + asks / 1000 * .00224856;   // answers sent out, embeddings of changes and of questions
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
      const row = PRODUCTS.map(p => column.value(p, x)), full = column.full || Math.max(...row.map(Math.abs));
      row.forEach((v, i) => {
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
