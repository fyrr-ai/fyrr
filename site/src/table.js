/* table.js — five products at the size the reader sets: what we measured, and on a screen of its own what it costs. */
(function () {
  'use strict';
  const GIB = 2 ** 30, MINUTE = 60, HOUR = 3600, DAY = 86400;

  /* The build puts site/data/homepage-runs.json here. */
  const RUNS = /*RUNS*/;

  const SIZES = [1e3, 1e4, 1e5, 1e6];

  /* A figure of a product as a function of t: its value at 10^(3 + t) documents, t from 0 to 3, and a mark. Between two runs it lies on a line
     on the log scale, or, for memory, on a line per document. Past the largest run it leads to our estimate (~), or, where there is
     none, keeps that run's value as a bound (\u2265 or \u2264): more documents never make a search faster or take less memory. Past the number
     of documents a product can search it is null. */
  function figure(product, read, { bound, search, perDocument } = {}) {
    const runs = product.runs.filter(run => !(search && run.search_short_of_memory)).map(run => [SIZES.indexOf(run.documents), read(run)]);
    const [last, largest] = runs.at(-1), estimate = last < 3 && product.estimate && read(product.estimate);
    if (estimate) runs.push([3, estimate]);
    return t => {
      if (search && 10 ** (3 + t) > product.search_fails_above_documents) return [null, ''];
      if (!estimate && t > last) return [largest, bound];
      const k = Math.max(1, runs.findIndex(run => run[0] >= t)), [ai, a] = runs[k - 1], [bi, b] = runs[k];
      const f = perDocument ? (10 ** t - 10 ** ai) / (10 ** bi - 10 ** ai) : (t - ai) / (bi - ai);
      return [perDocument ? a + (b - a) * f : a * (b / a) ** f, t > last ? '~' : ''];
    };
  }
  const LEAST = '\u2265\u00a0', MOST = '\u2264\u00a0';
  const PRODUCTS = RUNS.products.map(product => ({
    name: product.name, services: product.services,
    one: figure(product, run => run.repeat_c1_ms?.p50, { bound: LEAST, search: true }),
    rate: figure(product, run => run.searches_per_second ?? run.repeat_c8_per_second, { bound: MOST, search: true }),
    peak: figure(product, run => run.peak_memory_bytes / GIB, { bound: LEAST, perDocument: true }),
    ready: figure(product, run => run.index_seconds),
    data: figure(product, run => run.stored_bytes / 1e9),
  }));

  /* One rule for all: the smallest machine that holds the peak memory, a quarter more and 1 GiB for the system. */
  const MACHINES = [[2, .0216], [4, .0432], [8, .0864], [16, .1728], [32, .3456], [64, .5472]];   // GiB, USD an hour
  function machine(product, t) {
    const [peak, mark] = product.peak(t);
    return { mark, size: MACHINES.find(machine => machine[0] >= peak * 1.25 + 1) };
  }

  /* USD a month, AWS eu-central-1 on demand, 1% of the documents change every day, for that machine with a public address and a disk.
     fyrr also pays for its bucket. */
  function price(product, { docs, asks, t }) {
    const [stored] = product.data(t);
    const server = 730 * (machine(product, t).size[1] + .005) + (30 + 1.5 * stored) * .0952;
    const bucket = product.name === 'fyrr' ? stored * .0245 + (2 * asks + 100000) * 4.3e-7 + .054 : 0;
    return server + bucket + asks * 131072 / GIB * .09 + docs * .3 * 7.4149092e-5 + asks / 1000 * .00224856;   // answers sent out, embeddings of changes and of questions
  }

  const two = v => +v.toPrecision(2);
  const time = v => v < 59.5 ? two(v) + ' s' : v < 59.5 * MINUTE ? two(v / MINUTE) + ' min' : v < 2 * DAY ? two(v / HOUR) + ' h' : two(v / DAY) + ' days';
  const size = v => v < .95 ? Math.max(1, two(v * 1000)) + ' MB' : two(v) + ' GB';
  const ms = v => two(v) + ' ms';
  /* full: the value whose bar fills the column; without it the largest of the moment does */
  const COLUMNS = [
    { name: 'One search', value: (p, t) => p.one(t), show: ms, full: 480 },
    { name: 'Searches/s', value: (p, t) => p.rate(t), show: v => String(two(v)) },
    { name: 'Server RAM', value: (p, t) => { const { mark, size } = machine(p, t); return [size[0], mark]; }, show: v => v + ' GB', full: 64 },
    { name: 'Indexing', value: (p, t) => p.ready(t), show: time },
    { name: 'Storage', value: (p, t) => p.data(t), show: size },
  ];

  const inputs = document.querySelectorAll('.sizes input'), set = { docs: 100, asks: 100 };   // both screens have the slider of documents
  const runs = document.querySelector('.runs'), prices = document.querySelector('.prices');
  const phone = matchMedia('(max-width: 860px)');
  let cells = [];   // by column, then by product

  /* phones get two tables of up to three columns */
  function build() {
    const half = phone.matches ? 3 : COLUMNS.length, parts = [];
    for (let i = 0; i < COLUMNS.length; i += half) parts.push(COLUMNS.slice(i, i + half));
    runs.innerHTML = parts.map(columns => `<table><thead><tr><td></td>${columns.map(c => `<th scope="col">${c.name}</th>`).join('')}</tr></thead><tbody>${
      PRODUCTS.map(p => `<tr><th scope="row">${p.name}<small>${p.services} service${p.services > 1 ? 's' : ''}</small></th>${'<td><span></span><i></i></td>'.repeat(columns.length)}${'<td></td>'.repeat(half - columns.length)}</tr>`).join('')}</tbody></table>`).join('');
    const bodies = runs.querySelectorAll('tbody');
    cells = COLUMNS.map((_, k) => PRODUCTS.map((_, i) => bodies[Math.floor(k / half)].rows[i].cells[k % half + 1]));
    update();
  }

  /* close to one of our runs a slider lands on it */
  const snap = v => { const run = Math.round(v / 100) * 100; return Math.abs(v - run) < 4 ? run : v; };
  function update() {
    const t = snap(set.docs) / 100, x = { t, docs: two(10 ** (3 + t)), asks: two(10 ** (4 + snap(set.asks) / 100)) };
    for (const input of inputs) {
      const text = x[input.name].toLocaleString('en');
      input.value = set[input.name];
      input.previousElementSibling.textContent = text;
      input.setAttribute('aria-valuetext', text);
    }
    COLUMNS.forEach((column, k) => {
      const row = PRODUCTS.map(p => column.value(p, t)), full = column.full || Math.max(...row.map(([v]) => v));
      row.forEach(([v, mark], i) => {
        const cell = cells[k][i];
        cell.className = mark ? 'guess' : '';
        cell.firstChild.textContent = v === null ? 'fails' : mark + column.show(v);
        cell.lastChild.style.visibility = v === null ? 'hidden' : '';
        cell.lastChild.style.setProperty('--w', Math.min(100, v / full * 100).toFixed(1) + '%');
      });
    });
    PRODUCTS.forEach((product, i) => {
      const [name, sum, bar] = prices.rows[i].cells, { mark, size } = machine(product, t), fails = product.one(t)[0] === null, v = fails ? 0 : price(product, x);
      name.lastChild.textContent = fails ? 'search fails' : `${mark}${size[0]} GB server${product.name === 'fyrr' ? ' + S3' : ''}`;
      sum.textContent = fails ? '\u2013' : mark + '$' + Math.round(v);
      bar.className = mark ? 'guess' : '';
      bar.firstChild.style.visibility = fails ? 'hidden' : '';
      bar.firstChild.style.setProperty('--w', Math.min(100, v / 470 * 100).toFixed(1) + '%');
    });
  }
  prices.innerHTML = PRODUCTS.map(p => `<tr><th scope="row">${p.name}<small></small></th><td></td><td><i></i></td></tr>`).join('');
  for (const input of inputs) input.oninput = () => { set[input.name] = +input.value; update(); };
  phone.addEventListener('change', build);
  build();
})();
