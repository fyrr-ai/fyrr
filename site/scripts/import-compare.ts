import { readFile, writeFile } from 'node:fs/promises';
import path from 'node:path';
import { parseResults, resultsPath, runKey, validatePublicScope } from '../lib/compare';

const input = process.argv[2];
if (!input) throw new Error('Usage: bun scripts/import-compare.ts <benchmark-results.json>');
let incoming = JSON.parse(await readFile(input, 'utf8'));
if (path.basename(path.dirname(input)) === 'results') {
  const artifactRoot = path.dirname(path.dirname(path.resolve(input))) + '/';
  incoming = JSON.parse(JSON.stringify(incoming).replaceAll(artifactRoot, ''));
}
if (incoming.synthetic_design_preview || incoming.benchmark?.publishable === false || Array.isArray(incoming.systems) && incoming.systems.some((system: { config?: { smoke_only?: boolean } }) => system.config?.smoke_only)) throw new Error('Synthetic, smoke and nonpublishable fixtures cannot be imported.');
const current = parseResults(JSON.parse(await readFile(resultsPath, 'utf8')));
if (incoming.schema_version !== '1.1' || !incoming.website?.metrics || !incoming.protocol || !Array.isArray(incoming.systems)) throw new Error('Expected the benchmark schema 1.1 envelope, protocol and metric catalogue.');
validatePublicScope(incoming);
type Run = (typeof current.systems)[number];
type Detail = NonNullable<typeof current.details>[number];
const unmeasured = (system: Run) => !system.date && Object.keys(system.version).length === 0 && Object.values(system.metrics).every(metric => metric.status === 'n/e') && !system.ingest_diagnostics?.length && !system.default_ingest_baseline;
// Replace an empty site fixture when the product's actual attempt has another
// variant identity. Retain every real measured or interrupted historical run.
const retained = current.systems.filter(system => {
  const placeholder = (!system.variant || system.variant === 'default') && unmeasured(system);
  return !placeholder || !incoming.systems.some((run: Run) => run.id === system.id && runKey(run) !== runKey(system));
});
const systems = [...new Map([...retained, ...incoming.systems].map(system => [runKey(system), system])).values()];
const pairs = new Set(systems.map(runKey));
const detailKey = (row: Detail) => `${row.kind}/${row.metric}/${row.id}/${row.variant ?? 'default'}`;
const incomingDetails = new Map<string, Detail>((incoming.details ?? []).map((row: Detail) => [detailKey(row), row]));
const details = [...new Map([...(current.details ?? []), ...incomingDetails.values()].map(row => [detailKey(row), row])).values()].map(row => {
  const previous = current.details?.find(item => detailKey(item) === detailKey(row));
  return { ...row, results: Object.fromEntries(Object.entries({ ...previous?.results, ...row.results }).filter(([id]) => pairs.has(runKey({ id, variant: row.variant })))) };
}).filter(row => Object.keys(row.results).length > 0);
// A partial import inherits the global benchmark fingerprints of the incoming
// file, so the merge may only keep measurements taken against the same benchmark.
const mismatch = ['id', 'freeze_sha256', 'protocol_sha256'].find(field => current.benchmark[field] !== incoming.benchmark?.[field]);
if (mismatch) {
  const incomingKeys = new Set(incoming.systems.map(runKey));
  const carried = [
    ...systems.filter(system => !incomingKeys.has(runKey(system)) && !unmeasured(system)).map(runKey),
    ...details.flatMap(row => Object.entries(row.results).filter(([id, cell]) => cell.status !== 'n/e' && !Object.hasOwn(incomingDetails.get(detailKey(row))?.results ?? {}, id)).map(([id]) => `${detailKey(row)}/${id}`)),
  ];
  if (carried.length) throw new Error(`benchmark.${mismatch} differs (current ${JSON.stringify(current.benchmark[mismatch])}, incoming ${JSON.stringify(incoming.benchmark?.[mismatch])}), so the import cannot keep earlier measurements: ${carried.slice(0, 5).join(', ')}${carried.length > 5 ? ` and ${carried.length - 5} more` : ''}. Import every measured run again.`);
}
// Retain reviewed editorial copy while replacing measurements and provenance.
// Import always stays draft until the data and editorial statements are reviewed.
const results = parseResults({
  ...incoming,
  draft: true,
  benchmark: { source_url: current.benchmark.source_url, ...incoming.benchmark },
  systems,
  variants: { ...current.variants, ...incoming.variants },
  details,
  website: { ...current.website, ...incoming.website, metrics: { ...current.website.metrics, ...Object.fromEntries(Object.entries(incoming.website.metrics).map(([key, value]) => [key, { ...(value as object), label: current.website.metrics[key]?.label ?? (value as { label: string }).label }])) } },
});
await writeFile(resultsPath, JSON.stringify(results, null, 2) + '\n');
console.log(`Imported ${results.systems.length} systems as draft. Review methodology, product profiles and metric notes before publication.`);
