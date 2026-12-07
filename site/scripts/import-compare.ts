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
const plain = (value: unknown): value is Record<string, unknown> => value !== null && typeof value === 'object' && !Array.isArray(value);
if (!incoming.systems.every((system: unknown) => plain(system) && typeof system.id === 'string') || incoming.details !== undefined && !(Array.isArray(incoming.details) && incoming.details.every((row: unknown) => plain(row) && plain(row.results)))) throw new Error('Expected system objects and detail rows whose results are an object keyed by system.');
const incomingSystems: Run[] = incoming.systems;
const detailKey = (row: Detail) => JSON.stringify([row.kind, row.metric, row.id, row.variant ?? 'default']);
const incomingDetails = new Map<string, Detail>((incoming.details ?? []).map((row: Detail) => [detailKey(row), row]));
// The data validator accepts repeated detail keys. A merged row is the last
// incoming or previous row with its key, over the cells of every previous row
// with that key in order, so no previous cell is lost.
const currentDetails = new Map((current.details ?? []).map(row => [detailKey(row), row]));
const previousCells = new Map<string, Detail['results']>();
for (const row of current.details ?? []) previousCells.set(detailKey(row), { ...previousCells.get(detailKey(row)), ...row.results });
// A run without a date, a version or any recorded observation is an empty site placeholder.
const observed = (value: unknown): boolean => Number.isFinite(value) || value !== null && typeof value === 'object' && Object.values(value).some(observed);
// Footprint fields that describe a product or price its documented deployment,
// rather than record a workload. Every other footprint number is an observation.
const descriptive = new Set(['services', 'containers', 'processes', 'external_services', 'concurrency', 'notes', 'monthly_cost_estimate', 'minimum_deployment_cost_estimate']);
const unmeasured = (system: Run) => !system.date && Object.keys(system.version).length === 0 && Object.values(system.metrics).every(metric => metric.status === 'n/e')
  && !observed([system.ingest_diagnostics, system.default_ingest_baseline, system.ingest_coverage, Object.entries(system.footprint).filter(([key]) => !descriptive.has(key))]);
// Replace an empty site fixture when the product's actual attempt has another
// variant identity. Retain every real measured or interrupted historical run.
const retained = current.systems.filter(system => {
  const placeholder = (!system.variant || system.variant === 'default') && unmeasured(system);
  return !placeholder || !incomingSystems.some(run => run.id === system.id && runKey(run) !== runKey(system));
});
const systems = [...new Map([...retained, ...incomingSystems].map(system => [runKey(system), system])).values()];
const pairs = new Set(systems.map(runKey));
const details = [...new Set([...currentDetails.keys(), ...incomingDetails.keys()])].map(key => {
  const row = (incomingDetails.get(key) ?? currentDetails.get(key))!;
  return { ...row, results: Object.fromEntries(Object.entries({ ...previousCells.get(key), ...row.results }).filter(([id]) => pairs.has(runKey({ id, variant: row.variant })))) };
}).filter(row => Object.keys(row.results).length > 0);
// A partial import inherits the global benchmark fingerprints of the incoming
// file, so the merge may only keep measurements taken against the same benchmark.
const mismatch = ['id', 'freeze_sha256', 'protocol_sha256'].find(field => current.benchmark[field] !== incoming.benchmark?.[field]);
if (mismatch) {
  const incomingKeys = new Set(incomingSystems.map(runKey));
  const carried = [
    ...systems.filter(system => !incomingKeys.has(runKey(system)) && !unmeasured(system)).map(runKey),
    ...details.flatMap(row => Object.entries(row.results).filter(([id, cell]) => cell.status !== 'n/e' && !Object.hasOwn(incomingDetails.get(detailKey(row))?.results ?? {}, id)).map(([id]) => `${row.kind}/${row.metric}/${row.id}/${runKey({ id, variant: row.variant })}`)),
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
