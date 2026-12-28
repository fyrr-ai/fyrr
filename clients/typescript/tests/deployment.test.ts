// The client against a real `fyrr writer serve` and `fyrr reader serve` on local storage.

import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { after, before, test } from "node:test";

import {
  Client,
  FyrrError,
  upsertBatches,
  type AggregateRequest,
  type FetchRequest,
  type Filter,
  type SearchHit,
  type WriteRequest,
} from "../src/index.ts";
import { Deployment } from "./deployment.ts";

let deployment: Deployment;

before(async () => {
  deployment = await Deployment.start();
});
after(() => deployment.stop());

function admin(): Client {
  return new Client({
    readerUrl: deployment.readerUrl,
    writerUrl: deployment.writerUrl,
    apiKey: deployment.adminKey,
  });
}

const freshNamespace = () => `ts-client-${randomUUID().slice(0, 12)}`;

// A row that carries its own vector makes no embedding call.
const vector = (n: number) => [n, ...new Array<number>(1023).fill(0)];

function rows(count: number): WriteRequest {
  return {
    upserts: Array.from({ length: count }, (_, n) => ({
      id: `doc-${String(n).padStart(2, "0")}`,
      text: `Document number ${n}`,
      vector: vector(n + 1),
    })),
  };
}

async function collect<T>(items: AsyncIterable<T>): Promise<T[]> {
  const all: T[] = [];
  for await (const item of items) all.push(item);
  return all;
}

/** The root IDs of `hits`, giving each hit a key that sorts after every document once read. */
async function edited(hits: AsyncIterable<SearchHit>): Promise<string[]> {
  const roots: string[] = [];
  for await (const hit of hits) {
    roots.push(hit.root_id);
    hit.source_id = hit.root_id = "~";
  }
  return roots;
}

test("query and fetch the matching revision, count, measure recall and freeze the namespace", async () => {
  const client = admin();
  const reader = new Client({ readerUrl: deployment.readerUrl, apiKey: deployment.readKey });
  const namespace = freshNamespace();
  const upserts = [
    { id: "a", text: "📦 backup guide", readers: ["usr:admin"] },
    { id: "b", text: "📦 backup plan", readers: ["usr:admin"] },
  ];
  const counts = await client.write(namespace, { settings: { write_api: { open: false } }, upserts });
  assert.equal(counts.upserted, 2);
  assert.equal(counts.deleted, 0);
  assert.equal(await reader.prewarm(namespace), undefined);
  const found = await client.query(namespace, { query: "backup", fields: { highlights: true, snippet: true }, consistency: "strong" });
  assert.deepEqual(found.hits.map((hit) => hit.root_id).sort(), ["a", "b"]);
  for (const row of upserts) {
    const page = await client.fetch(namespace, { source_id: "_api", root_id: row.id, consistency: "strong" });
    assert.equal(page.documents[0]?.records[0]?.text, row.text);
  }

  const hit = found.hits[0]!;
  const snippet = hit.snippet!;
  const [start, end] = snippet.ranges[0]!;
  assert.equal(Array.from(snippet.text).slice(start, end).join(""), "backup");
  const range = hit.excerpt?.highlights?.[0];
  assert.deepEqual(range, [2, 8]);
  const { source_id, root_id, record_id, revision } = hit;
  const lookup: FetchRequest = {
    source_id,
    root_id,
    window: { record_id, revision, start: range[0]!, end: range[1]! },
    consistency: "strong",
  };
  const passage = await client.fetch(namespace, lookup);
  assert.deepEqual(passage.documents[0]?.records, [{ record_id, revision, text: "backup" }]);
  assert.deepEqual((await reader.fetch(namespace, lookup)).documents, []);
  await assert.rejects(client.fetch(namespace, { ...lookup, deadline_ms: 0 }), { status: 400, code: "invalid_argument" });
  const count: AggregateRequest = { aggregations: [{ op: "count" }], consistency: "strong" };
  assert.deepEqual((await client.aggregate(namespace, count)).groups[0]?.values, [2]);
  assert.deepEqual((await reader.aggregate(namespace, count)).groups[0]?.values, [0]);
  assert.equal((await client.recall(namespace, { count: 1, consistency: "strong" })).samples, 1);
  await assert.rejects(reader.recall(namespace, { count: 1 }), { status: 403, code: "forbidden" });

  for (const [read_only, changed] of [[true, true], [true, false], [false, true]] as const) {
    assert.deepEqual(await client.patchNamespace(namespace, { read_only }), { namespace, read_only, changed });
  }
  await client.write(namespace, { patches: [{ id: root_id, readers: ["usr:ann"] }] });
  const revoked = await client.fetch(namespace, lookup);
  assert.deepEqual(revoked.documents, []);
  assert.equal(revoked.document_changed, false);
  const current: FetchRequest = { source_id, root_id, consistency: "strong" };
  assert.deepEqual((await client.fetch(namespace, current)).documents, []);
  assert.ok((await reader.fetch(namespace, current)).documents[0]?.records[0]?.text.startsWith("📦 backup"));
  await client.write(namespace, { upserts: [{ id: root_id, text: "edited", readers: ["usr:admin"] }] });
  const edited = await client.fetch(namespace, lookup);
  assert.equal(edited.document_changed, true);
  assert.deepEqual(edited.documents, []);
  const privatePages = freshNamespace();
  await client.write(privatePages, {
    settings: { write_api: { open: false } },
    upserts: [{ id: root_id, readers: ["usr:admin"], sections: [
      { text: "Čaj", location: { kind: "page", index: 1 }, vector: vector(1) },
      { text: "Private", readers: ["usr:ann"], vector: vector(2) },
    ] }],
  });
  assert.deepEqual((await client.fetch(privatePages, current)).documents[0]?.records.map(r => r.text), ["Čaj"]);
  assert.deepEqual((await reader.fetch(privatePages, current)).documents, []);
  assert.equal((await client.describeNamespace(namespace)).namespace, namespace);
  assert.ok((await client.listNamespaces(namespace)).namespaces.includes(namespace));
});

test("fetch continues at a codepoint boundary until an edit invalidates the cursor", async () => {
  const client = admin();
  const namespace = freshNamespace();
  // Leave four bytes of the 64 KiB page for the last row, splitting before the emoji.
  const upserts = rows(5).upserts!;
  for (const row of upserts.slice(0, 4)) row.text = "a".repeat(16383);
  upserts[4]!.text = "abc📦é";
  await client.write(namespace, { upserts });
  const documents = upserts.map((row) => ({ source_id: "_api", root_id: row.id }));
  const page = await client.fetch(namespace, { documents, consistency: "strong" });
  assert.equal(page.documents.at(-1)?.records[0]?.text, "abc");
  assert.ok(page.next_cursor);
  const more: FetchRequest = { cursor: page.next_cursor, consistency: "strong" };
  assert.equal((await client.fetch(namespace, more)).documents[0]?.records[0]?.text, "📦é");
  await client.write(namespace, rows(1));
  await assert.rejects(client.fetch(namespace, more), { status: 409, code: "stale_cursor" });
});

test("iterDocuments pages through every document", async () => {
  const client = admin();
  const namespace = freshNamespace();
  await client.write(namespace, rows(7));
  const every = await collect(client.iterDocuments(namespace, { pageSize: 3, consistency: "strong" }));
  assert.deepEqual(
    every.map((hit) => hit.root_id),
    Array.from({ length: 7 }, (_, n) => `doc-${String(n).padStart(2, "0")}`),
  );
  // A caller that changes the hits it gets does not change where the scan goes on.
  assert.deepEqual(
    await edited(client.iterDocuments(namespace, { pageSize: 3, consistency: "strong" })),
    every.map((hit) => hit.root_id),
  );
  const leaf = { field: "root_id", op: "gte", value: "doc-05" } as const;
  let deep: Filter = leaf;
  for (let i = 0; i < 14; i++) deep = { not: deep };
  const scan = (filter: Filter) => client.iterDocuments(namespace, { filter, pageSize: 1, consistency: "strong" });
  for (const filter of [deep, { or: Array<Filter>(57).fill(leaf) }]) {
    const some = await collect(scan(filter));
    assert.deepEqual(some.map((hit) => hit.root_id), ["doc-05", "doc-06"]);
  }
  for (const filter of [{ not: deep }, { or: Array<Filter>(58).fill(leaf) }]) {
    await assert.rejects(scan(filter).next(), /pagination/);
  }
  const sibling = namespace + "-1";
  await client.write(sibling, rows(1));
  const pages = await collect(client.iterNamespacePages(namespace, { pageSize: 1 }));
  assert.ok(pages.every((page) => page.namespaces.length <= 1));
  assert.deepEqual(pages.flatMap((page) => page.namespaces).sort(), [namespace, sibling]);
  assert.deepEqual(await collect(client.iterNamespaces(namespace, { pageSize: 1 })), [namespace, sibling]);
});

test("an error answer is raised with its status and code", async () => {
  // A key with the `read` role only may not list namespaces.
  const client = new Client({ readerUrl: deployment.readerUrl, apiKey: deployment.readKey });
  await assert.rejects(
    client.listNamespaces(),
    (error: unknown) => error instanceof FyrrError && error.status === 403 && error.code === "forbidden",
  );
});

test("a conditional write applies or skips", async () => {
  const client = admin();
  const namespace = freshNamespace();
  await client.write(namespace, { settings: { attributes: { version: "int" } } });
  const row = (text: string) => ({ id: "a", text, version: 1, vector: vector(1) });
  await client.write(namespace, { upserts: [row("one")] });
  const update = { ...row("two"), version: 2 };
  const [fresh, stale] = upsertBatches([{ ...update, version: 3 }, update], {
    conditions: { a: { field: "version", op: "lt", value: { row: "version" } } },
  });
  assert.ok(fresh && stale);
  assert.equal((await client.write(namespace, fresh)).upserted, 1);
  stale.idempotency_key = (await client.issueWriteKey(namespace)).idempotency_key;
  const receipt = await client.write(namespace, stale);
  assert.equal(receipt.skipped, 1);
  assert.deepEqual(await client.write(namespace, stale), receipt);
});

test("deleting a namespace the writer holds nothing of is a no-op", async () => {
  // A namespace is named by its path, and a deletion that finds nothing to remove is done: it is
  // what lets an interrupted deletion be run again. `fyrr writer serve` deletes the namespace it
  // is configured for, `main` here, only after the lease of its writer has expired, which takes a
  // minute: that deletion is not tested.
  assert.deepEqual(await admin().deleteNamespace(freshNamespace()), { deleted: true });
});
