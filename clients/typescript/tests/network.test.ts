// The client over real sockets and its default transport, against small local HTTP servers.

import assert from "node:assert/strict";
import { execFile } from "node:child_process";
import { createServer, type IncomingMessage, type Server, type ServerResponse } from "node:http";
import { createServer as createTlsServer } from "node:https";
import { createServer as createSocketServer } from "node:net";
import { mkdtemp, readFile, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { promisify } from "node:util";
import { gzipSync } from "node:zlib";
import type { AddressInfo } from "node:net";
import { test } from "node:test";

import { Client, FyrrError, nodeTransport, type Transport } from "../src/index.ts";

type Handler = (request: IncomingMessage, response: ServerResponse) => void;

async function serve(handler: Handler): Promise<{ url: string; server: Server; connections: () => number }> {
  let connections = 0;
  const server = createServer(handler);
  server.on("connection", () => connections++);
  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
  return { url: `http://127.0.0.1:${(server.address() as AddressInfo).port}`, server, connections: () => connections };
}

/** The default transport, counting its calls. */
function counting(): { transport: Transport; calls: () => number } {
  let calls = 0;
  return {
    transport: (request) => {
      calls++;
      return nodeTransport(request);
    },
    calls: () => calls,
  };
}

const answer = (response: ServerResponse, body: unknown) => {
  response.setHeader("Content-Type", "application/json");
  response.end(JSON.stringify(body));
};

const WRITE = { upserts: [{ id: "a", text: "t" }] };

/** The content types of the TLS records in `data`, each record's 5-byte header read in turn. */
function recordTypes(data: Buffer): number[] {
  const types: number[] = [];
  for (let offset = 0; offset + 5 <= data.length; offset += 5 + data.readUInt16BE(offset + 3)) {
    types.push(data[offset]!);
  }
  return types;
}

/** An HTTPS server with a certificate made for the test; the client accepts any certificate. */
async function serveTls(handler: Handler): Promise<{ url: string; server: Server; close: () => void }> {
  const directory = await mkdtemp(join(tmpdir(), "fyrr-tls-"));
  const key = join(directory, "key.pem");
  const cert = join(directory, "cert.pem");
  await promisify(execFile)("openssl", [
    "req", "-x509", "-newkey", "rsa:2048", "-nodes", "-keyout", key, "-out", cert,
    "-days", "1", "-subj", "/CN=127.0.0.1",
  ]);
  const server = createTlsServer({ key: await readFile(key), cert: await readFile(cert) }, handler);
  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
  const previous = process.env.NODE_TLS_REJECT_UNAUTHORIZED;
  process.env.NODE_TLS_REJECT_UNAUTHORIZED = "0";
  return {
    url: `https://127.0.0.1:${(server.address() as AddressInfo).port}`,
    server: server as unknown as Server,
    close: () => {
      if (previous === undefined) delete process.env.NODE_TLS_REJECT_UNAUTHORIZED;
      else process.env.NODE_TLS_REJECT_UNAUTHORIZED = previous;
      server.closeAllConnections();
      server.close();
      void rm(directory, { recursive: true, force: true });
    },
  };
}

test("requests reuse one connection and carry no Origin header", async () => {
  const origins: (string | undefined)[] = [];
  const { url, server, connections } = await serve((request, response) => {
    origins.push(request.headers.origin);
    answer(response, { hits: [] });
  });
  try {
    const client = new Client({ readerUrl: url, apiKey: "k" });
    for (let n = 0; n < 20; n++) await client.query("ns", {});
    assert.equal(connections(), 1);
    assert.deepEqual(origins, new Array(20).fill(undefined));
  } finally {
    server.closeAllConnections();
    server.close();
  }
});

test("a write to a refused connection is retried: it was never sent", async () => {
  const { url, server } = await serve(() => undefined);
  const port = new URL(url).port;
  await new Promise((resolve) => server.close(resolve));
  const counter = counting();
  const client = new Client({
    readerUrl: url,
    writerUrl: `http://127.0.0.1:${port}`,
    apiKey: "k",
    transport: counter.transport,
    maxRetries: 2,
    backoffMs: 1,
  });
  await assert.rejects(client.write("ns", WRITE), Error);
  assert.equal(counter.calls(), 3);
});

test("a connection dropped after the request was sent is retried for a read, not for a write", async () => {
  const { url, server } = await serve((request) => request.socket.destroy());
  try {
    const counter = counting();
    const client = new Client({
      readerUrl: url,
      writerUrl: url,
      apiKey: "k",
      transport: counter.transport,
      maxRetries: 2,
      backoffMs: 1,
    });
    await assert.rejects(client.write("ns", WRITE), Error);
    assert.equal(counter.calls(), 1);
    await assert.rejects(client.query("ns", {}), Error);
    assert.equal(counter.calls(), 1 + 3);
  } finally {
    server.closeAllConnections();
    server.close();
  }
});

test("a request that gets no answer times out: a read is retried, a write is not", async () => {
  const { url, server } = await serve(() => undefined);
  try {
    const counter = counting();
    const client = new Client({
      readerUrl: url,
      writerUrl: url,
      apiKey: "k",
      transport: counter.transport,
      timeoutMs: 100,
      maxRetries: 1,
      backoffMs: 1,
    });
    const timeout = (error: unknown) => error instanceof DOMException && error.name === "TimeoutError";
    await assert.rejects(client.write("ns", WRITE), timeout);
    assert.equal(counter.calls(), 1);
    await assert.rejects(client.query("ns", {}), timeout);
    assert.equal(counter.calls(), 1 + 2);
  } finally {
    server.closeAllConnections();
    server.close();
  }
});

test("a 421 answer is raised, and the request is sent once", async () => {
  // The `fetch` of Node.js repeats a request after a 421 by itself, a write and a deletion too.
  let received = 0;
  const { url, server } = await serve((request, response) => {
    request.resume();
    received++;
    response.statusCode = 421;
    answer(response, { error: "misdirected" });
  });
  try {
    const client = new Client({ readerUrl: url, writerUrl: url, apiKey: "k", maxRetries: 0 });
    const misdirected = (error: unknown) => error instanceof FyrrError && error.status === 421;
    await assert.rejects(client.write("ns", { ...WRITE, conditions: { a: { field: "v", op: "lt", value: 2 } } }), misdirected);
    assert.equal(received, 1);
    await assert.rejects(client.deleteNamespace("ns"), misdirected);
    assert.equal(received, 2);
    await assert.rejects(client.query("ns", {}), misdirected);
    assert.equal(received, 3);
  } finally {
    server.closeAllConnections();
    server.close();
  }
});

test("request numbers are finite, explicit null survives and bigint stays exact", async () => {
  let body = "";
  const { url, server } = await serve((request, response) => {
    request.setEncoding("utf8");
    request.on("data", (chunk: string) => (body += chunk));
    request.on("end", () =>
      response.end('{"upserted":9007199254740993,"deleted":-9007199254740993,"skipped":7,"ratio":0.5,"huge":1e300,"list":[18446744073709551615]}'),
    );
  });
  try {
    const client = new Client({ readerUrl: url, writerUrl: url, apiKey: "k" });
    for (const rating of [NaN, Infinity, -Infinity]) {
      await assert.rejects(client.write("ns", { patches: [{ id: "a", rating }] }), /finite/);
      await assert.rejects(client.write("ns", { delete_where: { field: "rating", op: "eq", value: rating } }), /finite/);
      await assert.rejects(client.write("ns", { upserts: [{ id: "a", k: 3n, nested: [rating] }] }), /finite/);
    }
    assert.equal(body, "");
    const row = { id: "a", text: "t", rating: null, big: 9007199254740993n, small: 7n, nested: [{ n: -9007199254740993n }] };
    const written = (await client.write("ns", { upserts: [row] })) as unknown as Record<string, unknown>;
    assert.equal(body, '{"upserts":[{"id":"a","text":"t","rating":null,"big":9007199254740993,"small":7,"nested":[{"n":-9007199254740993}]}]}');
    assert.deepEqual(written, {
      upserted: 9007199254740993n,
      deleted: -9007199254740993n,
      skipped: 7,
      ratio: 0.5,
      huge: 1e300,
      list: [18446744073709551615n],
    });
  } finally {
    server.closeAllConnections();
    server.close();
  }
});

test("an answer without a long integer parses to the same values, and one with it keeps it exact", async () => {
  // Long fractions and exponents are not integers; a long digit run inside a string
  // only takes the slower path. Each answer, as main's reviver reads it.
  const answers = [
    '{"vector":[0.12345678901234567,-0.98765432109876543,1.2345678901234567e-7],"n":1234567890123456,"e":1e+1234567890123456}',
    '{"id":"12345678901234567890","digest":"sha256:0123456789012345678901234567890123456789","n":9007199254740993}',
    '{"vector":[0.12345678901234567],"nested":[{"deep":[-18446744073709551615]}],"safe":9007199254740991}',
    // Alone in their answers: a negative one, and 2^53, the smallest beyond a
    // `number`, with exactly 16 digits.
    '{"n":-9007199254740993}',
    '{"n":9007199254740992}',
  ];
  const expected = [
    { vector: [0.12345678901234567, -0.98765432109876543, 1.2345678901234567e-7], n: 1234567890123456, e: Infinity },
    { id: "12345678901234567890", digest: "sha256:0123456789012345678901234567890123456789", n: 9007199254740993n },
    { vector: [0.12345678901234567], nested: [{ deep: [-18446744073709551615n] }], safe: 9007199254740991 },
    { n: -9007199254740993n },
    { n: 9007199254740992n },
  ];
  let next = 0;
  const { url, server } = await serve((_request, response) => response.end(answers[next++]));
  try {
    const client = new Client({ readerUrl: url, apiKey: "k" });
    for (const value of expected) assert.deepEqual(await client.query("ns", {}), value);
  } finally {
    server.closeAllConnections();
    server.close();
  }
});

test("a compressed answer is refused with a clear error, once", async () => {
  const accepted: (string | undefined)[] = [];
  const { url, server } = await serve((request, response) => {
    accepted.push(request.headers["accept-encoding"]);
    response.setHeader("Content-Encoding", "gzip");
    response.end(gzipSync('{"hits":[]}'));
  });
  try {
    const client = new Client({ readerUrl: url, apiKey: "k" });
    await assert.rejects(client.query("ns", {}), /Content-Encoding gzip/);
    assert.deepEqual(accepted, ["identity"]);
  } finally {
    server.closeAllConnections();
    server.close();
  }
});

test("a 101 answer fails the request instead of hanging it", async () => {
  let received = 0;
  const server = createSocketServer((socket) => {
    socket.on("data", () => {
      received++;
      socket.write("HTTP/1.1 101 Switching Protocols\r\nUpgrade: x\r\nConnection: Upgrade\r\n\r\n");
    });
    socket.on("error", () => undefined);
  });
  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
  try {
    const url = `http://127.0.0.1:${(server.address() as AddressInfo).port}`;
    const client = new Client({ readerUrl: url, apiKey: "k", timeoutMs: 5000 });
    await assert.rejects(client.query("ns", {}), /switch protocols/);
    assert.equal(received, 1);
  } finally {
    server.close();
  }
});

test("NODE_DEBUG=http does not print the key", async () => {
  const secret = "fyrr_key_debug_secret";
  const { url, server } = await serve((request, response) => {
    request.resume();
    answer(response, { hits: [] });
  });
  try {
    const entry = new URL("../src/index.ts", import.meta.url).href;
    const script = `import { Client } from ${JSON.stringify(entry)};
      await new Client({ readerUrl: ${JSON.stringify(url)}, apiKey: ${JSON.stringify(secret)} }).query("ns", {});`;
    const { stdout, stderr } = await promisify(execFile)(
      process.execPath,
      ["--input-type=module", "-e", script],
      { env: { ...process.env, NODE_DEBUG: "http" } },
    );
    assert.ok(stderr.includes("HTTP"), "the debug output is on"); // so the check below can fail
    assert.ok(!(stdout + stderr).includes(secret), stderr);
  } finally {
    server.closeAllConnections();
    server.close();
  }
});

test("a timeout the default transport cannot keep is refused before any request", async () => {
  let received = 0;
  const { url, server } = await serve((request, response) => {
    request.resume();
    received++;
    answer(response, { hits: [] });
  });
  const warnings: Error[] = [];
  const warn = (warning: Error) => warnings.push(warning);
  process.on("warning", warn);
  try {
    const outOfRange = { name: "RangeError", code: "ERR_OUT_OF_RANGE" };
    for (const timeoutMs of [1.5, 2 ** 31, 2 ** 32 - 1, 2 ** 32]) {
      // The client with the default transport refuses it at construction.
      assert.throws(() => new Client({ readerUrl: url, apiKey: "k", timeoutMs }), outOfRange);
      // A transport that wraps `nodeTransport` is the caller's: the client takes the value, and
      // `nodeTransport` refuses it once, without a request and without a retry.
      const counter = counting();
      const client = new Client({ readerUrl: url, apiKey: "k", transport: counter.transport, timeoutMs });
      await assert.rejects(client.query("ns", {}), outOfRange);
      assert.equal(counter.calls(), 1);
      await assert.rejects(
        nodeTransport({ url: `${url}/v1/namespaces`, method: "GET", headers: {}, body: undefined, timeoutMs }),
        outOfRange,
      );
    }
    assert.equal(received, 0);
    for (const timeoutMs of [2 ** 31 - 1, 30_000, undefined]) {
      const counter = counting();
      const client = new Client({ readerUrl: url, apiKey: "k", transport: counter.transport, timeoutMs });
      assert.deepEqual((await client.query("ns", {})).hits, []);
      assert.equal(counter.calls(), 1);
    }
    assert.equal(received, 3);
    // `TimeoutOverflowWarning` is how Node.js says it replaced a delay with 1 ms.
    await new Promise((resolve) => setImmediate(resolve));
    assert.deepEqual(warnings, []);
  } finally {
    process.off("warning", warn);
    server.closeAllConnections();
    server.close();
  }
});

test("a connection that is not made in time is a connect timeout: a write is retried", async () => {
  // The server takes the TCP connection and never answers the TLS handshake, so no request is
  // ever sent: the write is repeated, and fails as a connect timeout.
  const received: Buffer[] = [];
  const server = createSocketServer((socket) => socket.on("data", (chunk: Buffer) => received.push(chunk)));
  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
  const url = `https://127.0.0.1:${(server.address() as AddressInfo).port}`;
  try {
    const counter = counting();
    const client = new Client({
      readerUrl: url,
      writerUrl: url,
      apiKey: "k",
      transport: counter.transport,
      timeoutMs: 200,
      maxRetries: 1,
      backoffMs: 1,
    });
    await assert.rejects(client.write("ns", WRITE), { code: "ETIMEDOUT", syscall: "connect" });
    assert.equal(counter.calls(), 2);
    // Only handshake records reached the server, no application data (TLS record type 23).
    assert.deepEqual(recordTypes(Buffer.concat(received)).filter((type) => type === 23), []);
  } finally {
    server.close();
  }
});

test("a write over https that gets no answer after the handshake is not repeated", async () => {
  let posts = 0;
  const tls = await serveTls((request) => {
    request.resume();
    posts++;
  });
  try {
    const counter = counting();
    const client = new Client({
      readerUrl: tls.url,
      writerUrl: tls.url,
      apiKey: "k",
      transport: counter.transport,
      timeoutMs: 300,
      maxRetries: 2,
      backoffMs: 1,
    });
    await assert.rejects(client.write("ns", WRITE), { name: "TimeoutError" });
    assert.equal(counter.calls(), 1);
    assert.equal(posts, 1);
  } finally {
    tls.close();
  }
});

test("a write on a kept-alive socket that gets no answer is not repeated", async () => {
  let posts = 0;
  const { url, server, connections } = await serve((request, response) => {
    request.resume();
    if (request.method === "POST") {
      posts++;
      return;
    }
    answer(response, { namespaces: [] });
  });
  try {
    const counter = counting();
    const client = new Client({
      readerUrl: url,
      writerUrl: url,
      apiKey: "k",
      transport: counter.transport,
      timeoutMs: 300,
      maxRetries: 2,
      backoffMs: 1,
    });
    await client.listNamespaces();
    await assert.rejects(client.write("ns", WRITE), { name: "TimeoutError" });
    assert.equal(counter.calls(), 2);
    assert.equal(posts, 1);
    assert.equal(connections(), 1);
  } finally {
    server.closeAllConnections();
    server.close();
  }
});

test("a namespace deletion waits for its connection no longer than the client timeout", { timeout: 10_000 }, async () => {
  // The server never answers the TLS handshake: the deletion is not sent, and each attempt gives
  // up after the client timeout, not after the deletion's long wait for its answer.
  const server = createSocketServer(() => undefined);
  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
  const url = `https://127.0.0.1:${(server.address() as AddressInfo).port}`;
  try {
    const counter = counting();
    const client = new Client({
      readerUrl: url,
      writerUrl: url,
      apiKey: "k",
      transport: counter.transport,
      timeoutMs: 200,
      maxRetries: 1,
      backoffMs: 1,
    });
    const started = Date.now();
    await assert.rejects(client.deleteNamespace("ns"), { code: "ETIMEDOUT", syscall: "connect" });
    assert.equal(counter.calls(), 2);
    assert.ok(Date.now() - started < 5_000);
  } finally {
    server.close();
  }
});
