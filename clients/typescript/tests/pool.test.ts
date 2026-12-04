// One socket per origin: a write waits for the socket a read is using, and gets it once the read
// is answered. The socket was connected before it was handed over.

import assert from "node:assert/strict";
import http from "node:http";
import type { AddressInfo } from "node:net";
import { test } from "node:test";
import { setTimeout as delay } from "node:timers/promises";

// Read when the client module makes its agents.
(http.Agent as unknown as { defaultMaxSockets: number }).defaultMaxSockets = 1;
const { Client, nodeTransport } = await import("../src/index.ts");

test("a write handed a busy keep-alive socket that gets no answer is not repeated", async () => {
  let posts = 0;
  const server = http.createServer((request, response) => {
    request.resume();
    if (request.method === "POST") {
      posts++;
      return;
    }
    setTimeout(() => response.end('{"namespaces":[]}'), 30);
  });
  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
  const url = `http://127.0.0.1:${(server.address() as AddressInfo).port}`;
  let attempts = 0;
  const client = new Client({
    readerUrl: url,
    writerUrl: url,
    apiKey: "k",
    timeoutMs: 250,
    maxRetries: 1,
    backoffMs: 0,
    transport: (request) => {
      if (request.method === "POST") attempts++;
      return nodeTransport(request);
    },
  });
  try {
    const read = client.listNamespaces();
    await delay(10);
    await assert.rejects(client.write("ns", { upserts: [] }), { name: "TimeoutError" });
    await read;
    assert.equal(attempts, 1);
    assert.equal(posts, 1);
  } finally {
    server.closeAllConnections();
    server.close();
  }
});
