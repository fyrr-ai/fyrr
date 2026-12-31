// Client of the fyrr HTTP API, for server runtimes: it uses `node:http` and `node:https`.

import http from "node:http";
import https from "node:https";

import type {
  AggregateOutput,
  AggregateRequest,
  Consistency,
  DeleteNamespaceResponse,
  DocumentKey,
  FetchOutput,
  FetchRequest,
  Filter,
  NamespaceList,
  NamespaceReport,
  PatchNamespaceRequest,
  PatchNamespaceResponse,
  QueryRequest,
  RecallOutput,
  RecallRequest,
  SearchHit,
  SearchOutput,
  UpsertRow,
  WriteCondition,
  WriteKey,
  WriteRequest,
  WriteResponse,
} from "./models.ts";

// Longer than the 10 s default deadline of a read (`deadline_ms`), so the server answers
// `408 deadline_exceeded` before the client gives up. A request with a longer `deadline_ms`
// needs a longer `timeoutMs`.
export const DEFAULT_TIMEOUT_MS = 30_000;
// The writer answers a namespace deletion after it waited out the namespace lease twice
// (`LEASE_TTL`, 60 s, in crates/fyrr-core/src/limits.rs): the request waits at least this long.
const DELETE_TIMEOUT_MS = 150_000;
// The longest timeout a Node.js timer keeps: `AbortSignal.timeout`, which `nodeTransport` uses,
// refuses a fraction and a value above 2^32 - 1, and fires after 1 ms for one above 2^31 - 1
// (Node.js 22 and 24).
const MAX_NODE_TIMEOUT_MS = 2 ** 31 - 1;
// The server asks for 60 s after a `429`; a larger `Retry-After` is raised, not waited for.
const MAX_RETRY_AFTER_MS = 120_000;
const MAX_BACKOFF_MS = 30_000;
// A request that failed with one of these codes in one of these system calls never reached the
// server. The code alone is not enough: Linux also reports EHOSTUNREACH, ENETUNREACH and
// ETIMEDOUT from `read` on a live connection, after the request was written. `nodeTransport`
// reports a connection, TLS included, not made within the timeout as ETIMEDOUT from `connect`.
const UNSENT_CODES = new Set(["ECONNREFUSED", "ENOTFOUND", "EAI_AGAIN", "EHOSTUNREACH", "ENETUNREACH", "ETIMEDOUT"]);
const UNSENT_CALLS = new Set(["connect", "getaddrinfo"]);
// A request that is wrong, not unlucky: a repeat fails the same way.
const PERMANENT_CODES = new Set([
  "ERR_INVALID_URL",
  "ERR_INVALID_PROTOCOL",
  "ERR_INVALID_CHAR",
  "ERR_INVALID_HTTP_TOKEN",
  "ERR_UNESCAPED_CHARACTERS",
  "ERR_HTTP_INVALID_HEADER_VALUE",
  "ERR_FYRR_UNSUPPORTED_ANSWER",
]);
// A certificate that does not verify does not verify the next time: TLS errors are permanent.
const TLS_CODE = /^(ERR_TLS_|CERT_|UNABLE_TO_|DEPTH_ZERO_|SELF_SIGNED_|HOSTNAME_MISMATCH)/;

/** An error answer: `{"error": "<code>"}` of the API. */
export class FyrrError extends Error {
  readonly status: number;
  readonly code: string | undefined;
  /** The `Retry-After` of the answer, in milliseconds. */
  readonly retryAfterMs: number | undefined;

  constructor(status: number, code?: string, retryAfterMs?: number) {
    super(code === undefined ? String(status) : `${status} ${code}`);
    this.name = "FyrrError";
    this.status = status;
    this.code = code;
    this.retryAfterMs = retryAfterMs;
  }
}

export interface ClientOptions {
  /** Base URL of the reader: namespace reads and prewarming. */
  readerUrl: string;
  /**
   * Base URL of the administration listener of `fyrr writer serve`: writes, freezes, thaws
   * and deletion. Leave it out for a reader-only deployment.
   */
  writerUrl?: string;
  /** An API key or an OIDC access token. */
  apiKey: string;
  /**
   * Per attempt, in milliseconds; at least 1. With the default transport, a whole number up to
   * 2,147,483,647 (about 24.8 days). Default 30,000.
   */
  timeoutMs?: number;
  /** Retries after the first attempt. Default 3. */
  maxRetries?: number;
  /** The first wait before a retry, in milliseconds; it doubles with each attempt. Default 500. */
  backoffMs?: number;
  /** Sends one request, once, instead of `node:http`: for a proxy of your own, or a test. */
  transport?: Transport;
}

export interface TransportRequest {
  url: string;
  method: string;
  headers: Record<string, string>;
  body: string | undefined;
  timeoutMs: number;
  /**
   * The longest wait for the connection, TLS included, when it is shorter than `timeoutMs`:
   * a namespace deletion waits long for its answer, not for its connection.
   */
  connectTimeoutMs?: number;
}

export interface TransportResponse {
  status: number;
  /** The `Retry-After` header, as sent. */
  retryAfter: string | undefined;
  text: string;
}

/**
 * Sends a request at most once and answers with the whole response, or throws. It never repeats
 * a request: the retry policy of the client does.
 */
export type Transport = (request: TransportRequest) => Promise<TransportResponse>;

export interface IterNamespacesOptions {
  /** Names per page, from 1 to 1000. Iterators default to 1000. */
  pageSize?: number;
}

export interface ListNamespacesOptions extends IterNamespacesOptions {
  /** The previous page's next_cursor. Repeat its prefix and pageSize. */
  cursor?: string;
}

export interface IterDocumentsOptions {
  filter?: Filter;
  /** Documents per query, at most 1000. Default 1000. */
  pageSize?: number;
  consistency?: Consistency;
}

// "all": a read, repeated on every failure the policy names. "unsent": a change, repeated only
// when it provably did not reach the server (a failed connect). "none": never repeated.
type Retry = "all" | "unsent" | "none";

interface Route {
  service: "reader" | "writer";
  method: "GET" | "POST" | "PATCH" | "DELETE";
  path: string;
  body?: unknown;
  retry: Retry;
  emptyAccepted?: boolean;
  /** When the route needs another timeout than the client's. */
  timeoutMs?: number;
}

/**
 * A client of the fyrr HTTP API. Connections are reused: the clients of a process share
 * keep-alive agents, so there is nothing to close.
 *
 * A read is retried on a connection error, a timeout and 408, 429 and 5xx, up to `maxRetries`
 * times, after `backoffMs` doubling each time (jittered), or after the server's `Retry-After`.
 * Writer requests may have applied whatever the answer says, so they are
 * retried only when the connection, TLS included, could not be made (nothing was sent); a
 * write with `conditions` is never retried. Repeat those yourself when you know that it is safe.
 * A namespace deletion waits at least 150,000 ms.
 */
export class Client {
  // Private fields stay out of `console.log`, `util.inspect` and `JSON.stringify`: the key too.
  readonly #urls: { reader: string; writer: string | undefined };
  readonly #authorization: string;
  readonly #transport: Transport;
  readonly #timeoutMs: number;
  readonly #maxRetries: number;
  readonly #backoffMs: number;

  constructor(options: ClientOptions) {
    this.#urls = {
      reader: checkedUrl("readerUrl", options.readerUrl),
      writer: options.writerUrl === undefined ? undefined : checkedUrl("writerUrl", options.writerUrl),
    };
    this.#authorization = `Bearer ${checkedKey(options.apiKey)}`;
    this.#transport = options.transport ?? nodeTransport;
    const timeoutMs = options.timeoutMs ?? DEFAULT_TIMEOUT_MS;
    this.#timeoutMs =
      this.#transport === nodeTransport ? checkedNodeTimeout(timeoutMs) : checkedNumber("timeoutMs", timeoutMs, 1);
    this.#maxRetries = checkedNumber("maxRetries", options.maxRetries ?? 3, 0, true);
    this.#backoffMs = checkedNumber("backoffMs", options.backoffMs ?? 500, 0);
  }

  /** List up to 10,000 names in name order or request one page in storage order. */
  async listNamespaces(prefix?: string, { pageSize, cursor }: ListNamespacesOptions = {}): Promise<NamespaceList> {
    const params = new URLSearchParams();
    if (prefix) params.set("prefix", prefix);
    if (pageSize !== undefined) params.set("page_size", String(checkedNumber("pageSize", pageSize, 1, true, 1000)));
    if (cursor !== undefined) {
      if (pageSize === undefined) throw new TypeError("cursor requires pageSize");
      params.set("cursor", cursor);
    }
    const query = params.size ? `?${params}` : "";
    return this.#send({ service: "reader", method: "GET", path: `/v1/namespaces${query}`, retry: "all" });
  }

  /** Stream pages in storage order, including empty pages, keeping one page at a time. */
  async *iterNamespacePages(
    prefix = "",
    { pageSize = 1000 }: IterNamespacesOptions = {},
  ): AsyncGenerator<NamespaceList, void, undefined> {
    let cursor: string | undefined;
    do {
      const page = await this.listNamespaces(prefix, { pageSize, cursor });
      cursor = page.next_cursor ?? undefined;
      yield page;
    } while (cursor !== undefined);
  }

  /** Buffer all matching names and yield them in name order. */
  async *iterNamespaces(
    prefix = "",
    options: IterNamespacesOptions = {},
  ): AsyncGenerator<string, void, undefined> {
    const names: string[] = [];
    for await (const page of this.iterNamespacePages(prefix, options)) {
      names.push(...page.namespaces);
    }
    yield* names.sort();
  }

  describeNamespace(namespace: string): Promise<NamespaceReport> {
    return this.#send({ service: "reader", method: "GET", path: namespacePath(namespace), retry: "all" });
  }

  deleteNamespace(namespace: string): Promise<DeleteNamespaceResponse> {
    return this.#send({
      service: "writer",
      method: "DELETE",
      path: namespacePath(namespace),
      body: { namespace },
      retry: "unsent",
      timeoutMs: Math.max(this.#timeoutMs, DELETE_TIMEOUT_MS),
    });
  }

  patchNamespace(namespace: string, request: PatchNamespaceRequest): Promise<PatchNamespaceResponse> {
    return this.#send({
      service: "writer",
      method: "PATCH",
      path: namespacePath(namespace),
      body: request,
      retry: "unsent",
    });
  }

  query(namespace: string, request: QueryRequest): Promise<SearchOutput> {
    return this.#read(namespace, "query", request);
  }

  fetch(namespace: string, request: FetchRequest): Promise<FetchOutput> {
    return this.#read(namespace, "fetch", request);
  }

  aggregate(namespace: string, request: AggregateRequest): Promise<AggregateOutput> {
    return this.#read(namespace, "aggregate", request);
  }

  recall(namespace: string, request: RecallRequest): Promise<RecallOutput> {
    return this.#read(namespace, "recall", request);
  }

  /** Request background warming. Acceptance does not mean the namespace is warm. */
  prewarm(namespace: string): Promise<void> {
    return this.#read(namespace, "prewarm");
  }

  #read<T>(namespace: string, operation: string, body?: unknown): Promise<T> {
    return this.#send({
      service: "reader",
      method: "POST",
      path: `${namespacePath(namespace)}/${operation}`,
      body,
      retry: "all",
      emptyAccepted: operation === "prewarm",
    });
  }

  issueWriteKey(namespace: string): Promise<WriteKey> {
    return this.#send({
      service: "writer",
      method: "POST",
      path: `${namespacePath(namespace)}/write-key`,
      retry: "unsent",
    });
  }

  write(namespace: string, request: WriteRequest): Promise<WriteResponse> {
    return this.#send({
      service: "writer",
      method: "POST",
      path: `${namespacePath(namespace)}/documents`,
      body: request,
      // A write that sets `conditions` tests the stored documents when it is applied, so a
      // repeat after a lost answer can decide differently: the caller decides. An empty
      // `conditions` sets none, as the server reads it.
      retry: Object.keys(request.conditions ?? {}).length > 0 ? "none" : "unsent",
    });
  }

  /** Every document the key may read that passes `filter`, once, by the document key. */
  async *iterDocuments(
    namespace: string,
    options: IterDocumentsOptions = {},
  ): AsyncGenerator<SearchHit, void, undefined> {
    const { filter, pageSize = 1000, consistency } = options;
    if (filter) checkScanFilter(filter);
    let after: DocumentKey | undefined;
    for (;;) {
      const { hits } = await this.query(namespace, scanRequest(after, filter, pageSize, consistency));
      const last = hits.at(-1);
      if (last === undefined) return;
      // The key is read before the caller gets the hits, which it may change.
      after = { source_id: last.source_id, root_id: last.root_id };
      yield* hits;
    }
  }

  async #send<T>(route: Route): Promise<T> {
    const base = this.#urls[route.service];
    if (base === undefined) throw new Error(`this client has no ${route.service}Url`);
    const headers: Record<string, string> = { Authorization: this.#authorization };
    let body: string | undefined;
    if (route.body !== undefined) {
      headers["Content-Type"] = "application/json";
      body = JSON.stringify(route.body, serialize);
    }
    for (let attempt = 0; ; attempt++) {
      let response: TransportResponse | undefined;
      let failure: unknown;
      try {
        response = await this.#transport({
          url: base + route.path,
          method: route.method,
          headers,
          body,
          timeoutMs: route.timeoutMs ?? this.#timeoutMs,
          ...(route.timeoutMs === undefined ? {} : { connectTimeoutMs: this.#timeoutMs }),
        });
      } catch (error) {
        failure = error;
      }
      const delay = this.#retryDelay(route.retry, attempt, response, failure);
      if (delay === undefined) {
        if (response === undefined) throw failure;
        if (route.emptyAccepted && response.status === 202 && response.text === "") return undefined as T;
        return decode(response) as T;
      }
      await new Promise((resolve) => setTimeout(resolve, delay));
    }
  }

  /** Milliseconds to wait before the next attempt, or undefined when the outcome is final. */
  #retryDelay(
    retry: Retry,
    attempt: number,
    response: TransportResponse | undefined,
    failure: unknown,
  ): number | undefined {
    if (retry === "none" || attempt >= this.#maxRetries) return undefined;
    if (response === undefined) {
      if (isPermanent(failure) || (retry === "unsent" && !isUnsent(failure))) return undefined;
    } else if (retry !== "all" || !(response.status === 408 || response.status === 429 || response.status >= 500)) {
      // An answer to a change does not prove that it was not applied: a proxy may send a 429 or
      // a 5xx after the writer took the request. Only a read repeats on one.
      return undefined;
    }
    const wait = response && retryAfterMs(response.retryAfter);
    if (wait !== undefined) {
      // A longer wait is the caller's to make: raise the answer, which has `retryAfterMs`.
      return wait <= MAX_RETRY_AFTER_MS ? wait : undefined;
    }
    const delay = Math.min(this.#backoffMs * 2 ** attempt, MAX_BACKOFF_MS);
    return delay / 2 + Math.random() * (delay / 2);
  }
}

/** Group ready upserts in order. Send each request separately and wait for its answer. */
export function* upsertBatches(
  rows: Iterable<UpsertRow>,
  { maxRows = 1000, maxBytes = 8 * 1024 * 1024, conditions }: {
    maxRows?: number;
    maxBytes?: number;
    conditions?: WriteRequest["conditions"];
  } = {},
): Generator<WriteRequest> {
  checkedNumber("maxRows", maxRows, 1, true, 50_000);
  checkedNumber("maxBytes", maxBytes, 1, true, 256 * 1024 * 1024);

  let upserts: UpsertRow[] = [];
  const seen = new Set<string>();
  const filters = new Map<string, WriteCondition>();
  let size = 0;

  function take(): WriteRequest {
    const result: WriteRequest = { upserts };
    if (filters.size) result.conditions = Object.fromEntries(filters);
    upserts = [];
    seen.clear();
    filters.clear();
    return result;
  }

  for (const source of rows) {
    // An iterator can refill the same row, including its vector, on every step.
    const row = structuredClone(source);
    const { id } = row;
    let condition: WriteCondition | undefined;
    if (conditions && Object.hasOwn(conditions, id)) {
      condition = structuredClone(conditions[id]);
      if (condition == null) throw new TypeError("an upsert condition cannot be null or undefined");
    }
    const rowBytes = Buffer.byteLength(JSON.stringify(row, serialize));
    if (rowBytes > 1024 * 1024) {
      let counted = rowBytes;
      for (const section of Array.isArray(row.sections) ? row.sections : []) {
        const text = section?.text;
        if (typeof text !== "string" || !text || text.includes("\0") || Buffer.byteLength(text) > 16 * 1024) {
          throw new RangeError("section text must be 1 byte to 16 KiB without NUL");
        }
        counted -= Buffer.byteLength(JSON.stringify(text)) - 2; // Both JSON quotes count toward the row limit.
      }
      if (counted > 1024 * 1024) throw new RangeError("upsert row exceeds 1 MiB excluding section text");
    }

    // Count the compact JSON delimiters once, without re-encoding earlier rows.
    let single = '{"upserts":[]}'.length + rowBytes;
    let combined = size + 1 + rowBytes;
    if (condition !== undefined) {
      const entry = Buffer.byteLength(JSON.stringify({ [id]: condition }, serialize)) - 2; // omit braces
      const header = ',"conditions":{}'.length;
      single += header + entry;
      combined += (filters.size ? 1 : header) + entry;
    }
    if (single > maxBytes) throw new RangeError("one upsert with its condition exceeds maxBytes");
    if (seen.size && (seen.has(id) || combined > maxBytes)) yield take();
    size = seen.size ? combined : single;
    upserts.push(row);
    if (condition !== undefined) filters.set(id, condition);
    seen.add(id);
    if (seen.size === maxRows) yield take();
  }
  if (seen.size) yield take();
}

function checkedUrl(name: string, value: string): string {
  let url: URL;
  try {
    url = new URL(value);
  } catch {
    throw new TypeError(`${name} must be an http or https URL`);
  }
  if (url.protocol !== "http:" && url.protocol !== "https:") {
    throw new TypeError(`${name} must be an http or https URL`);
  }
  // A password in a URL would be shown by an error or a log; the key goes in `apiKey`.
  if (url.username || url.password || value.includes("?") || value.includes("#")) {
    throw new TypeError(`${name} must be a base URL without credentials, query or fragment`);
  }
  return value.replace(/\/+$/, "");
}

/** The key without the newline of the file it was read from; never echoed in an error. */
function checkedKey(apiKey: string): string {
  const key = apiKey.trim();
  if (!/^[\x21-\x7e]+$/.test(key)) {
    throw new TypeError("apiKey must be one token of printable ASCII, with no spaces");
  }
  return key;
}

function checkedNumber(name: string, value: number, min: number, integer = false, max = Infinity): number {
  if (!Number.isFinite(value) || value < min || value > max || (integer && !Number.isInteger(value))) {
    const range = max === Infinity ? `of at least ${min}` : `from ${min} to ${max}`;
    const message = `${name} must be a ${integer ? "whole " : ""}number ${range}`;
    throw Object.assign(new RangeError(message), { code: "ERR_OUT_OF_RANGE" });
  }
  return value;
}

/**
 * The refusal of a `timeoutMs` that `nodeTransport` cannot keep. A repeat is refused the same way,
 * so it is final; other `ERR_OUT_OF_RANGE` errors, such as a caller's transport reading a short
 * buffer, are retried as before.
 */
class NodeTimeoutError extends RangeError {
  readonly code = "ERR_OUT_OF_RANGE";
}

/** A `timeoutMs` that `nodeTransport` can keep. */
function checkedNodeTimeout(value: number): number {
  if (!Number.isInteger(value) || value < 1 || value > MAX_NODE_TIMEOUT_MS) {
    throw new NodeTimeoutError(`timeoutMs must be a whole number from 1 to ${MAX_NODE_TIMEOUT_MS}`);
  }
  return value;
}

/** Whether the connection could not be made, so the request was never sent. */
function isUnsent(failure: unknown): boolean {
  if (!(failure instanceof Error)) return false;
  const { code, syscall } = failure as { code?: unknown; syscall?: unknown };
  if (typeof code === "string" && UNSENT_CODES.has(code) && typeof syscall === "string" && UNSENT_CALLS.has(syscall)) {
    return true;
  }
  // An error may wrap the system error as its `cause`; several addresses make an AggregateError.
  if (failure instanceof AggregateError && failure.errors.length > 0 && failure.errors.every(isUnsent)) {
    return true;
  }
  return isUnsent(failure.cause);
}

function isPermanent(failure: unknown): boolean {
  if (failure instanceof NodeTimeoutError) return true;
  const code = (failure as { code?: unknown } | null)?.code;
  return typeof code === "string" && (PERMANENT_CODES.has(code) || TLS_CODE.test(code));
}

function retryAfterMs(header: string | undefined): number | undefined {
  const value = header?.trim();
  if (!value) return undefined;
  if (/^\d+(\.\d+)?$/.test(value)) return Number(value) * 1000;
  const date = Date.parse(value);
  return Number.isNaN(date) ? undefined : Math.max(0, date - Date.now());
}

function decode(response: TransportResponse): unknown {
  let body: unknown;
  let parsed = true;
  try {
    body = parse(response.text);
  } catch {
    parsed = false;
  }
  if (response.status >= 200 && response.status < 300) {
    if (!parsed) throw new FyrrError(response.status, "invalid_json");
    return body;
  }
  let code: unknown;
  if (typeof body === "object" && body !== null) {
    code = (body as { error?: unknown }).error;
  }
  throw new FyrrError(response.status, typeof code === "string" ? code : undefined, retryAfterMs(response.retryAfter));
}

/**
 * An integer token of 16 or more digits, outside a fraction and an exponent: every
 * integer a `number` cannot hold exactly has one. A string may hold such digits too,
 * which only takes the slower path.
 */
const LONG_INTEGER = /(?<![\d.eE+-])-?\d{16,}(?![\d.eE])/;

/** The answer as JSON. The reviver, which runs once per value, only when it can change one. */
function parse(text: string): unknown {
  return LONG_INTEGER.test(text) ? JSON.parse(text, revive as Parameters<typeof JSON.parse>[1]) : JSON.parse(text);
}

/** An integer that a `number` cannot hold exactly is a `bigint`; the text of the answer says. */
function revive(_key: string, value: unknown, context?: { source?: string }): unknown {
  if (
    typeof value === "number" &&
    !Number.isSafeInteger(value) &&
    context?.source !== undefined &&
    /^-?\d+$/.test(context.source)
  ) {
    return BigInt(context.source);
  }
  return value;
}

/** Preserve integers and refuse numbers that JSON would turn into a clearing null. */
function serialize(_key: string, value: unknown): unknown {
  if (typeof value === "number" && !Number.isFinite(value)) throw new TypeError("request numbers must be finite");
  return typeof value === "bigint" ? (JSON as unknown as RawJson).rawJSON(value.toString()) : value;
}

interface RawJson {
  rawJSON(text: string): unknown;
}

const agents = {
  "http:": new http.Agent({ keepAlive: true }),
  "https:": new https.Agent({ keepAlive: true }),
};

/**
 * The sockets whose connection, TLS included, was made. A keep-alive socket can be handed to a
 * waiting request while it is busy, without `reusedSocket`, after its `connect` was emitted: it
 * is connected whatever the request says.
 */
const connectedSockets = new WeakSet<object>();

/** One request over `node:http` or `node:https`, with no redirect and no retry of its own. */
export const nodeTransport: Transport = (request) =>
  new Promise((resolve, reject) => {
    const signal = AbortSignal.timeout(checkedNodeTimeout(request.timeoutMs));
    const url = new URL(request.url);
    const protocol = url.protocol === "https:" ? "https:" : "http:";
    const headers: Record<string, string> = { ...request.headers, "Accept-Encoding": "identity" };
    if (request.body !== undefined) headers["Content-Length"] = String(Buffer.byteLength(request.body));
    // Whether the connection is made, TLS included: until then nothing of the request is sent.
    let connected = false;
    let connectTimer: NodeJS.Timeout | undefined;
    const markConnected = () => {
      connected = true;
      clearTimeout(connectTimer);
    };
    const connectTimeout = (cause?: unknown) =>
      Object.assign(new Error(`connect ETIMEDOUT ${url.host}`, { cause }), {
        code: "ETIMEDOUT",
        syscall: "connect",
      });
    // A timeout destroys the request with an `AbortError`; the caller gets the `TimeoutError`,
    // or, before the connection was made, a connect timeout: the request was never sent.
    const fail = (error: unknown) => {
      clearTimeout(connectTimer);
      reject(!signal.aborted ? error : connected ? signal.reason : connectTimeout(signal.reason));
    };
    const refuse = (message: string) =>
      Object.assign(new Error(message), { code: "ERR_FYRR_UNSUPPORTED_ANSWER" });
    // The headers are set after the request is made: `NODE_DEBUG=http` prints its options,
    // and the key must not be in them.
    const outgoing = (protocol === "https:" ? https : http).request(
      url,
      { method: request.method, agent: agents[protocol], signal },
      (response) => {
        const encoding = response.headers["content-encoding"];
        if (encoding !== undefined && encoding.toLowerCase() !== "identity") {
          response.destroy();
          return fail(refuse(`the answer has Content-Encoding ${encoding}, which this client does not decode`));
        }
        response.setEncoding("utf8");
        let text = "";
        response.on("data", (chunk: string) => (text += chunk));
        response.on("error", fail);
        response.on("close", () => {
          if (!response.complete) return fail(new Error("the connection closed before the end of the answer"));
          const retryAfter = response.headers["retry-after"];
          resolve({ status: response.statusCode ?? 0, retryAfter, text });
        });
      },
    );
    const { connectTimeoutMs } = request;
    if (connectTimeoutMs !== undefined && connectTimeoutMs < request.timeoutMs) {
      connectTimer = setTimeout(() => {
        if (!connected) outgoing.destroy(connectTimeout());
      }, checkedNodeTimeout(connectTimeoutMs));
      connectTimer.unref();
    }
    outgoing.on("socket", (socket) => {
      // A socket that made its connection before is connected; a new one once its TCP
      // connection, and for https its TLS handshake, is done.
      if (connectedSockets.has(socket) || outgoing.reusedSocket) return markConnected();
      socket.once(protocol === "https:" ? "secureConnect" : "connect", () => {
        connectedSockets.add(socket);
        markConnected();
      });
    });
    for (const [name, value] of Object.entries(headers)) outgoing.setHeader(name, value);
    // A `101` hands the socket over: nothing here speaks another protocol, and a promise must not hang.
    outgoing.on("upgrade", (_response, socket) => {
      socket.destroy();
      fail(refuse("the server asked to switch protocols"));
    });
    outgoing.on("error", fail);
    outgoing.end(request.body);
  });

function namespacePath(namespace: string): string {
  return `/v1/namespaces/${encodeURIComponent(namespace)}`;
}

function checkScanFilter(tree: Filter): void {
  // The next page adds an outer AND and a five-node key comparison.
  let remaining = 64 - 6;
  function visit(node: Filter, depth: number): void {
    if (remaining-- === 0 || depth > 16) throw new RangeError("filter leaves too little room for pagination");
    if ("not" in node) visit(node.not, depth + 1);
    else if ("and" in node || "or" in node) {
      for (const child of "and" in node ? node.and : node.or) visit(child, depth + 1);
    }
  }
  visit(tree, 2);
}

/** The next page of a scan by the document key (docs/mcp-tools.md, Paging and scanning). */
function scanRequest(
  after: DocumentKey | undefined,
  filter: Filter | undefined,
  pageSize: number,
  consistency: Consistency | undefined,
): QueryRequest {
  const conditions: Filter[] = filter ? [filter] : [];
  if (after !== undefined) {
    const source = after.source_id;
    const root = after.root_id;
    conditions.push({
      or: [
        { field: "source_id", op: "gt", value: source },
        {
          and: [
            { field: "source_id", op: "eq", value: source },
            { field: "root_id", op: "gt", value: root },
          ],
        },
      ],
    });
  }
  const request: QueryRequest = {
    order_by: [
      { field: "source_id", direction: "asc" },
      { field: "root_id", direction: "asc" },
    ],
    output: "metadata",
    limit: pageSize,
  };
  if (conditions.length > 0) request.filter = conditions.length === 1 ? conditions[0] : { and: conditions };
  if (consistency) request.consistency = consistency;
  return request;
}
