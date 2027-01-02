// Typed requests and responses of the fyrr HTTP API.
//
// Generated from schemas/openapi.json by tools/generate-models.ts. Do not edit.

/** The body of `PATCH /v1/namespaces/{namespace}`: freezes the namespace or thaws it. */
export interface PatchNamespaceRequest {
  /** `true` refuses writes and connector syncs; `false` allows them again. */
  read_only: boolean;
}

/** The body of `DELETE /v1/namespaces/{namespace}`: the name, repeated. */
export interface DeleteNamespaceRequest {
  namespace: string;
}

/**
 * The body of `POST /v1/namespaces/{namespace}/query`: the arguments of the
 * `search` tool and the HTTP-only query options.
 */
export interface QueryRequest {
  /** Query text, 1-4096 UTF-8 bytes. Omit only for a filter-only listing with order=updated_at or order_by. */
  query?: string | null;
  /** Alternative to query: 2–16 queries, sharing filters and deadline. */
  queries?: string[] | null;
  /** Query vector of the namespace's dimensions, instead of an embedding of query. Without query the search is dense only and makes no embedding call. */
  vector?: number[] | null;
  /** Query vectors of a multi-vector `vector_attribute`, 1-32 of its dimensions, searched as one query. Not with vector. */
  vectors?: number[][] | null;
  /** Exact search: score every row that passes the filter and the caller's permissions instead of probing the index. Refused as invalid_argument when more rows pass than the bound of an exact search. */
  exact?: boolean | null;
  /** Named vector attribute the dense search reads; default the built-in `vector`. Text needs an attribute with `from`, else send `vector`. */
  vector_attribute?: string | null;
  /** Hits carrying text, at most `limit`; default all. Per query before deduplication; with `sub_queries` per sub-query and unbounded; with `fusion` over the fused ranking. Not with output metadata. */
  text_hits?: number | null;
  /** Excerpt length in Unicode codepoints; default 1200; excerpt output only. */
  excerpt_chars?: number | null;
  /** Hits per query; default 50 for query, default/max 20 for queries. A listing takes up to 1000 less its offset. */
  limit?: number | null;
  /** Documents a listing skips: only without query or queries, and offset plus limit is at most 1000. */
  offset?: number | null;
  /** With `query` or `queries`: `all` requires every term in the lexical lane only. Default `any`. To find the uses of a code name, send the name as `query` with `identifier`: each hit has every line with that whole, case-sensitive name, and `identifier.complete` says whether lines are left out. */
  query_match?: TermMatch | null;
  /** With `query_match` `identifier`: the `next_cursor` of the previous answer, with the same arguments. */
  cursor?: string | null;
  /** Text per hit; default excerpt. */
  output?: OutputMode | null;
  /** Default relevance; updated_at sorts newest first, null dates last. With query or a vector it sorts only the `limit` most relevant hits, so newer matches can be missing; without them it lists the newest documents. */
  order?: SearchOrder | null;
  /**
   * Listing order without query or queries, instead of order: 1-4 keys, the first most significant.
   * Nulls sort first ascending and last descending; ties are broken by the document key.
   */
  order_by?: OrderKey[] | null;
  /** Source IDs. */
  sources?: string[] | null;
  /** Source types. */
  source_types?: string[] | null;
  /** Project IDs. */
  projects?: string[] | null;
  /** Authors. */
  authors?: string[] | null;
  /** Match your linked account as author or assignee. Requires a person with a linked account. */
  me?: AccountRole | null;
  /** Exclusive lower bound on updated_at (RFC 3339). */
  updated_after?: McpTime | null;
  /** Exclusive upper bound on updated_at (RFC 3339). */
  updated_before?: McpTime | null;
  /** Connector attributes; a hit matches every entry. */
  attributes?: AttributeFilter[] | null;
  /** Documents to omit, e.g. ones already returned. */
  exclude?: DocumentKey[] | null;
  /** Filter tree of `and`, `or`, `not` and comparisons; a hit also matches the arguments above. */
  filter?: Filter | null;
  /** With query, queries, vector or vectors: the tokens of `text` occur in the document next to one another in this order; also required of a hit, like filter. Needs `fts_positions` on the namespace. Not with a listing or `sub_queries`. */
  phrase?: Phrase | null;
  /** Deadline in milliseconds; default 10000. */
  deadline_ms?: number | null;
  /** Defaults to `cached`. */
  consistency?: Consistency | null;
  /** Include the executed path in metadata.telemetry.diagnostics for a single ranked HTTP search with hits. Requires both admin and read. */
  diagnostics?: boolean | null;
  /** What a hit returns besides its document fields. */
  fields?: ReturnFields | null;
  /** With `queries` or `sub_queries`: one ranking of all sub-queries (`rrf`) instead of their round-robin merge. With a single hybrid `query`: override the namespace's hybrid fusion (`rrf` or `l2`). */
  fusion?: Fusion | null;
  /** Switches the configured reranker off, or names what it scores; with a listing only `"enabled": false`. */
  rerank?: RerankChoice | null;
  /** 1-16 searches of their own, each with its filter, ranking and limit, instead of `query`, `queries` and `vector`. */
  sub_queries?: SubQuery[] | null;
  /** Choose a single lane for `query` or `queries`. Omit for hybrid text search or a vector alone. With `sub_queries`, choose per entry instead. */
  retrieval?: Retrieval | null;
  /** With `query` or `queries`: the edits of a character (insert, delete, substitute) a term of the text ranking may differ by from a word of a document; default 0. `auto` is 0 up to 2 characters of the term, 1 up to 5, 2 above. The first character is always exact. Not with `query_match` `all` or `identifier`, also not `0`. */
  query_fuzziness?: Fuzziness | null;
  /** With `query` or `queries`: 1-8 attributes with a full-text index that the text ranking scores, each with a weight; default `searchable_text`. A string array attribute stands alone. */
  query_attributes?: QueryAttribute[] | null;
  /** Conditions on full-text attributes, each also required of a hit, like `filter`. Not with a listing. */
  contains?: Contains[] | null;
  /** 1-8 terms added to the relevance score of a text or vector ranking: a weight times a function of an attribute. Not with a listing, `sub_queries` or cross-query `fusion`. */
  boosts?: Boost[] | null;
  /** `false` returns every matching record, not the best one of each document; default `true`. Not with a listing, `queries` or `sub_queries`. */
  group_documents?: boolean | null;
  /** 1-4 caps of at most `max` hits per value of an attribute; the total `limit` still applies. Not with a listing, `queries` or `sub_queries`. */
  caps?: ValueCap[] | null;
}

/** Match any term (default), all terms, or a whole case-sensitive identifier within all-term candidates. */
export type TermMatch = "all" | "any" | "identifier";

/** How much text a hit carries. */
export type OutputMode = "metadata" | "excerpt" | "content";

/** Result order. */
export type SearchOrder = "relevance" | "updated_at";

/**
 * A built-in field or a typed attribute of the namespace to sort by. The
 * reader refuses a field it does not know or whose values are not an orderable
 * scalar: the connector labels, an array or `bytes`.
 */
export interface OrderKey {
  field: string;
  direction: SortDirection;
}

export type SortDirection = "asc" | "desc";

/** Which account on the document must belong to the caller. */
export type AccountRole = "author" | "assignee";

export type McpTime = string;

/** Equality (one value) or IN (several values) on one connector attribute. */
export interface AttributeFilter {
  key: string;
  values: string[];
}

/** A document's logical identity. */
export interface DocumentKey {
  source_id: string;
  root_id: string;
}

export interface FilterAnd {
  and: Filter[];
}

export interface FilterOr {
  or: Filter[];
}

export interface FilterNot {
  not: Filter;
}

/**
 * A filter tree: `and` and `or` of one or more filters, `not` of one, or a
 * comparison of a field with a value. At most [`MAX_FILTER_NODES`] nodes in
 * [`MAX_FILTER_DEPTH`] levels. It is read from the request in one pass that
 * stops at the first bound it exceeds.
 */
export type Filter = FilterAnd | FilterOr | FilterNot | Comparison;

/**
 * A field compared with a value; `in` and `not_in` take an array of values.
 * The reader checks the field and the value against the namespace's schema.
 */
export interface Comparison {
  field: string;
  op: Op;
  value: FilterValue;
}

/**
 * How a field is compared with a value. `starts_with`, `matches` and their
 * negations test the text of a `string`; `contains` and `not_contains` test
 * the text of a `string` or one element of an array. The last three test the
 * elements of an array attribute and apply to nothing else.
 */
export type Op = "eq" | "ne" | "in" | "not_in" | "lt" | "lte" | "gt" | "gte" | "contains" | "not_contains" | "starts_with" | "not_starts_with" | "matches" | "not_matches" | "contains_any" | "contains_all" | "contains_none";

/**
 * The `phrase` argument of `search` and the JSON `query` request: a condition on the text of the
 * document, also required of a hit, like `filter`. The tokens of `text`, as the
 * full-text analyzer cuts them, occur in the document in this order. Needs a
 * namespace with `fts_positions`.
 */
export interface Phrase {
  /** 1-4096 UTF-8 bytes. */
  text: string;
  /** Tokens allowed between two tokens of the phrase; only 0 (adjacent) until a newer Lance. */
  slop?: number | null;
}

/** How current the version is that a `query` or `fetch` answer is read from. */
export type Consistency = "cached" | "strong";

/**
 * What a hit returns besides the document fields: the `fields` member of a
 * JSON `query` request. `include` names the attributes to return, `exclude`
 * the ones to leave out of all of them (an empty list leaves out none). The
 * vector of a row is returned only when `include` names `vector`.
 */
export interface ReturnFields {
  include?: string[] | null;
  exclude?: string[] | null;
  /** Report the lexical score and the vector distance of each hit. */
  scores?: boolean;
  /** Report the ranges of the query terms in each excerpt, as the index analyzer matches them. */
  highlights?: boolean;
  /** Show one lexical match in the returned body or selected attributes, including similar spellings. */
  snippet?: boolean;
}

/**
 * The `fusion` member of a JSON `query` request.
 *
 * With `queries` or `sub_queries`, `method: "rrf"` produces one ranking of
 * all sub-queries, scoring each document by the sum of
 * `weight / (rank_constant + rank)` (rank counted from 1).
 *
 * With a single hybrid `query` (and no `retrieval` override), `method` selects
 * `rrf` (rank-based fusion weighted by `namespace.retrieval.dense_weight`,
 * scaled into `(0, 1]`) or `l2` (unit-L2 normalized weighted sum) for this
 * request. `weights` is only valid with `queries` or `sub_queries`, and
 * `rank_constant` is only valid with `rrf`.
 */
export interface Fusion {
  method: FusionMethod;
  /** Default 60. Valid only with `rrf`. */
  rank_constant?: number | null;
  /** One weight per sub-query, in request order; default 1 each. Valid only with `queries` or `sub_queries`. */
  weights?: number[] | null;
}

/** How ranked lists or hybrid lanes are fused. */
export type FusionMethod = "rrf" | "l2";

/**
 * The `rerank` member of a JSON `query` request: it applies to the namespace's
 * configured reranker, within that reranker's candidate count, deadline and
 * spend limit. A namespace without a reranker refuses it.
 */
export interface RerankChoice {
  /** `false` skips the reranker for this request; default `true`. */
  enabled?: boolean | null;
  /**
   * The attribute whose value is scored: a string attribute, or the text
   * attribute of the namespace. Default the text of the record.
   */
  attribute?: string | null;
  /**
   * The text candidates are scored against, 1-4096 UTF-8 bytes. Default the
   * text of each sub-query; with it a search by vector alone is reranked too.
   */
  query?: string | null;
}

/**
 * One member of `sub_queries` in a JSON `query` request: a search of its own
 * by text, by vector, or by both as in the `search` tool, with its own
 * filter and limit. The filter arguments and `filter` of the request apply to
 * every sub-query as well.
 */
export interface SubQuery {
  /** Choose a single lane for this search. Omit for hybrid text search or a vector alone. */
  retrieval?: Retrieval | null;
  /** Query text, 1-4096 UTF-8 bytes. */
  query?: string | null;
  /** Query vector of the namespace's dimensions, instead of an embedding of query. */
  vector?: number[] | null;
  /** Query vectors of a multi-vector `vector_attribute`, searched as one query. Not with vector. */
  vectors?: number[][] | null;
  /** Named vector attribute this sub-query searches; default the built-in `vector`. Text needs an attribute with `from`, else send `vector`. */
  vector_attribute?: string | null;
  /** Filter tree of this sub-query, joined by `and` with the request's filters. */
  filter?: Filter | null;
  /** Hits of this sub-query. Without `fusion` the limits add up to at most the namespace's `max_documents`. */
  limit: number;
}

/**
 * Run only BM25 (`lexical`) or only vector search (`vector`). Lexical excludes
 * vector arguments and `exact`. Vector excludes text ranking options and
 * requires a supplied vector or a successful embedding. Reranking is separate.
 */
export type Retrieval = "lexical" | "vector";

/**
 * The `query_fuzziness` member of a JSON `query` request: how many edits of a
 * character a term of the text query may differ by from a word of a document.
 */
export type Fuzziness = number | AutoFuzziness;

export type AutoFuzziness = "auto";

/**
 * One member of the `query_attributes` member of a JSON `query` request: an
 * attribute with a full-text index that the text ranking scores, and how much
 * its score counts. A document scores the sum of the weighted scores of the
 * attributes it matches.
 */
export interface QueryAttribute {
  /**
   * `searchable_text`, the text of the document, or a `string` or string
   * array attribute with a full-text index.
   */
  attribute: string;
  /** 0.000001 to 100; default 1. */
  weight?: number | null;
}

/**
 * One condition of the `contains` member of a JSON `query` request, on the
 * full-text index of a string or string array attribute. Exactly one of `all`
 * and `any`, not blank.
 */
export interface Contains {
  /** A string or string array attribute with a full-text index. */
  attribute: string;
  /** The value, or one element of an array, holds every token of this text, 1-4096 UTF-8 bytes. */
  all?: string | null;
  /** The value, or one element of an array, holds at least one token of this text, 1-4096 UTF-8 bytes. */
  any?: string | null;
}

/**
 * `weight * x / (x + midpoint)` for a numeric attribute `x`: half the
 * weight at the midpoint, the whole of it as `x` grows. A negative `x`
 * counts as 0.
 */
export interface BoostAttribute {
  function: "attribute";
  /** An `int`, `uint` or `float` attribute. */
  attribute: string;
  /** 0 to 1000000. */
  weight: number;
  /** Greater than 0, the value of `x` that earns half the weight. */
  midpoint: number;
}

/**
 * `weight * midpoint / (midpoint + d)`, where `d` is the distance of a
 * `datetime` attribute from `origin`, before or after it: the whole
 * weight at the origin, half of it a midpoint away. The reader has no
 * clock, so the request names the origin, usually the time it is sent.
 */
export interface BoostRecency {
  function: "recency";
  /** A `datetime` attribute, or `updated_at`. */
  attribute: string;
  /** 0 to 1000000. */
  weight: number;
  /** Greater than 0: an integer followed by ms, s, m, h or d. */
  midpoint: Duration;
  /** RFC 3339. */
  origin: McpTime;
}

/**
 * One term of the `boosts` member of a JSON `query` request: a weight times a
 * function of an attribute of the document, added to its relevance score. The
 * score of a text, vector or fused ranking lies between 0 and 1, and each
 * function lies between 0 and 1 too, so a weight is the most a term can add.
 * A document without a value of the attribute gets 0 from the term.
 */
export type Boost = BoostAttribute | BoostRecency;

/** Duration: an integer followed by ms, s, m, h or d. */
export type Duration = string;

/**
 * One member of the `caps` member of a JSON `query` request: at most `max`
 * hits for each value of `attribute`. A hit that has no value of it is not
 * capped.
 */
export interface ValueCap {
  /** `author`, `project`, `source_type` or a declared `string` attribute. */
  attribute: string;
  /** 1 to 75. */
  max: number;
}

/**
 * The body of `POST /v1/namespaces/{namespace}/fetch`: the arguments of the
 * `fetch` tool and `consistency`, which is no tool argument.
 */
export interface FetchRequest {
  /** Ordered documents with individual record windows; alternative to other lookups. */
  documents?: FetchDocument[] | null;
  /** Exact canonical source URI, matched byte for byte after trimming whitespace. */
  uri?: string | null;
  source_id?: string | null;
  root_id?: string | null;
  /** next_cursor of the previous page. */
  cursor?: string | null;
  /** A span of one record returned by search; needs source_id and root_id. */
  window?: FetchWindow | null;
  /** Deadline in milliseconds; default 10000. */
  deadline_ms?: number | null;
  /** Defaults to `cached`. */
  consistency?: Consistency | null;
}

/** One ordered fetch lookup and its optional record window. */
export interface FetchDocument {
  source_id: string;
  root_id: string;
  window?: FetchWindow | null;
}

/** A codepoint span of a record: start..end, or start with context on both sides. */
export interface FetchWindow {
  record_id: string;
  /** The hit's revision token; a changed record returns document_changed. */
  revision: string;
  start: number;
  end?: number | null;
  context?: number | null;
}

/**
 * The body of `POST /v1/namespaces/{namespace}/aggregate`: the aggregate
 * arguments and `consistency`.
 */
export interface AggregateRequest {
  /** The aggregates to compute, in the order of every group's `values`. */
  aggregations: Aggregation[];
  /** Scalar fields to group by; without any, the whole selection is one group. */
  group_by?: string[] | null;
  /** The documents to aggregate, as in `search`. */
  filter?: Filter | null;
  /** Deadline in milliseconds; default 10000. */
  deadline_ms?: number | null;
  /** Defaults to `cached`. */
  consistency?: Consistency | null;
}

/** One aggregate: `count` takes an optional field, the others need one. */
export interface Aggregation {
  op: AggregateOp;
  field?: string | null;
}

export type AggregateOp = "count" | "sum" | "avg" | "min" | "max";

/**
 * The body of `POST /v1/namespaces/{namespace}/recall`: the recall arguments
 * and `consistency`.
 */
export interface RecallRequest {
  /**
   * Stored vectors to sample, 1 to 100: each is searched by the index and
   * exactly, and the two answers are compared.
   */
  count: number;
  /** The rows to sample and search, as in `search`: they must also be rows the caller may read. */
  filter?: Filter | null;
  /** Deadline in milliseconds; default 10000. */
  deadline_ms?: number | null;
  /** Defaults to `cached`. */
  consistency?: Consistency | null;
}

/** The body of `POST /v1/namespaces/{namespace}/documents`. */
export interface WriteRequest {
  /** Opaque token issued by the writer for this caller and namespace. */
  idempotency_key?: string;
  /**
   * Part of the settings of a namespace that does not exist yet, laid over the
   * process defaults. For a namespace that is published, a request with
   * `settings` alone and only `attributes` and `attribute_indexes` in them
   * changes its schema: attributes are added and indexes set; another type
   * or a removed attribute is `attribute_type_change_refused` or
   * `attribute_removal_refused`, rows with it `schema_change_with_rows`, and a
   * namespace with no publication yet `namespace_not_published`.
   */
  settings?: Record<string, unknown> | null;
  /** Rows that replace the documents with their ids. */
  upserts?: UpsertRow[];
  /** IDs to delete. */
  deletes?: string[];
  /** Rows that write some attributes of a document that exists. */
  patches?: WriteRow[];
  /**
   * From an id of the request to the filter that the stored document with
   * that id must meet for the change to apply. Needs the `admin` role.
   */
  conditions?: Record<string, WriteCondition>;
  /**
   * Deletes every document that matches the filter, before the rest of the
   * request is applied. Needs the `admin` role.
   */
  delete_where?: Filter | null;
  /**
   * Patches every document that matches a filter, after `delete_where` and
   * before the rest of the request. Needs the `admin` role.
   */
  patch_where?: PatchWhere | null;
}

/** An upsert replaces the document. Omitted or null metadata resets to its defaults. */
export interface UpsertRow {
  /** The row's key in the namespace. */
  id: string;
  /** `usr:<id>` or `grp:<id>`; an open namespace refuses them (`readers_not_enforced`). */
  readers?: string[];
  /** The vector of the row's text, of the namespace's dimension. */
  vector?: number[] | null;
  /** Ordered passages instead of the row's text and vector. Locations must be distinct. */
  sections?: Section[] | null;
  /** Exact URI for fetch, 1–4096 bytes. Defaults to `id`. */
  source_uri?: string | null;
  /** Kind of document, 1–512 bytes. Defaults to `api`. */
  source_type?: string | null;
  /** Document author, 1–1024 bytes. */
  author?: string | null;
  /** Project the document belongs to, 1–1024 bytes. */
  project?: string | null;
  /** Source update time as an RFC 3339 timestamp. */
  updated_at?: string | null;
  [key: string]: unknown;
}

/** A section of document text with its location (heading, sheet, slide, page). */
export interface Section {
  text: string;
  location?: Location | null;
  /** Only readers also named on the document. Omit to inherit its readers. Refused in open namespaces. */
  readers?: string[];
  /**
   * The section's own vector, stored as its record in place of an embedding
   * of the text. It has the namespace's dimension, finite elements and a
   * nonzero length, and the text is one chunk (at most 16 KiB).
   */
  vector?: number[] | null;
}

/** Where a section sits in its source document. */
export interface Location {
  /**
   * `heading`, `sheet`, `slide`, `page`, `message` or another
   * connector-defined kind.
   */
  kind: string;
  /** Human label: heading text, sheet name. */
  label?: string | null;
  /** Ordinal: slide or page number, first sheet row. */
  index?: number | null;
}

/** Fields common to upserts and patches. Patches cannot set document metadata. */
export interface WriteRow {
  /** The row's key in the namespace. */
  id: string;
  /** `usr:<id>` or `grp:<id>`; an open namespace refuses them (`readers_not_enforced`). */
  readers?: string[];
  /** The vector of the row's text, of the namespace's dimension. */
  vector?: number[] | null;
  [key: string]: unknown;
}

/** The `patch_where` member of a write. */
export interface PatchWhere {
  filter: Filter;
  /** A patch row without its `id`: attributes and `readers`, never a text. */
  set: Record<string, unknown>;
}

export type FilterScalar = string | boolean | number | bigint | null;

export type FilterValue = FilterScalar | FilterScalar[];

export interface RowReference {
  row: string;
}

/**
 * A field compared with a value; `in` and `not_in` take an array of values.
 * The reader checks the field and the value against the namespace's schema.
 */
export interface WriteComparison {
  field: string;
  op: Op;
  value: FilterValue | RowReference;
}

export interface WriteConditionAnd {
  and: WriteCondition[];
}

export interface WriteConditionOr {
  or: WriteCondition[];
}

export interface WriteConditionNot {
  not: WriteCondition;
}

/** A filter whose comparisons may refer to an incoming row attribute. */
export type WriteCondition = WriteConditionAnd | WriteConditionOr | WriteConditionNot | WriteComparison;

/** What `GET /v1/namespaces` answers. */
export interface NamespaceList {
  /** Names in name order for an unpaged listing, or in storage order for a page. */
  namespaces: string[];
  /** Repeat the prefix and page size with this cursor, even after an empty page. */
  next_cursor?: string | null;
}

/**
 * What `GET /v1/namespaces/{namespace}` answers: what the reader holds of the
 * namespace's published version.
 */
export interface NamespaceReport {
  namespace: string;
  publication_id: string;
  /** The namespace's settings, as its policy records them. */
  settings: NamespaceSettings;
  /** Filter index status by string attribute. */
  string_indexes: Record<string, StringIndexStatus>;
  /** Whether the namespace is frozen: writes are refused while it stays readable. */
  read_only: boolean;
  /** Approximate live rows. */
  rows: number | bigint;
  /** Approximate bytes of the data files of those rows, without indexes. */
  logical_bytes: number | bigint;
  /** When the namespace's first content publication was committed. */
  first_published_at: string;
  /**
   * Both counts are zero. Serving requires full coverage by the required
   * scalar and full-text indexes. Vector indexes may omit rows.
   */
  unindexed: Unindexed;
  /** When the version was published. */
  last_write_at: string;
}

/**
 * The index and retrieval settings a namespace is created with and keeps for
 * its life. The process configuration only supplies them when the namespace is
 * created; every reader and writer afterwards takes them from the namespace's
 * policy artifact, which each content manifest pins.
 */
export interface NamespaceSettings {
  embedding: EmbeddingIdentity | null;
  rerank?: RerankSettings | null;
  /** Fusion weight and output bounds. */
  retrieval: RetrievalConfig;
  /** Token positions in the `searchable_text` index; a `phrase` condition needs them. */
  fts_positions: boolean;
  /**
   * How the full-text index of `searchable_text` cuts a text into terms: the
   * tokenizer, the language, the stop words and the other settings of an
   * attribute's analyzer. The index, the highlights and the excerpts of a hit
   * all use it. Absent: the `simple` tokenizer, lowercase, tokens under 40 bytes,
   * no stemming, stop words or folding. Fixed when the namespace is created.
   */
  analyzer: Analyzer;
  /** RaBitQ bits per dimension of the dense vector index. */
  dense_rq_bits: number;
  /** Target rows per partition of the dense vector index. */
  dense_partition_rows: number;
  /**
   * The distance the dense index and the rescoring measure, fixed for the
   * life of the namespace: `cosine`, `squared_l2` or `dot`.
   */
  dense_metric: DenseMetric;
  /**
   * The element type the vectors are stored in, fixed for the life of the
   * namespace: `f16` or `f32`.
   */
  dense_element: DenseElement;
  /**
   * Typed attributes declared for a new namespace: name to `string`, `int`,
   * `float`, `bool` or `datetime`. Each is a nullable column with its own
   * index. A request that changes the schema adds attributes and never
   * changes or removes one.
   */
  attributes?: Record<string, AttributeType>;
  /**
   * The attributes whose indexes differ from the default (the scalar index
   * of the attribute's type): `index = false` leaves the attribute to a scan
   * of the table, `full_text` and `ngram` add a text index to a `string`
   * (`full_text` also to an array of strings, one document per element),
   * and `analyzer` sets how the full-text index cuts a text into terms. An
   * index switched on is built by the next maintenance.
   */
  attribute_indexes?: Record<string, AttributeIndex>;
  /**
   * Named vector attributes declared for a new namespace, fixed for its
   * life: name to `dimensions` and, optionally, the `string` attribute
   * (`from`) the writer embeds the vector from. Each is a nullable column
   * with its own vector index. The built-in `vector` is not declared: it
   * stays the default attribute of every namespace. Needs `write_api`.
   */
  vectors?: Record<string, VectorAttribute>;
  /**
   * Enables `POST /v1/namespaces/{namespace}/documents` for the `_api` source.
   * Connector sources can share the namespace. New namespaces use these
   * defaults and existing ones keep their own settings.
   */
  write_api?: WriteApiSettings | null;
}

/** The embedding identity bound into envelopes and publications. */
export interface EmbeddingIdentity {
  model: string;
  dimensions: number;
  /**
   * Digest of the model settings and text transformation (prefix,
   * normalization) that keys the embedding cache.
   */
  fingerprint: string;
  settings: EmbeddingSettings;
}

/** Vector-affecting settings recorded with a publication's model/dimensions. */
export interface EmbeddingSettings {
  api_style: EmbeddingApiStyle;
  roles: EmbeddingRoles;
  send_dimensions: boolean;
}

/** Fixed protocol identity recorded in persisted embedding settings. */
export type EmbeddingApiStyle = "openai-compatible";

/**
 * Persisted role transformations accept future minor-version additions.
 * Configuration uses strict types at its TOML boundary.
 */
export interface EmbeddingRoles {
  document: EmbeddingRole;
  query: EmbeddingRole;
}

export interface EmbeddingRole {
  prefix?: string | null;
  input_type?: string | null;
}

/**
 * What of a reranker decides results: recorded in the namespace when it is
 * created. The endpoint, credential, spend caps and deadline stay process
 * configuration ([`RerankConfig`]).
 */
export interface RerankSettings {
  model: string;
  /** Authorized composed documents to rerank before the request limit. */
  candidates: number | bigint;
  /** Logistic population-z score blend; 1 uses raw reranker order, 0 fusion order. */
  weight: number;
  /**
   * Optional per-candidate text bound in characters: send the window with the
   * most distinct query terms instead of the whole record. Absent sends the
   * whole record.
   */
  text_chars?: number | bigint | null;
}

/** Retrieval policy bound into each publication's ranking identity. */
export interface RetrievalConfig {
  dense_weight: number;
  /** Soft cap of documents per source; zero disables it. */
  source_cap: number | bigint;
  /** Total unique documents in a multi-query response. */
  max_documents: number | bigint;
  /** How hybrid search combines the dense and lexical lanes of one query. */
  fusion?: HybridFusion;
  /** Rank constant `k` for hybrid reciprocal rank fusion; default 60. */
  rrf_rank_constant?: number;
}

/** How hybrid search combines the dense and lexical lanes of one query. */
export type HybridFusion = "l2" | "rrf";

/**
 * The settings of a full-text index that decide which terms a text yields.
 * A text is lowercased always. Changing them on an attribute changes its index,
 * which the writer's maintenance rebuilds while the old one keeps serving; the
 * analyzer of `searchable_text` is fixed when the namespace is created.
 */
export interface Analyzer {
  tokenizer: Tokenizer;
  /**
   * Stems the terms and removes the stop words of the language. Absent: no
   * stemming, and no stop words but `stop_words`.
   */
  language?: Language | null;
  /**
   * The stop words to remove instead of the language's: compared with a term
   * after it is lowercased and stemmed.
   */
  stop_words?: string[] | null;
  ascii_folding: boolean;
  /**
   * Tokens of this many UTF-8 bytes or more are dropped: a token is kept when it is
   * shorter than this.
   */
  max_token_length: number;
  /** Only with the `ngram` tokenizer. */
  ngram_min_length: number;
  /** Only with the `ngram` tokenizer; not below `ngram_min_length`. */
  ngram_max_length: number;
  /** Only with the `ngram` tokenizer: only the n-grams that start a token. */
  prefix_only: boolean;
}

/** The way a text is cut into tokens. */
export type Tokenizer = "simple" | "whitespace" | "unicode" | "ngram";

/** A language with a stemmer and a stop-word list. */
export type Language = "arabic" | "danish" | "dutch" | "english" | "finnish" | "french" | "german" | "greek" | "hungarian" | "italian" | "norwegian" | "portuguese" | "romanian" | "russian" | "spanish" | "swedish" | "tamil" | "turkish";

/**
 * The distance of the dense index. Lance's IVF_RQ index supports all three on
 * 16-bit and 32-bit float vectors. Its `_distance` is lower for a nearer row:
 * `cosine` is one minus the cosine similarity, `squared_l2` the squared
 * Euclidean distance and `dot` one minus the dot product.
 */
export type DenseMetric = "cosine" | "squared_l2" | "dot";

/**
 * The element type of a stored vector. A 16-bit float halves the vector
 * column; a 32-bit one keeps the numbers the caller sent.
 */
export type DenseElement = "f16" | "f32";

/** A list of values of one scalar type, written `{"array": "string"}`. */
export interface AttributeTypeArray {
  array: ElementType;
}

/** The type of an attribute. */
export type AttributeType = "string" | "bool" | "int" | "float" | "datetime" | "uint" | "uuid" | "bytes" | AttributeTypeArray;

/** The type of the elements of an array: every scalar type but `bytes`. */
export type ElementType = "string" | "int" | "float" | "bool" | "datetime" | "uint" | "uuid";

/**
 * The indexes an attribute has: the scalar one unless it says otherwise, and a
 * full-text or an n-gram index when it asks for one. An attribute without an
 * index is still filtered and sorted: by a scan of the table. The settings of
 * the analyzer belong to the full-text index: without one they are kept and not
 * used. An index without an analyzer takes the namespace's text analyzer settings.
 */
export interface AttributeIndex {
  index: FilterIndex;
  full_text: boolean;
  ngram: boolean;
  analyzer?: Analyzer | null;
}

/** Choose automatically with `true`, scan with `false`, or pin a string index. */
export type FilterIndex = boolean | StringIndex;

export type StringIndex = "bitmap" | "btree";

/**
 * A named vector attribute: a nullable column of its own, of vectors of one
 * dimension, with a vector index of its own. The metric, the element type and
 * the index settings are the namespace's. The built-in `vector` column is not
 * one: it is the default attribute of every namespace and is not declared.
 */
export interface VectorAttribute {
  /** Numbers in each vector of the column, a multiple of 8 from 8 to 8192. */
  dimensions: number;
  /**
   * A declared `string` attribute whose value the writer embeds, with the
   * namespace's embedding model, into a row that brings no vector of its
   * own for this attribute. The model's dimensions must be `dimensions`.
   * Without it, rows carry the vector or leave it null.
   */
  from?: string | null;
  /**
   * A row holds a list of vectors of `dimensions` numbers, not one, and a
   * search of the attribute takes several query vectors as one query: Lance
   * scores a row by the sum, over the query vectors, of the best cosine
   * similarity to any vector of the row. Only a namespace whose `dense_metric`
   * is `cosine` offers it, and a row's vectors are not embedded from text
   * (no `from`).
   */
  multi?: boolean;
}

/**
 * How a namespace written through the HTTP API stores and shows its rows. Fixed
 * for the life of the namespace.
 */
export interface WriteApiSettings {
  /**
   * The key of a row that holds its text: embedded, full-text indexed and
   * returned as the content of the record. It is not a typed attribute and
   * not one of `attributes`.
   */
  text_attribute: string;
  /**
   * `false`: a row is readable by the reader tokens it names, and a row
   * that names none by nobody. `true`: every authenticated subject of the
   * deployment reads every row, and a write that names readers is refused.
   */
  open: boolean;
}

/**
 * The requested filter index, the kind on this publication (null for a
 * scan), and whether maintenance still needs to build the requested kind.
 */
export interface StringIndexStatus {
  requested: FilterIndex;
  actual: StringIndex | null;
  pending: boolean;
}

/**
 * Rows and logical bytes outside required scalar or full-text indexes.
 * Search telemetry reports vector scans separately in `unindexed_rows_scanned`.
 */
export interface Unindexed {
  rows: number | bigint;
  logical_bytes: number | bigint;
}

/** What a namespace switch answers. */
export interface PatchNamespaceResponse {
  namespace: string;
  read_only: boolean;
  /** `false` when the namespace was already so. */
  changed: boolean;
}

/** What a namespace deletion answers. */
export interface DeleteNamespaceResponse {
  deleted: boolean;
}

/** `search` result. */
export interface SearchOutput {
  hits: SearchHit[];
  /** Set when the response budget trimmed text or hits (narrow or lower `limit`). */
  truncated?: Truncation | null;
  /** With `query_match` `identifier`: what the `lines` of the hits cover. */
  identifier?: IdentifierMatches | null;
  metadata: ResponseMetadata;
}

/** One hit, in a deterministic total order. */
export interface SearchHit {
  /** Winning query's zero-based index, present only for multi-query search and sub-queries. */
  query_index?: number | null;
  source_id: string;
  root_id: string;
  record_id: string;
  /** Revision token of the record. */
  revision: string;
  source_uri: string;
  /** Direct link to this record, when available. */
  record_uri?: string | null;
  source_type: string;
  title: string | null;
  author: string | null;
  team: string | null;
  project: string | null;
  status: string | null;
  labels: string[];
  created_at: McpTime | null;
  updated_at: McpTime | null;
  /** Orders hits only. */
  score: number;
  excerpt: Excerpt | null;
  /** With `query_match` `identifier`: every line of the record that holds the name. */
  lines?: IdentifierLine[] | null;
  content: string | null;
  snippet?: Snippet;
  /** Typed attributes and vector asked for in `fields`. */
  attributes?: Record<string, unknown>;
  /** Raw lexical score, with `fields.scores`; absent when the lexical lane did not find the hit. */
  lexical_score?: number;
  /** Raw vector distance, with `fields.scores`; absent when the dense lane did not find the hit. */
  distance?: number;
}

/** A literal passage of the record; offsets are Unicode codepoints in the record text. */
export interface Excerpt {
  text: string;
  start: number;
  end: number;
  /** True only when the excerpt shows the beginning and the record continues. No word of the query that found this hit matched the record text after analysis. */
  head_only?: boolean;
  /** With `fields.highlights`: the `[start, end)` ranges of the tokens that match the query, as the index analyzer cuts and reduces them, in the codepoints `start` and `end` count. */
  highlights?: number[][];
}

/** A line of the record that holds the name. */
export interface IdentifierLine {
  /** Unicode codepoints of the record before `text`. */
  start: number;
  /** The line, or a part of it around the name when it is longer than `excerpt_chars`. */
  text: string;
}

export interface Truncation {
  text_dropped: number;
  hits_dropped: number;
}

/** Whether the hits show every line with the name. */
export interface IdentifierMatches {
  /** True when this answer and the pages before it have every indexed line that the caller may read. */
  complete: boolean;
  /** Send it as `cursor` with the same arguments to go on. */
  next_cursor?: string | null;
  note: string;
}

/** Metadata on every response. */
export interface ResponseMetadata {
  schema_version: SchemaVersion;
  publication_id: string;
  committed_at: McpTime;
  /** Lanes skipped by degradation (e.g. dense after a failed query embedding). */
  degraded: Lane[];
  /**
   * The answer comes from an older version than the serving head the
   * reader last read.
   */
  stale_version: boolean;
  /** UTF-8 bytes omitted by clipping or the payload budget. */
  omitted_bytes: number | bigint;
  telemetry: Telemetry;
}

/** Contract schema version `<major>.<minor>`. Readers accept any minor of their major and reject other majors. */
export type SchemaVersion = string;

/** A retrieval lane. */
export type Lane = "dense" | "lexical" | "rerank";

/** Bounded per-request telemetry. */
export interface Telemetry {
  /** Rerank preparation and concurrent provider wait, separate from retrieval. */
  rerank_us?: number | bigint | null;
  cache: CacheState;
  queue_wait_ms: number | bigint;
  /** Fixed stage names, microseconds; no query or identity labels. */
  stage_us?: Record<string, number | bigint>;
  /** Requests and bytes on the same bounded stages. */
  stage_s3_requests?: Record<string, number | bigint>;
  stage_s3_bytes?: Record<string, number | bigint>;
  unindexed_rows_scanned: number | bigint;
  /** Authorized rows inspected for this call's document counts, never cached. */
  filter_rows_scanned?: number | bigint;
  /** Lexical candidates returned, including repeated fetches for cutoff ties. */
  lexical_candidates_fetched?: number | bigint;
  /** Unresolved lexical cutoff ties at the fixed fetch bound (zero or one). */
  lexical_tie_bound_hits?: number | bigint;
  /** Dense candidates read, including repeated fetches for cutoff ties. */
  dense_candidates_fetched?: number | bigint;
  /**
   * Unresolved dense cutoff ties, at most one per dense search: at the
   * fixed fetch bound, or in the last pass of a search whose partition
   * walk `reader.probe_widening` cut short. A request that runs several
   * dense searches, such as one with sub-queries, adds theirs.
   */
  dense_tie_bound_hits?: number | bigint;
  s3_requests: number | bigint;
  s3_bytes: number | bigint;
  diagnostics?: SearchDiagnostics;
}

/** Cache state of the request. */
export type CacheState = "hot" | "warm" | "cold";

/** `fetch` result. */
export interface FetchOutput {
  documents: FetchedDocument[];
  next_cursor: string | null;
  /** Whether the text of a window changed; for a list, of any document of this page. */
  document_changed: boolean;
  /** Codepoint range served for a window, after the content limit. */
  window: ServedWindow | null;
  metadata: ResponseMetadata;
}

/** A document with its records in order. */
export interface FetchedDocument {
  /** Per-document window status for a list request; changed records have no text. */
  document_changed?: boolean | null;
  window?: ServedWindow | null;
  source_id: string;
  root_id: string;
  source_uri: string;
  source_type: string;
  title: string | null;
  author: string | null;
  team: string | null;
  project: string | null;
  status: string | null;
  labels: string[];
  created_at: McpTime | null;
  updated_at: McpTime | null;
  /** Untrusted connector metadata. */
  connector_map: Record<string, unknown> | null;
  records: FetchedRecord[];
}

/** The span a window request returned. */
export interface ServedWindow {
  record_id: string;
  start: number;
  end: number;
}

/** One record's text. */
export interface FetchedRecord {
  record_id: string;
  revision: string;
  /** Direct link to this record, when available. */
  record_uri?: string | null;
  text: string;
}

/** The `aggregate` result: groups in key order. */
export interface AggregateOutput {
  groups: AggregateGroup[];
  metadata: ResponseMetadata;
}

/**
 * One group: its values of the `group_by` fields and its aggregates, both in
 * request order. A `null` aggregate is one over no value.
 */
export interface AggregateGroup {
  key: unknown[];
  values: unknown[];
}

/**
 * The `recall` result: how closely the vector index of the rows the caller
 * may read agrees with an exact search. It names no document.
 */
export interface RecallOutput {
  /** Stored vectors measured: `count`, or fewer when the selection holds fewer rows. */
  samples: number;
  /** Rows the caller may read that the filter selects: what each exact search scans. */
  rows: number | bigint;
  /** `false` when at least one sample was answered by an exact scan, not by the vector index, as a selective `filter`, a namespace without a vector index or a caller who reads only unindexed rows brings about: that sample compares two exact answers and says nothing of an index. Also `false` without a sample. */
  approximate: boolean;
  /** The share of the ten nearest rows by an exact search that the index also found, averaged over `samples`; `null` without a sample. */
  recall_at_10: number | null;
  /** As `recall_at_10` for the 75 nearest rows. */
  recall_at_75: number | null;
}

/** A fresh idempotency key for an existing, published namespace. */
export interface WriteKey {
  idempotency_key: string;
}

/** Explicit changes and filter matches for this request. */
export interface WriteResponse {
  upserted: number | bigint;
  deleted: number | bigint;
  /** Present when the request has patches. */
  patched?: number | bigint | null;
  /** The patches and conditional changes that did not apply; present when the request has any. */
  skipped?: number | bigint | null;
  /** Documents matching `delete_where` before explicit changes, present when supplied. */
  delete_where_matched?: number | bigint | null;
  /** Documents matching `patch_where` after filter deletes and before explicit changes, present when supplied. */
  patch_where_matched?: number | bigint | null;
}

/** The body of an error answer of the reader and of the writer's namespace routes. */
export interface ErrorBody {
  /** A code that [`docs/http-api.md`](../docs/http-api.md) lists. */
  error: string;
  /** With `invalid_argument`, when it can be named: the member of the body that failed, as a path in the route's request schema such as `caps[1].max`. Never a value of the body. */
  member?: string | null;
}

/** A lexical match in its original spelling. Absent for vector-only hits. */
export interface Snippet {
  /** `searchable_text` for the body, otherwise the name of a returned attribute. */
  field: string;
  /** Zero-based element position for an array. */
  index?: number | null;
  text: string;
  /** Whole matching tokens as [start, end) in Unicode codepoints of this snippet. Never use as fetch offsets. */
  ranges: number[][];
}

/**
 * Executed path of a single HTTP search. Only lanes that ran are present.
 * The publication and degraded lanes are in the enclosing response metadata.
 */
export interface SearchDiagnostics {
  lexical?: LexicalExecution | null;
  dense?: DenseExecution | null;
  /** The reranking stage ran, including attempts that degraded. */
  rerank: boolean;
}

export interface LexicalExecution {
  candidate_limit: number | bigint;
  /** Rows handed to ranking, or the final page for a direct BM25 page. */
  retained: number | bigint;
  filter: SearchFilter;
  /** The lexical lane ranked and returned the requested page directly. */
  direct_page: boolean;
  /** Another window was fetched for ties or repeated rows. */
  widened: boolean;
}

/** Selection applied by the reader, including authorization. */
export type SearchFilter = "row_mask" | "sql" | "sql_and_row_mask" | "selected_rows" | "partition_routing";

export interface DenseExecution {
  candidate_limit: number | bigint;
  /** Rows handed to ranking after refinement. */
  retained: number | bigint;
  route: VectorRoute;
  filter: SearchFilter;
  /** A partition walk took more than nprobes in at least one segment. */
  probes_widened: boolean;
  /** The configured widening bound stopped a walk early. */
  probes_cut_short: boolean;
  /** A larger candidate pool was used for refinement or a tie retry. */
  widened: boolean;
}

/** How the answering vector search obtained its candidates. */
export type VectorRoute = "indexed" | "exact_requested" | "exact_fallback";
