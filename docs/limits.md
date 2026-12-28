# Limits

> **In short**
>
> - **A search** with one `query` returns 50 results by default, and [75 at most](#search). A
>   page of `fetch` has at most 5 documents, 32 records and 64 KiB of content.
> - **A search or another read** has 10 s by default, and 300 s at most. A write can wait up to
>   10 minutes.
> - **A write request** has at most 50,000 rows and 256 MiB. A filter in it may match
>   10,000 documents.
> - **A connector document** has an ID of at most 512 bytes and a link of at most 4,096 bytes.
>   Its text may have [`writer.document_max_bytes`](reader-writer.md#writer).
> - The limits in the table are fixed. The ones that you can set are
>   [on other pages](#limits-you-can-set).

What you get when you go over a limit depends on where you are:

- **MCP tools:** an error, such as `invalid_argument`. See the
  [tool errors](mcp-tools.md#errors).
- **HTTP routes of the reader:** `400 invalid_argument` for most arguments, and
  `413 invalid_argument` for a body over 1 MiB. Too many rows of an aggregate and too many
  names of a list have [codes of their own](http-api.md#errors).
- **Write requests:** `413 row_too_large` for a row that is too large, and `409 rejected`
  for a filter that matches too many documents. See
  [Writer errors](http-write.md#writer-errors).
- **Connectors:** the document or its batch is invalid. See
  [Errors, limits and retries](connectors/authoring.md#errors-limits-and-retries).

## All fixed limits

A row is a maximum unless it says otherwise. The names are those in
[`limits.rs`](../crates/fyrr-core/src/limits.rs).

### Connector documents

| Constant | Value | Unit | What it limits |
| --- | --- | --- | --- |
| `limits::MAX_ID_BYTES` | 512 | bytes | The ID of a source, document, record, container or listing. Also one value of a `sources` or `source_types` filter. |
| `limits::MAX_URI_BYTES` | 4,096 | bytes | The link to a document (`source_uri`). |
| `limits::MAX_REVISION_BYTES` | 256 | bytes | A `source_revision` or `permission_revision`. |
| `limits::MAX_METADATA_VALUE_BYTES` | 1,024 | bytes | A title, author, team, project, status or label of a document. Also one value of an `authors` or `projects` filter. |
| `limits::MAX_LABELS` | 32 | labels | Labels of a document. |
| `limits::MAX_CONNECTOR_MAP_BYTES` | 16,384 | bytes | The `connector_map` of a document, as JSON (16 KiB). |
| `limits::MAX_ATTRIBUTES` | 64 | attributes | `key=value` attributes of a document. |
| `limits::MAX_ATTRIBUTE_KEY_BYTES` | 128 | bytes | The key of such an attribute. |
| `limits::MAX_ATTRIBUTE_BYTES` | 512 | bytes | A whole `key=value` attribute, with its key. |
| `limits::MAX_READERS` | 16,384 | references | Readers of one document, section or grant, or members of one group. |
| `limits::MAX_READER_REF_BYTES` | 600 | bytes | A reader or member, `usr:<id>` or `grp:<id>`. |
| `limits::MAX_CURSOR_BYTES` | 16,384 | bytes | The [cursor](connectors/authoring.md#cursors) of a connector (16 KiB). |
| `limits::MAX_ENVELOPE_BYTES` | 268,435,456 | bytes | A batch of a connector, a part of a permissions read, or the body of a write request (256 MiB). `writer.commit.group_max_bytes` applies where it is less. |

### Write requests and schemas

| Constant | Value | Unit | What it limits |
| --- | --- | --- | --- |
| `limits::write::MAX_TEXT_BYTES` | 16,384 | bytes | Text of a single record, including one section of an upsert. |
| `limits::write::MAX_ROWS` | 50,000 | rows | Upserts, patches and deletes of one write request, together. More is `413 too_many_rows`. |
| `limits::write::MAX_FILTER_WRITE_DOCUMENTS` | 10,000 | documents | Documents that one `delete_where` or `patch_where` may match. With more, the request is `409 rejected` and changes nothing. |
| `limits::schema::MAX_ATTRIBUTES` | 128 | attributes | Typed attributes that a namespace can declare. |
| `limits::schema::MAX_NAME_BYTES` | 128 | bytes | The name of a typed attribute. |
| `limits::schema::MAX_VALUE_BYTES` | 4,096 | bytes | The value of a `string` attribute. |
| `limits::schema::MAX_VECTOR_ATTRIBUTES` | 16 | attributes | Named vector attributes that a namespace can declare. |

### Search

| Constant | Value | Unit | What it limits |
| --- | --- | --- | --- |
| `limits::mcp::MAX_QUERY_BYTES` | 4,096 | bytes | The text of one `query`. |
| `limits::mcp::DEFAULT_SEARCH_LIMIT` | 50 | results | Default `limit` of a `search` with one `query`, or of a listing. |
| `limits::mcp::MAX_SEARCH_LIMIT` | 75 | results | Largest `limit` of a `search` with a `query` or a `vector`. |
| `limits::mcp::MAX_LISTING_WINDOW` | 1,000 | results | Largest `offset + limit` of a listing. To go further, [scan by the document key](mcp-tools.md#paging-and-scanning). |
| `limits::mcp::MIN_QUERIES` | 2 | queries | Fewest entries of `queries`. For one text, use `query`. |
| `limits::mcp::MAX_QUERIES` | 16 | queries | Most entries of `queries`. |
| `limits::mcp::MULTI_QUERY_LIMIT` | 20 | results | Default and largest `limit` for each query of `queries`. |
| `limits::mcp::MAX_QUERY_VECTORS` | 32 | vectors | Query vectors of one search of a multi-vector attribute. |
| `limits::mcp::MAX_EXCLUSIONS` | 100 | entries | Entries of `exclude`. |
| `limits::mcp::MAX_EXACT_ROWS` | 100,000 | rows | Rows that an `exact` search may scan, after the filter and the caller's permissions. |
| `limits::mcp::MAX_ORDER_KEYS` | 4 | keys | Sort keys in the `order_by` of a listing. |
| `limits::mcp::MAX_CAPS` | 4 | attributes | Attributes that `caps` limits in one query. |
| `limits::mcp::MAX_CONTAINS` | 16 | conditions | `contains` conditions of one query. |
| `limits::mcp::MAX_PHRASE_SLOP` | 0 | tokens | Other tokens that `phrase.slop` allows between two tokens of a phrase: none. |
| `limits::mcp::MAX_FUZZINESS` | 2 | edits | Changed characters that `query_fuzziness` allows in a term. |
| `limits::mcp::MAX_FUZZY_TERMS` | 32 | terms | Terms that `query_fuzziness` may change, over all attributes of the query. A repeated term counts each time. |
| `limits::mcp::MAX_FUZZY_TERM_CHARS` | 24 | characters | Longest term that `query_fuzziness` may change. A longer one must match exactly. |
| `limits::mcp::MAX_QUERY_ATTRIBUTES` | 8 | attributes | Attributes that `query_attributes` names in one query. |
| `limits::mcp::MIN_QUERY_ATTRIBUTE_WEIGHT` | 0.000001 | weight | Smallest weight of an attribute in `query_attributes`. |
| `limits::mcp::MAX_QUERY_ATTRIBUTE_WEIGHT` | 100 | weight | Largest weight of an attribute in `query_attributes`. |
| `limits::mcp::MAX_BOOSTS` | 8 | boosts | `boosts` of one query. |
| `limits::mcp::MAX_BOOST_WEIGHT` | 1,000,000 | weight | Largest weight of a boost. |
| `limits::mcp::DEFAULT_RANK_CONSTANT` | 60 | constant | Default rank constant of a reciprocal rank fusion. |
| `limits::mcp::MAX_FUSION_WEIGHT` | 1,000,000 | weight | Largest weight of a fusion. |
| `limits::mcp::EXCERPT_CODEPOINTS` | 1,200 | codepoints | Default and largest length of an excerpt. |
| `limits::mcp::MAX_HIGHLIGHTS` | 100 | ranges | Matches that one excerpt marks. |
| `limits::mcp::RESPONSE_MIN_HITS_PER_QUERY` | 4 | hits | When an answer is cut to `reader.max_response_bytes`, every query first keeps this many hits. If it is still too large, texts go next, then more hits. |

### Filters

| Constant | Value | Unit | What it limits |
| --- | --- | --- | --- |
| `limits::mcp::MAX_FILTER_NODES` | 64 | nodes | Size of a `filter`. Every `and`, `or`, `not` and comparison counts. |
| `limits::mcp::MAX_FILTER_DEPTH` | 16 | levels | Nesting of a `filter`. |
| `limits::mcp::MAX_FILTER_VALUES` | 64 | values | Values in one list of a filter, or in a list of sources, projects, authors or attributes. |
| `limits::mcp::MAX_ATTRIBUTE_FILTERS` | 16 | entries | Entries of the `attributes` filter of a search. Also the number of attribute keys in `list_filters` (needs v0.3.0). |
| `limits::mcp::MAX_ATTRIBUTE_FILTER_VALUE_BYTES` | 384 | bytes | One value in the `attributes` filter. |
| `limits::mcp::MAX_REGEX_BYTES` | 512 | bytes | The regular expression of a `matches` filter. |
| `limits::mcp::MAX_REGEX_PROGRAM_BYTES` | 262,144 | bytes | The same expression after compiling (256 KiB). Repetitions and large character classes make it grow. |

### Time and other tools

| Constant | Value | Unit | What it limits |
| --- | --- | --- | --- |
| `limits::mcp::DEFAULT_DEADLINE_MS` | 10,000 | milliseconds | Default `deadline_ms` of a request (10 s). |
| `limits::mcp::MAX_DEADLINE_MS` | 300,000 | milliseconds | Largest `deadline_ms` (5 minutes). |
| `limits::mcp::FETCH_MAX_DOCUMENTS` | 5 | documents | Documents on one page of `fetch`. `next_cursor` leads to the rest. |
| `limits::mcp::FETCH_MAX_RECORDS` | 32 | records | Records on one page of `fetch`. |
| `limits::mcp::FETCH_MAX_CONTENT_BYTES` | 65,536 | bytes | Content on one page of `fetch` (64 KiB). |
| `limits::mcp::MAX_CURSOR_BYTES` | 16,384 | bytes | A `fetch` cursor (16 KiB). |
| `limits::mcp::MAX_WINDOW_CONTEXT_CODEPOINTS` | 65,536 | codepoints | `context` of a `fetch` window. |
| `limits::mcp::LIST_FILTERS_MAX_VALUES` | 64 | values | Values that `list_filters` reports for a field. With more, the field says `too_many` and lists none. |
| `limits::mcp::MAX_AGGREGATIONS` | 16 | aggregates | Aggregates in one `aggregate` request. |
| `limits::mcp::MAX_GROUP_BY_FIELDS` | 4 | fields | Fields that one `aggregate` request groups by. |
| `limits::mcp::MAX_AGGREGATE_GROUPS` | 1,000 | groups | Groups in the answer of `aggregate`. With more, the request fails. |
| `limits::mcp::MAX_TELEMETRY_STAGES` | 16 | stages | Stages in one telemetry map of an answer. |
| `limits::recall::MAX_SAMPLES` | 100 | vectors | Stored vectors that one `recall` request samples. |
| `limits::listing::MAX_NAMESPACES` | 10,000 | namespaces | Namespaces that a list without pages returns. With more, it fails with `too_many_namespaces`. |

### Publication and storage

| Constant | Value | Unit | What it limits |
| --- | --- | --- | --- |
| `limits::MAX_GROUP_ROWS` | 1,000,000 | rows | Rows that fyrr publishes at once. See [Publication groups](#publication-groups). |
| `limits::MAX_PENDING_CONTENT_ENVELOPES` | 1,000 | batches | Batches of one source that may wait for a commit. Also the batches that fyrr publishes at once. |
| `limits::MAX_PENDING_CONTENT_BYTES` | 17,179,869,184 | bytes | Content of one source that may wait for a commit (16 GiB). |
| `limits::MAX_ENVELOPE_AGE` | 259,200 | seconds | Age at which a waiting batch is rejected (3 days). |
| `limits::LEASE_TTL` | 60 | seconds | How long a lease on a namespace or cursor lives after its last renewal. Deleting a namespace waits this long, twice, for leases that others hold. |
| `limits::VERSION_GRACE` | 3,600 | seconds | Shortest time that maintenance keeps a version after the next one replaced it (1 hour). It protects running requests and readers that still prepare it. |
| `limits::MAX_PREPARATION` | 900 | seconds | Time in which a reader must finish preparing a new version (15 minutes). |
| `limits::MAX_OBJECT_KEY_BYTES` | 1,024 | bytes | The key of an object or path of a file, relative to the root of a namespace, in fyrr's own control objects. |

### Publication groups

`writer commit` publishes waiting batches in groups, each as a version of its own. A group ends
at 1,000,000 rows, 1,000 batches or
[`writer.commit.group_max_bytes`](reader-writer.md#the-size-of-a-group), whichever comes first.

Some work is always published whole, whatever its size: a permissions read, a members
snapshot, the waiting parts of a listing, and everything that waits for the first
publication. If it is over a limit, it is a group of its own.

### Waiting content

When 1,000 batches or 16 GiB of content of a source wait for a commit, its next content
sync stops before it reads anything, with `content_backpressure`. Run `fyrr writer commit`,
or check why the commits fail. A sync with `--full` is not stopped, nor are permissions and
members.

A batch that waits longer than 3 days is rejected.
[Lance](architecture.md#terms) keeps the files of such a batch for 7 days.

## Limits you can set

These limits are settings, or belong to one page:

| Limit | Where |
| --- | --- |
| Concurrency, memory, requests per minute, the size of the reader's mirror and of an answer | [Reader and writer settings](reader-writer.md) |
| Document size, commits and maintenance | [Reader and writer settings](reader-writer.md#writer) |
| Attributes, vectors and indexes of a namespace | [Namespace settings](tuning.md) |
| Search depth and reader memory | [Search performance and memory](performance.md) |
| Storage, embedding and sources | [Configuration](configuration.md) |
| Reader tokens of a person, API keys | [Identity and access](identity.md) |
| Arguments of the MCP tools | [MCP tools](mcp-tools.md) |
| Connections, bodies and headers over HTTP | [HTTP JSON API](http-api.md#limits) |
| Text, rows and settings of a write request | [Write documents over HTTP](http-write.md#request-limits) |
