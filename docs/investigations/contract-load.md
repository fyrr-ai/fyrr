# Contract load and request parsing in fyrr-core

`cargo bench -p fyrr-core --bench contract_load` measures what the reader and the
writer pay inside `fyrr-core`:

- the load of a stored identity artifact, stage by stage;
- the parse and validation of a `search` request;
- `Config::with_settings`.

The bench uses the `bench` profile, which inherits `release` but sets thin LTO and 16 codegen units, so it compiles faster than the shipping fat-LTO, one-codegen-unit build. The bench prints the fastest and the median of its runs: 7 for an identity, 10,001 or 101 repetitions for a search and 10,001 for `with_settings`.

Results are not yet measured: earlier runs of this bench committed no results file, so this page gives no timings. Rerun with `cargo bench --locked -p fyrr-core --bench contract_load`.

## Identity

The artifacts are synthetic, in the writer's pretty-printed contract form:

- each user has its own token and is in 8 of `users / 20` groups;
- each user has one subject binding.

10,000 users make 6.4 MiB; 100,000 make 66 MiB.

The bench times these stages separately, each including dropping the values it built:

- sha256 of the bytes;
- UTF-8 check of the bytes;
- first read (the members, for the version and `CHECK_DOCUMENT`, from the bytes);
- typed read (from the text the UTF-8 check returned, as `parse_contract` reads it);
- `validate`;
- index (`IndexedIdentity`).

The stages do not add up to the parse: the sha256 is not computed by the parse, and the first read was part of the parse only before #1083.

`parse_contract::<IndexedIdentity>` runs the typed read, `validate` and the index. Before #1083 it also ran the first read; with #1083 it runs the UTF-8 check instead. Since #1159, `validate` uses hash sets. `IndexedIdentity` keeps inline 8-byte key prefixes, validates principals in a single pass and groups with two pointers, and shares its index validation (`IndexedIdentity::validate`).

Not measured here: the GET of the artifact. An identity of 66 MiB is also larger than the 32 MiB a reader process keeps (`ARTIFACT_BYTES_KEPT`), so it is read and parsed again at each open of a generation.

The synthetic identity lists its tokens in ascending order and remaps each principal's `tokens` and `groups` indices against that sorted list, matching how the writer stores them from a `BTreeSet` so `validate` takes its single ascending pass. Tokens listed in index order instead of hash order leave the pass at the fourth token and trigger the prefix-sort fallback.

## Content manifest

`parse_contract::<ContentManifest>` reads a valid manifest in one pass: the stored settings are checked while the manifest is deserialized, so it builds no map of the document's members first. The bench measures a manifest of 1,000 `FileRef`s (169 KiB), fastest / median of 101 runs, in three steps:

- first read (the members of the document);
- typed read (`serde_json::from_str`, without the one-pass checks or `validate`);
- `parse_contract` (one read with the checks of the stored settings, then `validate`).

Skipping the members-first pass saves the `first read` step compared to reading members first and then deserializing and validating the manifest. A document that fails the single-pass typed read (malformed JSON, missing or unreadable `settings`, or a non-object) still falls back to the members-first path for the same diagnostics; an unsupported major version or a semantic validation failure on a structurally valid document is refused directly after the single read.

## Requests and settings

The `search` arguments are measured in three steps:

1. bytes to a JSON value with `serde_json::from_slice::<Value>` on the bare arguments: a standalone JSON baseline, not the reader's `mcp::unique` read of the JSON-RPC envelope;
2. the value to the request: `mcp::decode::<SearchInput>` and `QueryRequest::from`, as the MCP tool runs them, each run on its own copy of the value, made before the clock starts;
3. `validate`.

The typical request has 168 bytes. The filter-heavy request (641,082 bytes) fills the top-level filter lists and the 64-node tree, with scalar `eq` leaves and no query vectors. It runs 101 repetitions, the typical one 10,001. The HTTP query route is measured separately below. `with_settings` is measured on the policy fixture.

No end-to-end request is measured here, and #1083 changes nothing for these steps.

## HTTP bodies

`cargo bench --locked -p fyrr-core --bench contract_load` also measures
`decode_bytes::<QueryRequest>` on the same typical and filter-heavy arguments
as HTTP bodies and on two dense queries (one 1024-dimension `vector`, and 32
such `vectors`). The write body has 10,000 upserts with an ID, text and
project per row. It measures the `repeats_a_member` walk in isolation. Request
construction and query validation are outside the timings. Each run makes
10,001 repetitions for the typical query and 101 for each other case.

The duplicate walk keeps up to 16 keys on the stack and seeds a hash set
when it sees a 17th key. Escaped keys still need owned strings. The tree
parser uses a single map entry lookup per key and checks for a repeat before
reading its value.

A single-pass prototype checked for duplicate and reserved keys in
`MapAccess`, decoded structs as maps and required strings for unit
enums. It fell back to the existing decoder on error for the same refused
member diagnostics. Serde buffers flattened fields in `Content`, then
deserializes nested fields from that buffer beyond the wrapper's control.
The prototype failed the schema conformance test by accepting positional
arrays inside query objects, including `caps[0]`. Preserving the shape checks
would still require guarding the replayed fields. The wrapper added 174 lines
and left the value-based decoder in use for tool calls and diagnostics, so
the production path keeps the tree and schema checks.
