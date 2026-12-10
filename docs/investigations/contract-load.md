# Contract load and request parsing in fyrr-core

`cargo bench -p fyrr-core --bench contract_load` measures what the reader and the
writer pay inside `fyrr-core`:

- the load of a stored identity artifact, stage by stage;
- the parse and validation of a `search` request;
- `Config::with_settings`.

The bench uses the `bench` profile, which inherits `release` but sets thin LTO and 16 codegen units, so it compiles faster than the shipping fat-LTO, one-codegen-unit build. The identity, request and HTTP-body tables below ran under fat LTO and one codegen unit, on a 12th Gen Intel Core i9-12900H (20 threads) that other builds shared at the time. The bench prints the fastest and the median of its runs: 7 for an identity, 10,001 or 101 repetitions for a search and 10,001 for `with_settings`.

## Identity

The artifacts are synthetic, in the writer's pretty-printed contract form:

- each user has its own token and is in 8 of `users / 20` groups;
- each user has one subject binding.

10,000 users make 6.4 MiB; 100,000 make 66 MiB.

Stages at 100,000 users, fastest of 7, two runs of one build. #1159 is in, so `validate` uses hash sets:

| stage | ms |
|---|---|
| sha256 of the bytes | 32–37 |
| UTF-8 check of the bytes | 3.5–3.9 |
| first read (the members, for the version and `CHECK_DOCUMENT`, from the bytes) | 68 |
| typed read (from the text the UTF-8 check returned, as `parse_contract` reads it) | 73–74 |
| `validate` | 27 |
| index (`IndexedIdentity`) | 32 |

Each stage's time includes dropping the values it built. The stages do not add up to the parse: the table also holds the sha256, which the parse does not compute, and the first read, which the parse made only before #1083.

`parse_contract::<IndexedIdentity>` runs the typed read, `validate` and the index. Before #1083 it also ran the first read; with #1083 it runs the UTF-8 check instead. Fastest of 7, two runs each:

| users | first read, then the typed read | one read (#1083) | one read after a UTF-8 check |
|---|---|---|---|
| 10,000 | 21.7, 21.8 ms | 10.2–11.9 ms | 9.3–11.8 ms |
| 100,000 | 187, 222 ms | 115–128 ms | 112–119 ms |

The UTF-8 check (3.3–3.9 ms at 100,000 users) is within the spread between runs.

Before #1159, `validate` took 189–205 ms at 100,000 users. That number comes from an earlier harness built at `opt-level = 3`.

With inline 8-byte key prefixes in `IndexedIdentity`, single-pass principal and two-pointer group validation, and shared index validation (`IndexedIdentity::validate`), two interleaved A/B runs of the same host build (before vs. after, shared build host, fastest and median of 7 runs) measured:

| users | stage | before (fastest / median) | after (fastest / median) |
|---|---|---|---|
| 10,000 | `validate` (`IdentityArtifact`) | 6.6–7.0 / 7.5–9.2 ms | 5.1–5.4 / 5.6–5.8 ms |
| 10,000 | `validate` (`IndexedIdentity`) | 6.6–7.0 / 7.5–9.2 ms | 3.2–3.6 / 3.3–3.9 ms |
| 10,000 | `index` (`IndexedIdentity::from`) | 6.3–7.6 / 6.6–19.1 ms | 3.4–3.5 / 3.6 ms |
| 10,000 | `parse_contract::<IndexedIdentity>` | 30.9–57.2 / 36.7–107.0 ms | 16.4–25.7 / 26.2 ms |
| 100,000 | `validate` (`IdentityArtifact`) | 82.8–94.3 / 98.1–102.8 ms | 60.7 / 62.3–64.8 ms |
| 100,000 | `validate` (`IndexedIdentity`) | 82.8–94.3 / 98.1–102.8 ms | 43.0–43.1 / 44.6–45.6 ms |
| 100,000 | `index` (`IndexedIdentity::from`) | 96.6–121.6 / 140.7–161.5 ms | 40.4–40.8 / 42.7–50.2 ms |
| 100,000 | `parse_contract::<IndexedIdentity>` | 402.5–433.8 / 431.7–510.8 ms | 270.7–276.1 / 283.2–288.0 ms |

Under lighter host load matching the table above (`typed read` 87.1 ms at 100,000 users), `validate` (`IndexedIdentity`) ran in 15.9 ms fastest (16.2 ms median), `index` in 16.5 ms fastest (16.7 ms median, including dropping the artifact), and `parse_contract::<IndexedIdentity>` in 100.8 ms fastest (102.1 ms median).

Not measured here: the GET of the artifact. An identity of 66 MiB is also larger than the 32 MiB a reader process keeps (`ARTIFACT_BYTES_KEPT`), so it is read and parsed again at each open of a generation.

The synthetic identity lists its tokens in ascending order and remaps each principal's `tokens` and `groups` indices against that sorted list, matching how the writer stores them from a `BTreeSet` so `validate` takes its single ascending pass. Tokens listed in index order instead of hash order leave the pass at the fourth token and trigger the prefix-sort fallback; the earlier identity tables above ran with unsorted tokens and include that fallback. With sorted tokens and remapped indices on the same i9-12900H host under light load (`bench` profile, 64.3 MiB for 100,000 principals), `validate indexed` ran in 14.0 ms fastest (14.2 ms median), `index` in 14.1 ms fastest (14.4 ms median), and `parse_contract::<IndexedIdentity>` in 99.6 ms fastest (100.5 ms median).

## Content manifest

`parse_contract::<ContentManifest>` reads a valid manifest in one pass: the stored settings are checked while the manifest is deserialized, so it builds no map of the document's members first. The bench measures a manifest of 1,000 `FileRef`s (169 KiB), fastest / median of 101 runs, under the `bench` profile on the same i9-12900H host:

| step | fastest / median (µs) |
|---|---|
| first read (the members of the document) | 148.4 / 156.8 |
| typed read (`serde_json::from_str`, without the one-pass checks or `validate`) | 133.4 / 137.6 |
| `parse_contract` (one read with the checks of the stored settings, then `validate`) | 208.3 / 223.8 |

Skipping the members-first pass saves the full `first read` step (~150 µs) compared to reading members first and then deserializing and validating the manifest. A document that fails the single-pass typed read (malformed JSON, missing or unreadable `settings`, or a non-object) still falls back to the members-first path for the same diagnostics; an unsupported major version or a semantic validation failure on a structurally valid document is refused directly after the single read.

## Requests and settings

The `search` arguments are measured in three steps:

1. bytes to a JSON value with `serde_json::from_slice::<Value>` on the bare arguments: a standalone JSON baseline, not the reader's `mcp::unique` read of the JSON-RPC envelope;
2. the value to the request: `mcp::decode::<SearchInput>` and `QueryRequest::from`, as the MCP tool runs them, each run on its own copy of the value, made before the clock starts;
3. `validate`.

The filter-heavy request fills the top-level filter lists and the 64-node tree, with scalar `eq` leaves and no query vectors. The HTTP query route is measured separately below. Fastest of 10,001 (typical) or 101 (filter-heavy) repetitions, two runs:

| case | bytes | standalone JSON baseline | to the request | validate |
|---|---|---|---|---|
| typical | 168 | under 1 µs | under 1 µs | under 1 µs |
| filter-heavy | 641,082 | 201–221 µs | 112–122 µs | under 1 µs |

`with_settings` of the policy fixture takes 0.2–0.3 µs.

These are absolute times; no end-to-end request is measured here, and #1083 changes nothing for them.

## HTTP bodies

`cargo bench --locked -p fyrr-core --bench contract_load` also measures
`decode_bytes::<QueryRequest>` on the same typical and filter-heavy arguments
as HTTP bodies and on two dense queries. The write body has 10,000 upserts with
an ID, text and project per row. It measures the `repeats_a_member` walk in
isolation. Request construction and query validation are outside the timings.

The table gives median ranges in microseconds from two interleaved runs per
build on an Intel Core i9-12900H. Each run makes 10,001 repetitions for the
typical query and 101 for each other case.

| case | bytes | baseline | stack and entry lookup | single-pass prototype |
| --- | ---: | ---: | ---: | ---: |
| Typical query | 168 | 2.1–4.1 | 1.8–2.1 | 0.9–1.0 |
| Filter-heavy query | 641,082 | 1,098.2–1,287.9 | 568.5–618.6 | 278.9–298.4 |
| 1024-dim `vector` | 7,067 | 93.5–96.9 | 58.4–85.7 | 37.7–38.3 |
| 32×1024-dim `vectors` | 225,869 | 3,728.0–7,186.6 | 2,115.8–2,379.3 | 1,189.3–1,212.8 |
| 10,000 write rows | 598,903 | 3,603.0–6,549.3 | 1,344.9–2,206.8 | n/e |

Absolute times vary with shared host load. For example, the prototype's write
path still uses the baseline implementation and measured 1.82–1.84 ms.

The duplicate walk keeps up to 16 keys on the stack and seeds a hash set
when it sees a 17th key. Escaped keys still need owned strings. The tree
parser uses a single map entry lookup per key and checks for a repeat before
reading its value.

The single-pass prototype checks for duplicate and reserved keys in
`MapAccess`, decodes structs as maps and requires strings for unit
enums. It falls back to the existing decoder on error for the same refused
member diagnostics. Serde buffers flattened fields in `Content`, then
deserializes nested fields from that buffer beyond the wrapper's control.
The prototype failed the schema conformance test by accepting positional
arrays inside query objects, including `caps[0]`. Preserving the shape checks
would still require guarding the replayed fields. The wrapper adds 174 lines
and leaves the value-based decoder in use for tool calls and diagnostics, so
the production path keeps the tree and schema checks.
