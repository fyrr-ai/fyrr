# Contract load and request parsing in fyrr-core

`cargo bench -p fyrr-core --bench contract_load` measures what the reader and the
writer pay inside `fyrr-core`:

- the load of a stored identity artifact, stage by stage;
- the parse and validation of a `search` request;
- `Config::with_settings`.

The bench uses the `bench` profile, which inherits `release` (fat LTO, one codegen unit). It ran on a 12th Gen Intel Core i9-12900H (20 threads), which other builds shared at the time, and prints the fastest and the median of its runs: 7 for an identity, 10,001 or 101 repetitions for a search and 10,001 for `with_settings`.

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

## Requests and settings

The `search` arguments are measured in three steps:

1. bytes to a JSON value with `serde_json::from_slice::<Value>` on the bare arguments: a standalone JSON baseline, not the reader's `mcp::unique` read of the JSON-RPC envelope;
2. the value to the request: `mcp::decode::<SearchInput>` and `QueryRequest::from`, as the MCP tool runs them, each run on its own copy of the value, made before the clock starts;
3. `validate`.

The filter-heavy request fills the top-level filter lists and the 64-node tree, with scalar `eq` leaves and no query vectors. The HTTP query route reads its body with `decode_bytes` (#1082) and is not measured. Fastest of 10,001 (typical) or 101 (filter-heavy) repetitions, two runs:

| case | bytes | standalone JSON baseline | to the request | validate |
|---|---|---|---|---|
| typical | 168 | under 1 µs | under 1 µs | under 1 µs |
| filter-heavy | 641,082 | 201–221 µs | 112–122 µs | under 1 µs |

`with_settings` of the policy fixture takes 0.2–0.3 µs.

These are absolute times; no end-to-end request is measured here, and #1083 changes nothing for them.
