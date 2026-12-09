# Contract load and request parsing in fyrr-core

`cargo bench -p fyrr-core --bench contract_load` measures what the reader and the
writer pay inside `fyrr-core`:

- the load of a stored identity artifact, stage by stage;
- the parse and validation of a `search` request;
- `Config::with_settings`.

The bench uses the `bench` profile, which inherits `release` (fat LTO, one codegen unit). It ran on a 12th Gen Intel Core i9-12900H (20 threads), which other builds shared at the time, and prints the fastest and the median of 7 runs (an identity) or of 101 and 10,001 runs (a request, `with_settings`).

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

Each stage's time includes dropping what it built, so the stages add up to more than the parse, which drops its reads once.

`parse_contract::<IndexedIdentity>` runs the typed read, `validate` and the index. Before #1083 it also ran the first read; with #1083 it runs the UTF-8 check instead. Fastest of 7, two runs each:

| users | first read, then the typed read | one read (#1083) | one read after a UTF-8 check |
|---|---|---|---|
| 10,000 | 21.7, 21.8 ms | 10.2–11.9 ms | 9.3–11.8 ms |
| 100,000 | 187, 222 ms | 115–128 ms | 112–119 ms |

The UTF-8 check (3.3–3.9 ms at 100,000 users) is within the spread between runs.

Before #1159, `validate` took 189–205 ms at 100,000 users, about half of the parse. That number comes from an earlier harness built at `opt-level = 3`.

Not measured here: the GET of the artifact. An identity of 66 MiB is also larger than the 32 MiB a reader process keeps (`ARTIFACT_BYTES_KEPT`), so it is read and parsed again at each open of a generation.

## Requests and settings

The `search` arguments are measured as the MCP tool reads them:

1. bytes to a JSON value;
2. the value to the request: `mcp::decode::<SearchInput>` and `QueryRequest::from`, each run on its own copy of the value, made before the clock starts;
3. `validate`.

The filter-heavy request holds every filter list at its bound (`limits::mcp`) and no query vectors. The HTTP query route reads its body with `decode_bytes` (#1082) and is not measured. Fastest of 101 or 10,001 runs, two runs:

| case | bytes | to JSON value | to the request | validate |
|---|---|---|---|---|
| typical | 168 | under 1 µs | under 1 µs | under 1 µs |
| filter-heavy | 641,082 | 201–221 µs | 112–122 µs | under 1 µs |

`with_settings` of the policy fixture takes 0.2–0.3 µs.

These are absolute times; no end-to-end request is measured here, and #1083 changes nothing for them.
