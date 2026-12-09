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

Stages at 100,000 users, fastest of 7, two runs. #1159 is in, so `validate` uses hash sets:

| stage | ms |
|---|---|
| sha256 of the bytes | 32–41 |
| first read (the members, for the version and `check_document`) | 67–78 |
| typed read | 83–98 |
| `validate` | 26–35 |
| index (`IndexedIdentity`) | 29–38 |

`parse_contract::<IndexedIdentity>` covers everything above except the sha256. Fastest of 7, two runs each:

| users | first read, then the typed read | one read (#1083) |
|---|---|---|
| 10,000 | 21.7, 21.8 ms | 10.7, 11.9 ms |
| 100,000 | 187, 222 ms | 121, 128 ms |

Before #1159, `validate` took 189–205 ms at 100,000 users, about half of the parse. That number comes from an earlier harness built at `opt-level = 3`.

Not measured here: the GET of the artifact. An identity of 66 MiB is also larger than the 32 MiB a reader process keeps (`ARTIFACT_BYTES_KEPT`), so it is read and parsed again at each open of a generation.

## Requests and settings

The `search` arguments are measured as the MCP tool reads them: bytes to a JSON value, the value to `SearchInput`, then `validate`. The HTTP query route is being rewritten in #1082 and is not measured.

| case | bytes | to JSON value | to input | validate |
|---|---|---|---|---|
| typical | 168 | under 1 µs | under 1 µs | under 1 µs |
| every list at its bound | 641,082 | 181–227 µs | 82–101 µs | about 1 µs |

`with_settings` of the policy fixture takes 0.2–0.3 µs.

None of these reaches 10 % of a request, so nothing changes for them.
