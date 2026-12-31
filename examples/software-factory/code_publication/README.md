# Publish a frozen code tree (needs v0.3.0)

Use this example to keep search and fetch on one repository revision across
renames, interrupted writes and access changes. To replay it from the checkout
with the full `fyrr` binary on PATH, run

```sh
cd clients/python
uv sync --locked
uv run --locked pytest tests/test_factory_code_publication.py -s
```

Expect one passing test and request counts for the local toy embedding
provider, reader HTTP calls, storage operations and document writes. Counts
cover the publication window, including background storage traffic. The
verification reads run outside that window. The fixture starts one writer
and two readers with separate mirrors. It needs no Git host or model account.

## Producer contract

- Allocate a private local `Source` directory per tenant, repository, ref and
  worktree. Keep it outside the checkout being indexed. Call `initialize(writer)`
  once. Only this publisher may write its closed namespace.
- Give `publish` an increasing source event, the frozen `revision`, a complete
  path-to-blob listing and matching `File(blob_sha, sections)` values. Use
  a new event even for a force push back to an old commit. Pass `None` for
  an incomplete listing. An empty listing with a revision is an empty tree.
  A confirmed ref deletion has an empty listing and no revision.
  Omit files without text from both inputs because the writer rejects
  empty sections.
- Send `access` events separately, with their own increasing sequence and
  trusted fyrr readers. Use an empty list for unknown or revoked access.
  Set `minimum` to the first tree event safe for the grant. This blocks a new
  reader until any removals are indexed. Changing the grant patches one
  marker without embedding code.
- Keep the guide's `usr:admin` code identity private to the adapter. Use a
  caller's own client to read the marker. Never hand out the code client,
  writer or local files. All readers of the adapter share the same directory.
  The example assumes one audience per source and already bounded sections.

## Read past the first page

`fetch` still returns one page. For a known path and generation, use
`fetch_pages` inside the trusted adapter. Each step checks the caller again
and fetches at most 32 records and 64 KiB of text. The iterator keeps the
reader cursor private. Stop as soon as the requested lines are complete.

For example, to read lines 32–37 of an LF or CRLF file with a three-page
budget, join the text before splitting it. A page can end inside a line.

```python
from io import StringIO

text = ""
for chunk in source.fetch_pages(user, code, version, path, max_pages=3):
    text += chunk
    if text.count("\n") >= 37:
        break
lines = list(StringIO(text))
if len(lines) < 37:
    raise Unavailable
excerpt = "".join(lines[31:37])
```

If more text remains, asking past the budget raises `Unavailable`.
On any error, including a stale cursor or a changed grant or generation,
discard the partial answer. Never resume it against a newer generation.

## Interrupted publication

`status()` gives operators the last acknowledged generation and an incomplete
stage. Pass the exact generation to `search` and `fetch`, including for cached
references. The adapter checks the caller with a strong read, reads the code
strongly and rechecks the generation before returning. Treat any error as
unavailable. Never fall back to a cached answer.

After a `400` or `413` refusal, send a corrected event with a higher sequence
number. The journal drops the refused request so later events can proceed.

After a lost reply, retry the same event with the same client version and
credentials. The journal holds the request and its writer-issued key.
The next pass reconciles it before computing the remaining changes.
If the key expires or local state is lost, retire the old directory.
Rebuild from a verified tree and grants in
a fresh directory. Remove the retired namespace through the writer once
no process uses it. The replay uses frozen inputs. Integration with the
source extractor remains unverified.
