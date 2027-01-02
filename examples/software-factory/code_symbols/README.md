# Look up a declaration at a pinned revision

This offline experiment needs v0.3.0. From the repository root, set
`FYRR_BIN` and `FYRR_READER_BIN` to the absolute paths of the full and
reader-only builds. Run both replays in the connector development environment.

```sh
cd connectors
uv run --locked --all-extras pytest -qs ../examples/software-factory/code_symbols
```

## Compare lookup layouts

The tests start disposable closed namespaces on loopback. Each layout gets
the same files, passages and readers. The first write measures initial load,
followed by a one-file edit, a move with an extractor upgrade and a clean
import. Each write is one HTTP request. The exact lookup report counts
HTTP calls, object-store operations and mean compact JSON bytes for both
the reader response and the final answer over 50 ambiguous names. Timing
includes the HTTP write and acknowledgement. Automatic maintenance is off
so the publication changes only on explicit writes.

In [the replay](test_lookup.py), `ask` binds [lookup](lookup.py) to a reader
key and a frozen tree. Try these calls inside the live deployment.

| Call | Result |
| --- | --- |
| `ask(path="nested.py")` | Partial outline including the import and inner function |
| `ask(qualified="B.run")` | Both overloads with signatures |
| `ask(name="π", body=80)` | Declaration and up to 80 more UTF-8 bytes |
| `ask(identifier="žluť")` | One case-sensitive occurrence from the reader, with its record revision |
| `ask(literal="ghost", path="a.py")` | Literal ranges including strings and comments |
| `ask(pattern={"kind":"method","signature":"*int*"})` | Globs on fields of the same syntax node |
| `ask(words="needle")` | Keyword excerpt. Add `hybrid=True` with an approved embedding configuration |

[Identifier lookup](../../../docs/http-search.md#one-code-identifier) asks
for one whole name with strong consistency. Use `literal` for substrings.
The helper keeps the reader's excerpt and gives two ways to reopen it.

- Within the record, `start` and `end` count Unicode codepoints. Pass this
  half-open range with `record_id` and `record_revision` to `fetch`.
- If the exact excerpt occurs once in the verified Git blob, `start_byte`
  and `end_byte` locate its UTF-8 bytes. Read `start_line` through `end_line`
  in the pinned file for the complete lines, including any indentation
  stored in a preceding record. This requires access to the whole file.

Repeated text gives `partial` with the record citation and no file
coordinates. An excerpt absent from the pinned blob gives `changed`.
The query adapter passes through `scan_limit_exceeded` so the helper
reports `partial`. A complete empty page gives `missing`. Other reader
failures give `unavailable`.

The reader filters grants first. The replay assumes uniform file grants
and one trusted tree per publication. It checks the Git blob ID before
reading local bytes. Byte ranges are half-open and lines are one-based
and inclusive. Embedded SQL keeps separate ranges around interpolation.
A publication or digest mismatch returns `changed`. Pass `next` as `cursor`
with the same request to recheck access and get another page. Each page
fits 4096 bytes. Candidate limits are 250 listed documents, 75 ranked
hits and 75 literal occurrences. Narrow by path for partial results.

[Hand annotations](labelled_sources.py) exercise retrieval independently of a
parser. The hybrid test uses synthetic vectors and a labelled resolved import
to check routing. It does not measure compiler resolution or model quality.

## Check the installed producer and CLI

[The producer replay](test_producer.py) serves the same files from a local
GitHub fixture. It runs `writer sync` and `writer commit`, then compares every
symbol in the HTTP response with the hand labels. Rust, Python, TypeScript,
TSX, JavaScript, JSX, Go, Java, C#, Kotlin, PHP, C, C++, Scala, Swift,
Ruby and Lua publish syntax. Shell functions stay text. Python covers `.pyw` and Jupyter
code cells with identical text in metadata, Markdown and outputs.
Vue, Svelte and Astro fixtures check
nested symbols in separate script blocks, including a literal `</script>`.
SQL, Terraform, HCL, Make and Docker fixtures check named declarations.
YAML and Markdown check a workflow job and a heading outside a code fence.
Python and shell check SQL table names inside literal arguments. The
interpolated SQL example uses manual labels only. Each case includes a
duplicate path, CRLF, Unicode, decoys and an unfinished edit. Syntax errors
drop symbols but keep the text. In notebooks this applies only to the
broken cell. The replay checks duplicate names on either side of the edit
and the corrected cell after sync. An open Markdown fence hides headings
through the end of the file. Zig exercises text fallback.

The [matrix](../parity/MATRIX.md) checks 51 syntax paths. Both builds
agree on 519 passes offline and 525 with held-out files, with zero failures
and the release still open. The lookup replay checks the hand labels on
the full reader and a clean reader-only deployment.

Both CLI builds reopen `v1.` citations with `fyrr context read`. A citation
ends at the record boundary. A source URI lets the test follow cursors
across records and compare the entire file with its pinned blob. The replay
checks two identities, an edit, a move and a clean rebuild. A test-only
dialect registers a query for Rust constants in the worker's private grammar
registry while the same reader keeps serving.

## Locate a top-level TypeScript arrow in a file you just read

In the connector development environment, use the same trusted GitHub
`Repository` and immutable `FileRef` you already have for this path.
Keep the language policy from that entry, including any override.
Pass the decoded `fyrr context read` replies in order from one authorized
traversal for this caller, either `uri` or the optional
[`file_uri` mode](../../../docs/cli.md#read-one-file-in-parts).
Use only replies you already have. Do not fetch missing pages or derive
the pin from the text.

With this directory on the Python import path, set `name` to the exact
identifier (for example `"Tea"`) and `replies` to the list of JSON responses.

```python
from const_arrow import find_arrow

hit = find_arrow(repo, ref, replies, name)
if hit:
    print(f'{hit["uri"]}#L{hit["start_line"]}-L{hit["end_line"]}')
```

The [local matcher](const_arrow.py) checks the source URI, page completion
and Git blob ID before parsing. It returns a syntax location for a direct
top-level `const` arrow, optionally exported. The UTF-8 byte range starts
at the name and ends after the body. Lines are one-based and inclusive.
A missing result means no safe answer. Other uses of the same identifier
apart from direct calls can suppress a match, as can escapes or parse limits.
The helper checks at most 64 pages of 8192 bytes each, including the final
newline. Only the CLI authenticates cursors and rechecks access on each read.
This does not resolve references, discover files or check later revocations.
Keep the result within the authorized read.
