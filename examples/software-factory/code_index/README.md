# Index selected GitHub source files (needs v0.3.0)

Fetch a permitted file and find where a definition starts in its original
Git blob. The GitHub connector can publish syntax for Rust, Python,
TypeScript (including TSX), JavaScript (including JSX, MJS and CJS),
Go, Java, C#, Kotlin (including KTS), PHP, C, C++, Scala, Swift, Ruby,
Lua and the formats below. Install the `github` and `code` extras together.
Add these fields to the existing repository entry.

```toml
code = true
code_paths = ["src/*", "scripts/*", "Dockerfile"]
code_exclude = ["src/generated/*", "src/vendor/*"]
language_overrides = [{ path = "scripts/build", language = "python" }]
```

With no paths, `code = true` keeps the legacy suffix list and renderer.
A nonempty list replaces that list. Globs match the whole case-sensitive
repository path, including slashes and dotfiles. Limit them to approved
trees. The exclusions also remove matching prose. Set `prose = false` for
a code-only tree. Issues and pull requests have separate switches.
Rules are operator settings. Git content cannot set them. Symlinks and
submodules are skipped. Only changed, selected blobs within the size
limit need reading when the tree advertises sizes.

For `.h`, the first 1,024 bytes select C++ if they contain the word
`namespace`, `template` or `class`, even in a comment. If the first such
word comes later or is absent, the header defaults to C.
Use `language_overrides` with `c` or `cpp` for
ambiguous files. Ruby includes `Gemfile` and `Rakefile`.

Shell scripts stay searchable as text. The map names no shell functions because
the Bash grammar can misread a file without an error. An unchanged file
indexed before this rule keeps its old map until you index it again.

Extractor `ts-7` recognizes `.pyw` as Python. For Jupyter notebooks
(`.ipynb` or the `ipynb` override), `ts-8` parses each code cell as Python,
joining a list of source strings when needed. Markdown, raw cells, outputs
and metadata stay text. If either `metadata.kernelspec.language` or
`metadata.language_info.name` specifies a language other than `python`,
`python3` or `ipython` (case-insensitive), the file gets `text_fallback`
with `unsupported_grammar`. Missing language information defaults to Python.

A syntax error, unfinished definition or IPython magic can prevent a cell
from parsing. That whole cell stays text. Exact definitions in other cells
remain available with file status `partial` and reason `incomplete_parse`.
Fix the cell and sync again to index its definitions. Invalid notebook JSON,
duplicate keys or malformed code sources still drop all symbols.

Byte offsets and line numbers refer to the original Git blob. A definition
and its signature must appear verbatim in one JSON string. Multiline
definitions, other JSON escapes within a definition and definitions split
across strings have no contiguous source span. They stay text and make
the file `partial`. Other exact definitions in the same parsed cell can
still appear.

Vue and Svelte scripts use JavaScript by default and TypeScript with
`lang="ts"`. Astro frontmatter and scripts default to TypeScript. Each
block parses independently at its original byte and line positions.
The scanner skips HTML comments, templates and styles. It does not compile
components or resolve imports. A syntax error in one block drops symbols
for the file. Template expressions and interpolated queries stay text.

SQL indexes `CREATE TABLE`, including schema-qualified names. HCL covers
Terraform `variable` blocks and top-level assignments in `.tf`, `.tfvars`
and `.hcl`. A `Makefile` publishes single-word targets except those starting
with a dot, such as `.PHONY`. The signature ends at the colon. The source
span includes prerequisites and the recipe. A `Dockerfile` publishes named
stages from `FROM … AS` on Linux x86-64 and Apple silicon, the platforms
with wheels. SQL, Make and Docker syntax that the grammar rejects remains
searchable as text with `partial` status.

For `.yaml` and `.yml`, each document publishes top-level keys. A `jobs`
mapping publishes only its job IDs. A manifest with `apiVersion`, `kind`
and a `metadata` mapping publishes only the `name` entry as a resource.
Labels stay text. Block and flow mappings work without expanding aliases.
A conservative depth check sends deeply nested YAML to text with `parse_limit`.
Markdown (`.md`) publishes ATX and setext headings outside code fences.
These names are flat. Long names over the 256-byte capture limit stay text.

A direct Python `.execute("…")` call or shell `psql -c '…'` command can
publish SQL `CREATE TABLE` definitions and `table_reference` spans inside
the host file. A reference covers just the relation name, including any
schema. It does not resolve a target. Only a literal first argument with
plain quotes qualifies. Escapes, concatenation, interpolation and queries
the SQL grammar rejects stay text. Embedded SQL uses only the time and
metadata space left after host definitions. A file can be `parsed` with
some or all SQL references omitted.

See the [coverage matrix](../parity/MATRIX.md) for current syntax paths,
both reader builds, held-out results and release gaps.

Some declarations remain searchable only as text. These include the alias
in C's `typedef struct { ... } Name;`, Swift `init`, `deinit` and `subscript`,
Lua assignments such as `M.f = function() end`, and Scala `given` and `type`.

## Read the result

Use the GitHub source and file root ID with `fetch`. Within the namespace,
the stable root identifies the numeric repository, branch and path. In
`connector_map`, the file version is the tuple
`(tenant, repo, ref, path, blob_sha, revision, language, extractor_version)`.
Here `tenant` is the verified installation owner's `github.com:<id>`,
`repo` is the numeric repository ID and `revision` is the immutable commit
used in the file URI when this blob was rendered. An unrelated push leaves
that URI alone. Check current branch membership separately before edits.

Read `sections` in order alongside the fetched records. For example, the
second section of the replay's Python file has this map entry.

```json
{
  "source_span": {"start_byte":7,"end_byte":52,"start_line":2,"end_line":3},
  "code_symbol": {
    "qualified_name":"refill",
    "kind":"function",
    "signature":"def refill():",
    "enclosing_symbol":null,
    "source_span":{"start_byte":7,"end_byte":51,"start_line":2,"end_line":3}
  }
}
```

Offsets are zero-based UTF-8 bytes, end exclusive. Lines start at one
and include both endpoints. LF advances the line. The final newline
belongs to the section above. A definition can span multiple sections,
including nested definitions. Only its first section has its symbol.
Names use dots for lexical nesting. Go methods include their receiver
type, so `func (c *Cup[T]) Drink()` is `Cup.Drink`. Overloads can share a name.
Use the file version and symbol range to disambiguate them.

- `parsed` means the pinned grammar accepted the file and the supported
  captures fit. Syntax cannot prove a reference's target.
- `partial` with `incomplete_parse` or `symbol_limit` keeps the text.
  Only notebooks with `incomplete_parse` can also keep exact symbols.
  The pinned grammars can report a missing separator for a Go
  type declaration at EOF without a newline or a Kotlin method ending on
  the same line as the closing class brace. The Ruby grammar can reject
  class names starting with a non-ASCII capital letter. A successful parse
  that exceeds the 16 KiB connector map reports `metadata_limit`.
- `text_fallback` with `unsupported_grammar`, `missing_extra` or
  `parse_limit` keeps UTF-8 text without symbols, except SQL names in shell
  files, which use `unsupported_grammar`. The parser accepts up
  to 256 KiB and 512 captures with a 250 ms cooperative deadline.
  With `binary`, `invalid_utf8` or `size_limit`, only the reason is
  published. There are no source coordinates for that marker.

When the map fills up, it contains a prefix of the section records.
The remaining text stays searchable. A file that fell back to text
keeps its original reason even when its map fills up.

Each source section is at most 4,096 bytes. Imports, comments and long
bodies stay in order. Change a trusted override to correct detection.
Bump `NOTEBOOK_VERSION` for notebook rules, `EXTRACTOR_VERSION` for other
files and both for shared changes to detection, grammar pins or queries.
The connector rechecks selected files when that stamp or
`document_max_bytes` changes, including files previously over the limit.

On upgrade from `ts-7`, the first sync with the Python grammar refreshes
selected notebooks once, except those the Git tree already shows exceed
the document or parse limit. This includes healthy and malformed notebooks.
The old revision stamp carries no parse status, so the connector cannot
identify affected cells before reading the blob. Other files retain their
existing stamps, including `.ipynb` files overridden to another language.

## Reproduce the decision

Export `FYRR_BINARY` and `FYRR_READER_BIN` as absolute paths for the full and
reader-only executables. These commands run from the checkout root. The
first two uv commands prepare the locked connector environment and cache
the optional comparison packages. Only setup needs package access.

```sh
d=examples/software-factory/code_index
mkdir -p target
uv sync --project connectors --locked --all-extras
uv run --project connectors --locked --all-extras --with cocoindex==1.4.1 --with semantic-text-splitter==0.33.6 python -V
connectors/.venv/bin/python "$d/replay.py" "$FYRR_BINARY"
connectors/.venv/bin/python -m pytest -q "$d/test_compare.py"
uv run --offline --project connectors --locked --all-extras --with cocoindex==1.4.1 --with semantic-text-splitter==0.33.6 python "$d/compare.py" >target/comparison.jsonl
```

For just the two built-in baselines run
`connectors/.venv/bin/python "$d/compare.py" --quick`. With no second
executable the comparison uses only the full reader. Without the optional
packages the default sweep reports the missing arms on stderr and runs
the built-in size variants. Expect 13 JSON lines for the full sweep.
All services use loopback and temporary local storage. There are no
embeddings, GitHub credentials or paid services. The script disables
CocoIndex usage tracking.

### Production connector replay

`replay.py` drives a synthetic GitHub server through real
`writer sync`, `writer commit` and HTTP reads with two independent keys.
It stops after staging the edit, checks the old publication, restarts
sync and checks the new one after commit. It also compares all remaining
file texts with a clean import. One local run gave these counts.

| Step | GitHub requests | Blob reads | Upserts | Deletes |
| --- | ---: | ---: | ---: | ---: |
| Load | 56 | 11 | 11 | 0 |
| Idle | 9 | 0 | 0 | 0 |
| Edit and restart | 21 | 1 | 1 | 0 |
| Rename | 27 | 1 | 1 | 1 |
| Delete | 9 | 0 | 0 | 1 |
| Change access | 15 | 0 | 0 | 0 |
| Clean import | 54 | 10 | 10 | 0 |

### Splitter and runtime comparison

One Linux x86-64 run used [both CI builds](https://github.com/fyrr-ai/fyrr/actions/runs/52755446969)
of fyrr 0.2.1 at `6873baf16`, Python 3.13.15 and extractor `ts-7`.
Each arm starts a fresh process, one closed HTTP writer and two independent
reader mirrors. Both readers check the same publication. The eight selected
files total 20,714 UTF-8 bytes. The SHA-256 of the sorted JSON corpus is
`ed437628f2096719be552278a94a90365b0ede73970869bcdd43291fef059ad4`.

- The original five probes cover Rust, Python and TypeScript from the
  replay, Requests 2.34.2 (`requests/structures.py`) and PyJWT 2.15.1
  (`jwt/utils.py`).
- Four held-out probes use two more locked upstream files. They cover
  `intranges_from_list` and `intranges_contain` in idna 3.20
  (`idna/intranges.py`), plus `start_connect` and `get_connect_duration`
  in urllib3 2.8.0 (`urllib3/util/timeout.py`).
- `calls.py` calls all nine names and `absentdefinition`, which has no
  declaration. A ninth file, `excluded.txt`, must stay out of the index.

Each strong keyword query gets three hits and 400 characters per excerpt.
Count a name once if its expected declaration appears in the right file's
excerpt. The held-out score is a subset of the total. Count a decoy once
per query returning the call-only file. Count all hits for the absent
definition. These are false positives for definition lookup.

Tree-sitter bounds sections in bytes. Legacy uses the file renderer with
a 16,384-byte path-prefix budget. CodeSplitter and RecursiveSplitter use
characters. Direct and SDK rows use the same RecursiveSplitter. The
latter adds the Python SDK target and reopens its checkpoint each turn.

Rows, bytes, load and parse CPU below are for first import. Peak RSS is
the process high-water mark across stages. Update time includes splitting
and waiting for the writer. Its median takes one edit, rename, delete and
rights change each. Selection and verification are outside that timer.

| Arm | Size / overlap | Rows | Bytes | Exact / 9 | Held out / 4 | Load ms | Parse CPU ms | Peak KiB | Median update ms |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Legacy | 16384 / 0 | 8 | 20829 | 7 | 3 | 416.95 | 2.14 | 46236 | 276.23 |
| Tree-sitter | 4096 / 0 | 60 | 20714 | 7 | 4 | 842.76 | 171.53 | 118256 | 327.49 |
| Tree-sitter | 500 / 0 | 82 | 20714 | 7 | 4 | 761.28 | 227.72 | 119608 | 386.16 |
| Tree-sitter | 1000 / 0 | 67 | 20714 | 7 | 4 | 690.35 | 230.22 | 119904 | 338.56 |
| CodeSplitter | 500 / 0 | 76 | 20391 | 8 | 4 | 522.83 | 4.65 | 51316 | 542.60 |
| CodeSplitter | 1000 / 0 | 41 | 20551 | 9 | 4 | 278.50 | 4.52 | 51788 | 362.25 |
| CodeSplitter | 1000 / 150 | 41 | 21454 | 9 | 4 | 236.51 | 4.01 | 51816 | 231.99 |
| Recursive direct | 500 / 0 | 61 | 20605 | 8 | 4 | 283.07 | 8.19 | 70120 | 249.44 |
| Recursive direct | 1000 / 0 | 32 | 20655 | 8 | 4 | 478.49 | 7.67 | 70844 | 246.06 |
| Recursive direct | 1000 / 150 | 32 | 21515 | 9 | 4 | 424.12 | 6.42 | 70472 | 229.80 |
| Recursive SDK | 500 / 0 | 61 | 20605 | 8 | 4 | 455.86 | 4.76 | 77652 | 255.97 |
| Recursive SDK | 1000 / 0 | 32 | 20655 | 8 | 4 | 346.89 | 9.21 | 78188 | 273.78 |
| Recursive SDK | 1000 / 150 | 32 | 21515 | 9 | 4 | 417.02 | 10.21 | 77604 | 373.31 |

All 13 arms returned the call-only file for **9/9** names and one hit
for the absent definition. Both mirrors agreed on every score. All 13
passed the edit, rename, deletion and revocation checks. The old text
disappeared, the old and deleted IDs could no longer be fetched, and
only the new reader could fetch the seven remaining files.

The stage breakdown below is for Tree-sitter at 4,096 bytes. GitHub counts
include blob reads. HTTP counts are writer and combined reader requests,
including verification pages. Storage writes count object-store operations
other than GET, HEAD and LIST during selection and update. Rows and bytes
count submitted section text, including overlap, checked by fetching every
page on both mirrors. CPU and peak RSS cover the Python process including
the loopback GitHub fixture and native extensions, excluding fyrr processes.
Parse CPU is part of update CPU. All times are milliseconds.

| Stage | GitHub / blobs | HTTP writes / reads | Storage writes | Rows / bytes | Select ms | Select CPU | Update ms | Update CPU | Parse CPU |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| load | 31 / 8 | 1 / 40 | 31 | 60 / 20714 | 248.59 | 252.81 | 842.76 | 172.91 | 171.53 |
| idle | 8 / 0 | 0 / 2 | 0 | 0 / 0 | 117.67 | 119.30 | 0.01 | 0.02 | 0.00 |
| edit | 9 / 1 | 1 / 6 | 25 | 2 / 51 | 71.19 | 71.83 | 491.83 | 1.75 | 0.15 |
| rename | 8 / 0 | 1 / 6 | 25 | 2 / 51 | 93.39 | 94.57 | 350.32 | 1.28 | 0.22 |
| delete | 8 / 0 | 1 / 4 | 23 | 0 / 0 | 213.40 | 215.88 | 208.04 | 0.87 | 0.00 |
| rights | 15 / 0 | 1 / 32 | 25 | 58 / 20662 | 101.51 | 103.45 | 304.65 | 6.21 | 5.03 |

All arms made the same number of GitHub and writer requests. CodeSplitter at
500 characters needed two extra reader requests each on load and rights
because one file exceeded 32 records. All idle checks made zero blob
reads, writer requests and object-store writes. Background maintenance
was disabled for the comparison.

The comparison uses the connector's GitHub tree, blob validation and
permission feed. A shared selection algorithm caches blobs by SHA, so a
rename reuses the bytes. The HTTP target reapplies grants by rewriting
the remaining documents. The production replay above reads the renamed
blob again and applies grants independently. Only the SDK arm reopens
a second checkpoint. The other comparison arms diff in memory.

### Decision

**Ship one path, the direct GitHub connector with bounded 4,096-byte
Tree-sitter sections.** Its extractor identified 9/9 declarations in the
expected files and zero definitions in the call-only file. The HTTP
comparison scores text alone. Its keyword excerpts missed `lower_items`
and `force_bytes`. CodeSplitter and RecursiveSplitter reached 9/9 at
1,000 characters with 150 overlap, but still returned all the decoys.
Keep exact definitions separate from keyword ranking.

Adopt another incremental runtime only for a demonstrated correctness
or recall gain, or at least 20% lower median small-update cost with equal
guarantees. At each matched size and overlap, adding the SDK preserved
the same recall and increased the median. At 1,000 / 150 the threshold
was 183.84 ms against the direct splitter's 229.80 ms. The SDK took
373.31 ms. This small, single-run Python comparison cannot establish
recovery parity, native Rust performance or whole-repository recall.

Use the [coherent publication checks](https://github.com/fyrr-ai/fyrr/issues/2236)
before treating a revision as complete across batches, lost replies and
revocations. Confirmed callers, callees and cross-repository bindings
require [revision-matched resolution evidence](https://github.com/fyrr-ai/fyrr/issues/2238).
A name match alone leaves the target unknown.

## Replay an interrupted rename

The [publication example](../code_publication/) can also take the GitHub
connector's incremental file sections and repository grants. From the
checkout root, set `FYRR_BINARY` and `FYRR_READER_BIN` to the absolute paths of
the full and reader-only executables. Run

```sh
PATH="$(dirname "$FYRR_BINARY"):$PATH" FYRR_READER_BIN="$FYRR_READER_BIN" uv run --project clients/python --locked pytest clients/python/tests/test_factory_code_publication.py -s
```

Expect one passing test. It checks each scan against a frozen Git manifest,
loses the first of two write replies and revokes a reader before retrying.
Both mirrors must refuse an incomplete revision. The recovered files must
match a clean import. The test prints GitHub requests (including blob reads),
embedding requests, reader calls, storage operations and writes. Verification
reads run outside the measured steps. An idle scan makes no writes.

This replay maps two synthetic collaborators to the guide's readers.
The publisher stores section text and blob IDs. Use the connector replay
above to check symbol metadata and source spans.
