# Index selected GitHub source files (needs v0.3.0)

Fetch a permitted file and find where a definition starts in its original
Git blob. The GitHub connector can publish syntax for Rust, Python,
TypeScript (including TSX), JavaScript (including JSX, MJS and CJS),
Go, Java, C#, Kotlin (including KTS), PHP, C, C++, Scala, Swift, Ruby,
Lua, shell and the formats below. Install the `github` and `code` extras together.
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
ambiguous files. The Bash grammar handles `.sh`, `.bash`, `.bats`, `.bashrc`
and scripts identified by a shell shebang. Ruby includes `Gemfile` and
`Rakefile`.

Extractor `ts-7` recognizes `.pyw` as Python. For Jupyter notebooks
(`.ipynb` or the `ipynb` override), it parses each code cell as Python,
joining a list of source strings when needed. Markdown, raw cells, outputs
and metadata stay text. If either `metadata.kernelspec.language` or
`metadata.language_info.name` specifies a language other than `python`,
`python3` or `ipython` (case-insensitive), the file gets `text_fallback`
with `unsupported_grammar`. Missing language information defaults to Python.

A notebook definition and its signature must appear verbatim inside one
JSON string. Byte offsets and line numbers refer to the original Git blob.
Definitions split across strings or containing JSON escapes, including
escaped line breaks, are omitted. Other exact definitions remain available
with `partial` status and reason `incomplete_parse`. Invalid notebook JSON
or a syntax error in any code cell gives the same status with no symbols.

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

The [matrix](../parity/MATRIX.md) verifies 56 syntax paths with both readers.
It reports 519 passes offline and 525 with held-out files, zero failures
and an open release.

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
- `partial` with `incomplete_parse` or `symbol_limit` keeps text without
  symbols. The pinned grammars can report a missing separator for a Go
  type declaration at EOF without a newline or a Kotlin method ending on
  the same line as the closing class brace. The Ruby grammar can reject
  class names starting with a non-ASCII capital letter. A successful parse
  that exceeds the 16 KiB connector map reports `metadata_limit`.
- `text_fallback` with `unsupported_grammar`, `missing_extra` or
  `parse_limit` keeps UTF-8 text without symbols. The parser accepts up
  to 256 KiB and 512 captures with a 250 ms cooperative deadline.
  With `binary`, `invalid_utf8` or `size_limit`, only the reason is
  published. There are no source coordinates for that marker.

When the map fills up, it contains a prefix of the section records.
The remaining text stays searchable. A file that fell back to text
keeps its original reason even when its map fills up.

Each source section is at most 4,096 bytes. Imports, comments and long
bodies stay in order. Change a trusted override to correct detection.
Bump `EXTRACTOR_VERSION` when changing detection, grammar pins or queries.
The connector rechecks selected files when that stamp or
`document_max_bytes` changes, including files previously over the limit.

## Reproduce the decision

Run from the checkout root with `FYRR_BIN` set to the full executable.
The first command needs the locked connector packages. The second adds
two comparison packages to a disposable environment. Both run locally
without embeddings, a GitHub account or an external database.

```sh
uv run --project connectors --locked --all-extras python examples/software-factory/code_index/replay.py "$FYRR_BIN"
uv run --project connectors --locked --all-extras --with cocoindex==1.4.1 --with semantic-text-splitter==0.33.6 python examples/software-factory/code_index/compare.py "$FYRR_BIN"
```

The first command drives a synthetic GitHub server through real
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

The second command holds selection fixed. It uses three synthetic files,
one file each from locked Requests and PyJWT wheels, plus calls to the
five tested names and one absent definition. All arms use the same
closed HTTP writer, three hits and 400 characters per excerpt. A hit
counts if the excerpt contains the expected declaration. Every arm
also returned the call-only file for every name and the absent definition.
These are false positives for a definition lookup.

| Splitter | Size / overlap | Initial rows | Text bytes | Declarations / 5 | Median update ms |
| --- | ---: | ---: | ---: | ---: | ---: |
| Legacy | 16384 / 0 | 6 | 8509 | 4 | 73.8 |
| Tree-sitter | 4096 / 0 | 42 | 8436 | 3 | 80.6 |
| Rust text-splitter | 500 / 0 | 28 | 8353 | 4 | 76.0 |
| Rust text-splitter | 1000 / 150 | 17 | 8840 | 5 | 80.8 |
| CocoIndex splitter alone | 1000 / 150 | 15 | 8871 | 5 | 84.7 |
| CocoIndex SDK target | 1000 / 150 | 15 | 8871 | 5 | 81.6 |

Each arm runs in a fresh process. The script prints stage times, Python
process CPU and peak RSS, splitter CPU and written rows and bytes.
Tree-sitter limits bytes. The other splitters size by characters.
The median covers edit, rename, delete and access change in one run.
The HTTP comparison rewrites the remaining rows for access changes.
Only the first replay exercises the production permission feed.
The direct comparison arms keep an in-memory change list. The SDK
reopens its checkpoint. Their recovery guarantees differ.

**Keep the existing GitHub publisher and optional Tree-sitter map.**
The strongest keyword excerpts here came from the other splitters.
None excluded calls. Keep exact syntax separate from ranking. The SDK
target showed the same recall as its splitter alone and missed the
20% cost reduction threshold. This small Python replay cannot establish
native Rust performance or full-repository recall. Before changing the
runtime, repeat on larger held-out trees with equal recovery guarantees.
Require a demonstrated correctness or recall gain, or at least 20% lower
median update cost. Cross-file bindings need separate resolution evidence.

## Replay an interrupted rename

The [publication example](../code_publication/) can also take the GitHub
connector's incremental file sections and repository grants. From the
checkout root, set `FYRR_BIN` and `FYRR_READER_BIN` to the absolute paths of
the full and reader-only executables. Run

```sh
PATH="$(dirname "$FYRR_BIN"):$PATH" FYRR_READER_BIN="$FYRR_READER_BIN" uv run --project clients/python --locked pytest clients/python/tests/test_factory_code_publication.py -s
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
