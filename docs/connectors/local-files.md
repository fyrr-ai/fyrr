# Local files connector

> **In short**
>
> - Reads UTF-8 text files from directories on the writer host.
> - Always a `fixed` connection; every listed reader token reads every file.

To search your own Markdown and text files with a local embedding model,
follow [Local cache with Docker Compose](../local-cache.md).

## Configuration

```toml
[[sources]]
id = "handbook"
type = "local-files"
permissions = "fixed"
readers = ["grp:engineering"]       # one or more reader tokens

[sources.settings]
metadata = false                    # optional: record title and updated_at
markdown_sections = false           # optional: split Markdown at ATX headings

[sources.scope]
paths = ["/srv/docs"]               # one or more directories
include = ["**/*.md", "**/*.txt"]   # relative Path.match patterns; default ["**/*"]
exclude = [".git/", "drafts/"]      # relative POSIX globs to skip; default []
```

`include` uses Python `Path.match`: patterns match from the end of the relative
path, and a leading `**/` is also tried without that prefix. Do not assume
arbitrary recursive `**` glob semantics in `include`.

`exclude` matches relative POSIX paths using `*` within a segment and `**`
across zero or more segments. Patterns without a leading or internal `/` match
at any depth (aside from a trailing `/`, which restricts the pattern to
directories), while patterns with a leading or internal `/` are anchored at the
root unless they start with `**/`. Directories matched by `exclude` are pruned
before they are opened, so excluded subtrees are never walked:

- `.git/` or `**/node_modules/**` prunes matching directories at any depth.
- `/drafts/`, `.git/**`, or `drafts/**` prunes only the top-level directory
  beneath each root.
- `*.tmp` skips both files and directories named `*.tmp` at any depth.

`[sources.settings]` is optional; both flags default to `false` for backward
compatibility:

- `metadata = true` populates `metadata.updated_at` (UTC file modification time
  from the open file descriptor) and `metadata.title`: for `.md` / `.markdown`
  files, the top-level YAML frontmatter `title` scalar if present, else the
  first CommonMark ATX `# ` H1 heading outside fenced code blocks, else the
  file stem; for other files (and quarantined files, unless omitted to fit
  the batch bound), the file stem.
- `markdown_sections = true` splits valid `.md` and `.markdown` files into
  sections at CommonMark ATX headings (`#` through `######`) outside fenced
  code blocks and frontmatter, each heading section carrying
  `location = { kind = "heading", label = ..., index = ... }`. Leading text
  before the first heading has no location; Markdown files without headings and
  non-Markdown files are emitted as a single section. Split sections normalize
  line endings to LF and trim outer whitespace.

## Documents

- Every regular file beneath a path that matches `include` and does not match
  `exclude` is one document. With one path the [`root_id`](../architecture.md#terms) is the relative path; with
  several it is `<path index>/<relative path>`. Symlinks are skipped, and
  directories are walked without following links.
- Changing `paths` needs no other step. Going from one path to several, or
  back, changes every ID: the next content sync publishes each file under its
  new ID and deletes the old one. Appending a path keeps the IDs of the paths
  before it; reordering paths moves files under each other's IDs, with their
  own source URIs.
- A file that is not valid UTF-8 or exceeds `document_max_bytes` is
  quarantined; the last good revision stays visible.
- Extraction replaces NUL and other C0 controls with spaces, preserving tabs,
  LF and CR (when `markdown_sections = true`, split Markdown sections normalize
  line endings to LF and trim outer whitespace). Invalid UTF-8 and oversized
  files still follow the quarantine path. Content digests and embedding inputs
  use the extracted text; source revisions continue to use the original bytes.
- With default settings, revisions hash the file bytes, its source URI and the
  configured readers; an unchanged file is not republished. When `metadata` or
  `markdown_sections` is enabled, the revision also covers the extraction mode
  and (when `metadata = true`) the file's modification time so metadata and
  section changes always advance `source_revision`; unchanged section text
  still reuses cached embeddings. A content sync deletes every previously
  indexed file it no longer finds: one that was removed, stopped matching
  `include`, began matching `exclude`, or became a symlink. The complete
  listing at `intervals.reconcile` catches any it missed.
- An unreadable non-excluded directory, or an entry whose type cannot be read,
  fails the sync pass with `source_unavailable` and deletes nothing.

## Limits

- Text only: no PDF, Office or binary extraction.
- No per-file permissions: every reader token holder reads every file.
- The writer process must be able to read the directories; in the `fyrr`
  image mount them read-only.
- With `row_error` set, changing `paths` needs room for the old and the new
  rows together: the new IDs are written before the old ones are deleted. Until
  there is room, the content sync reports `source_row_limit` and publishes
  nothing; raise `row_error` or restore `paths`.
