# Local files connector

> **In short**
>
> - Reads UTF-8 text files from directories on the writer host.
> - Set `scope.include_documents = true` for [PDF and Office files](#pdf-and-office-files).
> - Choose fixed readers or check selected Linux accounts against each file.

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

## PDF and Office files

Install `fyrr-connectors[documents]` in the writer environment. Under
`[sources.scope]`, set `include_documents = true` and make sure `include`
matches the files you want, for example `["**/*.md", "**/*.docx", "**/*.pdf"]`.
The connector recognizes PDF, DOCX, XLSX and PPTX extensions regardless of
case. It reads the text layer of PDFs and the main story of Word documents.
Each file produces a single text section.

Both the file and its extracted text must fit `document_max_bytes`.
A rejected or oversized file goes to quarantine. A successful extraction
with no text removes any previous document, even when metadata is enabled.
Files that hit the parser's 20-second timeout or the Linux CPU time
limit go to quarantine. A worker startup failure or unexpected exit
stops the sync for retry.

Enabling extraction changes the revision of matching binary files. To remove
them from the index, exclude them from the scope. Disabling extraction alone
makes the connector try to read them as UTF-8 text.

## Checking Linux file access

Use `permissions = "sync"` to check a list of trusted local accounts. Set
the [identity encryption key](README.md#shared-configuration), configure
the sync intervals and omit `readers`.

```toml
[[sources]]
id = "handbook"
type = "local-files"
permissions = "sync"

[sources.intervals]
permissions = "15m"
members = "15m"

[[sources.settings.profiles]]
username = "alice"
uid = 1001

[sources.scope]
paths = ["/srv/docs"]
include = ["**/*.md"]
```

Use the login name and numeric UID on the writer host. Map this example
to `usr:local-files:handbook:1001:alice` using an explicit identity link.
Repeat the profile table for other accounts. An empty list grants no access.
Missing accounts, a name or UID mismatch and UID zero cannot grant access.
Remove links before reusing a name and UID or moving to a different host.

The connector launches an isolated Python process for each account.
It opens the absolute path from the filesystem root and reads the file as
that account. The operating system checks directory traversal and file ACLs.
Each parent directory must also be readable. Symlinks anywhere in the path
are refused. The file revision must match both the writer's view and the
account's read. A changed, removed, denied or quarantined file loses its
grants after a successful permissions sync and commit. A denied directory
during the writer's scan clears access for the source. A failed sync keeps
the last published grants.

An unprivileged writer can check its own local account. Other accounts need
a writer already able to set the child UID, GID and supplementary groups.
Keep the interpreter and its standard library trusted and accessible to the
accounts being checked. The probe requires Linux with `/proc` and sealable memory files, checks that
it has no effective capabilities and receives the selected file paths.
A failed, malformed or timed-out probe grants that account nothing. Check the results
before relying on the configuration. Each permission or member sync checks
the selection twice, so use small scopes.

## Documents

- Every regular file beneath a path that matches `include` and does not match
  `exclude` is one document. With one path the [`root_id`](../architecture.md#terms) is the relative path; with
  several it is `<path index>/<relative path>`. Symlinks are skipped, and
  directories are walked without following links.
- A path that is no valid ID gets `sha256//` and its SHA-256 digest instead: one
  over 512 bytes, with a control character, with whitespace at either end or not
  in UTF-8. A file whose percent-encoded `file:` URI is over 4,096 bytes is
  skipped.
- Changing `paths` needs no other step. Going from one path to several, or
  back, changes every ID: the next content sync publishes each file under its
  new ID and deletes the old one. Appending a path keeps the IDs of the paths
  before it; reordering paths moves files under each other's IDs, with their
  own source URIs.
- An invalid UTF-8 text file or any file over `document_max_bytes` goes
  to quarantine. With fixed readers the last good revision stays visible.
  An empty file has no document: emptying a file removes the previous one.
- UTF-8 text extraction replaces NUL and other C0 controls with spaces, preserving tabs,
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
  fails the content sync with `source_unavailable` and deletes nothing.

## Limits

- Binary extraction is opt-in. The include and exclude patterns still apply.
- With fixed readers, every configured token holder reads every file.
- Synchronized access supports up to 256 accounts and 100,000 files.
- The writer process must be able to read the directories; in the `fyrr`
  image mount them read-only.
- With `row_error` set, changing `paths` needs room for the old and the new
  rows together: the new IDs are written before the old ones are deleted. Until
  there is room, the content sync reports `source_row_limit` and publishes
  nothing; raise `row_error` or restore `paths`.
