# Local files connector

> **In short**
>
> - **Reads** UTF-8 text files in directories on the writer's host, and
>   [PDF and Office files](#pdf-and-office-files) if you turn them on.
>   [HTML files](#html-files-needs-v030) are split at headings.
>   [Subtitles](#subtitles-needs-v030) are split by time.
> - **Leaves out** symlinks inside the directories.
> - **Needs** no credential and no extra. The writer must be able to read the directories.
> - **Rights with `sync`** come from the file system, for
>   [the local accounts you list](#synchronized-access).

To search your own notes with a local embedding model, follow
[Local cache with Docker Compose](../local-cache.md).

## Setup

1. Give the writer's account the right to read the directories. In a container, mount them
   read-only.
2. Add the source, then [try it and publish it](README.md#add-a-source).

```toml
[[sources]]
id = "handbook"
type = "local-files"
permissions = "fixed"
readers = ["grp:engineering"]

[sources.settings]
metadata = true
markdown_sections = true

[sources.scope]
paths = ["/srv/docs"]
include = ["**/*.md", "**/*.txt"]
exclude = [".git/", "drafts/"]
```

| Key | Meaning |
| --- | --- |
| `scope.paths` | One or more directories. With `fixed`, a path that is itself a symlink is followed, and `fyrr config check` says where it leads |
| `scope.include` | Patterns of files to read, by default all |
| `scope.exclude` | Patterns of files and directories to skip, by default none. A skipped directory is not opened at all |
| `settings.metadata` | Give each document a title and the time of its last change. Off by default |
| `settings.markdown_sections` | Split Markdown files at their headings, so that a result names the heading. Off by default |

When you change one of the last two, the next sync publishes every file again. Text that
did not change keeps its embedding.

### Choose the files

`include` compares a pattern with the end of the path: `**/*.md` finds every Markdown
file, in any directory. Do not put `**` in the middle of a pattern here. It does not mean
"any number of directories", as it does in `exclude`.

`exclude` works much like `.gitignore`, but `!` has no special meaning:

| Pattern | Skips |
| --- | --- |
| `.git/` or `**/node_modules/**` | Directories with this name, anywhere |
| `/drafts/` or `drafts/**` | Only the directory `drafts` directly under one of the `paths` |
| `*.tmp` | Files and directories with this ending, anywhere |

## Documents

Each file is one document. Its ID is the path within the directory, such as `ops/backup.md`.

**Search by file name (needs v0.3.0).** With `metadata = true`, you can find
`acme-framework-agreement.txt` by searching for `acme` even if the text never mentions it.
The connector puts the name without its extension before the text. In Markdown it skips
the name if the title or first line already says the same thing. Only the first section
gets the name. If adding it would exceed `writer.document_max_bytes` or
`writer.commit.group_max_bytes`, the connector keeps the full text and leaves out the
name. Empty files stay out of the index.

After the upgrade, the next sync republishes only the files that gain a name in the
text. If you raise either limit later, the next sync adds any names that now fit.
[HTML files](#html-files-needs-v030) keep their published layout until their revision changes.
You do not need `--full`. With `permissions = "sync"`, run a permissions sync and commit
to make the new revisions visible.

| Field | Value |
| --- | --- |
| `source_type` | `local-files` |
| `title` | With `metadata`: the `title` from the front matter of a Markdown file, else its first `#` heading, else the file's name without its ending |
| `updated_at` | With `metadata`: when the file last changed |

- **A result has no link that other people can open.** It carries the `file://` path on the
  writer's host or in its container, and no setting changes that. With `metadata`, an answer
  can at least name the title, and the path shows where the file is in the folder. If people
  need a link, index the same text from where it has a web address: a repository with the
  [GitHub connector](github.md), or [JSON Lines](jsonl.md) with a `url` for each document
  (needs v0.3.0).
- **Several `paths`:** the ID starts with the number of the directory, such as
  `0/ops/backup.md`.
- **Going from one path to several, or back,** gives every file a new ID. The next sync
  publishes them again and deletes the old ones. A path added at the end changes nothing
  for the others.
- **A file is removed** from the index when it is deleted, emptied, excluded, no longer
  matches the patterns or becomes a symlink. The next sync finds this, and the commit after
  it removes the document. If nothing at all is left in the directory, see
  [An empty directory](#an-empty-directory).
- **An unusual path,** such as one over 512 bytes or with a control character, gets the ID
  `sha256//` with a hash.
- **Control characters** in the text become spaces.

### An empty directory

When one of the `paths` is suddenly empty, the usual reason is a disk that is not mounted, or
a mistyped mount for which Docker created a new directory. The sync therefore **deletes
nothing from this directory**. It fails with `local_files_root_empty`, and the documents stay
searchable. A change in the other `paths` still goes through, deletes included.

- **If the files should be there,** mount the disk or correct the path. The next sync goes on.
- **If you deleted them on purpose,** put any file in the directory, even an empty one, and
  sync again: `touch /srv/docs/.emptied`. This also applies when you delete the last file.
  To stop using the directory, remove it from `paths`. To stop using the source,
  [purge it](../blocked-sources.md#retiring-and-purging-sources).

fyrr checks only the directories in `paths` themselves. A directory that holds something, such
as an empty subdirectory, counts as filled. If you mount several disks, name the mount point
of each one in `paths`. A directory that never held a document may be empty.

After you change `paths`, an old ID can fit none of the new directories. Such a document stays
too while any of the directories is empty.

With `permissions = "sync"`, a permissions run over an empty directory takes its documents
from every reader until the files are back and the next permissions run is committed.

## HTML files (needs v0.3.0)

Make sure `include` matches `.html` and `.htm`. Each [HTML heading](README.md#html-files-needs-v030)
starts a section even when `markdown_sections` is off.

Content sync still reads the bytes to check for changes. The upgrade alone keeps
the indexed text, including markup and scripts, even with `--full`. It costs no new
embeddings. Edit the file, sync and commit to replace that text. Changing `readers`
with `permissions = "fixed"` also makes the next sync extract unchanged HTML again.
Each new record can cost an embedding. With `permissions = "sync"`,
sync permissions and commit again to make the new revision visible.

## Subtitles (needs v0.3.0)

Files that end in `.vtt` or `.srt` are read as WebVTT or SubRip subtitles, such as those
from YouTube Studio or Whisper. Make sure that `include` matches them.

- **Time:** the text is split into parts of about half a minute. Each part starts with the time
  of its first subtitle, such as `[0:12:34]`, so that a result says when it was said.
- **Speakers** that a WebVTT file names come before their words. Formatting tags are left out.
- **Rolling captions** show a line again in the next subtitle. Such a line is kept once,
  whatever tool wrote the file.
- **A file without speech** stays out of the index, like an empty file.
- **A file that cannot be read as subtitles** goes into
  [quarantine](../architecture.md#terms), such as a `.vtt` file that does not start with
  `WEBVTT`. Before v0.3.0, it was searchable as plain text. A file that is not UTF-8 goes into
  quarantine as before; save it as UTF-8 to make it searchable.

After the upgrade, the next sync publishes the subtitle files that are already in the index
once more. With `permissions = "sync"`, run a permissions sync and commit to make the new
revisions visible.

## PDF and Office files

1. Install the `documents` extra of the connectors package, as in
   [PDF and Office files](README.md#pdf-and-office-files). That section also says what is read.
2. Turn it on, and make sure that `include` matches the files:

   ```toml
   [sources.scope]
   paths = ["/srv/docs"]
   include = ["**/*.md", "**/*.docx", "**/*.pdf"]
   include_documents = true
   ```

**Page numbers and headings (needs v0.3.0).** PDF records show the page number.
DOCX records start at Word headings. Content sync still reads the bytes to
check for changes. The upgrade alone does not republish unchanged files or
embed them again to add labels, even with `--full`. The next edit, sync and
commit give the file the new layout. Each new record can cost an embedding.
With `metadata = true`,
files that gain a [searchable name](#documents) also get the new layout.

To take these files out of the index again, exclude them. If you only turn the setting
off, the connector tries to read them as text.

**Sync counts (needs v0.3.0).** A complete listing reports how many files in scope
it [found](../cli.md#sync-sources). **Without text** counts files that yielded only
whitespace or no text on the last content read. The next commit removes any old
text. For a scan, add a text layer with OCR, then sync and commit again.

## Limits

- **A file that is not UTF-8,** or is over `writer.document_max_bytes`, goes into
  [quarantine](../architecture.md#terms).
- **A file or directory that the writer cannot open** fails the sync, and nothing is
  deleted. Exclude it, or give the writer access.
- **A change of `paths` needs room for both sets** when the source has a
  [`row_error`](../configuration.md#sources) limit, because the new documents are written
  before the old ones are deleted. Until there is room, the sync reports
  `source_row_limit` and publishes nothing.
- **With `sync`,** one source may have 256 accounts and 100,000 files.

## Synchronized access

With `sync`, the operating system decides. For each account that you list, the connector
starts a separate process that opens every file as that account. The rights of directories
and files, with ACLs, apply as they are. This works on Linux and on macOS (needs v0.3.0).
On macOS use the physical path, such as `/private/tmp` for `/tmp`. The process refuses
symlinks in any part of the path.

1. The writer must be able to act as the accounts. A writer without root rights can check
   only its own. On macOS, when root switches accounts, Python accepts at most
   16 group IDs (`NGROUPS_MAX`). If the account needs more, it receives no
   file grants on this sync. The writer continues checking the other accounts.
2. Use this source, with the login name and the number of each account (`id -u alice`):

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

3. [Connect](access.md#connect-accounts-to-people) `usr:local-files:handbook:1001:alice`
   to Alice.
4. Look at the results before you rely on them: search as an allowed person and as another one.

- **The account must be able to read every directory on the way** from `/` to the file.
  The right to pass through (`x`) is not enough. None of the directories may be a symlink.
- **An account that does not exist,** has another number, or is root gets nothing.
- **Remove the link** before somebody else gets the same name and number, or when you move
  to another host.
- **A directory that the writer itself may not open** takes the whole source from everybody.
- **Keep the source small.** Each run opens all files twice for each account. An account
  that needs more than 60 seconds for that each time reads nothing.
