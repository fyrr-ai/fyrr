# Google Drive connector

> **In short**
>
> - Exports Google Docs, Sheets and Slides from My Drive and shared drives
>   through a service account with domain-wide delegation. Optionally reads
>   uploaded PDF, DOCX, XLSX and PPTX files.
> - Modes: `sync` (Drive permissions and the Directory become readers) and
>   `fixed`.

## Setup

1. Create a service account and enable domain-wide delegation for it.
2. Authorize the OAuth scope `https://www.googleapis.com/auth/drive.readonly`;
   for `sync` also `admin.directory.user.readonly` and
   `admin.directory.group.readonly`, and name an administrator in
   `settings.admin_email` whom the sync impersonates for the Directory and
   for the members of shared drives. The administrator needs the
   [Drive and Docs privilege](https://developers.google.com/workspace/drive/api/guides/manage-shareddrives#manage-administrators).
3. Put the service-account key JSON in an environment variable.

## Configuration

See [shared configuration](README.md#shared-configuration) for installation,
permission intervals, encryption keys and identity links.

```toml
[[sources]]
id = "drive"
type = "google-drive"
permissions = "sync"                     # or "fixed" with readers = [...]

[sources.intervals]                      # for sync only; leave out with fixed
permissions = "15m"

[sources.settings]
service_account = { env = "FYRR_GDRIVE_SERVICE_ACCOUNT" }  # key JSON
admin_email = "admin@example.com"        # required for sync, unused for fixed

[sources.scope]
my_drive = true                          # files owned by the users below
shared_drives = ["*"]                    # "*" = every drive those users can open, or drive IDs
shared_with_me = false                   # files the users can open but do not own; fixed only
owners = ["a@example.com"]               # user e-mails; empty = all active users (sync only)
folders = []                             # folder IDs; empty = no folder restriction
extensions = ["gdoc", "gsheet", "gslides"]
```

Under `fixed`, `scope.owners` must list the users whose Drive is read.
`shared_with_me = true` with a `sync` connection is refused, because another
owner's permission list is not reliably readable. Widening the scope of a
source that already synced needs `fyrr writer sync --full`.

## Documents

For uploaded files, install `fyrr-connectors[google-drive,documents]`
and add the desired types to `extensions`, for example
`["gdoc", "gsheet", "gslides", "pdf", "docx", "xlsx", "pptx"]`.
The connector selects by MIME type, downloads [file content](https://developers.google.com/workspace/drive/api/guides/manage-downloads)
and rechecks the ID, MIME type and version. Uploaded files retain the Drive
file ID, use `google-drive-<extension>` as their type and follow the same
source permission mode as native files.

Uploaded files produce one text section per file. PDF extraction requires
a text layer. DOCX extraction reads the main document and its tables.
The parser runs in a separate process with a 20-second timeout. On Linux
it also limits address space to 768 MiB and CPU time to 15 seconds.
The download and extracted text must each fit `document_max_bytes`.
An empty extraction removes any previously indexed text, even if the file
still has a title. Unreadable or oversized documents and those exceeding
the CPU or wall-clock limit go to quarantine. A worker startup failure or
a file changing during download stops the pass so the next run can retry it.

- One document per Google-native file in scope: [`root_id`](../architecture.md#terms) is the file ID,
  `source_type` is `google-doc`, `google-sheet` or `google-slides`, the
  author is the owner (else the last modifier) and `project` the shared
  drive's name.
- Docs are exported as Markdown and split at headings; Sheets as xlsx with
  one section per sheet in row groups of at most 16 KiB that repeat the
  header row; Slides as one section per slide (speaker notes are not
  exported). A row that does not fit beside the header is a section of its
  own, and the header, if no group carries it yet, a section before it; a
  single header or row over 16 KiB is one section, which the writer cuts
  into 16 KiB records. Each section's location is the sheet and its first
  row, distinct within the document. Embedded images are dropped. Other file types and shortcuts
  are ignored; a document without text is not published.
- The file name is searchable. In a Doc it is the first line of the first
  section, above the text, unless that line already is the name; in a Sheet
  or a Slides deck it is a section of its own (location kind `title`) before
  the first sheet or slide, so their text is untouched. The name counts
  toward `document_max_bytes`.
- Changes come from the Drive changes feed, one feed per user and per
  shared drive; the start token is taken before the first full listing so
  nothing is lost. A sharing-only change does not re-export the file.
- Trashed files are deleted when seen. Hard deletes, files that left the
  scope and dropped feeds are removed at the next complete listing, which
  re-lists every feed and re-checks files that moved between feeds while
  it ran.
- Exports over Google's 10 MB limit, non-rate-limit 403 refusals, unreadable
  exports and text over `document_max_bytes` are quarantined. A 404 is left
  to the listing; other errors fail the sync.

## Permissions

Permission snapshots are reused within a run; see [source revocation timing](../security.md#source-polling).

Under `sync`, each in-scope file's complete permission list is read
(inline when the API proves it complete, else fully paged) and mapped:

| Drive permission | Readers |
| --- | --- |
| `user` with an e-mail, any role | `usr:<email>`; an address outside the domain links to nobody |
| `group` | `grp:<email>`, members from the Directory snapshot |
| `domain` with file discovery allowed | `grp:domain:<domain>` |
| `domain` link-only; `anyone` | nobody |
| deleted, expiring or view-restricted permissions | nobody |
| shared-drive membership | the drive as a container grant, only when the API shows every member's access inherited from the drive and no limited-access folder sits above the file; otherwise membership grants are dropped (over-restricted) |
| permission list of a file in a shared drive that Google refuses to everyone asked (`403 insufficientFilePermissions`) | nobody |
| any other unreadable or partial permission list | the permission pass fails ([failure handling](README.md#shared-configuration)) |

A shared drive and its files are read as the first user in scope, by address,
who is a member. Files in a folder with
[limited access](https://developers.google.com/workspace/drive/api/guides/limited-expansive-access)
that this user cannot open are not indexed. Google shows a file's permission
list [only to those who can edit it](https://developers.google.com/workspace/drive/api/guides/ref-roles).
When this user is refused, it is asked for as the first manager of the drive in
scope, without one as the first editor. After the first refusal that one is
asked first for the rest of the pass.

- A file whose list is refused to both has no readers. With only viewers in
  scope those are the files that are new or change, except one that the reading
  user can edit. With an editor they are files in folders with limited access;
  if nobody at all manages the drive, only the reading user's answer counts for
  those. A file that does not change keeps the readers last read.
- Once a manager or another editor is in scope, the next permission pass reads
  the whole drive again, with a request for each file, and the files return.
- The pass fails when a manager and the reading user are refused, or when the
  editor lost the role meanwhile. The next one chooses again.

Keep a manager of every shared drive in scope: a manager is shown all lists.

The administrator reads the members of a shared drive. A drive of another
organization, which a user in scope may be a member of, does not show them:
its container grant is empty, and only who has access to a file directly or
through a folder can find it. If the administrator may not read the members
of a drive of the own domain, the permission pass fails.

The member snapshot comes from the Directory: users by lower-cased primary
e-mail, marked verified corporate (so they link to the canonical directory
automatically), inactive when suspended or archived; groups with direct
user and group members; and one synthetic `domain:<domain>` group per
domain. Feeds are read for active users only.

Under `fixed`, no Directory or permission call is made and the users are
exactly `scope.owners`.

## Limits

- JSON success and error bodies are streamed with a 16 MiB limit. Each
  paginated list or changes read allows at most 10,000 pages as a backstop
  against a nonterminating upstream read. File listings request 100 files
  per page, allowing up to 1,000,000 files per feed when pages are full.
  Repeated or malformed page tokens fail the read. These limits refuse an
  incomplete read rather than reporting it as complete.
- 429, rate-limit 403s, 5xx and transport errors back off with jitter and
  `Retry-After` for six tries, then the sync fails; a file that keeps
  failing stalls its feed rather than being skipped. Other 403 and 404
  responses are authoritative.
- Sheets are read up to 20 million cells per workbook. Export runs on a
  pool of eight requests per page. Access facts (each user's shared
  drives, drive and group members, folder restrictions) are read one at a
  time, in a fixed order, so a change made during a pass reaches the reads
  after it. A user's sessions close when the last content or permission
  feed read as that user ends, and when the full-ID listing's reads end.
- The cursor is capped at 16 KiB; split sources with disjoint `owners`
  if their feed state exceeds that bound.
- A suspended user's My Drive leaves the scope at the next listing; an
  active user whose Drive cannot be read fails the source.
