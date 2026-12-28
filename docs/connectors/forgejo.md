# Forgejo connector (needs v0.3.0)

> **In short**
>
> - **Reads** open and closed issues, pull requests, comments, submitted pull request
>   reviews and branch files in one Forgejo repository.
> - **Leaves out** draft-only pending reviews, diffs, attachments, submodules and symbolic links.
> - **Needs** a read-only personal access token with `read:repository` and `read:issue`
>   (or `read:repository` alone when `issues = false` and `pull_requests = false`).
> - **Rights with `sync`** are refused: use `permissions = "fixed"`.
> - **Tested** daily against a private repository on a local Forgejo server. A fixed
>   reader finds an issue comment and a Markdown file. An outsider finds neither.

## Setup

1. Create a [Forgejo access token](https://forgejo.org/docs/latest/user/token-scope/) with
   `read:repository` and `read:issue` scopes. Put it into `FYRR_FORGEJO_TOKEN` in the
   writer's environment.
2. Take `owner` and `repository` from the repository's path.
3. Add the source with `permissions = "fixed"`, then [try it and publish it](README.md#add-a-source).

```toml
[[sources]]
id = "forgejo-docs"
type = "forgejo"
permissions = "fixed"
readers = ["grp:engineering"]

[sources.settings]
token = { env = "FYRR_FORGEJO_TOKEN" }
api_endpoint = "https://codeberg.org"   # default, or your own Forgejo

[sources.scope]
owner = "acme"
repository = "handbook"
issues = true
pull_requests = true
comments = true
prose = true
code = false
```

`api_endpoint` is the HTTPS origin of Forgejo without `/api/v1` or a trailing slash, and
must match the address configured in Forgejo's `ROOT_URL` (querying the server via another
name fails with `forgejo_response_invalid`).

## Scope options

- **`issues`** (`true`) and **`pull_requests`** (`true`) read open and closed items in the
  repository when enabled in Forgejo.
- **`comments`** (`true`) includes issue comments, pull request comments and submitted reviews.
- **`prose`** (`true`) reads Markdown, `.rst`, `.txt`, `.text` and repository root files such as
  `README`, `LICENSE` and `CHANGELOG`.
- **`code`** (`false`) adds source files such as `.py`, `.rs`, `.ts`, `.go`, `.java` and `.yaml`.
- **`branch`** follows the repository's default branch unless set to a specific branch name
  alongside `prose` or `code`.

At least one of `issues`, `pull_requests`, `prose` or `code` must be enabled.

## Documents

| | Issue or pull request | File |
| --- | --- | --- |
| ID | `forgejo:repo:<repo-id>:issue:<id>` or `:pr:<id>` | `forgejo:repo:<repo-id>:file:<sha256>` |
| `source_type` | `forgejo-issue` or `forgejo-pr` | `forgejo-file` |
| `title` | Title | Repository path |
| `project` | `<owner>/<repository>` | `<owner>/<repository>` |
| `status` | `open`, `closed` or `merged` | Not set |
| `updated_at` | Last update time | Not set |

Each hit links to the issue, pull request, comment or file page in Forgejo. Unchanged files
reuse stored revisions without downloading blobs again. Files that are blank or not UTF-8
are downloaded on every run.

## Permissions and limits

Forgejo's REST API exposes a single repository-level permission endpoint for administrators
rather than per-unit reader sets across code, issues and pull requests. Because teams on a
repository can hold different permissions per unit, the writer refuses
`permissions = "sync"` with `"supports only these connection types: fixed"`. Use one source
per audience with `permissions = "fixed"`.

Forgejo does not report when a repository's code unit is disabled, so a repository without
code fails with `http_failure` until `prose`, `code` and `comments` (which reads pull request
reviews) are set to `false`.

Conversations are read in comment order and stop before the first whole comment that would
put the document over `writer.document_max_bytes`. An unchanged scan still requests reviews
once per pull request and comments once per item or review that reports non-zero comments,
plus branch and tree metadata without downloading blobs. A repository with roughly 9,800 pull
requests or commented items reaches the 10,000-request cap per scan; disable `comments` or
`pull_requests` for very large histories.

A scan allows up to 100,000 documents or tree entries, 10,000 API requests and the
16 MiB download limit per response, while Forgejo's default 10 MiB blob limit (`DEFAULT_MAX_BLOB_SIZE`)
applies first to individual files. Files above either limit or non-UTF-8 blobs go into
[quarantine](../architecture.md#terms) without blocking the rest of the repository.
