# Writing a connector provider

> **In short**
>
> - A [provider](../architecture.md#terms) teaches fyrr to read one more service. It is
>   an ordinary Python package with one class that yields documents.
> - Start with [`examples/markdown-provider`](../../examples/markdown-provider) and
>   [test it locally](#start-with-the-markdown-provider). You need no service or account.
> - Decide early [who may read the documents](#permissions-and-identity) and how fyrr
>   learns that one is [gone](#deletes-and-returns). Mistakes there show text to the
>   wrong people.

## Start with the Markdown provider

The example turns two Markdown files into searchable documents. Install
[uv](https://docs.astral.sh/uv/getting-started/installation/).
Start in the repository root.

```sh
cd examples/markdown-provider
uv sync --locked
```

Follow one file through the provider.

1. [`pyproject.toml`](../../examples/markdown-provider/pyproject.toml) registers
   `markdown-dir` and installs the SDK and its test kit from this checkout.
   [`provider_info()`](../../examples/markdown-provider/src/fyrr_provider_markdown/__init__.py)
   tells the SDK to use `MarkdownConnector`.
2. In [`connector.py`](../../examples/markdown-provider/src/fyrr_provider_markdown/connector.py),
   `content()` calls `_document()` for
   [`guides/restore.md`](../../examples/markdown-provider/tests/data/guides/restore.md).
   Its relative path becomes the document ID. The two headings label two sections.
3. [`test_provider.py`](../../examples/markdown-provider/tests/test_provider.py) copies
   the files to a temporary directory and runs `testkit.run_sync` on it.
   `testkit.assert_golden` compares the batches with
   [`content.json`](../../examples/markdown-provider/tests/golden/content.json).

For your own connector, give the entry point and provider the same new name.
Map each item from your source to an [`Upsert`](#documents). Use a sample
response with invented data in your [test](#tests-with-golden-files) so it
needs no credentials.

Run the test below. It checks both documents and prints `1 passed`. To see
what it catches, change `# Checks` in `tests/data/guides/restore.md` to
`# Safety checks` and rerun it. Expect `output differs` because the section
label and revision changed. Undo the edit and run it again.

```sh
uv run --locked pytest tests/test_provider.py::test_content_matches_the_golden_output
```

## Provider reference

| You want to | Read |
| --- | --- |
| See a whole provider | [A complete small provider](#a-complete-small-provider), [Try it](#try-it) |
| Take options and secrets from `fyrr.toml` | [Settings, scope and secrets](#settings-scope-and-secrets) |
| Turn an item of the service into a document | [Documents](#documents) |
| Know which methods to write | [Sync kinds](#sync-kinds), [Cursors](#cursors) |
| Remove documents, and handle ones that return | [Deletes and returns](#deletes-and-returns) |
| Carry over who may read what | [Permissions and identity](#permissions-and-identity), [Consistent reads](#consistent-reads) |
| Handle errors and limits | [Errors, limits and retries](#errors-limits-and-retries) |
| Test and ship it | [Tests with golden files](#tests-with-golden-files), [Packaging](#packaging), [Compatibility](#compatibility) |
| Find out why it behaves differently inside fyrr | [How a provider runs](#how-a-provider-runs) |

## A complete small provider

This provider indexes the Markdown notes in a directory. It has two files:

```toml
# pyproject.toml
[project]
name = "fyrr-provider-notes"
version = "0.1.0"
requires-python = ">=3.11"
dependencies = ["fyrr-connectors>=0.1.4,<0.2"]

[project.entry-points."fyrr.connectors"]
notes = "fyrr_provider_notes:provider"      # the source `type` = the function to call

[dependency-groups]
dev = ["fyrr-connectors[testkit]", "pytest"]

[build-system]
requires = ["uv_build>=0.12.21,<0.15"]
build-backend = "uv_build"
```

```python
# src/fyrr_provider_notes/__init__.py
import hashlib
from pathlib import Path

from fyrr_connectors import (
    ConfigModel,
    Connector,
    ContentBatch,
    ContentBatcher,
    Metadata,
    Section,
    Upsert,
    provider_info,
    setting,
)


class Scope(ConfigModel):
    root: str = setting(description="Directory to read.")


class NotesConnector(Connector):
    Scope = Scope

    def _notes(self):
        """Every note in scope as a document. A note without text is none."""
        root = Path(self.context.scope.root)
        if not root.is_dir():
            raise ValueError("source_unavailable")  # only the test kit shows this text
        for path in sorted(root.rglob("*.md")):
            text = path.read_text(encoding="utf-8")
            if text.strip():
                yield Upsert(
                    root_id=path.relative_to(root).as_posix(),
                    source_revision="sha256:" + hashlib.sha256(text.encode()).hexdigest(),
                    metadata=Metadata(
                        source_uri=path.resolve().as_uri(),
                        source_type="notes.file",
                        title=path.stem,
                    ),
                    sections=[Section(text=text)],
                )

    def content(self, cursor):
        """Sends each note that fyrr does not have in this revision."""
        lookup = self.context.lookup_revisions
        batcher = ContentBatcher(self.context.limits)  # take() returns (changes, batch)
        for note in self._notes():
            if lookup and lookup([note.root_id]).get(note.root_id) == note.source_revision:
                continue
            change = batcher.encode(note)
            if not batcher.fits(change):
                yield ContentBatch(changes=batcher.take()[1], cursor="scanned")
            batcher.add(change)
            if batcher.full:
                yield ContentBatch(changes=batcher.take()[1], cursor="scanned")
        if batcher:
            yield ContentBatch(changes=batcher.take()[1], cursor="scanned")

    def listing(self, cursor):
        """Names every note, so that fyrr can delete the ones that are gone."""
        root_ids = (note.root_id for note in self._notes())
        yield from self.listing_batches(cursor, root_ids, lambda: True)  # True: complete


def provider():
    return provider_info(
        name="notes",  # the source's `type`
        connector=NotesConnector,
        min_sdk_version="0.1.4",
        connection_types=("fixed",),
        description="Markdown notes in a directory",
    )
```

- **`content`** yields new and changed documents. This one reads all notes in every run
  and sends the ones that changed.
- **`listing`** yields the ID of every document that exists. fyrr deletes the others.
- **`provider`** describes the package to fyrr.

To stay short, it leaves out two checks. One file that is not UTF-8 fails the whole run,
and a symlink named `*.md` publishes a file from outside the directory. The [example
provider](../../examples/markdown-provider) reads the same kind of files and shows what a
real one needs. It resumes from a cursor, splits a file at its headings, cuts long titles
and puts a file that is too large into quarantine.

## Try it

1. **Install the package** into the Python environment that fyrr uses. That environment
   needs the SDK wheel of your fyrr release, as
   [the deployment guide](../deployment.md#downloadable-binaries) describes.

   ```console
   $ export VIRTUAL_ENV=/opt/fyrr-connectors
   $ uv build --wheel
   $ uv pip install --no-deps dist/*.whl
   $ fyrr writer providers
   …
   notes             fyrr-provider-notes  0.1.0    >=0.1.4       fixed        content,reconcile                      ok
   ```

   `--no-deps` keeps the SDK that is there. It also leaves out every other package that
   your provider needs, so install those too, for example with `uv pip install httpx`.

2. **Add a source** to `fyrr.toml`:

   ```toml
   [[sources]]
   id = "notes"
   type = "notes"
   permissions = "fixed"
   readers = ["grp:engineering"]

   [sources.scope]
   root = "/srv/notes"
   ```

3. **Run it without writing.** A dry run calls your provider as a real sync does, and
   checks every batch:

   ```console
   $ fyrr config check
   $ fyrr writer sync notes --dry-run
   source notes (provider notes 0.1.0): ok
     content      batches=1 upserts=2 deletes=0 sections=2 text_bytes=53 oversized=0 cursor_advanced=true
     reconcile    batches=1 root_ids=2 complete=true cursor_advanced=true
   dry run: 1 source(s) passed, 0 failed
   ```

4. **Publish** with `fyrr writer sync notes && fyrr writer commit`.

fyrr never shows what your provider prints or the text of its exceptions. To see a
traceback, run the provider with the [test kit](#tests-with-golden-files).

## Settings, scope and secrets

`Settings` says how to connect, and `Scope` says what to read. They are the source's
tables `[sources.settings]` and `[sources.scope]`:

```python
from fyrr_connectors import ConfigModel, Secret, secret, setting

class Settings(ConfigModel):
    token: Secret = secret(description="API token")           # only { env = "VAR" }
    batch_size: int = setting(description="Documents per batch.", default=100, minimum=1)


class TicketsConnector(Connector):
    Settings = Settings

    def content(self, cursor):
        headers = {"Authorization": f"Bearer {self.context.settings.token.reveal()}"}
        ...
```

- **Types:** `str`, `int`, `float`, `bool`, `Secret`, `Literal[...]` of strings, other
  models, lists and optional fields. The models are frozen dataclasses.
- **Checks:** `fyrr config check` validates a source against the types and bounds of your
  fields. Unknown keys are refused.
- **Rules across fields:** raise `ConfigError("settings.batch_size", message)` in
  `__post_init__`. Never put a value into the message. `fyrr config check` does not run
  these rules. A sync does, and says only that the provider failed.
- **Secrets:** a `Secret` field accepts only a reference to an environment variable. Its
  value appears only when you call `reveal()`. `fyrr config schema` marks the field
  `x-fyrr-secret`.
- **No options:** leave the class out, or use `NoConfig`.

### Reading a whole account (needs v0.3.0)

Follow these rules when adding whole-account reads. A *part* is a project,
space, team, channel, site, book or mailbox.

1. **Require an explicit choice.** Use the service's term, such as `projects`.
   Accept IDs, names and patterns. `["*"]` selects all eligible parts. An omitted
   field never selects everything. `exclude` always wins.
2. **Protect private parts.** With `fixed`, everyone in `readers` sees every
   document. Wildcards and patterns must skip parts the service marks as personal
   or private, including personal spaces, private channels, closed teams and
   projects, and direct messages. Require an explicit ID or key for these.
   With `sync`, include them only with the service's own access checks.
   If a service has no such mark, the only limit is what the account of fyrr can
   open, and the page says so in its first lines. An app that can open everything,
   as in SharePoint, has no such limit. There, `*` takes only what is marked as
   open to everybody. A repository that is 'private' in GitHub, GitLab or
   Bitbucket is only not public, so it stays in.
3. **List parts on every run.** Discover additions automatically. Store IDs so
   renames move nothing. Remove a part only after two complete lists omit it.
4. **Leave documents and rights intact when the list is uncertain.** Fail the
   run if the list fails, ends early or a configured name matches nothing.
   Treat a suddenly empty list as uncertain. For a GitLab group, two complete,
   successful project lists that are both empty confirm removal. Delete the
   documents and revoke access on the usual schedule.
5. **Isolate an unreadable part.** Keep its documents. Let the other parts add,
   update and delete theirs within the run's time and request limits. Fail the
   whole run for a refused credential, a rate limit or an unreachable service.
   - Identify the part from the document ID where possible. Otherwise check each
     missing document by ID before deleting it, as Notion does. Suspend all
     deletions only if neither check is possible.
   - With `sync`, a transient failure keeps only published readers who still
     have access to the same revision. Apply pending removals and withhold new
     grants. Hide changed documents until a successful read verifies access.
     A clear `403` or `404` revokes access for everyone. Team mail withholds
     access after every mailbox failure.
   - A restored GitLab group needs a complete listing and verified permissions.
     A permissions read that replaces a rejected read or switches from `fixed`
     to `sync` must also be complete. Team mail can finish recovery with
     explicit empty grants for unreadable mailboxes.
   - Report counts of unread parts by fixed error code in `writer sync` and
     `writer status`. Never include part names.
6. **Name the limit.** Use `document_limit` above 100,000 documents and
   `request_limit` above 10,000 requests. Explain [how to split the source](README.md#what-every-connector-does).
   Keep `invalid_snapshot` for repeated document IDs and `invalid_page` for a damaged page.
7. **Preserve existing configurations.** Keep their document IDs, requests and cursors.

### What the connector knows about its source

`self.context` is a `SourceContext`:

| Field | Content |
| --- | --- |
| `source_id` | The `id` of the source |
| `permissions` | `"sync"` or `"fixed"` |
| `readers` | The configured reader tokens of a `fixed` source |
| `settings`, `scope` | Your parsed models |
| `limits` | `max_rows`, `max_bytes`, `document_max_bytes`, and the source's [`row_error` and `retention_days`](../configuration.md#sources) if set |
| `full` (needs v0.3.0) | `True` when the writer requested `--full`. Read the source again and compare the results with the stored revisions |
| `lookup_revisions(root_ids)` | A dict with the revision of each of these documents that fyrr has, published or waiting for a commit |
| `next_revisions()` | The next page of all `(root_id, revision)` pairs that fyrr has, `[]` at the end |
| `all_revisions(limit, error)` | All pages in one dict. Above `limit` documents it raises `error`, an exception such as `ValueError("too_many")` |

Use the revisions to skip what fyrr already has: fyrr prepares and embeds every document
that you send.

- **Ask while you produce a batch**, from any thread. While your generator waits at a
  `yield`, and after it has finished, a call from another thread raises
  `RuntimeError("host_callback_failed")`.
- **Be ready for `None`.** The test kit passes no lookup functions.
- **Ask for as many IDs as you like.** The SDK sends them in groups of 256.
- **A document whose text [maintenance
  removed](../operations.md#documents-without-readers) counts as missing** in a lookup and
  in a content sync, so that you send it again. The pages of a `permissions` or `members`
  sync still name those documents.

## Documents

An `Upsert` holds a complete document. It replaces everything that fyrr has under the
same [`root_id`](../architecture.md#terms). A `Delete` removes the document.

```python
Upsert(
    root_id="guides/restore.md",
    source_revision="sha256:…",                   # changes when the content changes
    metadata=Metadata(
        source_uri="file:///docs/guides/restore.md",
        source_type="markdown.file",
        title="Restore", author=None, team=None, project=None, status=None,
        labels=["ops"], created_at=None, updated_at=modified,   # datetimes with a zone, or None
        connector_map={"path": "guides/restore.md"},             # free-form, returned by fetch
    ),
    sections=[Section(text="…", location=Location(kind="heading", label="Backups", index=0))],
    attributes=["markdown.directory=guides"],      # key=value labels for search filters
    readers=(),                                 # fixed readers are applied by the writer
    containers=(),
    revision_order=None, expected_prior_revision=None, permission_revision=None,
)
```

- **`root_id`** must stay the same for the life of the document. Prefer the service's own
  stable ID.
- **Metadata you do not know stays `None`.** Never fill in the time of the sync.
- **Attribute keys** use only `a-z`, `0-9`, `.`, `_` and `-`.
- **IDs, titles and labels** must have no control character and no space at either end,
  and must fit the [limits](../limits.md). One bad value fails the whole run, so cut and
  clean what the service returns.

### Sections

Sections are the text of the document, in order.

- **Location:** give every section a stable `Location`, with a kind such as `heading`,
  `sheet`, `slide`, `page` or `message`, and a label or an index. Choose one that
  survives edits elsewhere in the document, because fyrr builds the record's ID from it.
  For kind `line`, the index is the number of the section's first line in the file,
  counted from 1. fyrr stores it with the record. The GitHub connector does not count a
  carriage return without a line feed as the end of a line.
  Two sections with the same location are refused.
- **`readers`** restricts one section, such as an internal comment. A section is never open
  to more people than its document.
  - With `sync`, the readers of the section are those that you name both here and in the
    `readers` of the document's [`DocumentPermission`](#permissions-and-members). A
    provider without `permissions()` names the document's readers in `Upsert.readers`.
  - Name them directly. Somebody who reads the document only through a
    [container](#permissions-and-identity) does not read the section.
  - With `sync`, a section without `readers` (or with `None`) has the readers of its document.
    An empty list hides the section from everybody.
  - With `fixed`, every section has the source's configured readers.
- **`vector`** is an embedding of your own, stored in place of a computed one.
  - The section's text must be one chunk (at most 16 KiB).
  - The vector needs as many numbers as the namespace's `dimensions`, not all of them zero.
    Otherwise the document goes into quarantine. `NaN` or infinity fails the run.
  - The `[embedding]` provider embeds the other sections. You need none when every
    section brings a vector.

### Revisions

- **`source_revision`** must change whenever text, sections or metadata change. fyrr does
  not apply an upsert with the revision that it already serves, whatever else differs.
- **`revision_order`** is an optional 64-bit integer that puts edits in order when they
  can arrive out of order. Leave it out when the service's timestamps cannot order them.
  When you set it:
  - fyrr applies a change only if its order is higher than the published one.
  - A document that you render differently, without a change at the source, needs a higher
    order too.
  - So does a document that returns after a delete. No order at all also works there.
- **`expected_prior_revision`** normally stays `None`, and fyrr fills in the revision that it
  has. If you set it, fyrr refuses the change when the document has another revision.

### Documents that cannot be read

Text over `limits.document_max_bytes` and invalid UTF-8 should not stop the sync. Send
the document with the single section `Section(text="\0")`. fyrr puts it into
[quarantine](../architecture.md#terms), keeps its last good revision and goes on.

### Packing documents into batches

`ContentBatcher(context.limits, max_rows=...)` keeps each batch within `limits.max_rows`
documents and `limits.max_bytes` bytes. This is the full pattern, with a document that is
too large even alone:

```python
batcher = ContentBatcher(self.context.limits)
for change in changes:
    encoded = batcher.encode(change)
    if batcher.oversized(encoded):  # its row alone is over a batch
        encoded = batcher.encode(replace(change, sections=[Section(text="\0")]))
    if not batcher.fits(encoded):
        yield ContentBatch(changes=batcher.take()[1], cursor=cursor_so_far)
    batcher.add(encoded)
    if batcher.full:
        yield ContentBatch(changes=batcher.take()[1], cursor=cursor_now)
if batcher:
    yield ContentBatch(changes=batcher.take()[1], cursor=cursor_now)
```

A document never spans two batches, and appears once in a batch. A second change of a
waiting document does not `fit`, so the waiting batch goes first. `take()` returns the
waiting changes and their batch.

`document_changes([...])` builds one batch without the batcher. Both check the rows
against `schemas/connector-document-changes.arrow.json`, and fyrr checks them again.

## Sync kinds

Each kind of sync is one method. fyrr calls it with the last stored cursor, or with
`None` for a first sync and after a reset. Write the methods that your service needs:

| Kind | Method | What it yields | Needed for |
| --- | --- | --- | --- |
| `content` | `content(cursor)` | `ContentBatch`: new, changed and deleted documents | Every provider |
| `reconcile` | `listing(cursor)` | `ListingBatch`: the ID of every document in scope | Finding deletes that `content` cannot see |
| `permissions` | `permissions(cursor)` | `PermissionBatch`: who may read each document | `sync` |
| `members` | `members(cursor)` | `PrincipalBatch`: all users and groups of the service | `sync` |

**Raise when a read fails.** Never yield half a result as if it were all. After a failed
permissions or members read, the last published rights stay in force. The operator
[retires](../blocked-sources.md#retiring-and-purging-sources) a source that stays broken.

### Content

fyrr stores the cursor of a batch as soon as the batch is durable. A run that stops
halfway continues after its last stored batch.

### Listings

- **Only a complete listing deletes.** Set `complete=True` on the last part, and only when
  you saw every document in scope. fyrr then deletes the documents that it does not name.
- **Use `self.listing_batches(cursor, root_ids, lambda: complete)`.** It cuts the IDs into
  numbered parts from 0, under one listing ID and within the limits.
- **A refused listing starts again** as a whole, with `cursor` `None`. All its parts must
  be read against one publication. Even if your listing can resume, it should fit into one
  `--timeout`.
- **The newest one wins.** Of several listings that wait for a commit, only the newest
  deletes.

### Permissions and members

A `PermissionBatch` holds two lists:

- `DocumentPermission(root_id, permission_revision, readers, containers)`
- `ContainerGrant(container_id, container_kind, permission_revision, readers)`

A `PrincipalBatch(snapshot_id, part, last, users, groups, cursor)` is one part of a full
snapshot, with `SourceUser(id, active, email, email_verification)` and
`SourceGroup(id, members)`.

fyrr stores the cursor of these two kinds only when the read has completed:

- **All or nothing.** fyrr publishes a permissions read in one publication, or none of it.
  A read that fails confirms nothing, and the next one starts from the cursor before it.
- **Give it enough time.** `fyrr writer sync --timeout` (default `10m`) stops a longer
  read, which then starts again from the beginning every time. Give such a source a larger
  `--timeout`.
- **Stay below 3 days.** A longer read is rejected with `envelope_expired`, every time.
- **`permission_root_oversized`** means that the rights of one document do not fit into a
  batch. The read fails. Narrow the document's readers.

Cleanup removes what a failed read has stored after 3 days.

## Cursors

A cursor is your bookmark: a string that says where the next run continues. fyrr stores
it and never looks inside. It is the only state that a connector keeps.

- **Size:** 1 byte to 16 KiB.
- **Content:** only positions, such as timestamps, IDs, page tokens and digests. Never put
  text, secrets or [people and groups](../architecture.md#terms) into it.
- **Advance late.** Yield the earlier batches of a pass with the previous safe cursor, and
  move on when the pass is complete.
- **You may store progress** inside an unfinished pass, if the next run continues there
  and the documents sent so far are right without the rest.
- **Start again when the scope changes.** Detect it, for example with a digest of the
  scope, and read as if the cursor were `None`.

## Deletes and returns

A document leaves fyrr in two ways: you send a `Delete`, or a complete
[listing](#listings) does not name it. Both also end its rights. A document that comes
back under the same `root_id` is a new document to its readers.

### Send the current state, not the history

fyrr cannot tell an old change from a new one. It also reads again from the start after
`--full`, a lost cursor or a namespace copy, and goes back to an earlier cursor after it
refused a batch.

- Send at most one change of a document in a read, and none that a later change took back.
  fyrr compares each change with the revision from before the read, so it can refuse a
  second one.
- If you read a log, reduce it to the last state of each document, or set
  `revision_order`.

**If your source repeats documents in one read**, pass `revision_orders=False` to
`provider_info` (SDK 0.1.4; the default is `True`). Then:

- The change that you send last wins, also when it is a delete.
- This holds only for documents that were published or waiting when the read began. Send a
  document that was new or deleted then only once.
- No change may carry a `revision_order`. One that does fails its batch with
  `batch_invalid`.

### When a deleted document returns

| Mode | Who reads it |
| --- | --- |
| `fixed` | The configured readers, at once |
| `sync` | Nobody, until a permissions read published after the delete names its readers |

With `fixed`, only your connector can prevent that an old change brings a deleted document
back. With `sync`:

- **Name a returned document again** in `permissions()`, even if its
  `permission_revision` is the same. What a read said before the delete, or in the same
  publication as the delete, does not count.
- **Do not name documents that are gone.** A permissions read published after the delete
  counts for a later return. If an old change is then read again, people could read it.
- **A provider without `permissions()`** cannot make a returned document readable.

### When a listing meets newer documents

A listing can be older than some content by the time it is committed. It then spares the
documents that arrived after it was read, if they are published or wait for a commit. A
document can still be deleted by mistake in these cases:

- **You skipped it as unchanged.** It left the source and came back, but you did not send
  it again. It returns when you send it.
- **Its batch does not count**, because the read was not confirmed or the content of the
  source is [blocked](../blocked-sources.md#blocked-sources).
- **The listing was committed very late:** more than an hour after the next publication,
  when `fyrr writer maintain` had already removed the version that the listing was read
  against (older than `writer.purge_window`). This hits documents that were sent since in
  the revision already served, or that went into quarantine. Send them again, with a
  higher `revision_order` or none.

## Permissions and identity

First decide which modes you support, in `connection_types`:

- **`fixed`**: the operator lists the readers, and you do nothing. You may set
  `context.readers` on an upsert, but the writer applies them anyway.
- **`sync`**: you tell fyrr who may open each document. Implement `permissions` and
  `members`. [Who can read synced documents](access.md) describes what users expect.

With `sync`:

- **Name people and groups by stable IDs**, never by display names or e-mail addresses.
  Include the service and the tenant: `github.com:12345`, `slack.com:T123:workspace`.
- **Put `usr:` or `grp:` before the ID** in `readers` and in the `members` of a group, as in
  `usr:github.com:12345`. Leave it out in `SourceUser.id` and `SourceGroup.id`, where fyrr
  adds it.
- **Use a container for shared rights.** A `ContainerGrant` names the readers of a drive,
  repository, channel or project. Documents refer to it in `containers`. A change of
  members then rewrites one grant instead of every document.
- **Yield every user** that the grants mention in `members()`, deactivated ones with
  `active=False`. Name the direct members of each group. fyrr expands nested groups.
- **Grant nobody when in doubt.** Public links, anonymous access and holders that you
  cannot identify give rights to nobody.
- **Verify e-mail strictly.** `EmailVerification.VERIFIED_CORPORATE` lets fyrr connect the
  account to a person on its own. Set it only when the service itself verified an address
  that the organization manages. Every other account needs a
  [link](access.md#connect-accounts-to-people).

### Rights and new versions

Leave `readers`, `containers` and `permission_revision` of an `Upsert` empty. The new
version then keeps the rights that the document had.

If a new version may need other readers, bind the rights to the version, as the bundled
providers that scan a source do:

1. Set the upsert's `permission_revision` to `fyrr:require-proof:v1`, without readers.
   Nobody reads this version yet.
2. In `permissions()`, set the `permission_revision` of its `DocumentPermission` to
   `fyrr:proof:v1:<source_revision>:<readers_digest>`. The digest is your own hash of the
   readers, without a colon, so that the value changes when they do.

- Proof for another revision never opens the current one, even if it arrives first.
- A new version discards the proof of the version before. Going back to an earlier
  revision needs a new grant, also after maintenance removed its text.
- Do not use these two markers for anything else.

## Consistent reads

A service can change while you read it. An entry that is added between two pages shifts
the next page, so you can miss a person who is there and keep one who left. A role that
you read once and reuse can change before you hand over the batch. The SDK (from 0.1.4)
has a helper for each case:

```python
from functools import partial

from fyrr_connectors import ConfirmedFacts, consistent_read

# Reads every page, then again, until two consecutive reads agree; else
# ValueError("example_members_unstable").
members = consistent_read(partial(read_all_member_pages, repo), attempts=4,
                          error="example_members_unstable")

facts = ConfirmedFacts(error="example_catalog_changed")
for project in projects:
    roles = facts.get(("roles", project), partial(read_role_catalog, project))
    ...
facts.confirm()          # reads each stored fact again; any difference raises
yield batch
```

You must use them when the answer decides who reads a document:

- **`consistent_read`** for every list of collaborators, members or access entries that
  has more than one page, unless the service offers a consistent snapshot.
- **`ConfirmedFacts`** for every fact that you read once and reuse, such as parent
  folders, role catalogs and group lookups. Call `confirm()` right before each batch that
  depends on the facts. Call it also before a final cursor that moves past documents you
  skipped because of them.

How they behave:

- **On a difference** `confirm()` raises `ValueError` with your code. `consistent_read`
  reads again, and raises only when no two consecutive reads of `attempts` (default 4)
  agree.
- **After such an error** the next run starts from the last stored cursor. Earlier batches
  may already be stored, so confirm before every batch.
- **`compare=`** picks what must stay the same, so that a counter or another order is no
  change. The helper compares with a deep copy of what it read before. Use
  `compare=frozenset` for the key view of a dict, and `compare=id` for a sentinel object.
- **Bind arguments with `functools.partial`.** The helper calls your function again, and a
  `lambda` in a loop sees the last value of the loop.
- **`held()`** is `confirm()` without the exception: it returns `False` on a difference.
  Errors of the read itself pass through both.
- **Call `forget()` before you repeat a pass.** Until then, every fact is compared with
  its first read.

## Errors, limits and retries

- **Raise an exception for every failure.** fyrr reports a fixed code and never the text
  of the exception.
- **Bound what you read from the network:** the size of a response, the number of pages
  and the depth of a tree.
- **Respect the rate limits of the service.** Wait as its headers say, and retry only a
  fixed number of times.
- **Keep no files.** The cursor is the only place for state.

Every batch must fit `context.limits`:

| Limit | Value | It counts |
| --- | --- | --- |
| `max_rows` | 256 | Documents in a content batch. Otherwise all entries together: documents and container grants, users and groups, or root IDs |
| `max_bytes` | 256 MiB, or `writer.commit.group_max_bytes` where that is less | The rows of a content batch, and the JSON header of any batch |
| `document_max_bytes` | `writer.document_max_bytes` | The text of one document. A larger one goes into quarantine |

`self.split_batches(kind, cursor, entries, make)` cuts permissions, members and listings
to size. For each batch it calls your `make(entries, part, last)`, which returns the
`PermissionBatch`, `PrincipalBatch` or `ListingBatch`. [Limits](../limits.md) has the
bounds of single fields.

## Tests with golden files

`fyrr-connectors[testkit]` runs a provider in your own tests, without fyrr:

```python
# tests/test_notes.py
from pathlib import Path

from fyrr_connectors import testkit

GOLDEN = Path(__file__).parent / "golden"


def test_content(tmp_path):
    (tmp_path / "restore.md").write_text("Stop the writer first.")
    testkit.check_provider("notes")
    result = testkit.run_sync("notes", "content", scope={"root": str(tmp_path)})
    for document in result.documents:  # the temporary path differs in every run
        for change in document["body"]["changes"]:
            change["metadata"]["source_uri"] = "file:///notes/" + change["root_id"]
    testkit.assert_golden(result, GOLDEN / "content.json")
```

1. Point `[tool.uv.sources]` in `pyproject.toml` at your release's SDK wheel
   ([Compatibility](#compatibility)), so `uv` does not fetch `fyrr-connectors` from PyPI.
2. Create the golden file with `FYRR_UPDATE_GOLDEN=1 uv run pytest`, read it, and commit
   it.
3. Run `uv run pytest`. The test fails when the output changes.

| Function | What it does |
| --- | --- |
| `check_provider(name)` | Checks the metadata of an installed provider against the published schema |
| `run_sync(provider, kind, ...)` | Runs one kind and checks every batch as fyrr does: schema, required values, row rules and size. Your exceptions pass through |
| `assert_golden(result, path)` | Compares the batches with a committed file |

`run_sync` also takes `settings`, `permissions`, `readers`, `cursor` and `limits`. Pass the
metadata dict instead of a name to test a provider that is not installed.

## Packaging

The entry point in the group `fyrr.connectors` names a function that returns
`provider_info(...)`:

| Argument | Meaning |
| --- | --- |
| `name` | The source `type`. It must equal the name of the entry point |
| `connector` | Your class |
| `min_sdk_version` | The oldest SDK that the provider works with |
| `connection_types` | `"sync"`, `"fixed"` or both, which is the default |
| `description` | One line of text, optional |
| `revision_orders` | `False` if you never set `revision_order`. See [Deletes and returns](#deletes-and-returns) |

fyrr takes the version from your package, and the sync kinds and options from your class.

Build with `uv build --wheel`. Then install the wheel into an image of your own, or mount
a directory of wheels: [Providers in the image](../deployment.md#providers-in-the-image).

## Compatibility

fyrr promises that a provider keeps working within one *series* of the SDK. The series is
the minor version for `0.y.z` and the major version from `1.0.0` on: `0.1.4` is in series
`0.1`.

- **Pin the dependency to one series:** `fyrr-connectors>=0.1.4,<0.2`.
- **Declare the oldest version you need** in `min_sdk_version`. `ContentBatcher` needs
  `0.1.3`; `revision_orders`, `consistent_read` and `ConfirmedFacts` need `0.1.4`.
- **Install the SDK wheel of the fyrr release that you run**, also for your tests. Put the
  wheel into your project and name it in `pyproject.toml`. In a checkout of fyrr, point to
  `connectors/` instead, as
  [the example provider](../../examples/markdown-provider/pyproject.toml) does:

  ```toml
  [tool.uv.sources]
  fyrr-connectors = { path = "wheels/fyrr_connectors-0.1.4-py3-none-any.whl" }
  ```

| fyrr refuses | When |
| --- | --- |
| Your provider | Its `min_sdk_version` is newer than the installed SDK, or in another series |
| Every provider | The installed SDK is in another series than this fyrr needs. `fyrr writer providers` names it |

fyrr compares only the numbers of the installed SDK's version. A missing patch counts as
zero, so `0.1+build.9` counts as `0.1.0`.

The formats of batches and metadata have a version `major.minor` of their own. Both are
decimal numbers from 0 to 65535 without leading zeros. A newer minor only adds optional
fields.

## How a provider runs

fyrr starts a Python process for your provider and talks to it over a private socket.
These are the differences from running it yourself:

- **Each sync kind has its own process.** Module variables, caches and open connections do
  not carry over from one kind to the next. Keep in the cursor what must last. fyrr calls
  your metadata function in that process before it opens the connector.
- **There is no stdin, stdout or stderr.** Nothing that you print is shown.
- **Time and memory are limited**, by `--timeout` and by
  `writer.worker_memory_max_bytes`, which counts for your process alone.
- **Your error codes stay hidden.** fyrr shows only the codes of the bundled connectors,
  from a list that is built into it.
- **"The provider failed"** is the message for an exception, and also when the process
  ends: a crash, `os._exit()` or no memory left. fyrr itself goes on.
- **A failed lookup fails the run.** If fyrr cannot answer `lookup_revisions` or
  `next_revisions`, for example because storage failed, the read does not count as
  complete, even if you catch the error.
- **Cleanup has five seconds.** When fyrr stops a run early, it closes your generator, so
  `finally` blocks run. It kills the process five seconds later, or at once when the
  process does not follow the protocol of the socket.
- **`/proc` must exist.** Without `/proc/self/fd` the process does not start.

### Environment variables

`os.environ` holds only two groups of the writer's variables:

- those that the source references with `{ env = "NAME" }`
- a short list of general ones, such as `PATH`, `HOME`, the proxy variables and every name
  that starts with `LC_` or `PYTHON` ([full list](../security.md#worker-isolation))

What this means for your connector:

- **To receive a variable**, declare a `Secret` field and let the operator reference it.
  This is the only supported way.
- **Libraries that read variables on their own** see only what the source references. This
  concerns `GOOGLE_APPLICATION_CREDENTIALS`, `AWS_REGION` and `NETRC`, for example. A
  referenced variable is set even if you never call `reveal()`.
- **Imports must work without the source's variables.** fyrr also loads your module to
  list providers and read their metadata, when there is no source.
- **[Stored credentials](../security.md#secrets-and-stored-credentials)** are set before
  fyrr imports your provider. They are not in the initial environment of the process, and
  start-up code such as `.pth` files and `sitecustomize` does not see them.
- **This is no sandbox.** The process runs as the writer's user and can read every file
  that this user can read.

### Child processes

Children of `multiprocessing` with `spawn` or `forkserver` get the parent's `sys.path`.
They do not run `.pth` files or `sitecustomize`. Before Python 3.14 they also report the
base prefix, not the one of the virtual environment.

### If you build Arrow batches yourself

`ContentBatcher` and `document_changes` follow these rules for you. fyrr refuses a batch
that breaks one:

- The schema carries the metadata entries `fyrr.contract` and `fyrr.schema_version` with
  the values from `schemas/connector-document-changes.arrow.json`, and no others. No field
  has metadata.
- An extra column must be nullable, and must not use a dictionary type, `string_view` or
  `binary_view`. List views are accepted.
- The data is not compressed.
- A field name appears once at each level, also inside `sections`. Otherwise fyrr,
  `check_document_changes` and `testkit.run_sync` report `field … appears twice`.
