# Writing a connector provider

> **In short**
>
> - A [provider](../architecture.md#terms) is an ordinary Python distribution that depends on
>   `fyrr-connectors` and registers an entry point in the group
>   `fyrr.connectors`.
> - This page covers the package layout, the connector class, sync kinds,
>   documents, permissions, cursors, limits, testing and compatibility.

## Package layout

```toml
# pyproject.toml
[project]
name = "fyrr-provider-markdown"
version = "0.1.0"
requires-python = ">=3.11"
dependencies = ["fyrr-connectors>=0.1.3,<0.2"]   # the SDK series is the compatibility promise

[project.entry-points."fyrr.connectors"]
markdown-dir = "fyrr_provider_markdown:provider_info"   # the source `type`

[dependency-groups]
dev = ["fyrr-connectors[testkit]", "pytest"]
```

The entry point returns `provider_info(...)`:

```python
from fyrr_connectors import provider_info as _provider_info
from .connector import MarkdownConnector

def provider_info():
    return _provider_info(
        name="markdown-dir",                 # must equal the entry point name
        connector=MarkdownConnector,
        min_sdk_version="0.1.3",             # oldest SDK the provider works with
        connection_types=("fixed",),         # "sync" and/or "fixed"
        description="Markdown files in a local directory",
    )
```

The provider's version is the distribution's version. Its sync kinds and
config schema are derived from the connector class. `revision_orders=False`
(SDK 0.1.4; default `True`) declares that the connector never sets
`revision_order` on a change; see [Deletes and returns](#deletes-and-returns).

## The connector class

```python
from fyrr_connectors import (
    ConfigModel, Connector, ContentBatch, ListingBatch, Location, Metadata,
    Secret, Section, Upsert, document_changes, secret, setting,
)

class Settings(ConfigModel):
    token: Secret = secret(description="API token")           # { env = "VAR" } only
    batch_size: int = setting(description="Documents per batch.", default=100, minimum=1)

class Scope(ConfigModel):
    root: str = setting(description="Directory to read.")

class MarkdownConnector(Connector):
    Settings = Settings
    Scope = Scope

    def content(self, cursor): ...
    def listing(self, cursor): ...
```

`Settings` and `Scope` are frozen dataclasses built from `setting(...)` and
`secret(...)` fields (`str`, `int`, `float`, `bool`, `Secret`,
`Literal[...]`, nested models, lists, optionals). Their JSON Schema is
published in the provider metadata, so `fyrr config check` validates a
source before any worker starts, and `Secret` fields are marked
`x-fyrr-secret` and accept only environment references;
`Secret.reveal()` reads the value. Unknown keys are refused. Use `NoConfig`
for an empty table. A `__post_init__` may raise `ConfigError(path, message)`
for cross-field rules; messages must never contain values.

The connector receives a `SourceContext`: `source_id`, `permissions`
(`"sync"` or `"fixed"`), `readers` (the fixed tokens), parsed `settings` and
`scope`, `limits` (`max_rows`, `max_bytes`, `document_max_bytes`, optional
row limit and retention) and two optional callbacks:
`lookup_revisions(root_ids)` returns the published or pending revision of
each root (the SDK asks the worker 256 roots at a time) and `next_revisions()` pages every published and pending `(root_id, revision)`, so a resumed sync can
skip what fyrr already has. During `permissions` and `members`, the paged
view includes retained revisions of documents whose text maintenance
purged. A lookup or content scan still treats that text as absent so the
provider can fetch it again. `context.all_revisions(limit, error)` reads every
page into one dict and raises `error` once it holds more than `limit` roots. They answer from the process that runs your
connector, so call them while your sync iterator is producing a batch
(from any thread), not between batches; a failed call raises
`RuntimeError`.

## Sync kinds

fyrr calls one method per kind with the last durable cursor (`None` for a
first or reset sync). Each yielded batch carries the opaque cursor *after*
it. For `content` and `listing`, fyrr stores that cursor once the
batch's envelope is durable. For `permissions` and `members`, fyrr holds the
batches of a read and stores the cursor after each completed read. The roots of a
permission read are written
in parts of at most as many roots as a batch may hold
(256) and 256 MiB (`writer.commit.group_max_bytes` where that is less),
then an envelope that ends the read, with its cursors and no root; the
committer publishes all of a read in one publication, or none of it, writing
the rows it rewrites in steps within 1,000,000 rows and
`writer.commit.group_max_bytes`. A permission read that fails confirms nothing: the parts it
wrote stay unconfirmed, are never published, and are removed by cleanup after
3 days; the next read starts from the cursor before it. A
root that does not fit a part alone fails
the read the same way, as it is seen, with `permission_root_oversized`: narrow
the root's readers, and the next read publishes. Each part of a read carries the time it was
written, so a read that takes longer than 3 days is
rejected (`envelope_expired`) and read again, every time: keep a read shorter.
A permission read stores its cursor only when it completes, so a worker that
`fyrr writer sync --timeout` (default `10m`) stops in the middle of one starts
it again from the stored cursor every time: give a source whose permission
read takes longer a larger `--timeout`. A connector keeps no other
state. The provider metadata lists the kinds the class overrides.

| Method | Yields | Required |
| --- | --- | --- |
| `content(cursor)` | `ContentBatch(changes, cursor)` with an Arrow batch from `document_changes([...])` | yes |
| `listing(cursor)` | `ListingBatch(listing_id, part, last, complete, root_ids, cursor)`: a full-ID listing in parts; `complete=True` only on the last part and only if every document in scope was seen. fyrr derives deletes from a complete listing and never from an incomplete one. Of those that wait for a commit only the newest deletes. `self.listing_batches(cursor, root_ids, lambda: complete)` cuts the IDs into parts within `limits.max_rows` IDs and `limits.max_bytes` under one listing ID. The parts of a listing are consecutive from 0 and all read against one publication: a listing that fyrr refuses is read again whole, with `cursor` `None`. The whole listing of a connector that resumes from its cursor should fit into one `--timeout` too. | yes for reconcile |
| `permissions(cursor)` | `PermissionBatch(documents, container_grants, cursor)`: `DocumentPermission(root_id, permission_revision, readers, containers)` and `ContainerGrant(container_id, container_kind, permission_revision, readers)` | for `sync` connections |
| `members(cursor)` | `PrincipalBatch(snapshot_id, part, last, users, groups, cursor)`: a full snapshot of `SourceUser(id, active, email, email_verification)` and `SourceGroup(id, members)` | for `sync` connections |

A document never spans batches; keep every batch within `context.limits`.
A failed read must raise, not yield partial results: a partial permission
or membership read leaves the last applied rights in place, which is the
safe outcome; the operator retires a source that stays broken.

## Documents

`Upsert` replaces every record of a [`root_id`](../architecture.md#terms); `Delete` removes them.

```python
Upsert(
    root_id="guides/restore.md",
    source_revision="sha256:…",                   # changes when the content changes
    metadata=Metadata(
        source_uri="file:///docs/guides/restore.md",
        source_type="markdown.file",
        title="Restore", author=None, team=None, project=None, status=None,
        labels=["ops"], created_at=None, updated_at=modified,   # UTC datetimes, or None
        connector_map={"path": "guides/restore.md"},             # free-form, returned by fetch
    ),
    sections=[Section(text="…", location=Location(kind="heading", label="Backups", index=0))],
    attributes=["markdown.directory=guides"],      # key=value labels for search filters
    readers=(),                                 # fixed readers are applied by the writer
    containers=(),
    revision_order=None, expected_prior_revision=None, permission_revision=None,
)
```

- Sections are the document's text in order. Give every section a stable
  `Location` (`heading`, `sheet`, `slide`, `page`, `message`, …) with a
  label or index that survives edits elsewhere in the document; fyrr
  derives record IDs from it, so a hidden section cannot renumber a
  readable one. Several sections with the same location are refused.
- `Section.readers` narrows a restricted part (a comment with its own
  audience). A part is never wider than its document. With synchronized
  permissions, a section keeps the user and group references named both by
  the section and by the document's applied permission state (the readers of
  its latest `DocumentPermission`, or those its content states without a
  permission stream). A reader the document grants only through a container
  is not kept, even if it is a member, and a section left with none is read
  by nobody. With fixed permissions, every section uses the source's
  configured readers.
- `Section.vector` is the section's own embedding. It is stored in place of
  one computed from the text, so the section's text must be one chunk (at
  most 16 KiB) and the vector must have the namespace's dimension, finite
  elements and a nonzero length; a document with another vector is
  quarantined as invalid. Sections without one are embedded by the
  `[embedding]` provider; a deployment whose sections all carry vectors needs
  none.
- Unknown metadata stays `None`; never substitute the ingest time.
- `source_revision` must change whenever text, sections or metadata
  change: an upsert of the revision that is served is not applied, whatever
  its sections. `revision_order` is optional and lets fyrr order edits that
  arrive out of sequence; omit it when timestamps cannot order them. When
  you set it, a change whose order is not above the published revision's is
  not applied, so a document rendered again without an upstream change
  needs a higher order. An equal order is not applied after a delete
  either: a document that returns needs a higher one or no order.
- Under `permissions = "fixed"` the writer applies the configured readers;
  setting `context.readers` on an upsert is optional.
  Under `permissions = "sync"`, leave readers, containers and
  `permission_revision` empty to inherit the last applied grants.
  The bundled scan providers instead set `permission_revision` to
  `fyrr:require-proof:v1` with no readers. A replacement then requires
  a grant tagged `fyrr:proof:v1:<source_revision>:<readers_digest>`
  for that version. The writer splits at the last colon. A proof for a
  different revision never opens the current rows, even if it arrives
  first. A replacement discards a mismatched proof even after maintenance
  has purged the text. Returning to the earlier revision requires a fresh
  grant. Reserve those two markers for this protocol. Deploy the matching
  writer before enabling synchronized access on scan providers.
- Text over `document_max_bytes` or invalid UTF-8 should be emitted as an
  invalid-document upsert (a single `"\0"` section, as the bundled
  providers do) so fyrr quarantines it, keeps the last good revision and
  continues.

### Deletes and returns

A read yields the state of the source as it is now: at most one change of a
document, and no change that a later one already took back. fyrr cannot tell an
old change from news, and it calls `content(None)` again after `--full`, a lost
cursor or a namespace copy, and goes back to an earlier cursor after a refused
envelope. A connector that reads a log either compacts it or sets
`revision_order`.

A connector that declares `revision_orders=False` may send a document that was
published or pending when the read began more than once in a read: the change it
sends last wins, a delete included. A document the read writes first (new, or
deleted before the read) is judged, for the rest of the read, against its revision
as it was before the read began: send it once. Its changes must carry no
`revision_order`; one that does fails its batch (`batch_invalid`). Across reads, and
for a connector that may set orders, a change is judged against the document's
revision as it was before the read began.

When it is committed, a listing spares the documents delivered after it was read that
a publication took or that wait for one, but no delivery that is unconfirmed or behind
a broken content chain. What the connector skips as unchanged is not delivered: a
document that left and came back may be deleted until it is sent again. A listing that
is committed more than an hour after the next publication, when `writer maintain` has
deleted the one it was read against (over `writer.purge_window` old), may delete a
document that was delivered since in the served revision, or quarantined: a delivery read
after that brings it back, with a higher `revision_order` or none.

A delete, by a `Delete` or by a complete listing, ends the rights of its
document. An upsert of a deleted `root_id` is a new document to its readers:

- Under `permissions = "sync"` it is hidden from everybody until a permissions
  read newer than its return names its readers. One that comes first counts too,
  when its publication follows the one of the delete. What a permissions read
  said before the delete, or in the same publication, does not count, so
  `permissions()` must name a document that returns again, also at an unchanged
  `permission_revision`.
- A permissions read that names a document while it is deleted says who reads
  it when it returns. Do not name documents that are gone: an old change that is
  then read again would be readable.
- A `sync` provider that overrides no `permissions` cannot make a document that
  returns readable.
- Under `permissions = "fixed"` it is readable by the configured readers at
  once, whatever it was read from. That an old change of a deleted document is
  not delivered again is the connector's duty alone.

`document_changes([...])` builds the exact Arrow schema of
`schemas/connector-document-changes.arrow.json` and checks it; fyrr checks
it again on the Rust side (types, nullability at every depth, row rules,
cursor chain, row and byte bounds).

`ContentBatcher(context.limits, max_rows=...)` packs changes into batches
within `limits.max_rows` rows and `limits.max_bytes` bytes, building and
checking each change once:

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

A root appears once per batch: a change of a root that is already pending
does not `fit`, so the pending batch goes first. `take()` returns the pending
changes and their batch.

## Permissions and identity

Reader tokens are `usr:<source-scoped id>` and `grp:<source-scoped id>`;
fyrr hashes them. Prefer stable numeric or opaque IDs, never display names
or e-mail addresses, and scope them to the tenant
(`usr:github.com:12345`, `grp:slack.com:T123:workspace`).

- A `ContainerGrant` names a shared container (drive, repository, channel,
  project) with its readers; documents reference it in `containers`, so a
  membership change rewrites one grant instead of every document.
- `members()` must be a complete snapshot: every user the grants mention,
  with `active=False` for deactivated accounts, and groups with direct
  members. Nested groups are expanded by fyrr.
- Set `email_verification=EmailVerification.VERIFIED_CORPORATE` only when
  the source itself verified an organization-managed address; that is the
  only evidence that links a source user to a canonical directory user
  automatically. Everything else needs an explicit account link in the
  directory snapshot.
- Public, link-only, anonymous or unknown holders grant nobody.

## Consistent reads

A source can change while a run reads it. A listing paged by offset shifts
when an entry is added or removed between two pages, so one read can keep an
entry that is gone and miss one that is there; a fact read once and reused
(an ancestor, a role catalog, a group's ID for a name) can change before the
batch built from it is handed over. The SDK has one helper for each. A
provider that uses them depends on `fyrr-connectors>=0.1.4,<0.2` and passes
`min_sdk_version="0.1.4"` to `provider_info`.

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

A provider must use them:

- `consistent_read` for every listing of access read over more than one page
  (collaborators, members, ACL entries), unless the source offers one
  consistent snapshot. Compare what decides readers, with `compare=`, so a
  counter or an order that does not affect them is not a change.
- `ConfirmedFacts` for every fact it reads once and reuses when the fact
  decides who reads a document: ancestors, catalogs, group or role
  resolutions. Call `confirm()` right before each batch built from the facts
  is handed over, and before a final cursor that moves past documents skipped
  on them.

Each read is a function the helper calls again, so bind its arguments with
`functools.partial` (a `lambda` in a loop sees the loop's last value). What
is compared is deep-copied when it is read: a source that refills one buffer,
or a caller that changes a returned value, makes no false agreement or
change. It must equal its copy: pass `compare=frozenset` for a dict's key
view, which cannot be copied, and `compare=id` for a sentinel object that
persists, which never equals a copy.

Either helper raises `ValueError` with the code the provider names. That
fails the batch about to be handed over, and a retry starts from the last
durable cursor; earlier batches may already be durable, so confirm before
every batch, not once at the end. `held()` answers the same
question as `confirm()` without raising, and is False only when a fact reads
differently; an error from a read propagates from both, unchanged. Each
fact's baseline is its first read and remains until `forget()` (reads A, B,
A answer False and then True): call `forget()` before running a pass again. The GitHub
provider reads its collaborator lists with `consistent_read`; the Jira
provider keeps its projects and its group, role and application-role
catalogs in `ConfirmedFacts`.

## Cursors

Cursors are opaque strings of at most 16 KiB. Put only positions in them
(timestamps, IDs, page tokens, digests); never [principals](../architecture.md#terms), text or secrets.
Yield intermediate batches with the previous safe cursor and advance only
when a pass completed; a changed scope must restart from `None`. A cursor may
also say how far an unfinished pass came, if the next run goes on from there and
the documents handed over so far stand without the rest.

## Limits and failures

`context.limits.max_rows` is 256. Use the supplied limits for every
batch: a content batch holds at most `max_rows` rows, any other batch at most
`max_rows` entries (documents and container grants, users and groups, or root
IDs), and fyrr refuses a batch whose JSON header, as the host sends it, is over
`max_bytes`. `self.split_batches(kind, cursor, entries, make)` cuts a
permission read, a member snapshot or a listing into such batches; the test
kit checks both bounds.

Providers run in a Python host process with a time limit, a memory limit
and no stdin, stdout or stderr. Raise
an exception for any failure; fyrr reports a fixed diagnostic code and
never the exception text. Bound everything you read from the network
(response sizes, page counts, traversal depth) and honor the service's
rate-limit headers with bounded retries. Do not persist anything outside
the cursor.

## Testing

`fyrr-connectors[testkit]` checks a provider in its own tests:

```python
from fyrr_connectors import testkit

info = testkit.check_provider("markdown-dir")               # installed metadata vs. the published schema
result = testkit.run_sync("markdown-dir", "content", scope={"root": "/srv/docs"})
testkit.assert_golden(result, GOLDEN / "content.json")      # FYRR_UPDATE_GOLDEN=1 rewrites it
```

`run_sync` runs one kind the way fyrr does and checks every batch (schema,
nullability, row rules, cursor chain, row bounds); it accepts an installed
name or the metadata dict before installation. Build the wheel with
`uv build --wheel` and install it into a derived image or a mounted wheel
directory as described in [deployment](../deployment.md#providers-in-the-image).

## Compatibility

The SDK follows Semantic Versioning, and its series is the compatibility
promise: the major version decides the series, or the minor for `0.y.z`, so
`0.y.z` is series `0.y` and `x.y.z` with `x > 0` is series `x`. Declare the
oldest SDK version you need in `min_sdk_version`; fyrr refuses a provider
whose minimum is in another series than the installed SDK, or newer than
it, and refuses every provider when the installed `fyrr-connectors` is in
another series than the one this build loads. `fyrr writer providers` names
that series. Pin the dependency to one series
(`fyrr-connectors>=0.1.3,<0.2`). The writer compares the numeric release of
the installed SDK. A missing patch counts as zero, so `0.1+build.9` counts
as `0.1.0`.

Contract documents use `major.minor`. Both numbers use ASCII decimal digits
without leading zeros and range from 0 to 65535. A newer minor only adds
optional fields.

This fyrr needs the SDK wheel of its own release, installed from the release,
or `[tool.uv.sources]` pointing at `connectors/` in a checkout, as
[the example provider](../../examples/markdown-provider/pyproject.toml) does.

## How a provider runs

Providers run in a Python host process that fyrr's worker starts. This is
what a provider author can observe:

- **A process of its own per sync kind.** No two kinds of a sync (content,
  permissions, members, reconcile) run in the same Python process. A worker
  first discovers the source's provider, and the first kind it reads runs in
  that process: the entry point is loaded and its `info` function called
  there once more before the connector is opened. Module-level state, caches
  and open connections do not carry from one kind to the next; keep what must
  last in the cursor.
  The memory limit `writer.worker_memory_max_bytes` applies to that process
  separately from the worker.
- **A provider that aborts reports "the provider failed".** `os.abort()`,
  `os._exit()`, a crash and running out of memory end the host process, not
  fyrr's worker, and nothing the provider printed or raised is reported.
- **Revision callbacks work only while a batch is being produced.**
  `lookup_revisions` and `next_revisions` answer while the generator runs
  towards its next `yield`; called from another thread that outlives that
  step, or after the generator has finished, they raise
  `RuntimeError("host_callback_failed")`. When the worker refuses a request
  (a storage failure), catching the error and carrying
  on never lets the run count as a complete read.
- **The environment holds an allow-list and the source's references.**
  A variable of the writer reaches `os.environ` when its name is on the list
  or when the source's `settings` and `scope` reference it
  (`{ env = "NAME" }`). The list: `PATH`, `HOME`, `LANG`, `TZ`, `TMPDIR`,
  `VIRTUAL_ENV`, `LD_LIBRARY_PATH`, `HTTP_PROXY`, `HTTPS_PROXY`, `NO_PROXY`
  and `ALL_PROXY` in both cases, `SSL_CERT_FILE`, `SSL_CERT_DIR`,
  `REQUESTS_CA_BUNDLE`, `CURL_CA_BUNDLE`, and every name starting with `LC_`
  or `PYTHON` (by name alone, whatever it holds). The writer's own
  variables never pass, whatever a source references (the list is in
  [worker isolation](../security.md#worker-isolation)). The standalone
  workers that list providers or read their metadata have no source, so their
  hosts get the list alone: Python and your module's imports must work with
  it. A sync host calls your metadata function too, after its source's
  references are in place. Nothing else of the writer's environment is in a
  provider's `os.environ`; the host still runs as the writer's user and can
  read what that user can read. The supported way to receive a variable
  during a sync is a `Secret` field in your `Settings` or `Scope`, which the
  operator sets to `{ env = "NAME" }`; a source refuses keys your schema
  lacks. A referenced variable is inherited even if your provider never calls
  `reveal()`. Libraries that read variables on their own
  (`GOOGLE_APPLICATION_CREDENTIALS`, `AWS_WEB_IDENTITY_TOKEN_FILE`,
  `AWS_ROLE_ARN`, `AWS_REGION`, `KRB5*`, `OPENSSL_CONF`, `NETRC`,
  `XDG_CACHE_HOME`) see them only that way.
- **Credentials are in `os.environ` before the SDK imports your provider**,
  set by the host from the stored credentials the source references, and
  never in its initial environment (`/proc/<pid>/environ`). Start-up code
  (`.pth` files, `sitecustomize`) runs earlier and sees neither the
  credentials nor a conversation with fyrr, though it can see the protocol
  socket as an open descriptor, which no process it starts inherits.
- **Cleanup has five seconds.** When fyrr stops a run before your generator is
  exhausted (a refused batch, or any failure), it ends the host's conversation
  and the host closes the generator, so `finally` blocks run. Five seconds
  after that fyrr kills the host; when the conversation is out of step it
  kills it at once.
- **The host needs `/proc`.** It reads `/proc/self/fd` to close the
  descriptors it inherited, and without it the host fails to start.
- **`multiprocessing` children started with `spawn` or `forkserver` inherit
  `-S`.** They get the parent's `sys.path`, but they do not run `.pth` hooks
  or `sitecustomize`. Before Python 3.14 they also report the base prefix,
  not the virtual environment's.
- **Rows carry only what the contract allows.** The batch's schema carries
  the contract's two metadata entries and nothing else, and fyrr refuses a
  batch whose schema has metadata on any field. A nullable column you add must
  not use a dictionary type, `string_view` or `binary_view` (the list-view
  types are accepted); fyrr also refuses compression. A field name appears
  once at each level, also inside `sections`: fyrr refuses a batch that
  repeats one (`field … appears twice`), and so do `check_document_changes`
  and `testkit.run_sync`.
