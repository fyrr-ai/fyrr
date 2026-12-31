"""Provider metadata, the bundled providers, fyrr's runtime boundary and the
provider test kit."""

import json
import re
from dataclasses import replace
from types import SimpleNamespace

import pytest
import sample_provider

from fyrr_connectors import (
    Connector,
    ContentBatch,
    ContractViolation,
    Limits,
    ListingBatch,
    PrincipalBatch,
    SourceGroup,
    SourceUser,
    SyncKind,
    document_changes,
    provider_info,
    runtime,
    testkit,
)
from fyrr_connectors._snapshot_http import client
from fyrr_connectors.config import ConfigError
from fyrr_connectors.validate import MAX_READERS

SENTINEL = "SENTINEL-rt-0b52"
BUNDLED = [
    "airtable",
    "asana",
    "azure-blob",
    "azure-devops",
    "bitbucket",
    "bookstack",
    "box",
    "clickup",
    "coda",
    "confluence",
    "confluence-dc",
    "discord",
    "discourse",
    "discourse-api",
    "dropbox",
    "dynamics-365",
    "forgejo",
    "gcs",
    "gitbook",
    "gitea",
    "github",
    "gitlab",
    "gmail",
    "google-calendar",
    "google-chat",
    "google-drive",
    "granola",
    "guru",
    "hubspot",
    "imap",
    "intercom",
    "jira",
    "jira-dc",
    "jsonl",
    "linear",
    "local-files",
    "mattermost",
    "mediawiki",
    "mediawiki-bot",
    "miro",
    "monday",
    "nextcloud",
    "notion",
    "onedrive",
    "onenote",
    "outline",
    "outlook",
    "outlook-calendar",
    "paperless-ngx",
    "postgresql",
    "rss",
    "s3",
    "salesforce",
    "servicenow",
    "sharepoint",
    "shortcut",
    "slack",
    "smb",
    "snowflake",
    "teams",
    "trello",
    "web",
    "youtrack",
    "zendesk",
    "zoom",
    "zulip",
]
LIMITS = {"max_rows": 100, "max_bytes": 1 << 20, "document_max_bytes": 1 << 16}


def test_provider_info_derives_kinds_and_config_schema() -> None:
    info = sample_provider.info()
    testkit.check_provider_info(info)
    testkit.check_provider_info({**info, "schema_version": "2.65535"})
    for version in ("3.0", "2.65536", "2.00", "2.0\n"):
        with pytest.raises(AssertionError, match="schema_version"):
            testkit.check_provider_info({**info, "schema_version": version})
    assert info["sync_kinds"] == ["content", "reconcile"]
    assert info["connector"] == "sample_provider:SampleConnector"
    assert info["config_schema"]["settings"]["properties"]["api_token"]["x-fyrr-secret"] is True
    with pytest.raises(TypeError):
        provider_info(name="x", connector=object, min_sdk_version="0.1.0")


def test_bundled_connectors_are_installed_providers() -> None:
    discovered = json.loads(runtime.discover())
    assert discovered["sdk_version"] == "0.1.5"
    names = [entry["entry_point"] for entry in discovered["providers"]]
    assert names == BUNDLED
    for entry in discovered["providers"]:
        assert entry["distribution"] == "fyrr-connectors"
        assert "error" not in entry
        testkit.check_provider(entry["entry_point"])
    fixed_only = {
        entry["entry_point"]
        for entry in discovered["providers"]
        if entry["info"]["connection_types"] == ["fixed"]
    }
    assert fixed_only == {
        "discourse-api",
        "forgejo",
        "gitea",
        "granola",
        "jsonl",
        "mattermost",
        "mediawiki-bot",
        "paperless-ngx",
        "shortcut",
    }
    # Only Google Drive states a revision order (#915).
    ordered = {
        entry["entry_point"]
        for entry in discovered["providers"]
        if entry["info"]["revision_orders"]
    }
    assert ordered == {"google-drive"}


def test_test_kit_runs_and_checks_a_sync() -> None:
    result = testkit.run_sync(
        sample_provider.info(),
        "content",
        settings={"api_token": {"env": "SAMPLE_TOKEN"}},
        scope={"titles": ["one", "two", "three"]},
    )
    assert [len(batch) for batch in result.record_batches] == [2, 1]
    assert result.cursor == "4"
    assert [document["cursor"] for document in result.documents] == [
        {"start": None, "end": "2"},
        {"start": "2", "end": "4"},
    ]
    assert (
        result.documents[0]["body"]["changes"][0]["metadata"]["created_at"]
        == "2026-09-30T09:41:12.512Z"
    )
    listing = testkit.run_sync(
        sample_provider.info(),
        "reconcile",
        settings={"api_token": {"env": "SAMPLE_TOKEN"}},
        scope={"titles": ["one"]},
    )
    assert listing.documents[0]["body"]["root_ids"] == ["doc-0"]


def test_test_kit_refuses_bad_config_and_bad_batches() -> None:
    with pytest.raises(AssertionError, match="settings does not match"):
        testkit.run_sync(
            sample_provider.info(),
            "content",
            settings={"api_token": SENTINEL},
            scope={"titles": ["x"]},
        )

    class WrongKind(sample_provider.SampleConnector):
        def content(self, cursor):
            yield "not a batch"

    info = dict(sample_provider.info(), connector="test_provider_runtime:WrongKindHolder.Connector")
    WrongKindHolder.Connector = WrongKind
    with pytest.raises(ContractViolation, match="yields ContentBatch values"):
        testkit.run_sync(
            info, "content", settings={"api_token": {"env": "T"}}, scope={"titles": ["x"]}
        )


class WrongKindHolder:
    Connector: type = Connector


def test_test_kit_refuses_a_batch_that_gives_a_field_twice() -> None:
    class Repeated(sample_provider.SampleConnector):
        def content(self, cursor):
            for batch in super().content(cursor):
                rows = batch.changes
                rows = rows.append_column(rows.schema.field("root_id"), rows.column("root_id"))
                yield replace(batch, changes=rows)

    WrongKindHolder.Connector = Repeated
    info = dict(sample_provider.info(), connector="test_provider_runtime:WrongKindHolder.Connector")
    with pytest.raises(AssertionError, match="field root_id appears twice"):
        testkit.run_sync(
            info, "content", settings={"api_token": {"env": "T"}}, scope={"titles": ["x"]}
        )


class Failing(Connector):
    def content(self, cursor):
        raise ValueError(f"document text {SENTINEL}")


class SelfViolating(Connector):
    def content(self, cursor):
        raise ContractViolation(f"my own message {SENTINEL}")


def _run(connector: type[Connector]) -> list:
    info = provider_info(name="x", connector=connector, min_sdk_version="0.1.0")
    source = {
        "source_id": "s",
        "provider": "x",
        "permissions": "sync",
        "settings": {},
        "scope": {},
        "limits": LIMITS,
    }
    original = runtime.provider_entry_point

    class Entry:
        def load(self):
            return lambda: info

    runtime.provider_entry_point = lambda name: Entry()
    try:
        return list(runtime.run(json.dumps(source), "content", None))
    finally:
        runtime.provider_entry_point = original


def test_runtime_reports_provider_failures_without_messages() -> None:
    with pytest.raises(runtime.ProviderFailure) as caught:
        _run(Failing)
    described = json.loads(caught.value.args[0])
    assert described["type"] == "builtins.ValueError"
    assert any("in content" in frame for frame in described["frames"])
    assert "message" not in described
    assert SENTINEL not in caught.value.args[0]
    with pytest.raises(runtime.ProviderFailure) as caught:
        _run(SelfViolating)
    assert SENTINEL not in caught.value.args[0], "a provider-raised violation keeps no message"


def test_runtime_keeps_sdk_violation_messages() -> None:
    try:
        document_changes([object()])
    except ContractViolation as error:
        described = runtime.describe(error)
    assert described["message"] == "document_changes takes Upsert and Delete values"


def test_testkit_bounds_full_arrow_buffers_before_materializing() -> None:
    import pyarrow as pa

    from fyrr_connectors.connector import Limits

    class Extension(Connector):
        def content(self, cursor):
            rows = document_changes([])
            rows = rows.append_column(
                pa.field("extension", pa.binary()), pa.array([], type=pa.binary())
            )
            # A zero-row slice still retains its large backing buffer.
            storage = pa.array([b"x" * (4 << 20)], type=pa.binary()).slice(0, 0)
            rows = rows.set_column(rows.num_columns - 1, rows.schema.field("extension"), storage)
            yield ContentBatch(changes=rows, cursor="done")

    WrongKindHolder.Connector = Extension
    info = provider_info(name="extension", connector=Extension, min_sdk_version="0.1.0")
    info["connector"] = "test_provider_runtime:WrongKindHolder.Connector"
    with pytest.raises(AssertionError, match="exceeds max_bytes"):
        testkit.run_sync(
            info,
            "content",
            limits=Limits(max_rows=10, max_bytes=2 << 20, document_max_bytes=1 << 20),
        )


def test_testkit_document_limit_matches_rust_default() -> None:
    assert testkit.DEFAULT_LIMITS.document_max_bytes == 8 << 20


def test_bundled_metadata_does_not_import_connector_dependencies():
    import subprocess
    import sys

    probe = subprocess.run(
        [
            sys.executable,
            "-c",
            """
import json, sys
from fyrr_connectors import runtime
result = json.loads(runtime.discover())
assert all('info' in provider for provider in result['providers'])
assert not any(name.endswith('.connector') and name.startswith('fyrr_connectors.')
               for name in sys.modules if name != 'fyrr_connectors.connector')
assert not any(name in sys.modules for name in ['requests', 'jwt', 'google.auth', 'openpyxl'])
""",
        ],
        capture_output=True,
        text=True,
    )
    assert probe.returncode == 0, probe.stderr


@pytest.mark.parametrize(
    "provider", json.loads(runtime.discover())["providers"], ids=lambda entry: entry["entry_point"]
)
def test_bundled_lazy_metadata_matches_the_real_connector_contract(provider):
    from importlib import import_module

    from fyrr_connectors.runtime import connector_class

    info = provider["info"]
    connector = connector_class(info)
    package = import_module(connector.__module__.removesuffix(".connector"))
    # Preserve the SDK's package imports independently of entry point discovery.
    factory_only = {"discourse-api", "granola", "mattermost", "paperless-ngx", "shortcut"}
    if info["name"] in factory_only | {"forgejo", "gitea"}:
        assert package.provider_info() == info
    if info["name"] not in factory_only | {"mediawiki-bot"}:
        assert getattr(package, connector.__name__) is connector
    real = provider_info(
        name=info["name"],
        connector=connector,
        min_sdk_version=info["min_sdk_version"],
        connection_types=info["connection_types"],
        description=info["description"],
        revision_orders=info["revision_orders"],
    )
    assert info == real


def test_no_connector_sends_a_credential_to_another_machine_unencrypted() -> None:
    jira = {
        "site_url": "https://example.atlassian.net",
        "cloud_id": "11111111-2222-4333-8444-555555555555",
        "api_token": {"env": "FYRR_TEST_JIRA"},
    }
    without = []
    for name in BUNDLED:
        settings = runtime.connector_class(testkit.check_provider(name)).Settings
        field = settings.json_schema()["properties"].get("api_endpoint")
        if field is None:
            without.append(name)
            continue
        for origin, allowed in (
            ("https://example.org", True),
            ("http://127.0.0.1:8080", True),
            ("http://example.org", False),
            ("http://127.0.0.1.example.org", False),
            ("http://127.0.0.1:80@example.org", False),
            ("http://10.0.0.1:8080", False),
        ):
            if name == "jira":  # Checks its origins itself: they may end with a slash.
                try:
                    settings.parse({**jira, "api_endpoint": origin})
                    accepted = True
                except ConfigError:
                    accepted = False
            else:
                accepted = re.search(field["pattern"], origin) is not None
            assert accepted is allowed, (name, origin)
    assert without == ["imap", "jsonl", "local-files", "postgresql", "smb"]
    with pytest.raises(ValueError, match="invalid_api_endpoint"), client("http://example.org", {}):
        pass
    with client("http://LOCALHOST:8080", {}):  # A host name has no case.
        pass


def test_local_files_grants_every_configured_reader(tmp_path) -> None:
    (tmp_path / "notes.md").write_text("shared notes")
    readers = ("grp:engineering", "usr:ada@example.com")
    result = testkit.run_sync(
        "local-files", "content", scope={"paths": [str(tmp_path)]}, readers=readers
    )
    [change] = result.documents[0]["body"]["changes"]
    assert change["root_id"] == "notes.md"
    assert sorted(change["readers"]) == sorted(readers)
    # The revision covers the reader set: another set republishes the file.
    other = testkit.run_sync(
        "local-files", "content", scope={"paths": [str(tmp_path)]}, readers=readers[:1]
    )
    assert (
        other.documents[0]["body"]["changes"][0]["source_revision"] != (change["source_revision"])
    )


def test_local_files_batches_by_bytes(tmp_path) -> None:
    for n in range(256):
        (tmp_path / f"{n}.txt").write_text(str(n % 10) * 2048)
    limits = replace(testkit.DEFAULT_LIMITS, max_bytes=256 << 10, document_max_bytes=64 << 10)
    result = testkit.run_sync(
        "local-files", "content", scope={"paths": [str(tmp_path)]}, limits=limits
    )
    sizes = [batch.get_total_buffer_size() for batch in result.record_batches]
    assert sum(batch.num_rows for batch in result.record_batches) == 256
    assert all(size > 200 << 10 for size in sizes[:-1]), "full batches"


def test_local_files_normalizes_controls_without_changing_raw_revision_identity(tmp_path) -> None:
    import hashlib

    readers = ("grp:engineering",)
    raw = b"alpha\0beta\x01gamma\tline\nnext\rline\x1fend"
    path = tmp_path / "notes.txt"
    path.write_bytes(raw)
    result = testkit.run_sync(
        "local-files", "content", scope={"paths": [str(tmp_path)]}, readers=readers
    )
    [change] = result.documents[0]["body"]["changes"]
    assert change["sections"][0]["text"] == "alpha beta gamma\tline\nnext\rline end"
    fingerprint = hashlib.sha256()
    # The readers and the source URI, length-prefixed, then the raw bytes.
    for token in [*sorted(readers), path.absolute().as_uri()]:
        encoded = token.encode("utf-8")
        fingerprint.update(len(encoded).to_bytes(8, "big"))
        fingerprint.update(encoded)
    fingerprint.update(raw)
    assert change["source_revision"] == fingerprint.hexdigest()
    # The same extracted text from different source bytes remains a new revision.
    path.write_bytes(raw.replace(b"\0", b" "))
    other = testkit.run_sync(
        "local-files", "content", scope={"paths": [str(tmp_path)]}, readers=readers
    ).documents[0]["body"]["changes"][0]
    assert other["sections"] == change["sections"]
    assert other["source_revision"] != change["source_revision"]
    # Invalid input still takes the explicit quarantine path, never normalization.
    path.write_bytes(b"invalid\xff")
    invalid = testkit.run_sync(
        "local-files", "content", scope={"paths": [str(tmp_path)]}, readers=readers
    ).documents[0]["body"]["changes"][0]
    assert invalid["sections"][0]["text"] == "\0"


def _connector(max_rows: int, max_bytes: int = 1 << 20) -> Connector:
    return Connector(
        SimpleNamespace(
            source_id="testkit-source",
            limits=SimpleNamespace(max_rows=max_rows, max_bytes=max_bytes),
        )
    )


@pytest.mark.parametrize(
    ("count", "parts"), [(0, [0]), (1, [1]), (3, [3]), (4, [3, 1]), (6, [3, 3]), (7, [3, 3, 1])]
)
def test_listing_batches_cut_roots_into_parts_of_one_listing(count, parts) -> None:
    roots = [f"r{index}" for index in range(count)]
    batches = list(_connector(3).listing_batches(None, iter(roots), lambda: True))
    assert [len(batch.root_ids) for batch in batches] == parts
    assert [id for batch in batches for id in batch.root_ids] == roots
    assert [batch.part for batch in batches] == list(range(len(parts)))
    assert [batch.last for batch in batches] == [False] * (len(parts) - 1) + [True]
    # Only the final part attests a complete listing.
    assert [batch.complete for batch in batches] == [False] * (len(parts) - 1) + [True]
    assert len({batch.listing_id for batch in batches}) == 1
    assert [batch.cursor for batch in batches] == [
        f"{batches[0].listing_id}:{part}" for part in range(len(parts))
    ]


def _kit_listing(roots: list[str], limits: Limits, start: str | None = None):
    """A reconcile through the test kit; its listing ID and cursors are fixed-width."""

    class Listing(Connector):
        def listing(self, cursor):
            yield from self.listing_batches(cursor, iter(roots), lambda: True)

    WrongKindHolder.Connector = Listing
    info = provider_info(name="listing", connector=Listing, min_sdk_version="0.1.0")
    info["connector"] = "test_provider_runtime:WrongKindHolder.Connector"
    return testkit.run_sync(info, "reconcile", cursor=start, limits=limits)


# An ASCII ID, one JSON escapes to \\uXXXX (3 bytes in UTF-8, 6 in JSON), one of
# quotes (2 bytes each in JSON) and one outside the BMP (a surrogate pair, 12 bytes).
@pytest.mark.parametrize("root", ["r" * 400, "\u4e2d" * 169, '"' * 500, "\U0001f600" * 127])
@pytest.mark.parametrize("start", [None, "c" * 300])
def test_listing_splits_at_the_exact_header_bytes_the_writer_counts(root, start) -> None:
    roots = [f"{index:03}{root}" for index in range(256)]
    (whole,) = _connector(256).listing_batches(start, roots, lambda: True)
    size = runtime.header_bytes("testkit-source", SyncKind.RECONCILE, start, whole)
    for max_bytes, parts in [(size, 1), (size - 1, 2), (204_800, None)]:
        limits = replace(testkit.DEFAULT_LIMITS, max_bytes=max_bytes)
        result = _kit_listing(roots, limits, start)
        bodies = [document["body"] for document in result.documents]
        assert len(bodies) == (parts or -(-size // 204_800))
        assert [id for body in bodies for id in body["root_ids"]] == roots
        assert [body["part"] for body in bodies] == list(range(len(bodies)))
        assert [body["complete"] for body in bodies] == [False] * (len(bodies) - 1) + [True]
        assert max(len(json.dumps(doc).encode()) for doc in result.documents) <= max_bytes


def test_test_kit_refuses_json_batches_over_the_writer_bounds() -> None:
    class Members(Connector):
        def members(self, cursor):
            yield PrincipalBatch(
                snapshot_id="s",
                part=0,
                last=True,
                users=[SourceUser(id=f"u{index}", active=True) for index in range(256)],
                groups=[SourceGroup(id="g", members=["usr:u0"])],
                cursor="c",
            )

    WrongKindHolder.Connector = Members
    info = provider_info(name="members", connector=Members, min_sdk_version="0.1.0")
    info["connector"] = "test_provider_runtime:WrongKindHolder.Connector"
    with pytest.raises(AssertionError, match="batch 0 exceeds max_rows"):
        testkit.run_sync(info, "members")
    batch = next(Members(None).members(None))
    size = runtime.header_bytes("testkit-source", SyncKind.MEMBERS, None, batch)
    limits = replace(testkit.DEFAULT_LIMITS, max_rows=257, max_bytes=size)
    testkit.run_sync(info, "members", limits=limits)
    with pytest.raises(AssertionError, match="batch 0 header exceeds max_bytes"):
        testkit.run_sync(info, "members", limits=replace(limits, max_bytes=size - 1))


def test_a_final_part_is_measured_as_final() -> None:
    # The last root fits a part alone only as the final part: `"last": true`
    # (and `"complete": true`) encodes shorter than the `false` of an earlier part.
    roots = ["a" * 40, "b" * 300]
    for complete in (True, False):
        final = ListingBatch(
            listing_id="0" * 32,
            part=1,
            last=True,
            complete=complete,
            root_ids=roots[1:],
            cursor="0" * 32 + ":1",
        )
        exact = runtime.header_bytes("testkit-source", SyncKind.RECONCILE, "0" * 32 + ":0", final)
        parts = list(_connector(256, exact).listing_batches(None, roots, lambda c=complete: c))
        assert [part.root_ids for part in parts] == [roots[:1], roots[1:]]
        assert [(part.last, part.complete) for part in parts] == [(False, False), (True, complete)]
        with pytest.raises(ContractViolation, match="max_bytes"):
            list(_connector(256, exact - 1).listing_batches(None, roots, lambda c=complete: c))


def _parts(connector, entries, make, cursor=None):
    """`split_batches` of `entries`: the batches, or "refused"."""
    try:
        return list(connector.split_batches(SyncKind.RECONCILE, cursor, entries, make))
    except ContractViolation:
        return "refused"


def _greedy(entries, make, limit, width, cursor=None):
    """The reference: each part takes every entry that fits it, measured with
    `last` exactly when the candidate ends the entries."""

    def size(batch):
        return runtime.header_bytes("testkit-source", SyncKind.RECONCILE, cursor, batch)

    parts, start, part = [], 0, 0
    while True:
        end = start
        while end < len(entries) and end - start < width:
            if size(make(entries[start : end + 1], part, end + 1 == len(entries))) > limit:
                break
            end += 1
        if end == start and start < len(entries):
            # An entry too long for an earlier part: the rest as the final part.
            rest = entries[start:]
            if len(rest) <= width and size(make(rest, part, True)) <= limit:
                return [*parts, make(rest, part, True)]
            return "refused"
        batch = make(entries[start:end], part, end == len(entries))
        if size(batch) > limit:
            return "refused"
        parts.append(batch)
        if end == len(entries):
            return parts
        cursor, start, part = batch.cursor, end, part + 1


def _make(tail: int, complete: bool, listing_id: str = "L", earlier: int = 0):
    """Listing parts whose final cursor is `tail` bytes longer, and whose earlier
    parts' cursors are `earlier` bytes longer."""

    def make(ids, part, last):
        return ListingBatch(
            listing_id=listing_id,
            part=part,
            last=last,
            complete=last and complete,
            root_ids=list(ids),
            cursor=f"{listing_id}:{part}" + ("f" * tail if last else "e" * earlier),
        )

    return make


def test_a_longer_final_cursor_cuts_the_final_part() -> None:
    # Both roots fit one part with an intermediate cursor, not with the final one.
    roots, make = ["a" * 300, "b" * 300], _make(200, True)
    limit = runtime.header_bytes("testkit-source", SyncKind.RECONCILE, None, make(roots, 0, False))
    parts = _parts(_connector(256, limit), iter(roots), make)
    assert [part.root_ids for part in parts] == [roots[:1], roots[1:]]
    assert [part.last for part in parts] == [False, True]


def test_an_entry_too_long_for_an_earlier_part_goes_with_the_rest_as_the_final_part() -> None:
    # As a members snapshot resumed from a long start cursor: an earlier part
    # repeats that cursor, the final one carries a short one. The first root does
    # not fit an earlier part alone, both fit the final part together.
    roots, make = ["a" * 300, "b" * 300], _make(0, True, earlier=400)

    def size(batch):
        return runtime.header_bytes("testkit-source", SyncKind.RECONCILE, None, batch)

    limit = size(make(roots, 0, True))
    assert size(make(roots[:1], 0, False)) > limit
    parts = _parts(_connector(256, limit), iter(roots), make)
    assert [(part.root_ids, part.last) for part in parts] == [(roots, True)]
    assert _parts(_connector(256, limit - 1), iter(roots), make) == "refused"
    # More entries left than one part holds: refused, having read one part more.
    read = []

    def counted():
        for root in [*roots, "c" * 300, "d" * 300]:
            read.append(root)
            yield root

    assert _parts(_connector(2, limit), counted(), make) == "refused"
    assert len(read) == 3
    # After an earlier part too, as the reference cuts.
    roots = ["x", *roots]
    parts = _parts(_connector(256, limit), iter(roots), make)
    assert parts == _greedy(roots, make, limit, 256)


def test_a_full_part_is_yielded_before_the_next_entry_is_read() -> None:
    def roots():
        yield from (f"r{index}" for index in range(257))
        raise RuntimeError("the next page failed")

    yielded = []
    with pytest.raises(RuntimeError):
        for batch in _connector(256).listing_batches(None, roots(), lambda: True):
            yielded.append(batch)
    assert [len(batch.root_ids) for batch in yielded] == [256]
    assert not yielded[0].last and not yielded[0].complete


ALPHABET = ["a", "z", '"', "\\", "\u00e9", "\u4e2d", "\U0001f600"]


def check_greedy_reference(cases: int, seed: int = 598) -> None:
    """Random entries, widths, limits, final cursors and listing outcomes: the
    splitter cuts exactly as the greedy reference, and a listing calls
    `complete` once, after its roots end."""
    import random

    rng = random.Random(seed)
    for _ in range(cases):
        roots = [
            "".join(rng.choice(ALPHABET) for _ in range(rng.randint(1, 40)))
            for _ in range(rng.randint(0, 12))
        ]
        width, tail, complete = rng.randint(1, 5), rng.choice([0, 0, 3, 60]), rng.random() < 0.5
        make = _make(tail, complete, earlier=rng.choice([0, 0, 0, 60, 400]))
        base = runtime.header_bytes("testkit-source", SyncKind.RECONCILE, None, make([], 0, True))
        limit = base + rng.randint(0, 400)
        expected = _greedy(roots, make, limit, width)
        assert _parts(_connector(width, limit), iter(roots), make) == expected, (roots, limit)
        if tail:
            continue
        # `listing_batches` names its listing with 32 hex digits.
        expected = _greedy(roots, _make(0, complete, "0" * 32), limit, width)
        calls = []
        walked = iter(roots)

        def completed(walked=walked, calls=calls, complete=complete):
            assert next(walked, None) is None, "complete before the roots end"
            calls.append(True)
            return complete

        def counted(walked=walked):
            yield from walked

        try:
            parts = list(_connector(width, limit).listing_batches(None, counted(), completed))
        except ContractViolation:
            parts = "refused"
        if expected == "refused":
            assert parts == "refused"
            continue
        assert [part.root_ids for part in parts] == [part.root_ids for part in expected]
        assert [part.complete for part in parts] == [part.complete for part in expected]
        assert len(calls) == 1


def test_parts_are_the_greedy_reference() -> None:
    check_greedy_reference(3000)


def test_an_entry_too_large_alone_fails_the_listing_incomplete() -> None:
    roots = ["a", "b" * 300, "c"]
    yielded = []
    with pytest.raises(ContractViolation, match="max_bytes"):
        for batch in _connector(256, 400).listing_batches(None, iter(roots), lambda: True):
            yielded.append(batch)
    assert [batch.root_ids for batch in yielded] == [["a"]]
    assert not any(batch.complete or batch.last for batch in yielded)


def test_a_listing_longer_than_the_contract_allows_in_one_part_is_split(tmp_path) -> None:
    for index in range(MAX_READERS + 1):
        (tmp_path / f"f{index}.txt").write_text("x")
    # Rows alone would allow one part; the contract caps a part at MAX_READERS IDs.
    result = testkit.run_sync(
        "local-files",
        "reconcile",
        scope={"paths": [str(tmp_path)]},
        readers=("grp:a",),
        limits=replace(testkit.DEFAULT_LIMITS, max_rows=MAX_READERS + 1),
    )
    parts = [document["body"]["root_ids"] for document in result.documents]
    assert list(map(len, parts)) == [MAX_READERS, 1]


def test_batch_bytes_decides_as_encoding_every_candidate_would() -> None:
    import random

    from fyrr_connectors.arrow import (
        Delete,
        Location,
        Metadata,
        Section,
        Upsert,
        batch_bytes,
        batch_weight,
    )

    rng = random.Random(605)
    alphabet = ["a", "\u00e9", "\u4e2d", "\U0001f600", " "]
    meta = Metadata(source_uri="https://example.invalid/d", source_type="t")

    def section() -> Section:
        located = rng.random() < 0.5
        return Section(
            text="".join(rng.choice(alphabet) for _ in range(rng.randint(1, 120))),
            location=Location(
                kind="heading", label=rng.choice([None, "H"]), index=rng.choice([None, 3])
            )
            if located
            else None,
            readers=rng.choice([None, ("grp:a",), ("grp:a", "usr:b")]),
            vector=rng.choice([None, [0.5, 0.25, 1.0, 2.0]]),
        )

    def change(i: int):
        roll = rng.random()
        if roll < 0.15:
            return Delete(root_id=f"r{i}")
        if roll < 0.3:
            # A quarantine marker: one section, no location.
            return Upsert(
                root_id=f"r{i}", source_revision="v", metadata=meta, sections=[Section(text="\0")]
            )
        return Upsert(
            root_id=f"r{i}",
            source_revision="v1",
            metadata=meta,
            sections=[section() for _ in range(rng.randint(1, 6))],
            readers=tuple(f"grp:g{j}" for j in range(rng.randint(0, 3))),
            revision_order=rng.choice([None, 5]),
        )

    def batches(changes, limit):
        exact, bounded = [[]], [[]]
        bound = 0
        for item in changes:
            weight = batch_weight(document_changes([item]))
            fits = document_changes([*exact[-1], item]).get_total_buffer_size() <= limit
            if exact[-1] and not fits:
                exact.append([])
            exact[-1].append(item)
            if bounded[-1] and batch_bytes([*bounded[-1], item], bound + weight, limit) > limit:
                bounded.append([])
                bound = 0
            bounded[-1].append(item)
            bound += weight
        return bounded, exact

    for _ in range(300):
        changes = [change(i) for i in range(rng.randint(1, 25))]
        bounded, exact = batches(changes, rng.randint(800, 20_000))
        assert bounded == exact
    # Located sections beside a marker: alone neither holds a location bitmap,
    # together each location column does, so the batch outweighs its parts.
    for headings in (4_000, 8_192):
        located = Upsert(
            root_id="a",
            source_revision="v",
            metadata=meta,
            sections=[
                Section(text=f"h{n}", location=Location(kind="heading", label=f"H{n}", index=n))
                for n in range(headings)
            ],
        )
        marker = Upsert(
            root_id="b", source_revision="v", metadata=meta, sections=[Section(text="\0")]
        )
        parts = sum(document_changes([c]).get_total_buffer_size() for c in (located, marker))
        whole = document_changes([located, marker]).get_total_buffer_size()
        assert parts < whole
        for limit in (parts, whole - 1):
            bounded, exact = batches([located, marker], limit)
            assert bounded == exact == [[located], [marker]]


def test_an_entry_too_large_even_as_the_final_part_is_refused_before_more_are_read() -> None:
    # As a members snapshot's group of thousands of members (#399 N65): the group
    # does not fit even as the final part alone, so no entry after it is read.
    make = _make(0, True)
    limit = runtime.header_bytes("testkit-source", SyncKind.RECONCILE, None, make(["a"], 0, True))
    read = []

    def counted():
        for root in ["a", "b" * 300, *(f"c{n}" for n in range(1000))]:
            read.append(root)
            yield root

    assert _parts(_connector(256, limit + 2), counted(), make) == "refused"
    assert read == ["a", "b" * 300]


def test_entries_encode_as_their_dataclass_fields() -> None:
    import dataclasses

    from fyrr_connectors import ContainerGrant, DocumentPermission, EmailVerification

    def reference(value):
        plain = dataclasses.asdict(value)
        return {
            key: list(item) if isinstance(item, tuple) else item
            for key, item in plain.items()
            if not (key == "email" and item is None)
            and not (key == "email_verification" and item == "unverified")
        }

    entries = [
        SourceUser(id="u1", active=True),
        SourceUser(id="u2", active=False, email="a@example.com"),
        SourceUser(
            id="u3",
            active=True,
            email="b@example.com",
            email_verification=EmailVerification.VERIFIED_CORPORATE,
        ),
        SourceGroup(id="g1", members=("usr:a", "usr:b")),
        SourceGroup(id="g2", members=["usr:c"]),
        DocumentPermission(root_id="r", permission_revision="p", readers=("usr:a",)),
        DocumentPermission(
            root_id="r", permission_revision="p", readers=["usr:a"], containers=("c",)
        ),
        ContainerGrant(
            container_id="c", container_kind="k", permission_revision="p", readers=("grp:a",)
        ),
    ]
    for entry in entries:
        assert json.dumps(runtime._plain(entry)) == json.dumps(reference(entry)), entry
