"""File-controlled provider for separate-process, real-S3 incremental proofs."""

import json
import os
import time
from collections.abc import Iterator
from datetime import datetime
from pathlib import Path

from fyrr_connectors import (
    Connector,
    ContainerGrant,
    ContentBatch,
    Delete,
    DocumentPermission,
    ListingBatch,
    Location,
    Metadata,
    PermissionBatch,
    PrincipalBatch,
    Section,
    SourceGroup,
    SourceUser,
    Upsert,
    document_changes,
    provider_info,
    setting,
)
from fyrr_connectors.host import MAX_LOOKUP_ROOTS

from . import FixtureScope

# Each process that loads this provider, for tests that count Python starts.
if _imports := os.environ.get("FYRR_TEST_IMPORT_LOG"):
    with open(_imports, "a") as _log:
        _log.write(f"{os.getpid()}\n")


class Incremental(Connector):
    Scope = FixtureScope

    def data(self) -> dict:
        data = json.loads(Path(self.context.scope.fixture).read_text())
        if data.get("mode") == "crash":
            os._exit(23)
        if data.get("mode") == "hang":
            Path(self.context.scope.fixture).with_name("entered").write_text("hung")
            time.sleep(300)
        return data

    def content(self, cursor: str | None) -> Iterator[ContentBatch]:
        data = self.data()
        self.gate(data, "content")
        if "record_revisions" in data:
            self.record_revisions(data)
        if data.get("capture_cursors"):
            Path(self.context.scope.fixture).with_name("content-cursor.json").write_text(
                json.dumps(cursor)
            )
        start = 0
        if "content_log" in data:
            # A source that keeps the log of its changes, as `permission_log`.
            start = int(cursor or 0)
            data["content"] = data["content_log"][start:]
        for index, documents in enumerate(data.get("content", [])):
            if data.get("pause_content_at") == index:
                # The read waits here until the test removes the file.
                paused = Path(self.context.scope.fixture).with_name("paused")
                paused.write_text("paused")
                while paused.exists():
                    time.sleep(0.05)
            changes = []
            for doc in documents:
                common = {
                    key: doc[key]
                    for key in (
                        "revision_order",
                        "expected_prior_revision",
                        "permission_revision",
                        "containers",
                    )
                    if key in doc
                }
                if doc.get("delete"):
                    changes.append(
                        Delete(root_id=doc["id"], source_revision=doc.get("revision"), **common)
                    )
                else:
                    changes.append(
                        Upsert(
                            root_id=doc["id"],
                            source_revision=doc["revision"],
                            readers=doc.get("readers", ["grp:group"]),
                            metadata=Metadata(
                                source_uri="test://" + doc["id"],
                                source_type="test.doc",
                                author=doc.get("author"),
                                title=doc.get("title"),
                                team=doc.get("team"),
                                status=doc.get("status"),
                                labels=doc.get("labels", ()),
                                created_at=(
                                    datetime.fromisoformat(doc["created_at"])
                                    if "created_at" in doc
                                    else None
                                ),
                                **(
                                    {"updated_at": datetime.fromisoformat(doc["updated_at"])}
                                    if "updated_at" in doc
                                    else {}
                                ),
                            ),
                            sections=[
                                Section(
                                    text=text,
                                    location=(
                                        Location(kind="heading", label=f"section-{section}")
                                        if "section_readers" in doc
                                        else None
                                    ),
                                    readers=(
                                        doc["section_readers"][section]
                                        if "section_readers" in doc
                                        else None
                                    ),
                                    vector=doc["vectors"][section] if "vectors" in doc else None,
                                )
                                for section, text in enumerate(doc["texts"])
                            ],
                            **common,
                        )
                    )
            end = (
                f"{data['epoch']}-{index}" if "content_log" not in data else str(start + index + 1)
            )
            yield ContentBatch(changes=document_changes(changes), cursor=end)

    def gate(self, data: dict, kind: str) -> None:
        """When the test gates `kind`: the read waits for the test, then asks
        for the revisions."""
        root = Path(self.context.scope.fixture).parent
        if data.get("gate_between") == kind:
            # Revisions looked up, then the test, then the next ones.
            seen: dict = {"lookup": self.context.lookup_revisions(data["gate_revisions"])}
            (root / "gate-ready").touch()
            while not (root / "gate-go").exists():
                time.sleep(0.05)
            seen["next"] = []
            while page := self.context.next_revisions():
                seen["next"].extend(page)
            (root / "revisions-seen.json").write_text(json.dumps(seen))
            return
        if data.get("gate") != kind:
            return
        (root / "gate-ready").touch()
        while not (root / "gate-go").exists():
            time.sleep(0.05)
        self.record_revisions({"record_revisions": data["gate_revisions"]})

    def record_revisions(self, data: dict) -> None:
        """Asks the worker for the stored revisions, both ways a provider can,
        and records the answers beside the fixture for the test to read."""
        seen: dict = {"lookup": self.context.lookup_revisions(data["record_revisions"]), "next": []}
        while page := self.context.next_revisions():
            seen["next"].extend(page)
        Path(self.context.scope.fixture).with_name("revisions-seen.json").write_text(
            json.dumps(seen)
        )

    def catch_revision_failure(self, data: dict) -> None:
        callback = data.get("catch_revision_failure")
        if callback is None:
            return
        marker = Path(self.context.scope.fixture).with_name("revision-callback")
        marker.write_text("calling")
        try:
            if callback == "lookup":
                self.context.lookup_revisions(["a"])
            elif callback == "lookup_many":
                # One message over the worker's limit, which the SDK's
                # `lookup_revisions` never sends (it splits a long lookup): sent
                # through the callbacks' own channel, as a provider that bypasses
                # the SDK would.
                roots = [f"r{n}" for n in range(MAX_LOOKUP_ROOTS + 1)]
                callbacks = self.context.lookup_revisions.__self__
                callbacks._call({"t": "lookup_revisions", "roots": roots})
            else:
                while self.context.next_revisions():
                    pass
        except RuntimeError:
            marker.write_text("caught")

    def permissions(self, cursor: str | None) -> Iterator[PermissionBatch]:
        data = self.data()
        self.catch_revision_failure(data)
        if "permission_log" in data:
            # A source that keeps the log of its changes: a read yields what follows
            # the entry its cursor names, one batch for each.
            log = data["permission_log"]
            start = int(cursor or 0)
            for index in range(start, len(log)):
                if data.get("fail_permissions_at") == index - start:
                    raise RuntimeError("fixture permission read failure")
                entry = log[index]
                yield PermissionBatch(
                    documents=[
                        DocumentPermission(
                            root_id=entry["id"],
                            permission_revision=entry["revision"],
                            readers=entry["readers"],
                            containers=[],
                        )
                    ],
                    container_grants=[],
                    cursor=str(index + 1),
                )
            return
        for index, documents in enumerate(
            data.get("permissions", [[]] if data.get("container_grants") else [])
        ):
            if data.get("fail_permissions_at") == index:
                raise RuntimeError("fixture permission read failure")
            yield PermissionBatch(
                documents=[
                    DocumentPermission(
                        root_id=d["id"],
                        permission_revision=d["revision"],
                        readers=d["readers"],
                        containers=d.get("containers", []),
                    )
                    for d in documents
                ],
                container_grants=[
                    ContainerGrant(**g)
                    for g in (
                        data.get("container_grants", [])[index]
                        if index < len(data.get("container_grants", []))
                        else []
                    )
                ],
                cursor=f"{data['epoch']}-{index}",
            )

    def members(self, cursor: str | None) -> Iterator[PrincipalBatch]:
        data = self.data()
        self.gate(data, "members")
        self.catch_revision_failure(data)
        if data.get("contract_minor_ahead"):
            # A connector SDK of the next minor: its batches carry that version.
            from fyrr_connectors import runtime

            major, minor = runtime.CONNECTOR_CONTRACT_VERSION.split(".")
            runtime.CONNECTOR_CONTRACT_VERSION = f"{major}.{int(minor) + 1}"
        for index, part in enumerate(data.get("members", [])):
            yield PrincipalBatch(
                snapshot_id=str(data["epoch"]),
                part=index,
                last=part.get("last", True),
                users=[SourceUser(**u) for u in part.get("users", [])],
                groups=[SourceGroup(**g) for g in part.get("groups", [])],
                cursor=f"{data['epoch']}-{index}",
            )

    def listing(self, cursor: str | None) -> Iterator[ListingBatch]:
        data = self.data()
        if "record_revisions" in data:
            self.record_revisions(data)
        if "split_listing" in data:
            # The roots of one listing, cut into parts by the SDK.
            yield from self.listing_batches(cursor, data["split_listing"], lambda: True)
            return
        # A source that resumes from its cursor, the part it yielded last.
        resumed = data.get("resume") and (cursor or "").startswith(f"{data['epoch']}-")
        start = int(cursor.rsplit("-", 1)[1]) + 1 if resumed else 0
        for index, part in list(enumerate(data.get("listing", [])))[start:]:
            yield ListingBatch(
                listing_id=str(data["epoch"]),
                part=index,
                last=part["last"],
                complete=part["complete"],
                root_ids=part["roots"],
                cursor=f"{data['epoch']}-{index}",
            )


class ContentOnly(Connector):
    """`Incremental` without a permission stream: content alone states the readers."""

    Scope = FixtureScope
    data = Incremental.data
    gate = Incremental.gate
    content = Incremental.content


class DriftedScope(FixtureScope):
    """A scope the configured source does not match."""

    drifted: str = setting(description="A field the source does not set.")


class Drifted(Incremental):
    Scope = DriftedScope


def info() -> dict:
    # A provider that changes after its first discovery, when the test names a
    # file: the first discovery creates it, every later one sees another scope.
    if drift := os.environ.get("FYRR_TEST_DRIFT_FILE"):
        if Path(drift).exists():
            return provider_info(
                name="incremental-test", connector=Drifted, min_sdk_version="0.1.0"
            )
        Path(drift).touch()
    return provider_info(name="incremental-test", connector=Incremental, min_sdk_version="0.1.0")


def content_only_info() -> dict:
    return provider_info(
        name="incremental-content-only", connector=ContentOnly, min_sdk_version="0.1.0"
    )
