"""The provider boundary: discovery, configuration and batch encoding.

`fyrr_connectors.host` serves these functions to fyrr's worker over a socket.
Content rows leave as Arrow record batches (the host sends them as Arrow IPC
streams); other batches use JSON. Provider failures use closed diagnostics,
without exception text or values: of an error's text only a code of
`failure_codes.txt` leaves, which the bundled connectors raise.
"""

from __future__ import annotations

import dataclasses
import json
import os
import traceback
from collections.abc import Generator, Mapping
from importlib import import_module, metadata
from importlib.resources import files
from typing import TYPE_CHECKING, Any

from .arrow import rows_to_json
from .config import ConfigError
from .connector import (
    Batch,
    Connector,
    ContentBatch,
    Limits,
    ListingBatch,
    PermissionBatch,
    PrincipalBatch,
    SourceContext,
    SyncKind,
)
from .validate import ContractViolation
from .versions import CONNECTOR_CONTRACT_VERSION, ENTRY_POINT_GROUP, SDK_VERSION

if TYPE_CHECKING:
    import pyarrow as pa

_SDK_DIR = os.path.dirname(os.path.abspath(__file__))
#: fyrr is built with the same list and drops any other code.
FAILURE_CODES = frozenset(files(__package__).joinpath("failure_codes.txt").read_text().split())
_BATCH_TYPES: dict[SyncKind, type] = {
    SyncKind.CONTENT: ContentBatch,
    SyncKind.PERMISSIONS: PermissionBatch,
    SyncKind.MEMBERS: PrincipalBatch,
    SyncKind.RECONCILE: ListingBatch,
}


class ProviderFailure(Exception):
    """A provider failed; `args[0]` is a value-free JSON description."""


def failure_code(error: BaseException) -> str | None:
    args = error.args
    code = args[0] if len(args) == 1 else None
    return code if type(code) is str and code in FAILURE_CODES else None


def describe(error: BaseException) -> dict[str, Any]:
    """Exception type and the last code locations, without the message (or,
    for the SDK's own violations, with its value-free message). An error whose
    whole message is one of `FAILURE_CODES` is described by that code too."""
    frames = traceback.extract_tb(error.__traceback__)
    kind = type(error)
    described: dict[str, Any] = {
        "type": f"{kind.__module__}.{kind.__qualname__}",
        "frames": [
            f"{os.path.basename(frame.filename)}:{frame.lineno} in {frame.name}"
            for frame in frames[-8:]
        ],
    }
    raised_by_sdk = bool(frames) and os.path.dirname(os.path.abspath(frames[-1].filename)) == (
        _SDK_DIR
    )
    if isinstance(error, ContractViolation | ConfigError) and raised_by_sdk:
        described["message"] = str(error)
    if code := failure_code(error):
        described["code"] = code
    return described


def sdk_version() -> str:
    """The installed SDK distribution's version."""
    try:
        return metadata.version("fyrr-connectors")
    except metadata.PackageNotFoundError:
        return SDK_VERSION


def _installed_providers():
    for entry in sorted(
        metadata.entry_points(group=ENTRY_POINT_GROUP), key=lambda e: (e.name, e.value)
    ):
        yield (
            entry,
            {
                "entry_point": entry.name,
                "distribution": entry.dist.name if entry.dist else None,
                "version": entry.dist.version if entry.dist else None,
            },
        )


def inventory() -> str:
    """Entry-point identities only; never invoke provider code."""
    return json.dumps(
        {
            "sdk_version": sdk_version(),
            "providers": [record for _, record in _installed_providers()],
        }
    )


def discover(name: str | None = None) -> str:
    """Installed provider metadata, or a value-free failure, as JSON."""
    providers = []
    for entry, record in _installed_providers():
        if name is not None and entry.name != name:
            continue
        try:
            record["info"] = json.loads(json.dumps(entry.load()()))
        except Exception as error:
            if name is not None:
                # As in run(), the host reports a single provider's failure separately.
                raise ProviderFailure(json.dumps(describe(error))) from None
            record["error"] = {"type": "provider_failure"}
        providers.append(record)
    return json.dumps({"sdk_version": sdk_version(), "providers": providers})


def provider_entry_point(name: str) -> metadata.EntryPoint:
    found = [
        entry for entry in metadata.entry_points(group=ENTRY_POINT_GROUP) if entry.name == name
    ]
    if len(found) != 1:
        raise LookupError("expected exactly one provider with this name")
    return found[0]


def connector_class(info: Mapping[str, Any]) -> type[Connector]:
    """Import the connector class named by provider metadata."""
    module_name, _, attribute = str(info["connector"]).partition(":")
    target: Any = import_module(module_name)
    for part in attribute.split("."):
        target = getattr(target, part)
    if not (isinstance(target, type) and issubclass(target, Connector)):
        raise TypeError("the provider's connector is not a Connector subclass")
    return target


def open_connector(
    source: Mapping[str, Any],
    info: Mapping[str, Any] | None = None,
    revision_view: tuple[Any, Any] | None = None,
) -> Connector:
    """Instantiate the connector of one configured source (fyrr's JSON form:
    source_id, provider, permissions, readers, settings, scope, limits, optional
    preparation, full, related_cursors). Metadata defaults to the provider entry point."""
    if info is None:
        info = provider_entry_point(source["provider"]).load()()
    cls = connector_class(info)
    context = SourceContext(
        source_id=source["source_id"],
        permissions=source["permissions"],
        readers=tuple(source.get("readers", ())),
        settings=cls.Settings.parse(source.get("settings"), "settings"),
        scope=cls.Scope.parse(source.get("scope"), "scope"),
        limits=Limits(**source["limits"], **source.get("preparation", {})),
        full=source.get("full") is True,
        related_cursors=tuple(source.get("related_cursors", ())),
        lookup_revisions=revision_view[0] if revision_view else None,
        next_revisions=revision_view[1] if revision_view else None,
    )
    return cls(context)


def encode(
    source_id: str, kind: SyncKind, start: str | None, batch: Batch
) -> tuple[dict[str, Any], pa.RecordBatch | None]:
    """The contract header of one batch and, for content, its Arrow rows. The
    header's body holds everything except content rows."""
    expected = _BATCH_TYPES[kind]
    if not isinstance(batch, expected):
        raise ContractViolation(f"a {kind} sync yields {expected.__name__} values")
    header: dict[str, Any] = {
        "schema_version": CONNECTOR_CONTRACT_VERSION,
        "source_id": source_id,
        "kind": str(kind),
        "cursor": {"start": start, "end": batch.cursor},
    }
    rows = None
    if isinstance(batch, ContentBatch):
        # Only content needs pyarrow: other kinds and discovery never import it.
        import pyarrow as pa

        if not isinstance(batch.changes, pa.RecordBatch):
            raise ContractViolation("ContentBatch.changes must be a pyarrow.RecordBatch")
        header["body"] = {"type": "document_changes", "changes": []}
        rows = batch.changes
    else:
        tag = {
            SyncKind.PERMISSIONS: "permission_changes",
            SyncKind.MEMBERS: "principal_snapshot",
            SyncKind.RECONCILE: "listing",
        }[kind]
        body = {"type": tag}
        for name in _names(expected):
            if name == "cursor":
                continue
            value = getattr(batch, name)
            if name in ("documents", "container_grants", "users", "groups"):
                value = [_plain(item) for item in value]
            elif name == "root_ids":
                value = list(value)
            body[name] = value
        header["body"] = body
    return header, rows


def header_bytes(source_id: str, kind: SyncKind, start: str | None, batch: Batch) -> int:
    """The exact size of the header that `run` sends for this batch, in bytes: what a
    provider checks against `limits.max_bytes` before it yields the batch."""
    header, _ = encode(source_id, kind, start, batch)
    return len(json.dumps(header).encode())


def contract_document(header: dict[str, Any], rows: pa.RecordBatch | None) -> dict[str, Any]:
    """The full contract (JSON) form of a batch, as in the golden fixtures."""
    if rows is None:
        return header
    document = dict(header)
    document["body"] = {"type": "document_changes", "changes": rows_to_json(rows)}
    return document


#: The field names of each batch and entry type, in declaration order.
_FIELDS: dict[type, tuple[str, ...]] = {}


def _names(kind: type) -> tuple[str, ...]:
    names = _FIELDS.get(kind)
    if names is None:
        names = _FIELDS[kind] = tuple(field.name for field in dataclasses.fields(kind))
    return names


def _plain(value: Any) -> dict[str, Any]:
    """An entry's fields as its JSON holds them. Its fields are strings,
    booleans and sequences of strings, so a shallow copy encodes as
    `dataclasses.asdict` does, without copying each value."""
    plain = {}
    for key in _names(type(value)):
        item = getattr(value, key)
        if (key == "email" and item is None) or (
            key == "email_verification" and item == "unverified"
        ):
            continue
        plain[key] = list(item) if isinstance(item, tuple) else item
    return plain


def run(
    source: str | Mapping[str, Any],
    kind: str,
    cursor: str | None,
    revision_view: tuple[Any, Any] | None = None,
    *,
    revision_proofs: bool = False,
    skipped: dict[str, int | dict[str, int]] | None = None,
) -> Generator[tuple[str, Any], None, int]:
    """Run one sync kind of one source (its JSON, or the JSON the host has parsed
    already); yields (header JSON, rows or None). Any provider failure becomes a
    value-free `ProviderFailure`."""
    parsed: Mapping[str, Any] = json.loads(source) if isinstance(source, str) else source
    try:
        sync_kind = SyncKind(kind)
        connector = open_connector(parsed, revision_view=revision_view)
        if sync_kind == SyncKind.PERMISSIONS and parsed["permissions"] == "sync":
            from ._snapshot import SyncedSnapshot

            # An older writer would apply the new grant to the previous text.
            if isinstance(connector, SyncedSnapshot) and (
                not revision_proofs or revision_view is None
            ):
                raise ValueError("revision_proofs_required")
        start = cursor
        for batch in connector.run(sync_kind, cursor):
            header, rows = encode(parsed["source_id"], sync_kind, start, batch)
            yield json.dumps(header), rows
            start = batch.cursor
        if skipped is not None and connector._unread_parts:
            skipped["unread_parts"] = connector._unread_counts()
        if sync_kind == SyncKind.CONTENT and skipped is not None:
            if connector._too_large:
                skipped["too_large"] = connector._too_large
            if connector._unsupported_type:
                skipped["unsupported_type"] = connector._unsupported_type
        return (
            connector._without_text() if sync_kind in (SyncKind.CONTENT, SyncKind.RECONCILE) else 0
        )
    except Exception as error:
        raise ProviderFailure(json.dumps(describe(error))) from None
