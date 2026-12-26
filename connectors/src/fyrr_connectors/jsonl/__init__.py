"""One complete JSON Lines export for a fixed audience."""

import json
import re
from collections.abc import Iterator
from datetime import datetime
from ipaddress import IPv4Address, IPv6Address
from tempfile import TemporaryFile
from typing import BinaryIO
from urllib.parse import quote, unquote, urlsplit

from .._snapshot import MAX_ENTRIES, Document, Snapshot
from ..arrow import _instant
from ..config import ConfigModel, NoConfig, setting
from ..connector import ContentBatch, ListingBatch
from ..validate import MAX_ID_BYTES, MAX_URI_BYTES, check_text

MAX_FILE = 1 << 30
MAX_LINE = 16 << 20
_FIELDS = {"id", "text", "title", "url", "updated_at", "project", "status"}


class Scope(ConfigModel):
    path: str = setting(description="Path to one UTF-8 JSON Lines export")


class InvalidLine(ValueError):
    def __init__(self, number: int):
        super().__init__("jsonl_invalid_line")
        self.number = number

    def __str__(self) -> str:
        return f"jsonl_invalid_line_{self.number}"


def _object(pairs: list[tuple[str, object]]) -> dict[str, str]:
    row: dict[str, str] = {}
    for key, value in pairs:
        if key in row or key not in _FIELDS or not isinstance(value, str):
            raise ValueError
        value.encode()  # Reject unpaired surrogates, including escaped ones.
        row[key] = value
    return row


class Jsonl(Snapshot[NoConfig, Scope]):
    Scope = Scope
    _export: BinaryIO

    def _document(self, line: bytes) -> Document:
        row = json.loads(line.decode(), object_pairs_hook=_object)
        if not isinstance(row, dict) or not {"id", "text"} <= row.keys():
            raise ValueError
        root = row["id"]
        check_text("id", root, MAX_ID_BYTES)
        if "url" in row:
            uri = row["url"]
            check_text("url", uri, MAX_URI_BYTES)
            url = urlsplit(uri)
            if (
                url.scheme not in ("http", "https")
                or not url.hostname
                or url.username is not None
                or any(c.isspace() for c in uri)
                or "\\" in uri
                or re.search(r"%(?![0-9a-fA-F]{2})", uri)
            ):
                raise ValueError
            _ = url.port  # Also reject an invalid or out-of-range port.
            if url.netloc.startswith("["):
                if IPv6Address(url.hostname).scope_id is not None:
                    raise ValueError
            else:
                # Check the decoded host while keeping the original link for hits.
                host = unquote(url.hostname, errors="strict").encode("idna").removesuffix(b".")
                if len(host) > 253 or not all(
                    re.fullmatch(rb"[a-zA-Z0-9](?:[a-zA-Z0-9-]*[a-zA-Z0-9])?", label)
                    for label in host.split(b".")
                ):
                    raise ValueError
                if host.rsplit(b".", 1)[-1].isdigit():
                    IPv4Address(host.decode())
        else:
            uri = f"urn:fyrr:{self.context.source_id}:{quote(root, safe='')}"
        updated = datetime.fromisoformat(row["updated_at"]) if "updated_at" in row else None
        return Document(
            root,
            "jsonl",
            uri,
            row.get("title") or root,
            row["text"],
            updated_at=_instant("updated_at", updated),
            project=row.get("project"),
            status=row.get("status"),
        )

    def _validate(self, export: BinaryIO | None = None) -> set[str]:
        if self.context.permissions != "fixed":
            raise ValueError("fixed_readers_required")
        seen: set[str] = set()
        size = 0
        try:
            with open(self.context.scope.path, "rb") as source:
                while line := source.readline(MAX_LINE + 1):
                    size += len(line)
                    try:
                        if size > MAX_FILE or len(line) > MAX_LINE or not line.endswith(b"\n"):
                            raise ValueError
                        root = self._document(line).root_id
                        if root in seen or len(seen) >= MAX_ENTRIES:
                            raise ValueError
                    except (ValueError, RecursionError):
                        raise InvalidLine(len(seen) + 1) from None
                    seen.add(root)
                    if export is not None:
                        export.write(line)
        except FileNotFoundError:
            raise ValueError("file_source_empty") from None
        if not seen:
            raise ValueError("file_source_empty")
        return seen

    def content(self, cursor: str | None) -> Iterator[ContentBatch]:
        # Snapshot can publish a batch before the scan ends. Replay only the
        # validated bytes, even if the producer replaces the file during sync.
        with TemporaryFile() as export:
            self._validate(export)
            self._export = export
            yield from super().content(cursor)

    def documents(self) -> Iterator[Document]:
        self._export.seek(0)
        for line in self._export:
            yield self._document(line)

    def listing(self, cursor: str | None) -> Iterator[ListingBatch]:
        yield from self.listing_batches(cursor, sorted(self._validate()), lambda: True)
