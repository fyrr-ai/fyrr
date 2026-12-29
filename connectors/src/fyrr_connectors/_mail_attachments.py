"""Read attachment text and prove access under the parent message's revision."""

import codecs
import re
from collections.abc import Callable, Iterator
from dataclasses import dataclass, replace
from typing import Self

from ._delegated import DelegatedSnapshot
from ._files import FORMATS, file_text
from ._item_scan import ItemError
from ._profiles import Principal
from ._snapshot import Document, Grant
from .arrow import Location, Section, Upsert
from .connector import ContentBatcher, ScopeT, SettingsT
from .local_files import _fit


def _sections(identity: str, name: str, text: str) -> Iterator[Section]:
    # The reader returns record text. Repeat the location across 16 KiB records.
    header = f"Attachment {identity} · {_fit(name)}\n"
    room = 16_384 - len(header.encode())
    remaining = memoryview(text.encode())
    index = 0
    while remaining:
        body, used = codecs.utf_8_decode(remaining[:room])
        if used < len(remaining) and (word := re.search(r"\s(\S+)\Z", body)):
            used -= len(word[1].encode())
            body = body[: word.start(1)]
        location = Location(kind="attachment", label=identity, index=index)
        yield Section(text=header + body, location=location)
        remaining = remaining[used:]
        index += 1


def extract(path: str, name: str, data: bytes, remaining: int) -> list[Section]:
    if name.lower().endswith(FORMATS):
        try:
            text = file_text(name, data, remaining)
        except (ValueError, OSError) as error:
            raise RuntimeError("document_worker_failed") from error
    else:
        try:
            text = data.decode("utf-8-sig")
        except UnicodeDecodeError:
            return []
    if not text.strip() or "\0" in text or len(text.encode()) > remaining:
        return []
    parts = list(_sections(path, name, text))
    return parts if sum(len(p.text.encode()) for p in parts) <= remaining else []


@dataclass(frozen=True, kw_only=True)
class MailDocument(Document):
    attach: Callable[[Upsert, int], Upsert] | None = None


class AttachmentSnapshot(DelegatedSnapshot[SettingsT, ScopeT]):
    _as_reader: str | None = None
    _misses: dict[str, set[str | None]] | None = None
    _first_grants: dict[str, Grant] | None = None

    def _unread_mailbox(self, uid: str, error: Exception) -> None:
        if str(error) == "document_limit":
            self._unread_parts[uid] = "document_limit"
        else:
            self._unread_parts.setdefault(uid, "unreadable")

    def _delegate(self, profile: Principal) -> Self:
        delegate = super()._delegate(profile)
        delegate._as_reader = self._reader(profile)
        delegate._misses = self._misses
        return delegate

    def _confirmed_access(self) -> tuple[set[str], dict[str, Grant]]:
        if vars(self.context.scope)["include_attachments"]:
            self._misses = {}
        try:
            return super()._confirmed_access()
        finally:
            self._misses = self._first_grants = None

    def _checked_access(self) -> dict[str, Grant]:
        current = super()._checked_access()
        if self._misses is None:
            return current
        if self._first_grants is None:
            self._first_grants = current
            return current
        # A failed attachment may be a reader's only message. Exclude that proof
        # from both passes before comparing readers, leaving listing failures alone.
        for root, missed in self._misses.items():
            for grants in (self._first_grants, current):
                if None in missed:  # The primary could not prove the message.
                    grants.pop(root, None)
                elif grant := grants.get(root):
                    readers = tuple(r for r in grant.readers if r not in missed)
                    grants[root] = replace(grant, readers=readers)
        return current

    def _document_change(self, doc, **kwargs):
        row = super()._document_change(doc, **kwargs)
        if not isinstance(doc, MailDocument) or not doc.attach or row.sections[0].text == "\0":
            return row
        limits = self.context.limits
        try:
            candidate = doc.attach(row, limits.document_max_bytes)
        except ValueError as error:
            if not isinstance(error, ItemError) and (
                getattr(error, "status", None) not in (403, 404)
                or getattr(error, "transient", False)
            ):
                raise
            # Keep the listed root, but never prove access with an incomplete read.
            if self._misses is not None:
                self._misses.setdefault(row.root_id, set()).add(self._as_reader)
            return replace(
                row, sections=[Section(text="\0")], source_revision="invalid:" + row.source_revision
            )
        if candidate is not row:
            # Even text that fits can push the whole message over the commit budget.
            batcher = ContentBatcher(limits)
            encoded = batcher.encode(candidate)
            if batcher.oversized(encoded) or not self._fits_preparation(encoded):
                return row
        return candidate
