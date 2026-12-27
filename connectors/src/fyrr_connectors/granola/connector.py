"""Granola lists by creation time, even when filtering by update time."""

import hashlib
import json
import re
from collections.abc import Iterator
from datetime import UTC, datetime, timedelta

from .. import _http
from .._snapshot import MAX_KNOWN, Snapshot
from .._snapshot_http import client
from ..arrow import Delete, Metadata, Section, Upsert
from ..connector import ContentBatch, ContentBatcher, ListingBatch, plain_address
from ..discord.connector import _reject_constant, _unique_keys
from ..local_files import _fit
from .config import Scope, Settings

_NOTES = "/v1/notes"


@_http.retry(_http.RetryPolicy(), lambda: ValueError("transport_failure"))
def _get(api, path, *, _retry, **params):
    with api.response("GET", path, _retry, params=params) as response:
        if response.status_code != 200:
            return _http.json_response(response, _retry, ValueError, _http.MAX_RESPONSE, quota=True)
        raw = _http.read_body(response, _http.MAX_RESPONSE, ValueError("response_limit"))
        try:
            data = json.loads(
                raw.decode(), object_pairs_hook=_unique_keys, parse_constant=_reject_constant
            )
        except (ValueError, RecursionError):
            raise ValueError("response_invalid") from None
        if not isinstance(data, dict) or data.keys() & {"error", "errors", "partial", "truncated"}:
            raise ValueError("response_invalid")
        return data


def _pages(api, path, key, size, **params):
    seen: set[str] = set()
    invalid = ValueError("invalid_page")
    for _ in range(_http.MAX_PAGES if key == "notes" else 1000):
        page = _get(api, path, page_size=size, **params)
        rows = _http.entries(page.get(key), invalid)
        cursor = page.get("cursor", False)
        if (
            (seen and not rows)
            or len(rows) > size
            or not isinstance(cursor, str | None)
            or type(page.get("hasMore")) is not bool
        ):
            raise invalid
        if not page["hasMore"]:
            # Only the transcript endpoint promises a null final cursor.
            if key == "transcript" and cursor is not None:
                raise invalid
            yield from rows
            return
        if not rows or cursor is None or not cursor.strip() or len(cursor) > 4096 or cursor in seen:
            raise invalid
        seen.add(cursor)
        params["cursor"] = cursor
        yield from rows
    raise invalid


def _time(value):
    if not isinstance(value, str) or not re.fullmatch(
        r"[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}(?:\.[0-9]+)?"
        r"(?:Z|[+-](?:[01][0-9]|2[0-3]):[0-5][0-9])",
        value,
    ):
        raise ValueError("invalid_page")
    try:
        stamp = datetime.fromisoformat(value)
        if stamp.year > 1:
            return stamp.astimezone(UTC)
    except (ValueError, OverflowError):
        pass
    raise ValueError("invalid_page")


def _notes(api, filters):
    notes: dict[str, tuple[datetime, bool, str]] = {}
    for item in _pages(api, _NOTES, "notes", 30, **filters):
        key = item.get("id")
        owner = item.get("owner")
        if (
            not isinstance(key, str)
            or not re.fullmatch("not_[a-zA-Z0-9]{14}", key)
            or key in notes
            or len(notes) >= _http.MAX_ENTRIES
            or item.get("object") != "note"
            or not isinstance(item.get("title", False), str | None)
            or not isinstance(owner, dict)
            or not isinstance(owner.get("name", False), str | None)
            or not plain_address(owner.get("email"))
            or item.keys() & {"error", "errors", "partial", "truncated"}
        ):
            raise ValueError("invalid_page")
        _time(item.get("created_at"))
        updated = _time(item.get("updated_at"))
        deleted = item.get("deleted_at", False)
        if deleted is not None:
            _time(deleted)
        # Keep the original timestamp precision and detect edits to a title at the boundary.
        version = json.dumps([item["updated_at"], item["title"]]).encode()
        notes[key] = (updated, deleted is not None, hashlib.sha256(version).hexdigest())
    return notes


def _text(value):
    if not isinstance(value, str) or "\0" in value:
        raise ValueError("response_invalid")
    return value.strip()


def _read(api, key, updated, limit):
    path = f"{_NOTES}/{key}"
    try:
        note = _get(api, path, include="transcript")
    except ValueError as exc:
        if getattr(exc, "status", None) != 413:
            raise
        note = _get(api, path)
        lines = _pages(api, path + "/transcript", "transcript", 100)
    else:
        transcript = note["transcript"]
        lines = (
            [] if transcript is None else _http.entries(transcript, ValueError("response_invalid"))
        )
    url = note["web_url"]
    if (
        note["id"] != key
        or note["deleted_at"] is not None
        or _time(note["updated_at"]) != updated
        or not re.fullmatch(r"https://notes\.granola\.ai/d/[a-zA-Z0-9_-]{1,128}", url)
    ):
        raise ValueError("response_invalid")
    title = "" if note["title"] is None else _text(note["title"])
    summary = _text(note["summary_text"])
    if not summary and note.get("summary_markdown") is not None:
        summary = _text(note["summary_markdown"])
    body = "\n\n".join(filter(None, (title, summary)))
    size = len(body.encode())
    parts = []
    try:
        for index, line in enumerate(lines):
            text = _text(line["text"])
            size += len(text.encode()) + 1
            if index >= _http.MAX_ENTRIES or size > limit:
                raise ValueError("response_limit")
            parts.append(text)
    except ValueError as exc:
        # The transcript endpoint returns 403 when an admin disables access.
        if getattr(exc, "status", None) != 403:
            raise
        parts.clear()
    body = "\n\n".join(filter(None, (body, "\n".join(parts).strip())))
    if not body or len(body.encode()) > limit:
        raise ValueError("response_limit")
    return Metadata(
        source_type="granola.note", source_uri=url, title=_fit(title), updated_at=updated
    ), body


class Granola(Snapshot[Settings, Scope]):
    Settings = Settings
    Scope = Scope

    def _client(self):
        if self.context.permissions != "fixed":
            raise ValueError("fixed_readers_required")
        settings = self.context.settings
        return client(
            settings.api_endpoint, {"Authorization": f"Bearer {settings.api_token.reveal()}"}
        )

    def _filters(self):
        scope = self.context.scope
        return dict(space_id=scope.space_id, folder_id=scope.folder_id)

    def _row(self, api, key, updated, stamp, batcher, known):
        limit = min(self.context.limits.document_max_bytes, _http.MAX_RESPONSE)
        metadata, text = _read(api, key, updated, limit)
        digest = hashlib.sha256((metadata.source_uri + "\0" + text).encode()).hexdigest()
        row = batcher.encode(
            Upsert(
                root_id=key,
                source_revision=stamp + digest,
                metadata=metadata,
                sections=[Section(text=text)],
                readers=self.context.readers,
            )
        )
        if batcher.oversized(row) or not self._fits_preparation(row, known):
            raise ValueError("response_limit")
        return row

    def content(self, cursor: str | None) -> Iterator[ContentBatch]:
        ctx = self.context
        filters = self._filters()
        scope = [ctx.settings.api_endpoint, filters, sorted(ctx.readers)]
        prefix = hashlib.sha256(json.dumps(scope).encode()).hexdigest() + ":"
        boundary = None
        if ctx.full or not cursor or not cursor.startswith(prefix):
            cursor = "start"
        else:
            boundary = _time(cursor[len(prefix) :])
            filters["updated_after"] = (boundary - timedelta(seconds=1)).strftime(
                "%Y-%m-%dT%H:%M:%SZ"
            )
        start = datetime.now(UTC)
        batcher = ContentBatcher(ctx.limits)
        retry = False
        with self._client() as api:
            notes = _notes(api, filters)
            lookup = ctx.lookup_revisions
            known = lookup(list(notes)) if lookup and notes else {}
            for key, (updated, deleted, version) in notes.items():
                if deleted:
                    continue
                stamp = prefix + version + ":"
                # The summary and transcript can change at the same listed timestamp.
                if (
                    boundary is not None
                    and updated < boundary
                    and known.get(key, "").startswith(stamp)
                ):
                    continue
                try:
                    row = self._row(api, key, updated, stamp, batcher, known)
                except (KeyError, TypeError, ValueError) as error:
                    if (
                        getattr(error, "status", 0) in (401, 429)
                        or api.pages > _http.MAX_PAGES
                        or error.args == ("transport_failure",)
                    ):
                        raise
                    retry = True
                    row = batcher.encode(
                        Upsert(
                            root_id=key,
                            source_revision="invalid:" + updated.isoformat(),
                            metadata=Metadata(
                                source_type="granola.note", source_uri=f"granola:{key}"
                            ),
                            sections=[Section(text="\0")],
                            readers=ctx.readers,
                        )
                    )
                if known.get(key) == row.change.source_revision:
                    continue
                if batcher.full or not batcher.fits(row):
                    yield ContentBatch(changes=batcher.take()[1], cursor=cursor)
                batcher.add(row)
        # Quarantine holds the cursor back, but the complete list still proves deletions.
        for key, (_, deleted, _) in notes.items():
            if deleted and (not lookup or key in known):
                row = batcher.encode(Delete(root_id=key))
                if batcher.full or not batcher.fits(row):
                    yield ContentBatch(changes=batcher.take()[1], cursor=cursor)
                batcher.add(row)
        # Revisit the boundary, including notes that arrived during pagination.
        end = cursor
        if notes and not retry:
            latest = max(updated for updated, _, _ in notes.values())
            end = prefix + min(latest, start).isoformat()
        if batcher or end != cursor:
            yield ContentBatch(changes=batcher.take()[1], cursor=end)

    def listing(self, cursor: str | None) -> Iterator[ListingBatch]:
        # Only a key with access to all workspace notes sees tombstones.
        with self._client() as api:

            def live():
                return {
                    k for k, (_, deleted, _) in _notes(api, self._filters()).items() if not deleted
                }

            roots = live()
            known = self.context.all_revisions(MAX_KNOWN, ValueError("revision_limit"))
            if known.keys() - roots:
                roots |= live()
        yield from self.listing_batches(cursor, sorted(roots), lambda: True)
