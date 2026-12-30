"""Read Airtable records by stable base, table and field IDs."""

import math
import re
import time
from collections.abc import Iterator
from typing import Self

from .._delegated import DelegatedSnapshot
from .._http import entries
from .._profiles import Principal
from .._snapshot import Document, Grant
from .._snapshot_http import client
from .config import FIELD_ID, TABLE_ID, Scope, Settings

PAGE_SIZE = 100
SUPPORTED = {
    "singleLineText",
    "multilineText",
    "richText",
    "email",
    "url",
    "phoneNumber",
    "number",
    "count",
    "currency",
    "percent",
    "duration",
    "rating",
    "autoNumber",
    "date",
    "dateTime",
    "createdTime",
    "lastModifiedTime",
    "singleSelect",
    "multipleSelects",
    "checkbox",
    "barcode",
    "formula",
    "rollup",
}
# Field ID to display label and Airtable type, in display order.
Columns = dict[str, tuple[str, str]]


def _get(api, path, params):
    # The five requests per second per base include schema and profile reads.
    time.sleep(0.2)
    return api.get(path, params=params, rate_limit_wait=lambda _: 30)


def _tables(api, scope: Scope, *, strict: bool = True) -> list[tuple[str, Columns]]:
    if scope.table_id is not None:
        assert scope.fields
        return [(scope.table_id, {f.id: (f.label, "") for f in scope.fields})]

    data = _get(api, f"/v0/meta/bases/{scope.base_id}/tables", {})
    if not isinstance(data, dict) or data.keys() != {"tables"}:
        raise ValueError("airtable_page_invalid")
    wanted = set(scope.tables or ())
    excluded = set(scope.exclude or ())
    seen: set[str] = set()
    selected = []
    for table in entries(data["tables"], ValueError("airtable_page_invalid")):
        key = table.get("id")
        if not isinstance(key, str) or not TABLE_ID.fullmatch(key) or key in seen:
            raise ValueError("airtable_page_invalid")
        seen.add(key)
        if key in excluded or ("*" not in wanted and key not in wanted):
            continue
        columns: Columns = {}
        ids: set[str] = set()
        for field in entries(table.get("fields"), ValueError("airtable_page_invalid")):
            fid, kind = field.get("id"), field.get("type")
            if (
                not isinstance(fid, str)
                or not FIELD_ID.fullmatch(fid)
                or fid in ids
                or not isinstance(kind, str)
                or not kind
            ):
                raise ValueError("airtable_page_invalid")
            ids.add(fid)
            if fid in (scope.exclude_fields or ()) or kind not in SUPPORTED:
                continue
            label = field.get("name")
            if not isinstance(label, str) or not label.strip():
                raise ValueError("airtable_page_invalid")
            columns[fid] = label, kind
        selected.append((key, columns))
    if strict and (not selected or (wanted - {"*"}) - seen or excluded - seen):
        raise ValueError("airtable_table_missing")
    return selected


def _cell(value, kind: str) -> str | None:
    if kind == "barcode" and isinstance(value, dict):
        value = value.get("text")
    # Never stringify attachment objects (signed URLs) or collaborator profiles.
    values = value if isinstance(value, list) else [value]
    if not all(
        isinstance(item, str | int) or (isinstance(item, float) and math.isfinite(item))
        for item in values
    ):
        if kind in ("formula", "rollup", "barcode"):
            return None
        raise ValueError("airtable_cell_invalid")
    return ", ".join(map(str, values))


def _record(record, scope: Scope, table: str, columns: Columns) -> Document:
    identity, fields = record.get("id"), record.get("fields")
    if (
        not isinstance(identity, str)
        or not re.fullmatch(r"rec[a-zA-Z0-9]{14}", identity)
        or not isinstance(fields, dict)
        or (scope.table_id is not None and fields.keys() - columns.keys())
    ):
        raise ValueError("airtable_record_invalid")
    # Airtable omits empty cells. Keep even a completely empty row addressable.
    title = identity
    lines = []
    for index, (fid, (label, kind)) in enumerate(columns.items()):
        if fid not in fields or (value := _cell(fields[fid], kind)) is None:
            continue
        if index:
            lines.append(f"{label}: {value}")
        elif value.strip():
            title = f"{label}: {value}"
    return Document(
        root_id=f"airtable:{scope.base_id}:{table}:{identity}",
        source_type="airtable-record",
        source_uri=f"https://airtable.com/{scope.base_id}/{table}/{identity}",
        title=title,
        text="\n".join(lines),
        project=table,
    )


def _page(data, seen: set[str]):
    if not isinstance(data, dict) or data.keys() - {"records", "offset"}:
        raise ValueError("airtable_page_invalid")
    records = entries(data.get("records"), ValueError("airtable_page_invalid"))
    if len(records) > PAGE_SIZE or (seen and not records):
        raise ValueError("airtable_pagination_invalid")
    if "offset" not in data:
        return records, None
    offset = data["offset"]
    if (
        len(records) != PAGE_SIZE
        or not isinstance(offset, str)
        or not offset.strip()
        or len(offset) > 4096
        or offset in seen
    ):
        raise ValueError("airtable_pagination_invalid")
    return records, offset


class Airtable(DelegatedSnapshot[Settings, Scope]):
    Settings = Settings
    Scope = Scope
    _strict = True

    def _delegate(self, profile: Principal) -> Self:
        # A reader's schema can omit tables that the indexer selected or excluded.
        delegate = super()._delegate(profile)
        delegate._strict = False
        return delegate

    def _unread_reason(self, root: str) -> str | None:
        prefix = f"airtable:{self.context.scope.base_id}:"
        if root.startswith(prefix):
            return self._unread_parts.get(root.removeprefix(prefix).partition(":")[0])
        return None

    def _client(self):
        settings = self.context.settings
        return client(settings.api_endpoint, {"Authorization": f"Bearer {settings.token.reveal()}"})

    def access(self) -> dict[str, Grant]:
        # Without profiles the delegated scan would clear grants without checking the schema.
        if self.context.scope.tables and not self.context.settings.profiles:
            with self._client() as api:
                _tables(api, self.context.scope)
        return super().access()

    def documents(self) -> Iterator[Document]:
        scope = self.context.scope
        with self._client() as api:
            for table, columns in _tables(api, scope, strict=self._strict):
                path = f"/v0/{scope.base_id}/{table}"
                params: dict[str, object] = {
                    "fields[]": list(columns),
                    "returnFieldsByFieldId": "true",
                    "pageSize": PAGE_SIZE,
                }
                seen: set[str] = set()
                while True:
                    try:
                        data = _get(api, path, params)
                    except ValueError as error:
                        # Losing a page mid-walk invalidates the entire listing.
                        if scope.tables is None or seen or getattr(error, "status", None) != 403:
                            raise
                        self._unread_parts[table] = "forbidden"
                        break
                    records, offset = _page(data, seen)
                    for record in records:
                        yield _record(record, scope, table, columns)
                    if offset is None:
                        break
                    seen.add(offset)
                    params["offset"] = offset
