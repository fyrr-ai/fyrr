"""Read selected Airtable fields by ID even if a column is renamed."""

import math
import re
import time
from collections.abc import Iterator

from .._delegated import DelegatedSnapshot
from .._http import entries
from .._snapshot import Document
from .._snapshot_http import client
from .config import Scope, Settings

PAGE_SIZE = 100


def _cell(value) -> str:
    # Never stringify attachment objects (signed URLs) or collaborator profiles.
    values = value if isinstance(value, list) else [value]
    if not all(
        isinstance(item, str | int) or (isinstance(item, float) and math.isfinite(item))
        for item in values
    ):
        raise ValueError("airtable_cell_invalid")
    return ", ".join(map(str, values))


def _record(record, scope: Scope) -> Document:
    identity, fields = record.get("id"), record.get("fields")
    if (
        not isinstance(identity, str)
        or not re.fullmatch(r"rec[a-zA-Z0-9]{14}", identity)
        or not isinstance(fields, dict)
        or fields.keys() - {f.id for f in scope.fields}
    ):
        raise ValueError("airtable_record_invalid")
    # Airtable omits empty cells. Keep even a completely empty row addressable.
    first, *rest = scope.fields
    title = _cell(fields.get(first.id, ""))
    lines = [f"{f.label}: {_cell(fields[f.id])}" for f in rest if f.id in fields]
    return Document(
        root_id=f"airtable:{scope.base_id}:{scope.table_id}:{identity}",
        source_type="airtable-record",
        source_uri=f"https://airtable.com/{scope.base_id}/{scope.table_id}/{identity}",
        title=f"{first.label}: {title}" if title.strip() else identity,
        text="\n".join(lines),
        project=scope.table_id,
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

    def documents(self) -> Iterator[Document]:
        scope = self.context.scope
        path = f"/v0/{scope.base_id}/{scope.table_id}"
        params: dict[str, object] = {
            "fields[]": [f.id for f in scope.fields],
            "returnFieldsByFieldId": "true",
            "pageSize": PAGE_SIZE,
        }
        seen: set[str] = set()
        settings = self.context.settings
        with client(
            settings.api_endpoint, {"Authorization": f"Bearer {settings.token.reveal()}"}
        ) as api:
            while True:
                # The five requests per second per base include each profile's first page.
                time.sleep(0.2)
                records, offset = _page(
                    api.get(path, params=params, rate_limit_wait=lambda _: 30), seen
                )
                for record in records:
                    yield _record(record, scope)
                if offset is None:
                    return
                seen.add(offset)
                params["offset"] = offset
