"""Read selected columns of one Snowflake view through the SQL API."""

import re
from collections.abc import Iterator
from typing import Self
from urllib.parse import quote

from .._delegated import DelegatedSnapshot
from .._http import MAX_ENTRIES, entries
from .._profiles import Principal
from .._snapshot import Document
from .._snapshot_http import client
from .config import Scope, Settings

_STATEMENTS = "/api/v2/statements"


def _select(client, settings: Settings, columns: list[str], sql: str, **options) -> Iterator[list]:
    result = client.post_read(
        _STATEMENTS,
        json={
            "statement": sql,
            "warehouse": settings.warehouse,
            "role": settings.role,
            "timeout": 25,
            **options,
        },
    )
    error = ValueError("snowflake_result_invalid")
    match result:
        case {
            "sqlState": "00000",
            "statementHandle": str(handle),
            "resultSetMetaData": {
                "format": "jsonv2",
                "numRows": total,
                "partitionInfo": parts,
                "rowType": types,
            },
        } if re.fullmatch(r"[a-fA-F0-9]{8}(?:-[a-fA-F0-9]{4}){3}-[a-fA-F0-9]{12}", handle):
            if (
                type(total) is not int
                or total < 0
                or [item.get("name") for item in entries(types, error)] != columns
            ):
                raise error
        case _:
            raise error
    counts = [part.get("rowCount") for part in entries(parts, error)]
    if not all(type(count) is int and count >= 0 for count in counts) or sum(counts) != total:
        raise error
    if total > MAX_ENTRIES:
        raise ValueError("document_limit")
    # Snowflake returns the first partition with metadata, then data-only JSON.
    for index, count in enumerate(counts or [0]):
        if index:
            result = client.get(f"{_STATEMENTS}/{handle}", params={"partition": index})
        if (
            not isinstance(result, dict)
            or result.keys() & {"error", "errors", "partial", "truncated", "warnings"}
            or result.get("code", "090001") != "090001"
            or (index and "resultSetMetaData" in result)
            or result.get("sqlState", "00000") != "00000"
            or result.get("statementHandle", handle) != handle
        ):
            raise error
        rows = entries(result.get("data"), error, list)
        if len(rows) != count:
            raise error
        for row in rows:
            if len(row) != len(columns) or any(
                v is not None and not isinstance(v, str) for v in row
            ):
                raise ValueError("snowflake_row_invalid")
            yield row


class Snowflake(DelegatedSnapshot[Settings, Scope]):
    Settings = Settings
    Scope = Scope

    _reader_id: str | None = None

    def _delegate(self, profile: Principal) -> Self:
        delegate = super()._delegate(profile)
        delegate._reader_id = profile.user_id
        return delegate

    def documents(self) -> Iterator[Document]:
        settings = self.context.settings
        scope = self.context.scope
        token = settings.access_token.reveal()
        if not re.fullmatch(r"[A-Za-z0-9._~+/-]+=*", token):
            raise ValueError("snowflake_token_invalid")
        headers = {
            "Authorization": f"Bearer {token}",
            "X-Snowflake-Authorization-Token-Type": "OAUTH",
            "Accept": "application/json",
        }
        with client(settings.api_endpoint, headers) as api:
            check = _select(
                api,
                settings,
                ["TABLE_NAME", "ACCOUNT_USER", "ACTIVE_ROLE"],
                "SELECT TABLE_NAME, CURRENT_USER() AS ACCOUNT_USER, CURRENT_ROLE() AS ACTIVE_ROLE "
                f'FROM "{scope.database}".INFORMATION_SCHEMA.VIEWS '
                "WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ?",
                bindings={
                    "1": {"type": "TEXT", "value": scope.schema},
                    "2": {"type": "TEXT", "value": scope.view},
                },
            )
            row = next(check, None)
            if not row or row[0] != scope.view or next(check, None) is not None:
                raise ValueError("snowflake_view_invalid")
            _, user, role = row
            if (
                not user
                or not user.strip()
                or role != settings.role
                or (self._reader_id is not None and user != self._reader_id)
                or any(user == p.user_id for p in settings.profiles)
            ):
                raise ValueError("snowflake_identity_invalid")
            # Scope permits only simple uppercase identifiers. Never accept SQL.
            names = [scope.database, scope.schema, scope.view]
            project = ".".join(names)
            source = ".".join(f'"{name}"' for name in names)
            columns = [scope.key, *scope.columns]
            fields = ", ".join(f'"{name}"' for name in columns)
            sql = f'SELECT {fields} FROM {source} ORDER BY "{scope.key}" LIMIT {MAX_ENTRIES + 1}'
            for key, first, *rest in _select(api, settings, columns, sql):
                if not key or not key.strip():
                    raise ValueError("snowflake_key_invalid")
                root = f"snowflake:{project}:{quote(key, safe='')}"
                yield Document(
                    root,
                    "snowflake-row",
                    f"urn:fyrr:{self.context.source_id}:{root}",
                    first if first and first.strip() else key,
                    "\n".join(
                        f"{name}: {value}"
                        for name, value in zip(scope.columns[1:], rest, strict=True)
                        if value is not None
                    ),
                    project=project,
                )
