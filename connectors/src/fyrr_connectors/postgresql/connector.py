"""Stream a read-only PostgreSQL snapshot of selected columns."""

from collections.abc import Iterator
from urllib.parse import quote

import psycopg
from psycopg import sql

from .._delegated import DelegatedSnapshot
from .._snapshot import MAX_ENTRIES, Document
from ..validate import MAX_ID_BYTES
from .config import Scope, Settings

MAX_ROW_BYTES = 16 << 20


def _query(scope: Scope) -> sql.Composed:
    # Qualify every column so a missing column cannot resolve to a whole row.
    # Return a null sentinel for oversized rows. Filtering them out would delete documents.
    fields = sql.SQL(", ").join(
        sql.SQL("{}::text").format(sql.Identifier("src", name))
        for name in (scope.key, *scope.columns)
    )
    return sql.SQL(
        "SELECT CASE WHEN pg_column_size(vals) <= {} THEN vals END "
        "FROM (SELECT ARRAY[{}] AS vals FROM {} AS src LIMIT {}) AS selected"
    ).format(MAX_ROW_BYTES, fields, sql.Identifier(scope.schema, scope.table), MAX_ENTRIES + 1)


class PostgreSQL(DelegatedSnapshot[Settings, Scope]):
    Settings = Settings
    Scope = Scope

    def documents(self) -> Iterator[Document]:
        settings = self.context.settings
        scope = self.context.scope
        project = f"{scope.schema}.{scope.table}"
        # A single SELECT sees one MVCC snapshot. Stream it one row at a time.
        try:
            with (
                psycopg.connect(
                    host=settings.host,
                    port=settings.port,
                    dbname=settings.database,
                    user=settings.username,
                    password=settings.password.reveal(),
                    sslmode="verify-full",
                    sslcertmode="disable",
                    require_auth="scram-sha-256,password",
                    gssencmode="disable",
                    connect_timeout=10,
                    client_encoding="UTF8",
                    options="-c search_path=pg_catalog -c default_transaction_read_only=on "
                    "-c statement_timeout=60000 -c timezone=UTC -c datestyle=ISO,MDY",
                ) as conn,
                conn.cursor() as cursor,
            ):
                conn.read_only = True
                for (values,) in cursor.stream(_query(scope)):
                    if values is None:
                        raise ValueError("postgresql_row_too_large")
                    if (
                        not isinstance(values, list)
                        or len(values) != len(scope.columns) + 1
                        or any(v is not None and not isinstance(v, str) for v in values)
                    ):
                        raise ValueError("postgresql_row_invalid")
                    key, first, *rest = values
                    if not key or len(key) > MAX_ID_BYTES or not key.strip():
                        raise ValueError("postgresql_key_invalid")
                    root = f"postgresql:{project}:{quote(key, safe='')}"
                    yield Document(
                        root_id=root,
                        source_type="postgresql-row",
                        source_uri=f"urn:fyrr:{self.context.source_id}:{root}",
                        project=project,
                        title=first if first and first.strip() else key,
                        text="\n".join(
                            f"{name}: {value}"
                            for name, value in zip(scope.columns[1:], rest, strict=True)
                            if value is not None
                        ),
                    )
        except (psycopg.Error, UnicodeError):
            # Server errors can include credentials, query text or row values.
            raise ValueError("postgresql_read_failed") from None
