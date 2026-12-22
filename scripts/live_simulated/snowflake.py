"""One row of a view in fakesnow (150 MB to download), which runs the SQL in DuckDB.

fakesnow has no users, roles or grants. The stand-in in front of it adds them, so this proves
nothing about Snowflake's access control.

https://docs.snowflake.com/en/developer-guide/sql-api/reference
https://docs.snowflake.com/en/developer-guide/sql-api/submitting-requests
https://docs.snowflake.com/en/sql-reference/info-schema/views
"""

import json
from contextlib import contextmanager

from ._emulator import emulator
from ._provider import ALICE, INDEXER, provider

IMAGE = (
    "ghcr.io/tekumara/fakesnow:0.14.2@sha256:"
    "9b75f9c5ca2f133a9df887797d829caa524f6c0e83c773614e5adbc55e69bcff"
)
STATEMENTS = "/api/v2/statements"
SESSIONS = {INDEXER: ("FYRR_INDEXER", "FYRR_READER"), ALICE: ("ALICE", "GUIDES_READER")}
HEADERS = {
    "Content-Type": "application/json",
    "Accept": "application/json",
    "X-Snowflake-Authorization-Token-Type": "OAUTH",
}
FIELDS = {"statement", "timeout", "database", "schema", "warehouse", "role", "bindings"}


@contextmanager
def fixture(work, marker):
    with emulator(work, 64616, IMAGE) as call:

        def run(body):
            return call("POST", STATEMENTS, json=body, headers={"Authorization": "Bearer fake"})

        def answer(request):
            if (request.method, request.path, request.query) != ("POST", STATEMENTS, {}):
                return 404, {"code": "390404", "message": "Not found"}
            body = json.loads(request.body)
            user, role = SESSIONS[request.user]
            if (
                any(request.headers.get(name) != value for name, value in HEADERS.items())
                or not request.headers.get("User-Agent")
                or body.keys() - FIELDS
                or (body.get("warehouse"), body.get("role")) != ("FYRR_WH", role)
            ):
                return 400, {"code": "390000", "message": "Bad request"}
            statement = body["statement"].replace("CURRENT_USER()", f"'{user}'")
            statement = statement.replace("CURRENT_ROLE()", f"'{role}'")
            if not request.allowed:
                # INFORMATION_SCHEMA has only the objects that the role may access.
                if "INFORMATION_SCHEMA" not in statement:
                    message = "Object does not exist or not authorized."
                    return 422, {"code": "002003", "sqlState": "42S02", "message": message}
                statement = f"SELECT * FROM ({statement}) LIMIT 0"
            return run(body | {"statement": statement})

        for statement in (
            "CREATE DATABASE DOCS",
            "CREATE TABLE DOCS.PUBLIC.NOTES (ID TEXT, TITLE TEXT, BODY TEXT)",
            f"INSERT INTO DOCS.PUBLIC.NOTES VALUES ('1', 'Notes', '{marker}')",
            "CREATE VIEW DOCS.PUBLIC.GUIDES AS SELECT * FROM DOCS.PUBLIC.NOTES",
        ):
            if run({"statement": statement})[0] != 200:
                raise RuntimeError("fakesnow setup failed")
        with provider(answer) as service:
            token = {"access_token": {"env": ALICE}, "role": SESSIONS[ALICE][1]}
            settings = {
                "api_endpoint": service.endpoint,
                "access_token": {"env": INDEXER},
                "warehouse": "FYRR_WH",
                "role": SESSIONS[INDEXER][1],
                "profiles": [{"user_id": "ALICE", **token}],
            }
            scope = {
                "database": "DOCS",
                "schema": "PUBLIC",
                "view": "GUIDES",
                "key": "ID",
                "columns": ["TITLE", "BODY"],
            }
            reader = "usr:profile:live:ALICE"
            yield settings, scope, service.env, reader, service.revoke, service.restore
