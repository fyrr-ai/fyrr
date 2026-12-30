"""One record in an Airtable base with alice as a collaborator.

https://airtable.com/developers/web/api/get-base-schema
https://airtable.com/developers/web/api/list-records
https://airtable.com/developers/web/api/errors
"""

from contextlib import contextmanager

from ._provider import ALICE, INDEXER, provider

BASE, TABLE, FIELD = "appLkNDICXNqxSDhG", "tbltp8DGLhqbUmjK1", "fld1VnoyuotSTyxW1"


@contextmanager
def fixture(work, marker):
    record = {
        "id": "rec560UJdUtocSouk",
        "createdTime": "2026-03-01T10:00:00.000Z",
        "fields": {FIELD: marker},
    }
    query = {"fields[]": FIELD, "returnFieldsByFieldId": "true", "pageSize": "100"}

    def answer(request):
        if not request.allowed:
            return error(403, "INVALID_PERMISSIONS_OR_MODEL_NOT_FOUND")
        if request.method == "GET" and request.path == f"/v0/meta/bases/{BASE}/tables":
            field = {"id": FIELD, "name": "Name", "type": "singleLineText"}
            return 200, {"tables": [{"id": TABLE, "name": "Products", "fields": [field]}]}
        if request.method != "GET" or request.path != f"/v0/{BASE}/{TABLE}":
            return 404, {"error": "NOT_FOUND"}
        if request.query != query:
            return error(422, "INVALID_REQUEST_UNKNOWN")
        return 200, {"records": [record]}

    with provider(answer) as service:
        settings = {
            "api_endpoint": service.endpoint,
            "token": {"env": INDEXER},
            "profiles": [{"user_id": "alice", "token": {"env": ALICE}}],
        }
        scope = {"base_id": BASE, "tables": ["*"]}
        reader = "usr:profile:live:alice"
        yield settings, scope, service.env, reader, service.revoke, service.restore


def error(status, kind):
    return status, {"error": {"type": kind, "message": ""}}
