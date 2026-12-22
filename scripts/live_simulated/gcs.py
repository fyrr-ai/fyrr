"""One object in fake-gcs-server (25 MB to download), which has no access control.

The stand-in in front of it decides about access, so this proves nothing about Google IAM.

https://docs.cloud.google.com/storage/docs/json_api/v1/objects/list
https://docs.cloud.google.com/storage/docs/json_api/v1/objects/get
https://docs.cloud.google.com/storage/docs/request-endpoints
https://docs.cloud.google.com/storage/docs/json_api/v1/status-codes
"""

from contextlib import contextmanager

from ._emulator import emulator
from ._provider import ALICE, INDEXER, provider

IMAGE = (
    "fsouza/fake-gcs-server:1.56.1@sha256:"
    "797ce226d62f947c009dc40246b30cfb456b8473d8241407f9d6f2c04e4d69ef"
)
LIST = "/storage/v1/b/example-notes/o"
PARAMETERS = {
    LIST: {"prefix", "pageToken", "maxResults"},
    f"/download{LIST}/docs%2FNotes.md": {"alt", "generation"},
}


def error(status, reason, message):
    details = {"domain": "global", "reason": reason, "message": message}
    return status, {"error": {"errors": [details], "code": status, "message": message}}


@contextmanager
def fixture(work, marker):
    with emulator(work, 4443, IMAGE, "-scheme", "http", "-backend", "memory") as call:

        def answer(request):
            if request.method != "GET" or request.path not in PARAMETERS:
                return error(404, "notFound", "Not Found")
            if request.query.keys() - PARAMETERS[request.path]:
                return error(400, "invalidParameter", "Invalid parameter")
            if not request.allowed:
                return error(403, "forbidden", "Forbidden")
            return call("GET", request.path, params=request.query)

        for path, options in (
            ("/storage/v1/b?project=example", {"json": {"name": "example-notes"}}),
            (
                f"/upload{LIST}?uploadType=media&name=docs%2FNotes.md",
                {"data": marker, "headers": {"Content-Type": "text/markdown"}},
            ),
        ):
            if call("POST", path, **options)[0] != 200:
                raise RuntimeError("fake-gcs-server setup failed")
        with provider(answer) as service:
            settings = {
                "api_endpoint": service.endpoint,
                "access_token": {"env": INDEXER},
                "profiles": [{"user_id": "alice", "access_token": {"env": ALICE}}],
            }
            scope = {"bucket": "example-notes", "prefix": "docs/"}
            reader = "usr:profile:live:alice"
            yield settings, scope, service.env, reader, service.revoke, service.restore
