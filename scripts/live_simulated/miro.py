"""One sticky note on a Miro board that is shared with alice.

https://developers.miro.com/reference/get-items-1
https://developers.miro.com/reference/data

The reference lists 400, 404 and 429 as errors here and describes the 404 as "Invalid access".
"""

from contextlib import contextmanager

from ._provider import ALICE, INDEXER, provider

BOARD = "uXjVOfjkmAk="
PATH = f"/v2/boards/{BOARD}/items"
USER = {"id": "3458764517517852417", "type": "user"}


@contextmanager
def fixture(work, marker):
    item = {
        "id": "3458764517517819000",
        "type": "sticky_note",
        "data": {"content": f"<p>{marker}</p>", "shape": "square"},
        "geometry": {"width": 199.0, "height": 228.0},
        "position": {"x": 100.0, "y": 100.0, "origin": "center", "relativeTo": "canvas_center"},
        "createdAt": "2026-03-01T10:00:00Z",
        "createdBy": USER,
        "modifiedAt": "2026-03-01T10:00:00Z",
        "modifiedBy": USER,
    }

    def answer(request):
        if request.method != "GET" or request.path != PATH or not request.allowed:
            return error(404, "notFound")
        if request.query != {"limit": "50"}:
            return error(400, "invalidParameters")
        return 200, {
            "data": [item],
            "total": 1,
            "size": 1,
            "limit": 50,
            "links": {"self": f"{service.endpoint}{PATH}?limit=50&cursor="},
        }

    with provider(answer) as service:
        settings = {
            "api_endpoint": service.endpoint,
            "access_token": {"env": INDEXER},
            "profiles": [{"user_id": "alice", "access_token": {"env": ALICE}}],
        }
        reader = "usr:profile:live:alice"
        scope = {"board_id": BOARD}
        yield settings, scope, service.env, reader, service.revoke, service.restore


def error(status, code):
    return status, {"status": status, "code": code, "message": "", "type": "error"}
