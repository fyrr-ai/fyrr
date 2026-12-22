"""One canvas page in a Coda document.

https://coda.io/developers/apis/v1#operation/listPages
https://coda.io/developers/apis/v1#operation/listPageContent
https://coda.io/apis/v1/openapi.yaml
"""

from contextlib import contextmanager

from ._provider import ALICE, INDEXER, provider


@contextmanager
def fixture(work, marker):
    doc = "Qw7RtY2uIo"
    pages = f"/apis/v1/docs/{doc}/pages"
    content = pages + "/canvas-Zx8cVb3nMq/content"
    origin = "https://docs.superhuman.com"
    page = {
        "id": "canvas-Zx8cVb3nMq",
        "type": "page",
        "href": f"{origin}{pages}/canvas-Zx8cVb3nMq",
        "browserLink": f"{origin}/d/_d{doc}/Release-notes_su3nMq",
        "name": "Release notes",
        "contentType": "canvas",
        "isHidden": False,
        "isEffectivelyHidden": False,
        "children": [],
        "updatedAt": "2026-03-01T10:00:00.000Z",
    }
    line = {
        "id": "cl-4fGh5JkL6p",
        "type": "line",
        "itemContent": {"style": "paragraph", "format": "plainText", "content": marker},
    }
    items = {pages: [page], content: [line]}

    def error(status, message):
        return status, {"statusCode": status, "statusMessage": message, "message": message}

    def answer(request):
        if request.method != "GET" or request.path not in items:
            return error(404, "Not Found")
        if not request.allowed:
            return error(403, "Forbidden")
        if request.query:
            return error(400, "Bad Request")
        return 200, {"items": items[request.path], "href": origin + request.path}

    with provider(answer) as service:
        settings = {
            "api_endpoint": service.endpoint,
            "api_token": {"env": INDEXER},
            "profiles": [{"user_id": "alice", "api_token": {"env": ALICE}}],
        }
        reader = "usr:profile:live:alice"
        yield settings, {"doc_id": doc}, service.env, reader, service.revoke, service.restore
