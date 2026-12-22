"""One page in the active revision of a GitBook space.

https://gitbook.com/docs/developers/gitbook-api/api-reference/spaces
https://gitbook.com/docs/developers/gitbook-api/api-reference/spaces/space-content
https://api.gitbook.com/openapi.json

The real API also answered 403 after a reader lost the space.
"""

from contextlib import contextmanager

from ._provider import ALICE, INDEXER, provider

LAYOUT = "cover title description tableOfContents outline pagination metadata tags actions anchors"
PERMISSIONS = (
    "view access admin viewInviteLinks edit triggerGitSync comment merge review installIntegration"
)


@contextmanager
def fixture(work, marker):
    identity, revision, page_id = (
        "Kt5vWq8ZrN2xLd7HsB3m",
        "Jy4cPf9GtE6uRa1VnC8k",
        "Mb2hXs7QwT5zDg9LoF4e",
    )
    space = f"/v1/spaces/{identity}"
    app = f"https://app.gitbook.com/o/Uz3nYk6SjA8pHv1WiR5d/s/{identity}/"
    time = "2026-03-01T10:00:00.000Z"
    info = {
        "object": "space",
        "id": identity,
        "title": "Handbook",
        "emoji": "1f4d8",
        "visibility": "private",
        "createdAt": time,
        "updatedAt": time,
        "mergeRules": {"type": "inherit"},
        "urls": {"location": "https://api.gitbook.com" + space, "app": app},
        "organization": "Uz3nYk6SjA8pHv1WiR5d",
        "revision": revision,
        "defaultLevel": None,
        **dict.fromkeys(("comments", "changeRequests", "changeRequestsOpen"), 0),
        "changeRequestsDraft": 0,
        "permissions": {name: name in ("view", "access") for name in PERMISSIONS.split()},
    }
    page = {
        "id": page_id,
        "title": "Release notes",
        "kind": "sheet",
        "type": "document",
        "urls": {"app": app + "release-notes"},
        "slug": "release-notes",
        "path": "release-notes",
        "pages": [],
        "layout": {
            "width": "default",
            "coverSize": "full",
            "coverMask": "none",
            **dict.fromkeys(LAYOUT.split(), True),
        },
        "tags": [],
        "documentId": "Pe6jNr3BxU9tKq2McY7w",
        "createdAt": time,
        "updatedAt": time,
    }
    base = f"{space}/revisions/{revision}"
    markdown = {"format": "markdown", "dereferenced": "false"}
    answers = {
        space: ({}, info),
        base + "/pages": ({}, {"pages": [page]}),
        f"{base}/page/{page_id}": (markdown, {**page, "markdown": marker}),
    }

    def error(code, message):
        return code, {"error": {"code": code, "message": message}}

    def answer(request):
        if request.method != "GET" or request.path not in answers:
            return error(404, "Not found")
        if not request.allowed:
            return error(403, "Forbidden")
        query, body = answers[request.path]
        return (200, body) if request.query == query else error(400, "Bad request")

    with provider(answer) as service:
        settings = {
            "api_endpoint": service.endpoint,
            "access_token": {"env": INDEXER},
            "profiles": [{"user_id": "alice", "access_token": {"env": ALICE}}],
        }
        reader = "usr:profile:live:alice"
        yield settings, {"space_id": identity}, service.env, reader, service.revoke, service.restore
