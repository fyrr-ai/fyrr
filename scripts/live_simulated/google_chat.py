"""One message in a named Google Chat space that a reader can leave.

https://developers.google.com/workspace/chat/api/reference/rest/v1/spaces/get
https://developers.google.com/workspace/chat/api/reference/rest/v1/spaces.messages/list
https://developers.google.com/workspace/chat/api/reference/rest/v1/spaces.messages#code
"""

from contextlib import contextmanager

from ._provider import ALICE, INDEXER, provider

SPACE = "spaces/AAAAAAAAAAA"
MESSAGE = SPACE + "/messages/BBBBBBBBBBB.BBBBBBBBBBB"


def error(code, status, message):
    return code, {"error": {"code": code, "message": message, "status": status}}


@contextmanager
def fixture(work, marker):
    space = {
        "name": SPACE,
        "type": "ROOM",
        "spaceType": "SPACE",
        "displayName": "Engineering",
        "spaceThreadingState": "THREADED_MESSAGES",
        "spaceHistoryState": "HISTORY_ON",
        "createTime": "2026-03-01T09:00:00.000000Z",
        "lastActiveTime": "2026-03-01T10:00:00.123456Z",
        "membershipCount": {"joinedDirectHumanUserCount": 2},
        "spaceUri": "https://chat.google.com/room/AAAAAAAAAAA?cls=11",
    }
    # A user's call gets only the name of the space. An unedited message has no lastUpdateTime.
    message = {
        "name": MESSAGE,
        "sender": {"name": "users/100000000000000000001", "type": "HUMAN"},
        "createTime": "2026-03-01T10:00:00.123456Z",
        "text": marker,
        "formattedText": marker,
        "argumentText": marker,
        "thread": {"name": SPACE + "/threads/BBBBBBBBBBB"},
        "space": {"name": SPACE},
    }

    def answer(request):
        listing = request.path == f"/v1/{SPACE}/messages"
        if request.method != "GET" or not (listing or request.path == f"/v1/{SPACE}"):
            return error(404, "NOT_FOUND", "Requested entity was not found.")
        expected = {"showDeleted": "false", "pageSize": "100"} if listing else {}
        if request.query != expected or request.body:
            return error(400, "INVALID_ARGUMENT", "Request contains an invalid argument.")
        if not request.allowed:
            return error(403, "PERMISSION_DENIED", "The caller does not have permission")
        return 200, {"messages": [message]} if listing else space

    with provider(answer) as service:
        settings = {
            "api_endpoint": service.endpoint,
            "access_token": {"env": INDEXER},
            "profiles": [{"user_id": "alice", "access_token": {"env": ALICE}}],
        }
        scope = {"space_id": SPACE.removeprefix("spaces/")}
        reader = "usr:profile:live:alice"
        yield settings, scope, service.env, reader, service.revoke, service.restore
