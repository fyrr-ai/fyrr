"""One labelled message in a mailbox that two OAuth applications may read.

Every reader's token opens the same mailbox, so Gmail has no reader to remove. `revoke`
blocks the application that holds alice's grant, as a domain administrator can. This ends an
application's grant, not a person's access. Her token stays valid and gets the documented
403 `domainPolicy`.

https://developers.google.com/workspace/gmail/api/reference/rest/v1/users/getProfile
https://developers.google.com/workspace/gmail/api/reference/rest/v1/users.labels/get
https://developers.google.com/workspace/gmail/api/reference/rest/v1/users.messages/list
https://developers.google.com/workspace/gmail/api/reference/rest/v1/users.messages/get
https://developers.google.com/workspace/gmail/api/guides/handle-errors
"""

from base64 import urlsafe_b64encode
from contextlib import contextmanager

from ._provider import ALICE, INDEXER, provider

ACCOUNT, LABEL, MESSAGE = "ops@example.org", "Label_4207", "19a6f3c2d4e5b701"
COUNTS = {"messagesTotal": 1, "messagesUnread": 0, "threadsTotal": 1, "threadsUnread": 0}


@contextmanager
def fixture(work, marker):
    ids = {"id": MESSAGE, "threadId": MESSAGE}
    message = {
        **ids,
        "labelIds": [LABEL, "INBOX"],
        "snippet": f"Notes {marker}",
        "historyId": "90210",
        "internalDate": "1772359200000",
        "sizeEstimate": 640,
        "payload": {
            **part("", "multipart/alternative", ""),
            "headers": [
                {"name": "From", "value": "Alice <alice@example.org>"},
                {"name": "To", "value": ACCOUNT},
                {"name": "Subject", "value": "Planning"},
                {"name": "Content-Type", "value": 'multipart/alternative; boundary="b1"'},
            ],
            "parts": [
                part("0", "text/plain", f"Notes {marker}\r\n"),
                part("1", "text/html", f"<p>Notes {marker}</p>\r\n"),
            ],
        },
    }
    listing = {
        "labelIds": LABEL,
        "includeSpamTrash": "false",
        "q": "-in:drafts",
        "maxResults": "500",
    }
    profile = {"emailAddress": ACCOUNT, "messagesTotal": 1, "threadsTotal": 1, "historyId": "90210"}
    label = {
        "id": LABEL,
        "name": "Shared",
        "type": "user",
        "messageListVisibility": "show",
        "labelListVisibility": "labelShow",
        **COUNTS,
    }
    # Path below users/me: the parameters and the answer.
    calls = {
        "profile": ({}, profile),
        f"labels/{LABEL}": ({}, label),
        "messages": (listing, {"messages": [ids], "resultSizeEstimate": 1}),
        f"messages/{MESSAGE}": ({"format": "full"}, message),
    }

    def answer(request):
        path = request.path.removeprefix("/gmail/v1/users/me/")
        if not request.allowed:
            return error(403, "domainPolicy", "The domain administrators have disabled Gmail apps.")
        if request.method != "GET" or path not in calls:
            return error(404, "notFound", "Requested entity was not found.")
        query, body = calls[path]
        if request.query != query:
            return error(400, "badRequest", "Invalid argument")
        return 200, body

    with provider(answer) as service:
        settings = {
            "api_endpoint": service.endpoint,
            "access_token": {"env": INDEXER},
            "profiles": [{"user_id": "alice", "access_token": {"env": ALICE}}],
        }
        scope = {"account": ACCOUNT, "label_id": LABEL}
        yield (
            settings,
            scope,
            service.env,
            "usr:profile:live:alice",
            service.revoke,
            service.restore,
        )


def part(identity, kind, text):
    data = text.encode()
    body = {"size": len(data)} | ({"data": urlsafe_b64encode(data).decode()} if data else {})
    headers = [{"name": "Content-Type", "value": f'{kind}; charset="UTF-8"'}]
    return {"partId": identity, "mimeType": kind, "filename": "", "headers": headers, "body": body}


def error(status, reason, message):
    detail = {"domain": "global", "reason": reason, "message": message}
    return status, {"error": {"errors": [detail], "code": status, "message": message}}
