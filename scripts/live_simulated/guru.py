"""One card in a Guru collection, read with a collection token and with alice's token.

https://developer.getguru.com/docs/getting-started
https://developer.getguru.com/docs/user-tokens-vs-collection-tokens
https://developer.getguru.com/reference/getv1searchquerysearch
https://developer.getguru.com/reference/getv1cardsgetextendedfact
"""

import base64
from contextlib import contextmanager

from ._provider import ALICE, INDEXER, provider

COLLECTION = "6f1c2a9e-3b47-4d58-9c60-7e2f8a1b5d34"
CARD = "b27d4e81-95fa-4c36-8a1d-0c5e6f7a9b12"
# Collection tokens sign in with the collection ID, user tokens with the login.
LOGINS = {INDEXER: COLLECTION, ALICE: "alice@example.com"}


@contextmanager
def fixture(work, marker):
    author = {
        "id": "bob@example.com",
        "status": "ACTIVE",
        "email": "bob@example.com",
        "firstName": "Bob",
        "lastName": "Example",
    }
    card = {
        "id": CARD,
        "preferredPhrase": "Notes",
        "content": f"<p>{marker}</p>",
        "slug": "TbxK9rXc/Notes",
        "cardType": "CARD",
        "shareStatus": "TEAM",
        "archived": False,
        "version": 1,
        "verificationState": "TRUSTED",
        "dateCreated": "2026-03-01T09:00:00.000+0000",
        "lastModified": "2026-03-01T10:00:00.000+0000",
        "lastModifiedBy": author,
        "owner": author,
        "originalOwner": author,
        "collection": {"id": COLLECTION, "name": "Guides", "collectionType": "INTERNAL"},
    }

    def answer(request):
        scheme, _, value = request.headers["Authorization"].partition(" ")
        login = base64.b64decode(value).decode().partition(":")[0]
        if (scheme, login) != ("Basic", LOGINS[request.user]):
            return 401, {}
        if request.method != "GET":
            return 400, {}
        if request.path == "/api/v1/search/query":
            if request.query != {"queryType": "cards", "showArchived": "false"}:
                return 400, {}
            return 200, [card] if request.allowed else []
        if request.path != f"/api/v1/cards/{CARD}/extended" or request.query:
            return 404, {}
        return (200, card) if request.allowed else (403, {})

    with provider(answer) as service:
        settings = {
            "api_endpoint": service.endpoint,
            "collection_token": {"env": INDEXER},
            "profiles": [
                {"user_id": "alice", "username": LOGINS[ALICE], "user_token": {"env": ALICE}}
            ],
        }
        scope = {"collection_id": COLLECTION}
        reader = "usr:profile:live:alice"
        yield settings, scope, service.env, reader, service.revoke, service.restore
