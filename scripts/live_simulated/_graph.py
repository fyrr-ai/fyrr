"""Microsoft Graph with one delegated token for each account."""

from contextlib import contextmanager
from urllib.parse import urlsplit

from ._provider import ALICE, INDEXER, provider

IDS = {
    INDEXER: "11111111-1111-4111-8111-111111111111",
    ALICE: "44444444-4444-4444-8444-444444444444",
}


@contextmanager
def graph(scope, resources, denied=(403, "accessDenied")):
    """Serve `resources`: for each path, the parameters it takes and its answer.

    The answer is JSON, bytes, or HTML as a string. `denied` is Graph's status and code
    without access.
    """

    def error(status, code):
        return status, {"error": {"code": code, "message": ""}}

    typed = scope.keys() & {"drive_id", "mailbox_id", "section_id", "site_id", "team_id"}

    def answer(request):
        if request.path == "/v1.0/me":
            me = {"id": IDS[request.user], "accountEnabled": True, "userType": "Member"}
            # Graph returns the last two only on $select.
            selected = {name: me[name] for name in request.query.get("$select", "id").split(",")}
            if typed:
                selected["@odata.type"] = "#microsoft.graph.user"
            return 200, selected
        if not request.allowed:
            return error(*denied)
        if request.path not in resources:
            return error(404, "itemNotFound")
        query, body = resources[request.path]
        if request.query != query:
            return error(400, "invalidRequest")
        if isinstance(body, str):
            return 200, body.encode(), {"Content-Type": "text/html"}
        return 200, body

    unauthorized = error(401, "InvalidAuthenticationToken")[1] if typed else None
    with provider(answer, unauthorized=unauthorized) as service:
        settings = {
            "api_endpoint": service.endpoint,
            "access_token": {"env": INDEXER},
            "profiles": [{"user_id": IDS[ALICE], "access_token": {"env": ALICE}}],
        }
        reader = f"usr:graph:{urlsplit(service.endpoint).netloc}:{IDS[ALICE]}"
        yield settings, scope, service.env, reader, service.revoke, service.restore
