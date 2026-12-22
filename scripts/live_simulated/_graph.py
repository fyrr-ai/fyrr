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
    """Serve `resources` by path. `denied` is Graph's status and code without access."""

    def answer(request):
        if request.path == "/v1.0/me":
            return 200, {"id": IDS[request.user], "accountEnabled": True}
        status, code = (404, "itemNotFound") if request.allowed else denied
        if request.allowed and request.path in resources:
            return 200, resources[request.path]
        return status, {"error": {"code": code, "message": ""}}

    with provider(answer) as service:
        settings = {
            "api_endpoint": service.endpoint,
            "access_token": {"env": INDEXER},
            "profiles": [{"user_id": IDS[ALICE], "access_token": {"env": ALICE}}],
        }
        reader = f"usr:graph:{urlsplit(service.endpoint).netloc}:{IDS[ALICE]}"
        yield settings, scope, service.env, reader, service.revoke, service.restore
