"""A provider with two accounts: the indexer and a reader, alice, who can lose her access."""

import base64
import secrets
from contextlib import contextmanager
from types import SimpleNamespace
from urllib.parse import parse_qsl, urlsplit

from fake_http import JsonHandler, Serving

INDEXER, ALICE = "FYRR_SIMULATED_INDEXER", "FYRR_SIMULATED_ALICE"


@contextmanager
def provider(answer, anonymous=False, *, unauthorized=None):
    """Serve `answer(request)`, which returns a status, a JSON or bytes body and maybe headers.

    `request.user` is the account of the credential, `request.allowed` its access now.
    With `anonymous`, a request without a credential has the user None and reads like alice.
    """
    env = {variable: secrets.token_hex(20) for variable in (INDEXER, ALICE)}
    reader_allowed = True

    class Handler(JsonHandler):
        def do_GET(self):
            scheme, _, value = self.headers.get("Authorization", "").partition(" ")
            if scheme == "Basic":
                value = base64.b64decode(value).decode().rpartition(":")[2]
            # Some providers take the token without a scheme.
            value = value or scheme
            user = next((variable for variable, token in env.items() if token == value), None)
            if user is None and (value or not anonymous):
                return self.send_json(401, unauthorized or {})
            url = urlsplit(self.path)
            request = SimpleNamespace(
                user=user,
                allowed=user == INDEXER or reader_allowed,
                method=self.command,
                path=url.path,
                query=dict(parse_qsl(url.query, keep_blank_values=True)),
                headers=self.headers,
                body=self.read_body(),
            )
            self.send_json(*answer(request))

        do_POST = do_GET

    def allow(value):
        nonlocal reader_allowed
        reader_allowed = value

    with Serving(Handler) as server:
        yield SimpleNamespace(
            endpoint=server.endpoint,
            env=env,
            revoke=lambda: allow(False),
            restore=lambda: allow(True),
        )
