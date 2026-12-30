"""Run the read-only live probe over loopback, including both service accounts."""

import json
import runpy
from pathlib import Path
from urllib.parse import urlsplit

import requests
from fake_http import JsonHandler, Serving


def test_reader_profile_visibility(monkeypatch, tmp_path, capsys):
    scripts = Path(__file__).parents[2] / "scripts"
    monkeypatch.syspath_prepend(str(scripts))
    live = runpy.run_path(str(scripts / "live-connectors"))
    cloud = "11111111-1111-4111-8111-111111111111"
    case = {"settings": {"cloud_id": cloud}, "scope": {"account_ids": ["reader:1"]}}
    credentials = {
        f"{role}_client_{field}": role + "-" + field
        for role in ("sync", "reader")
        for field in ("id", "secret")
    }
    path = f"/ex/confluence/{cloud}/wiki/rest/api/user"
    reader = {"type": "known", "accountId": "reader:1", "email": "private@example.test"}
    sync = {"type": "known", "accountId": "sync:2"}
    calls = []

    class Handler(JsonHandler):
        def do_POST(self):
            data = json.loads(self.read_body())
            role = data["client_id"].removesuffix("-id")
            calls.append((self.command, self.path, role))
            if data != {
                "grant_type": "client_credentials",
                "client_id": role + "-id",
                "client_secret": role + "-secret",
            }:
                return self.send_json(400, {})
            self.send_json(200, {"access_token": role, "scope": scopes[role]})

        def do_GET(self):
            auth = self.headers.get("Authorization")
            calls.append((self.command, self.path, auth))
            if self.path == path + "/current":
                return self.send_json(200, current[auth])
            self.send_json(status, server.profile)

    send = requests.Session.send

    def redirect(session, request, **kwargs):
        url = urlsplit(request.url)
        assert url.netloc == (
            "auth.atlassian.com" if request.method == "POST" else "api.atlassian.com"
        )
        assert not kwargs["allow_redirects"] and not session.trust_env
        request.url = server.endpoint + request.path_url
        return send(session, request, **kwargs)

    monkeypatch.setattr(requests.Session, "send", redirect)
    with Serving(Handler) as server:

        def observe():
            calls.clear()
            return live["check"](None, "confluence-identity", case, credentials, tmp_path, None)

        current = {"Bearer sync": sync, "Bearer reader": reader}
        scopes = {
            "sync": "read:page:confluence read:content-details:confluence",
            "reader": "read:confluence-user",
        }
        visible = "OBSERVED (reader email visible, verification unknown)"
        absent = "OBSERVED (reader email not returned)"
        unknown = "OBSERVED (reader email inconclusive)"
        status = 200
        for profile, expected in [
            (reader, visible),
            (dict(reader, emailVerified=True), visible),
            (dict(reader, emailVerified=False), visible),
            ({"type": "known", "accountId": "reader:1"}, absent),
            (dict(reader, email=None), absent),
            (dict(reader, email=""), absent),
            (dict(reader, email="hidden"), unknown),
            (dict(reader, email="東京"), unknown),
            (dict(reader, email="x" * 10000 + "@example.test"), unknown),
            (dict(reader, email="other@example.test"), unknown),
            (dict(reader, email=[reader["email"]]), unknown),
            (dict(reader, accountId="sync:2"), unknown),
            ({"results": [reader, reader]}, unknown),
            (
                b'{"accountId":"other","accountId":"reader:1","type":"known","email":"private@example.test"}',
                unknown,
            ),
        ]:
            server.profile = profile
            assert observe() == expected
            assert sorted(calls) == sorted(
                [("POST", "/oauth/token", role) for role in ("sync", "reader")]
                + [
                    ("GET", path + "/current", "Bearer sync"),
                    ("GET", path + "/current", "Bearer reader"),
                    ("GET", path + "?accountId=reader%3A1", "Bearer sync"),
                ]
            )
        server.profile = reader
        status = 403
        assert observe() == unknown
        status = 200
        for role in current:
            original = current[role]
            current[role] = reader if role == "Bearer sync" else sync
            assert observe() == unknown
            current[role] = original
        current["Bearer reader"] = dict(reader, email=None)
        assert observe() == unknown
        current["Bearer reader"] = reader
        for role in scopes:
            original = scopes[role]
            for missing in ("read:page:confluence", "read:confluence-user-extra", None):
                scopes[role] = missing
                assert observe() == "OBSERVED (profile scope unavailable)"
                assert all(method == "POST" for method, *_ in calls)
            scopes[role] = original
        case["scope"]["account_ids"].append("reader:2")
        assert observe() == unknown
        assert not calls
        assert capsys.readouterr() == ("", "")
