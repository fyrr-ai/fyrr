"""The same scans with a pasted token and a service account."""

import json
from datetime import timedelta
from urllib.parse import parse_qs

import pytest
from fake_http import WorldAdapter
from file_scans import scan
from google.auth import _helpers
from google_drive.fake_drive import SERVICE_ACCOUNT, TOKEN_AUDIENCE, FakeDrive, FakeServer
from test_gcs import BODY, NAME, SCOPE
from test_gmail import ACCOUNT, LABEL, MESSAGE, _part
from test_google_calendar import EVENT, PAGE
from test_google_chat import MESSAGE as CHAT_MESSAGE
from test_google_chat import SPACE

from fyrr_connectors import _http, host
from fyrr_connectors.config import ConfigError

MAIL = [
    {"emailAddress": ACCOUNT},
    {"id": LABEL},
    {"messages": [{"id": "ca11"}]},
    MESSAGE | {"payload": _part("text/plain", "Přehled")},
]
EVENTS = [
    PAGE | {"items": [EVENT], "nextPageToken": "a+b"},
    PAGE | {"items": [EVENT | {"id": "event456"}], "nextSyncToken": "done"},
]
CHAT = [SPACE, {"messages": [], "nextPageToken": "a+b"}, {"messages": [CHAT_MESSAGE]}]
OBJECT = {"bucket": "example", "name": NAME, "generation": "1", "size": str(len(BODY))}
FILES = [{"kind": "storage#objects", "items": [OBJECT]}, BODY]
CASES = {
    # Selection, OAuth scopes, first scan responses, unchanged scan request count.
    "gmail": ({"account": ACCOUNT, "label_id": LABEL}, "gmail.readonly", MAIL, 3),
    "google-calendar": ({"calendar_id": "team@example.org"}, "calendar.events.readonly", EVENTS, 2),
    "google-chat": ({"space_id": "AAAA"}, "chat.spaces.readonly chat.messages.readonly", CHAT, 3),
    "gcs": (SCOPE, "devstorage.read_only", FILES, 1),
}


@pytest.mark.parametrize("provider", CASES)
def test_google_renewal(provider, monkeypatch, caplog, capsys):
    scope, scopes, pages, unchanged = CASES[provider]
    caplog.set_level("DEBUG")
    now = _helpers.utcnow()
    monkeypatch.setattr(_helpers, "utcnow", lambda: now)
    subject = ACCOUNT if provider in ("gmail", "google-chat") else SERVICE_ACCOUNT
    world = FakeDrive()
    world.user(ACCOUNT)
    with FakeServer(world) as login:
        key = json.loads(login.service_account)
        key["token_uri"] = TOKEN_AUDIENCE
        monkeypatch.setenv("FYRR_KEY", json.dumps(key))
        monkeypatch.setenv("FYRR_ACCESS", "marker-pasted")
        static = {"access_token": {"env": "FYRR_ACCESS"}}
        settings = {"service_account": {"env": "FYRR_KEY"}}
        if provider == "google-chat":
            settings["subject"] = ACCOUNT
        calls, issued, urls = [], [], []
        status = 200
        expiry = False

        def answer(request):
            nonlocal now
            auth = request.headers.get("Authorization")
            if request.method == "POST":
                assert request.url == TOKEN_AUDIENCE and auth is None
                if status in (400, 503):
                    return status, {"error": key["private_key"]}, {}
                form = {k: v[0] for k, v in parse_qs(request.body.decode()).items()}
                code, data = login.token(form)
                token = data["access_token"]
                assert login._tokens[token] == (
                    subject,
                    {"https://www.googleapis.com/auth/" + s for s in scopes.split()},
                )
                issued.append("Bearer " + token)
                return code, data, {}
            calls.append((request.url, auth))
            if auth == "Bearer marker-pasted" and issued:
                return 401, {"error": auth}, {}
            if status != 200 or (expiry and len(calls) == len(pages)):
                return status if status != 200 else 401, {"error": auth}, {}
            if expiry and len(calls) == 1:
                now += timedelta(hours=1)
            if not urls:
                return 200, pages[len(calls) - 1], {}
            return 200, pages[urls.index(request.url)], {}

        original = _http.session

        def session(headers=None):
            opened = original(headers)
            opened.mount("https://", WorldAdapter(answer))
            return opened

        monkeypatch.setattr(_http, "session", session)

        def read(config, known=None, cursor=None):
            calls.clear()
            issued.clear()
            return list(scan(provider, config, scope, known or {}).content(cursor))

        [baseline] = read(static)
        urls = [url for url, auth in calls if auth == "Bearer marker-pasted"]
        assert len(urls) == len(calls) == len(pages) and not issued
        expiry = True
        [batch] = read(settings)
        assert batch.changes.equals(baseline.changes)
        assert [url for url, _ in calls] == [*urls, urls[-1]]
        first, second, third = issued
        assert [auth for _, auth in calls] == [first, *([second] * (len(pages) - 1)), third]
        expiry = False
        known = {row["root_id"]: row["source_revision"] for row in batch.changes.to_pylist()}
        assert not read(settings, known, batch.cursor)
        [fresh] = issued
        assert calls == [(url, fresh) for url in urls[:unchanged]]
        assert not read(static, known, batch.cursor)
        assert not issued and len(calls) == unchanged

        # A refused profile must never borrow the content credential.
        calls.clear()
        profiles = [{"user_id": "alice", **static}]
        source = scan(provider, settings | {"profiles": profiles}, scope, known, readers=[])
        assert not next(source.members(None)).users
        assert len(issued) == 1
        assert [auth for _, auth in calls].count("Bearer marker-pasted") == 2

        for config, refusal, count, cause in (
            (settings, 400, 0, "credential_refused"),
            (settings, 503, 0, "other"),
            (settings, 401, 2, "credential_refused"),
            (settings, 403, 1, "permission_missing"),
            (static, 401, 1, "credential_refused"),
        ):
            status = refusal
            with pytest.raises((_http.ApiError, ValueError)) as failure:
                read(config)
            report = host._failure(failure.value)
            assert report["cause"] == cause and len(calls) == count
            assert (report["code"] == "google_token_refused") == (status == 400)
            output = str((str(failure.value), report, caplog.text, capsys.readouterr()))
            for marker in ["PRIVATE KEY", "marker-pasted", *(v[7:] for v in issued)]:
                assert marker not in output
        monkeypatch.setenv("FYRR_KEY", json.dumps(key | {"token_uri": "https://other.test"}))
        with pytest.raises(_http.ApiError, match="google_service_account_invalid"):
            read(settings)
        assert not calls and not issued
        for invalid in ({}, static | settings, settings | {"api_endpoint": "https://other.test"}):
            with pytest.raises(ConfigError):
                read(invalid)
