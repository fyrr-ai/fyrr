"""Exhaustive SDK tests for OAuthToken, AppToken, and _snapshot_http.client renewal."""

from __future__ import annotations

import json
from base64 import b64encode
from urllib.parse import parse_qs

import pytest
from fake_http import WorldAdapter

from fyrr_connectors import _graph, _http, _snapshot_http, host
from fyrr_connectors.config import Secret


def _mount(monkeypatch, answer):
    original = _http.session

    def session(headers=None):
        opened = original(headers)
        opened.mount("https://", WorldAdapter(answer))
        if headers is not None:
            opened.cookies.set("api", "marker-cookie")
        return opened

    monkeypatch.setattr(_http, "session", session)
    monkeypatch.setattr(_http.time, "sleep", lambda _wait: None)
    monkeypatch.setattr("requests.sessions.get_netrc_auth", lambda _url: ("user", "password"))


def test_oauth_token_renewal_isolation_and_basic_auth(monkeypatch, caplog, capsys):
    caplog.set_level("DEBUG")
    secret = "marker-secret+&="
    monkeypatch.setenv("FYRR_OAUTH_SECRET", secret)
    basic = "Basic " + b64encode(f"cid:{secret}".encode()).decode()
    now = 0.0
    issued: list[str] = []
    calls: list[tuple[str, str | None]] = []

    def answer(request):
        nonlocal now
        auth = request.headers.get("Authorization")
        if request.url == "https://auth.example/token":
            assert "Cookie" not in request.headers
            assert request.method == "POST" and "X-Api" not in request.headers
            assert request.headers["Content-Type"] == "application/x-www-form-urlencoded"
            assert auth in (None, basic)
            if auth is None:
                assert parse_qs(request.body) == {
                    "grant_type": ["client_credentials"],
                    "client_secret": [secret],
                }
            else:
                assert parse_qs(request.body) == {"grant_type": ["account_credentials"]}
            token = f"marker-issued-{len(issued)}"
            issued.append("Bearer " + token)
            return 200, {"access_token": token, "expires_in": 100}, {"Set-Cookie": "id=login"}
        calls.append((request.url, auth))
        if len(issued) == 1:
            now += 95
        if len(issued) == 2 and len(calls) == 2:
            return 401, {"error": auth}, {}
        return 200, {"ok": True}, {}

    _mount(monkeypatch, answer)
    monkeypatch.setattr(_snapshot_http, "monotonic", lambda: now)

    token = _snapshot_http.OAuthToken(
        "demo",
        "https://auth.example/token",
        grant_type="client_credentials",
        client_secret=Secret("FYRR_OAUTH_SECRET"),
    )
    with _snapshot_http.client("https://api.example", {"X-Api": "1"}, token=token) as api:
        assert api.get("/p1", params={}) == {"ok": True}
        assert api.get("/p2", params={}) == {"ok": True}
        assert api.get("/p3", params={}) == {"ok": True}
    assert calls == [
        ("https://api.example/p1", issued[0]),
        ("https://api.example/p2", issued[1]),
        ("https://api.example/p2", issued[2]),
        ("https://api.example/p3", issued[2]),
    ]

    basic_token = _snapshot_http.OAuthToken(
        "demo",
        "https://auth.example/token",
        basic=("cid", Secret("FYRR_OAUTH_SECRET")),
        grant_type="account_credentials",
    )
    assert basic_token(False).startswith("marker-issued-")
    assert "marker-" not in str([caplog.text, *capsys.readouterr()]) and basic not in caplog.text


@pytest.mark.parametrize("all_errors_refused", [False, True])
def test_oauth_token_status_and_api_retry_matrix(monkeypatch, all_errors_refused):
    secret = "marker-secret"
    monkeypatch.setenv("FYRR_OAUTH_SECRET", secret)
    login_status = 200
    api_status = 200
    api_calls = 0

    def answer(request):
        nonlocal api_calls
        if request.url == "https://auth.example/token":
            if login_status != 200:
                return login_status, {"error": secret}, {"Location": "https://other.example/leak"}
            return 200, {"access_token": "marker-issued", "expires_in": 100}, {}
        api_calls += 1
        return api_status, {"error": "marker-api"}, {"Retry-After": "0"}

    _mount(monkeypatch, answer)
    provider = "graph" if all_errors_refused else "box"
    token = _snapshot_http.OAuthToken(
        provider,
        "https://auth.example/token",
        all_errors_refused=all_errors_refused,
        client_secret=Secret("FYRR_OAUTH_SECRET"),
    )
    for l_status, a_status, expected_calls, cause in [
        (307, 200, 0, "other"),
        (400, 200, 0, "credential_refused"),
        (401, 200, 0, "credential_refused"),
        (403, 200, 0, "permission_missing"),
        (429, 200, 0, "rate_limited"),
        (500, 200, 0, "other"),
        (503, 200, 0, "other"),
        (200, 307, 1, "other"),
        (200, 401, 2, "credential_refused"),
        (200, 403, 1, "permission_missing"),
        (200, 429, 6, "rate_limited"),
        (200, 500, 6, "other"),
        (200, 503, 6, "other"),
    ]:
        login_status, api_status = l_status, a_status
        api_calls = 0
        with (
            _snapshot_http.client("https://api.example", {}, token=token) as api,
            pytest.raises((_http.ApiError, ValueError)) as failure,
        ):
            api.get("/p", params={})
        report = host._failure(failure.value)
        assert api_calls == expected_calls and report["cause"] == cause
        expected_refused = (
            (login_status != 200) if all_errors_refused else login_status in (400, 401)
        )
        assert (report.get("code") == f"{provider}_token_refused") == expected_refused
        assert (str(failure.value) == f"{provider}_token_refused") == expected_refused
        assert "marker-" not in str((failure.value, report))


def test_oauth_token_payload_validation_and_salesforce(monkeypatch, subtests):
    secret = "marker-secret"
    monkeypatch.setenv("FYRR_OAUTH_SECRET", secret)
    reply: object = None

    def answer(_request):
        return 200, reply, {}

    _mount(monkeypatch, answer)
    valid = {"access_token": "marker-issued", "expires_in": 100}
    token = _snapshot_http.OAuthToken("demo", "https://auth.example/token")
    reply = valid | {"token_type": "bEaReR"}
    assert token(True) == "marker-issued"

    for body in (
        b"marker-invalid",
        b" " * (64 << 10) + json.dumps(valid).encode(),
        [],
        {},
        {"access_token": "marker-issued"},
        {"expires_in": 100},
        valid | {"error": secret},
        *(valid | {"access_token": v} for v in ("", "bad token", "bad\r\nheader", "bad!", None)),
        *(valid | {"token_type": kind} for kind in ("Basic", "", None, 1, ["Bearer"])),
        b'{"access_token":"","access_token":"synthetic","expires_in":100,"token_type":"Bearer"}',
        b'{"access_token":"synthetic","expires_in":100,"extra":{"a":1,"a":2}}',
        *(valid | {"expires_in": n} for n in (False, True, 0, -1, 2**31, "1", 1.5, None)),
    ):
        with subtests.test():
            reply = body
            with pytest.raises(ValueError, match=r"^demo_token_invalid$") as failure:
                token(True)
            assert "marker-" not in str((failure.value, host._failure(failure.value)))

    # Salesforce allows '!' inside session tokens and may omit expires_in.
    sf = _snapshot_http.OAuthToken("salesforce", "https://auth.example/token")
    reply = {"access_token": "00D!marker-sf", "token_type": "Bearer"}
    assert sf(True) == "00D!marker-sf"
    reply = {"access_token": "00D!marker-sf", "expires_in": 0}
    with pytest.raises(ValueError, match=r"^salesforce_token_invalid$"):
        sf(True)

    # Graph AppToken delegates to OAuthToken with all_errors_refused=True.
    app = _graph.App.parse(
        {
            "tenant_id": "11111111-1111-4111-8111-111111111111",
            "client_id": "22222222-2222-4222-8222-222222222222",
            "client_secret": {"env": "FYRR_OAUTH_SECRET"},
        }
    )
    graph_token = _graph.AppToken(app)
    reply = valid
    assert graph_token(True) == "marker-issued"
