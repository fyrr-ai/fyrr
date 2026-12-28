"""Signed Slack requests on loopback. Only Slack and the failure responses are simulated."""

import hmac
import json
import time
from collections.abc import Iterator
from contextlib import contextmanager
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from queue import Queue
from threading import Thread
from typing import Any
from urllib.parse import urlencode
from uuid import uuid4

import httpx
import pytest
import slack_bot

from fyrr_client import Client

from .conftest import WRITE_TIMEOUT, Deployment

SECRET = "test-signing-marker"
BOT = "test-bot-marker"


@contextmanager
def serve(handler: type[BaseHTTPRequestHandler]) -> Iterator[str]:
    with ThreadingHTTPServer(("127.0.0.1", 0), handler) as server:
        Thread(target=server.serve_forever, daemon=True).start()
        try:
            yield f"http://127.0.0.1:{server.server_port}"
        finally:
            server.shutdown()


def signed(body: bytes, age: int = 0) -> dict[str, str]:
    stamp = str(int(time.time()) - age)
    digest = hmac.digest(SECRET.encode(), b"v0:" + stamp.encode() + b":" + body, "sha256")
    return {"X-Slack-Request-Timestamp": stamp, "X-Slack-Signature": f"v0={digest.hex()}"}


def command(user: str, text: str, team: str = "T1") -> bytes:
    fields = {"team_id": team, "user_id": user, "channel_id": "C1", "command": "/fyrr"}
    return urlencode(fields | {"text": text, "trigger_id": uuid4().hex}).encode()


def test_personal_token(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("FYRR_TOKENS", str(tmp_path / "store"))
    monkeypatch.setenv("SLACK_TEAM_ID", "T1")
    path = slack_bot.token_path("U1")
    for value in ("first", "replacement"):
        monkeypatch.setattr(slack_bot, "getpass", lambda prompt, key=value: key)
        slack_bot.link("U1")
        assert path.stat().st_mode & 0o777 == 0o600
        assert slack_bot.load(path) == value
    monkeypatch.setenv("SLACK_TEAM_ID", "T2")
    assert not slack_bot.load(slack_bot.token_path("U1"))
    path.chmod(0o644)
    assert not slack_bot.load(path)


def test_private_search(
    deployment: Deployment,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    namespace = "slack-" + uuid4().hex[:12]
    rows = [
        {
            "id": f"https://example.org/{n}",
            "text": f"Žluťoučký {n} <!channel>",
            "readers": [f"usr:{n}"],
        }
        for n in ("ann", "bob")
    ]
    urls = deployment.reader_url, deployment.writer_url
    with Client(*urls, api_key=deployment.admin_key, timeout=WRITE_TIMEOUT) as writer:
        writer.write(namespace, {"settings": {"write_api": {"open": False}}, "upserts": rows})

    monkeypatch.setenv("FYRR_READER", deployment.reader_url)
    monkeypatch.setenv("FYRR_NAMESPACE", namespace)
    monkeypatch.setenv("FYRR_TOKENS", str(tmp_path / "private store"))
    monkeypatch.setenv("SLACK_TEAM_ID", "T1")
    monkeypatch.setenv("SLACK_SIGNING_SECRET", SECRET)
    monkeypatch.setenv("SLACK_BOT_TOKEN", BOT)
    for user, token in [("U1", deployment.read_key), ("U2", deployment.bob_key)]:
        monkeypatch.setattr(slack_bot, "getpass", lambda prompt, key=token: key)
        slack_bot.link(user)

    posts: Queue[dict[str, Any]] = Queue()
    searches: list[str] = []
    reject = False

    class Slack(BaseHTTPRequestHandler):
        def do_POST(self) -> None:
            data = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
            if self.path.startswith("/v1/"):
                searches.append(self.path)
                if "/slow/" in self.path:
                    time.sleep(0.5)
                    return
                self.send_response(int(self.path.split("/")[3]))
                self.end_headers()
                self.wfile.write(b'{"error": "private-reader-error"}')
                return
            assert self.headers["Authorization"] == f"Bearer {BOT}"
            if self.path == "/conversations.open":
                result = {"ok": True, "channel": {"id": "D" + data["users"]}}
            elif reject and self.path == "/chat.postEphemeral":
                result = {"ok": False}
            else:
                posts.put({"method": self.path, **data})
                result = {"ok": True}
            self.send_response(200)
            self.end_headers()
            self.wfile.write(json.dumps(result).encode())

    with serve(Slack) as api, serve(slack_bot.Handler) as bot, httpx.Client() as client:
        monkeypatch.setattr(slack_bot, "SLACK", api)

        def ask(user: str, text: str, dm: bool = False, event: bool = False) -> str:
            body = command(user, text)
            if event:
                message = dict(type="message", user=user, channel_type="im", text=text)
                body = json.dumps(dict(team_id="T1", type="event_callback", event=message)).encode()
            headers = signed(body)
            if event:
                headers["Content-Type"] = "application/json"
            response = client.post(bot, content=body, headers=headers)
            assert response.status_code == 200
            if response.content:
                assert response.json()["response_type"] == "ephemeral"
            post = posts.get(timeout=20)
            if dm:
                assert (post["method"], post["channel"]) == ("/chat.postMessage", "D" + user)
            else:
                assert post["method"] == "/chat.postEphemeral"
                assert (post["channel"], post["user"]) == ("C1", user)
                assert "/fyrr dm" in str(post)
            for secret in (SECRET, BOT, deployment.read_key, deployment.bob_key):
                assert secret not in str(post)
            return str(post)

        for user, own, other in [("U1", "ann", "bob"), ("U2", "bob", "ann")]:
            result = ask(user, "Žluťoučký")
            assert f"Žluťoučký {own}" in result and f"https://example.org/{own}" in result
            assert f"Žluťoučký {other}" not in result and f"example.org/{other}" not in result
            assert "'type': 'link'" in result
        assert "Žluťoučký ann" in ask("U1", "dm Žluťoučký", dm=True)
        assert "Žluťoučký bob" in ask("U2", "Žluťoučký", dm=True, event=True)
        assert "No matching" in ask("U1", "nonexistentword")
        reject = True
        assert "Žluťoučký ann" in ask("U1", "Žluťoučký", dm=True)
        reject = False

        body = command("U1", "test")
        for headers in [{}, signed(body, 301), signed(body + b"x")]:
            assert client.post(bot, content=body, headers=headers).status_code == 401
        wrong = command("U1", "test", "T2")
        assert client.post(bot, content=wrong, headers=signed(wrong)).status_code == 401
        headers = signed(body)
        assert client.post(bot, content=body, headers=headers).status_code == 200
        assert "No matching" in str(posts.get(timeout=10))
        assert client.post(bot, content=body, headers=headers).status_code == 401

        monkeypatch.setenv("FYRR_READER", api)
        assert "Sign in" in ask("U3", "unknown")
        for query in ("", "ě" * 2049):
            assert "4096" in ask("U2", query)
        assert "unlinked" in ask("U1", "logout")
        assert "Sign in" in ask("U1", "Žluťoučký")
        assert not searches
        for status in (401, 429, 500):
            monkeypatch.setenv("FYRR_NAMESPACE", str(status))
            result = ask("U2", "test")
            assert ("Sign in" if status == 401 else "temporarily unavailable") in result
            assert "private-reader-error" not in result
        assert len(searches) == 3
        monkeypatch.setenv("FYRR_NAMESPACE", "slow")
        monkeypatch.setattr(slack_bot, "TIMEOUT", 0.1)
        assert "temporarily unavailable" in ask("U2", "timeout")
        monkeypatch.setenv("FYRR_READER", "http://127.0.0.1:0")
        assert "temporarily unavailable" in ask("U2", "offline")
    assert posts.empty()
    logs = "".join(capsys.readouterr())
    for marker in (SECRET, BOT, deployment.read_key, deployment.bob_key, "private-reader-error"):
        assert marker not in logs
