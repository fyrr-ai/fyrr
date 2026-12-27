"""One Slack workspace, one reader namespace. Run behind a TLS proxy."""

import hmac
import json
import os
import re
import sqlite3
import stat
import sys
import time
from contextlib import closing
from getpass import getpass
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from tempfile import NamedTemporaryFile
from typing import Any
from urllib.parse import parse_qsl

import httpx

from fyrr_client import Client, FyrrError
from fyrr_client.models import QueryRequest, SearchHit

TIMEOUT = 12.0
SLACK = "https://slack.com/api"
SIGN_IN = "Sign in again with your team administrator to link your personal reader token."
UNAVAILABLE = "Search is temporarily unavailable. Please try again later."
OFFER = "For a direct message, use /fyrr dm followed by your question."


def store() -> Path:
    directory = Path(os.environ["FYRR_TOKENS"])
    directory.mkdir(mode=0o700, exist_ok=True)
    if directory.lstat().st_mode != stat.S_IFDIR | 0o700:
        raise ValueError("Expected a private token directory (0700)")
    return directory


def token_path(user: str) -> Path:
    team = os.environ["SLACK_TEAM_ID"]
    if not re.fullmatch("T[A-Z0-9]+", team) or not re.fullmatch("[UW][A-Z0-9]+", user):
        raise ValueError("Invalid Slack ID")
    return store() / f"{team}-{user}"


def link(user: str) -> None:
    path = token_path(user)
    token = getpass("Personal reader token: ").strip()
    if not token or not token.isascii() or not token.isprintable() or " " in token:
        raise ValueError("Expected a single token")
    with NamedTemporaryFile(dir=path.parent, delete=False) as file:
        try:
            file.write(token.encode())
            file.flush()
            os.replace(file.name, path)
        finally:
            Path(file.name).unlink(missing_ok=True)


def load(path: Path) -> str:
    try:
        if path.lstat().st_mode == stat.S_IFREG | 0o600:
            return path.read_text().strip()
    except OSError:
        pass
    return ""


def passage(hit: SearchHit) -> dict[str, Any]:
    url = hit.get("record_uri") or hit["source_uri"]
    title = (hit["title"] or hit["source_id"])[:120]
    source = {"type": "text", "text": title}
    if re.fullmatch(r"https?://[^\s<>@]{1,2000}", url):
        source = {"type": "link", "url": url, "text": title}
    excerpt = hit["excerpt"]
    text = excerpt["text"] if excerpt else ""
    paragraph = {"type": "text", "text": f"\n{text}\n"}
    return {"type": "rich_text_section", "elements": [source, paragraph]}


def answer(user: str, query: str) -> dict[str, Any]:
    try:
        path = token_path(user)
        if query == "logout":
            path.unlink(missing_ok=True)
            return {"text": "Your reader token is unlinked."}
        token = load(path)
        if not token:
            return {"text": SIGN_IN}
        if not 1 <= len(query.encode()) <= 4096:
            return {"text": "Enter a search of 1 to 4096 UTF-8 bytes."}
        reader = httpx.URL(os.environ["FYRR_READER"])
        if reader.scheme != "https" and reader.host not in ("127.0.0.1", "::1"):
            return {"text": UNAVAILABLE}
        request = QueryRequest(
            query=query, retrieval="lexical", limit=3, excerpt_chars=400, consistency="strong"
        )
        with Client(str(reader), api_key=token, timeout=TIMEOUT, max_retries=0) as client:
            hits = client.query(os.environ["FYRR_NAMESPACE"], request)["hits"]
        if load(path) != token:
            return {"text": SIGN_IN}
        if not hits:
            return {"text": "No matching passages found."}
        block = {"type": "rich_text", "elements": [passage(hit) for hit in hits]}
        return {"text": "Matching passages", "blocks": [block]}
    except FyrrError as error:
        return {"text": SIGN_IN if error.status == 401 else UNAVAILABLE}
    except (
        OSError,
        ValueError,
        httpx.HTTPError,
        httpx.InvalidURL,
        KeyError,
        TypeError,
        AttributeError,
    ):
        return {"text": UNAVAILABLE}


def slack(method: str, **payload: Any) -> dict[str, Any]:
    response = httpx.post(
        f"{SLACK}/{method}",
        json=payload,
        timeout=5,
        headers={"Authorization": "Bearer " + os.environ["SLACK_BOT_TOKEN"]},
    )
    response.raise_for_status()
    data: dict[str, Any] = response.json()
    if data["ok"] is not True:
        raise ValueError("Slack declined the request")
    return data


def deliver(user: str, channel: str, query: str) -> None:
    message = answer(user, query)
    if channel:
        if "blocks" in message:
            message["blocks"].append(
                {"type": "section", "text": {"type": "plain_text", "text": OFFER}}
            )
        else:
            message["text"] += "\n" + OFFER
        try:
            slack("chat.postEphemeral", channel=channel, user=user, **message)
            return
        except (httpx.HTTPError, ValueError, KeyError, TypeError):
            pass
    try:
        dm = slack("conversations.open", users=user)["channel"]["id"]
        if not re.fullmatch("D[A-Z0-9]+", dm):
            raise ValueError("Expected a direct message")
        slack("chat.postMessage", channel=dm, unfurl_links=False, unfurl_media=False, **message)
    except (httpx.HTTPError, ValueError, KeyError, TypeError):
        print("Private delivery failed. Check Slack access and connectivity.", file=sys.stderr)


class Handler(BaseHTTPRequestHandler):
    def log_message(self, format: str, *args: object) -> None:
        pass  # Request targets can contain private text.

    def reply(self, status: int, **data: str) -> None:
        body = json.dumps(data).encode() if data else b""
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def verify(self, body: bytes) -> bool:
        stamp = self.headers.get("X-Slack-Request-Timestamp", "")
        if not re.fullmatch("[0-9]{10}", stamp) or abs(time.time() - int(stamp)) > 300:
            return False
        key = os.environ["SLACK_SIGNING_SECRET"].encode()
        digest = hmac.digest(key, b"v0:" + stamp.encode() + b":" + body, "sha256").hex()
        signature = self.headers.get("X-Slack-Signature", "").encode()
        if not key or not hmac.compare_digest(signature, f"v0={digest}".encode()):
            return False
        # Deduplicate across threads and restarts. Store no request text or usable signature.
        with closing(sqlite3.connect(store() / "requests.db", timeout=1)) as db, db:
            db.execute("CREATE TABLE IF NOT EXISTS seen (id BLOB PRIMARY KEY, expires INTEGER)")
            db.execute("DELETE FROM seen WHERE expires < ?", (time.time(),))
            request_id = hmac.digest(key, signature, "sha256")
            inserted = db.execute(
                "INSERT OR IGNORE INTO seen VALUES (?, ?)", (request_id, int(stamp) + 300)
            )
            return inserted.rowcount == 1

    def do_POST(self) -> None:
        try:
            size = int(self.headers.get("Content-Length", "0"))
            if not 0 < size <= 65536:
                return self.reply(400)
            body = self.rfile.read(size)
            if not self.verify(body):
                return self.reply(401)
            team = os.environ["SLACK_TEAM_ID"]
            if self.headers.get_content_type() == "application/json":
                data = json.loads(body)
                if data["type"] == "url_verification":
                    return self.reply(200, challenge=data["challenge"])
                if data["team_id"] != team:
                    return self.reply(401)
                event = data["event"]
                if (
                    event["type"] != "message"
                    or event.get("channel_type") != "im"
                    or "bot_id" in event
                    or "subtype" in event
                ):
                    return self.reply(200)
                user, query, channel = event["user"], event["text"].strip(), ""
            else:
                form = dict(parse_qsl(body.decode(), keep_blank_values=True))
                if form["team_id"] != team or form["command"] != "/fyrr":
                    return self.reply(401)
                user, query, channel = form["user_id"], form["text"].strip(), form["channel_id"]
                if query.startswith("dm "):
                    query, channel = query[3:].strip(), ""
                if channel.startswith("D"):
                    channel = ""
            if not re.fullmatch("[UW][A-Z0-9]+", user):
                return self.reply(400)
        except (OSError, sqlite3.Error):
            return self.reply(503)
        except (KeyError, ValueError, TypeError, AttributeError):
            return self.reply(400)
        # Acknowledge before the reader call, including when the reader is down.
        if channel:
            self.reply(200, response_type="ephemeral", text=OFFER)
        else:
            self.reply(200)
        deliver(user, channel, query)


if __name__ == "__main__":
    if len(sys.argv) == 3 and sys.argv[1] == "link":
        if not sys.stdin.isatty():
            sys.exit("Link from a private terminal.")
        link(sys.argv[2])
    elif len(sys.argv) == 1:
        required = ("SLACK_SIGNING_SECRET", "SLACK_BOT_TOKEN", "SLACK_TEAM_ID")
        for name in (*required, "FYRR_READER", "FYRR_NAMESPACE", "FYRR_TOKENS"):
            if not os.environ.get(name):
                sys.exit(f"Set {name}")
        store()
        ThreadingHTTPServer(("127.0.0.1", 8088), Handler).serve_forever()
    else:
        sys.exit("Usage: slack_bot.py [link USER_ID]")
