"""Channel-local Slack uploads. Message edits do not describe file changes."""

import json
import re
from dataclasses import replace
from functools import partial

from .. import _http
from .._attachments import body, supported
from .._files import HTML
from .._snapshot import File
from ..arrow import Delete
from .feeds import history, timestamp, wire
from .render import date
from .windows import Message


class _SizeMismatch(Exception):
    """The download no longer matches the listed version."""


@_http.retry(_http.RetryPolicy(), lambda: ValueError("transport_failure"))
def _download(client, url, size, html, max_bytes, *, _retry):
    def read(response):
        # A login page can have status 200 and a different size from the file.
        kind = response.headers.get("Content-Type", "").partition(";")[0].strip().lower()
        disposition = response.headers.get("Content-Disposition", "").partition(";")[0]
        attached = disposition.strip().lower() == "attachment"
        web_page = kind in ("text/html", "application/xhtml+xml")
        if response.status_code == 200 and web_page and not (attached and html):
            raise ValueError("slack_response_invalid")
        if attached or response.status_code != 200:
            try:
                return body(response, _retry, size, _SizeMismatch())
            except _SizeMismatch:
                return None
        # Keep the bounded prefix for the login check even if the response overflows.
        response.raw.enforce_content_length = True
        data = bytearray()
        overflow = False
        for part in response.iter_content(64 << 10):
            remaining = max_bytes - len(data)
            data.extend(part[:remaining])
            if len(part) > remaining:
                overflow = True
                break
        # Consume each leading comment once, without backtracking into its contents.
        if re.match(
            rb"(?:\xef\xbb\xbf)?\s*(?:<!--.*?-->\s*)*+<(?:!doctype\s+html|html|form)\b",
            data,
            re.I | re.S,
        ):
            raise ValueError("slack_response_invalid")
        return bytes(data) if not overflow and len(data) == size else None

    with _http.response(client.session, "GET", url, client.token, auth=lambda r: r) as response:
        if response.status_code not in (302, 303):
            return read(response)
        target = response.headers.get("Location", "")
    if not re.fullmatch(r"https://files\.slack(?:-edge)?\.com/[^#\\\s]+", target):
        raise ValueError("invalid_download_redirect")
    with _http.session() as anonymous:
        anonymous.auth = lambda request: request
        with _http.response(anonymous, "GET", target) as response:
            return read(response)


def _shares(source, channel, messages):
    """Match the channel's own shares, including replies with no message text."""
    shares: dict[str, int] = {}

    def record(row):
        for file in _http.entries(row.get("files", []), ValueError("slack_response_invalid")):
            key = file.get("id")
            if not isinstance(key, str) or len(shares) >= _http.MAX_ENTRIES:
                raise ValueError("slack_response_invalid")
            item = Message.parse(row, source.scope.bots)
            shares.setdefault(key, 0)
            if (
                item
                and item.eligible
                and file.get("mode") != "tombstone"
                and not file.get("is_external")
            ):
                shares[key] = max(shares[key], item.ts)

    for stamp, row in messages.items():
        record(row)
        if row.get("reply_count"):
            for page in source.client.pages(
                "conversations.replies", "messages", channel=channel.id, ts=wire(stamp)
            ):
                for reply in page:
                    if reply.get("channel", channel.id) != channel.id or (
                        timestamp(reply.get("ts")) != stamp
                        and timestamp(reply.get("thread_ts")) != stamp
                    ):
                        raise ValueError("slack_thread_parent_invalid")
                    record(reply)
    return shares


def files(source, channel, messages=None):
    if not source.scope.include_attachments:
        return
    shares = None
    client, identity = source.client, source.identity
    max_bytes = min(source.context.limits.document_max_bytes, _http.MAX_RESPONSE)
    for row in client.files(channel.id):
        key, url = row["id"], row.get("url_private_download")
        if row.get("mode") not in ("hosted", "snippet") or row.get("is_external") or not url:
            continue
        if not re.fullmatch(r"F[A-Z0-9]{2,31}", key):
            raise ValueError("slack_response_invalid")
        channels = {
            c
            for field in ("channels", "groups")
            for c in _http.entries(row.get(field, []), ValueError("slack_response_invalid"), str)
        }
        if channels and channel.id not in channels:
            continue
        if shares is None:
            if messages is None:
                messages = history(client, channel, 0, client.now)
            shares = _shares(source, channel, messages)
        stamp = shares.get(key)
        if stamp == 0:
            continue
        if stamp:
            uri = f"{identity.url}/archives/{channel.id}/p{stamp}"
        else:
            # files.list can show a direct upload without a message in history.
            user = row.get("user")
            if channel.id not in channels or not re.fullmatch(r"[UW][A-Z0-9]{2,31}", user or ""):
                continue
            if not source.scope.bots and (
                row.get("display_as_bot") or source._user(user)[2] is not False
            ):
                continue
            uri = f"{identity.url}/files/{user}/{key}"
        size, name = row.get("size"), row.get("name")
        if name is None:
            name = ""
        kind = row.get("mimetype")
        if kind is None:
            kind = ""
        created = row.get("created", row.get("timestamp"))
        if (
            type(size) is not int
            or size < 0
            or type(created) is not int
            or not 0 <= created < 10**11
            or not isinstance(name, str)
            or not isinstance(kind, str)
            or "\0" in name
        ):
            raise ValueError("slack_response_invalid")
        updated = stamp or created * 1_000_000
        if source.cutoff is not None and min(created * 1_000_000, updated) < source.cutoff:
            continue
        origin = (
            "https://files.slack.com" if client.origin == "https://slack.com" else client.origin
        )
        if not isinstance(url, str) or not re.fullmatch(re.escape(origin) + r"/[^#\\\s]+", url):
            raise ValueError("invalid_download_redirect")
        kind = kind.partition(";")[0].strip().lower() or "application/octet-stream"
        version = [
            row.get(k)
            for k in ("created", "timestamp", "updated", "edit_timestamp", "version", "title")
        ]
        yield File(
            f"slack:{identity.workspace}:{channel.id}:file:{key}",
            "slack-attachment",
            uri,
            f"#{channel.name} · {name}",
            project=channel.name,
            updated_at=date(updated),
            version=json.dumps([kind, version, url.partition("?")[0]]),
            size=size if supported(name, kind) else None,
            read=partial(_download, client, url, size, name.lower().endswith(HTML), max_bytes),
        )


def changes(source):
    limits = source.context.limits
    readers = source.context.readers if source.context.permissions == "fixed" else ()
    missing = set(source.attached)
    for channel in list(source.channels.values()):
        for file in files(source, channel):
            root = file.root_id
            if file.size is None:
                source._unsupported_type += 1
                continue
            if file.size > min(limits.document_max_bytes, _http.MAX_RESPONSE):
                source._too_large += 1
                continue
            prior = source.known.get(root, "")
            if not source.context.full and file.matches(prior, readers, limits):
                missing.discard(root)
                continue
            change = file.render(readers, limits, published=prior)
            if change is None:
                source.blanks += 1
                continue
            missing.discard(root)
            if source.context.permissions == "sync":
                change = replace(change, permission_revision="fyrr:require-proof:v1")
            source.unchecked.add(channel.id)
            yield change
    # A failed or partial listing must never remove an earlier channel's files.
    for root in sorted(missing):
        yield Delete(root_id=root, source_revision="empty")
