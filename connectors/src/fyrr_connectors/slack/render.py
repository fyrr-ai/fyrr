"""Slack text, display mentions, source metadata and message locations."""

import hashlib
import html
import json
import re
import unicodedata
from dataclasses import asdict, dataclass
from datetime import UTC, datetime, timedelta

from ..arrow import Location, Metadata, Section
from .windows import UNIT

#: How messages become documents. "2": a window's text is rendered once, so
#: a typed entity or mention is indexed as typed; every window and thread is
#: published again once.
FORMAT = "2"


class InvalidDocument(Exception):
    pass


def text(value, limit):
    if not isinstance(value, str) or "\0" in value:
        raise InvalidDocument
    try:
        if len(value.encode()) > limit:
            raise InvalidDocument
    except UnicodeError:
        raise InvalidDocument from None
    return value


def display(value):
    if not isinstance(value, str):
        return None
    try:
        return (
            " ".join("".join(c for c in value if unicodedata.category(c) != "Cc").split())
            .encode()[:512]
            .decode(errors="ignore")
            .rstrip()
            or None
        )
    except UnicodeError:
        raise InvalidDocument from None


def date(value):
    return datetime(1970, 1, 1, tzinfo=UTC) + timedelta(microseconds=value)


def mentions(body, users, channels):
    body = text(body, UNIT)
    shown = _shown(body, users, channels)
    if len(shown.encode()) > UNIT:  # Names must not make a message too long.
        shown = _shown(body, lambda user: None, {})
    return text(shown, UNIT)


def _shown(body, users, channels):
    body = re.sub(r"<@([UW][A-Z0-9]+)(?:\|[^>]+)?>", lambda m: "@" + (users(m[1]) or m[1]), body)
    # The name comes from `channels` only, never from the label in the text.
    body = re.sub(
        r"<#([CG][A-Z0-9]+)(?:\|[^>]*)?>", lambda m: "#" + channels.get(m[1], "channel"), body
    )
    body = re.sub(r"<([^<>]+)\|([^<>]+)>", r"\2 (\1)", body)
    return html.unescape(body)


@dataclass(frozen=True)
class Rendered:
    author_id: str | None
    revision: str
    metadata: Metadata
    sections: tuple[Section, ...]


def document(identity, channel, kind, anchor, messages, users, channels, limit, as_is=False):
    """The document of `messages`. With `as_is`, their bodies are taken as
    `mentions` rendered them already (a window's); otherwise each is rendered."""
    kept = []
    uri = f"{identity.url}/archives/{channel.id}/p{anchor}"
    sections: list[Section] = []
    authors: set[str] = set()
    total = 0
    for item in sorted(messages, key=lambda item: item.ts):
        if not item.eligible:
            continue
        body = item.body if as_is else mentions(item.body, users, channels)
        rendered = text(body, UNIT)
        if rendered == "":
            continue
        kept.append(item)
        author = display(item.bot_name) if item.bot else users(item.user)
        if author:
            authors.add(author)
        stamp = date(item.ts)
        total += len(rendered.encode())
        if total > limit or (kind == "window" and total > UNIT):
            raise InvalidDocument
        sections.append(
            Section(
                text=rendered,
                location=Location(
                    kind="message",
                    label=(
                        f"{identity.url}/archives/{channel.id}/p{item.ts} · "
                        f"{author or 'unknown'} · {stamp.isoformat()}"
                    ),
                    index=len(sections),
                ),
            )
        )
    if not sections:
        return None
    metadata = Metadata(
        source_uri=uri,
        source_type="slack-" + kind,
        title=f"#{channel.name} {date(anchor).isoformat()}",
        author=next(iter(authors)) if len(authors) == 1 else None,
        project=channel.name,
        team=identity.workspace,
        status="archived" if channel.archived else "active",
        created_at=date(min(m.ts for m in kept)),
        updated_at=date(max(m.edited or m.ts for m in kept)),
        connector_map={"channel_id": channel.id, "conversation_ts": str(anchor)},
    )
    # The revision covers what a section was before it could carry a vector.
    parts = [{k: v for k, v in asdict(s).items() if k != "vector"} for s in sections]
    revision = hashlib.sha256(
        json.dumps(
            [
                FORMAT,
                asdict(metadata),
                parts,
                [[m.ts, m.edited] for m in kept],
            ],
            sort_keys=True,
            default=str,
        ).encode()
    ).hexdigest()
    # Two distinct users can share a display name.
    actor = kept[0].user
    unique = all(not item.bot and item.user == actor for item in kept)
    return Rendered(actor if unique else None, revision, metadata, tuple(sections))
