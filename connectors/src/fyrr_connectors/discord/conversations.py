"""Discord public threads and time windows for messages outside threads."""

from collections.abc import Iterator
from datetime import datetime
from typing import NamedTuple

from .._snapshot import Document
from ..slack.feeds import WINDOW_GAP_SECONDS
from ..slack.windows import UNIT


class Message(NamedTuple):
    id: str
    text: str
    sent: datetime
    updated: datetime


def windows(messages: list[Message]) -> Iterator[list[Message]]:
    group: list[Message] = []
    size = 0
    for message in messages:
        weight = len(message.text.encode("utf-8", "replace")) + 2
        if group and (
            (message.sent - group[-1].sent).total_seconds() > WINDOW_GAP_SECONDS
            or size + weight > UNIT
        ):
            yield group
            group, size = [], 0
        group.append(message)
        size += weight
    if group:
        yield group


def document(channel, messages, thread=None):
    guild, parent = channel["guild_id"], channel["id"]
    anchor = messages[0].id
    if thread:
        kind, key = "thread", thread["id"]
        title = thread["name"]
        location = key
    else:
        kind, key = "window", anchor
        title = "conversation"
        location = f"{parent}/{anchor}"
    return Document(
        root_id=f"discord:{guild}:{parent}:{kind}:{key}",
        source_type="discord-" + kind,
        source_uri=f"https://discord.com/channels/{guild}/{location}",
        title=f"#{channel['name']} {title}",
        project=parent,
        text="\n\n".join(message.text for message in messages),
        updated_at=max(message.updated for message in messages),
    )
