"""Pure timestamp-anchored conversation windows with bounded local rebuilding."""

from collections import deque
from dataclasses import dataclass

from .feeds import WINDOW_GAP_SECONDS, timestamp

UNIT = 16 * 1024
#: The sign of a thread whose parent does not show when it last changed.
ALWAYS = 10**18


@dataclass(frozen=True)
class Message:
    ts: int
    body: object
    user: str | None
    thread: int | None
    edited: int | None
    bot: bool
    eligible: bool
    bot_name: str | None = None
    #: When the message or, for a parent, its thread last changed, as far as Slack shows it
    #: here: not when a reply was edited or deleted.
    sign: int = 0
    #: Who replied to a parent, or None if Slack does not name them all.
    repliers: tuple[str, ...] | None = ()

    @property
    def shown(self):
        """Its document has a section for it."""
        return self.eligible and self.body != ""

    @classmethod
    def parse(cls, body, bots):
        stamp = timestamp(body.get("ts"))
        if body.get("type") != "message":
            return None
        subtype = body.get("subtype")
        if subtype not in (None, "", "bot_message", "me_message", "file_share", "thread_broadcast"):
            return None
        bot = bool(body.get("bot_id") or body.get("app_id") or subtype == "bot_message")
        thread = timestamp(body["thread_ts"]) if body.get("thread_ts") else None
        replies = body.get("reply_count", 0)
        if not isinstance(replies, int) or isinstance(replies, bool) or replies < 0:
            raise ValueError("slack_reply_count_invalid")
        if replies:
            thread = stamp
        edited = body.get("edited", {})
        if not isinstance(edited, dict):
            raise ValueError("slack_edit_invalid")
        changed = timestamp(edited["ts"]) if "ts" in edited else None
        sign = max(stamp, changed or 0)
        repliers: tuple[str, ...] | None = ()
        if replies:
            latest = body.get("latest_reply")
            sign = ALWAYS if latest is None else max(sign, timestamp(latest))
            named = body.get("reply_users")
            complete = isinstance(named, list) and len(named) == body.get("reply_users_count")
            repliers = tuple(map(str, named)) if complete else None
        profile = body.get("bot_profile", {})
        content = body.get("text")
        return cls(
            stamp,
            "" if content is None else content,
            body.get("user"),
            thread,
            changed,
            bot,
            not bot or bots,
            profile.get("name") if isinstance(profile, dict) else None,
            sign,
            repliers,
        )


@dataclass(frozen=True)
class Window:
    start: int
    messages: tuple[Message, ...]

    @property
    def end(self):
        return self.messages[-1].ts


def size(message):
    if not isinstance(message.body, str) or "\0" in message.body:
        return UNIT + 1
    try:
        return len(message.body.encode()) + 2  # a separator between message units
    except UnicodeError:
        return UNIT + 1


def signs(messages):
    """When each thread that `messages` are of last showed a change in them."""
    result: dict[int, int] = {}
    for item in messages:
        if item.thread is not None:
            result[item.thread] = max(item.sign, result.get(item.thread, 0))
    return result


def merged(spans):
    """The spans, each a first and a last time, with those that overlap as one, in order."""
    result: list[list[int]] = []
    for start, end in sorted(spans):
        if result and start <= result[-1][1]:
            result[-1][1] = max(end, result[-1][1])
        else:
            result.append([start, end])
    return result


def build(messages, spans, prepare=lambda item: item, isolated=None):
    """The windows of `messages`, oldest first, each message as `prepare` returns it. A
    window keeps the start and the bounds that it has in `spans`."""
    isolated = isolated or {}
    ordered = sorted(
        (
            item
            for item in messages
            if item.eligible and (item.thread is None or item.ts in isolated)
        ),
        key=lambda item: item.ts,
    )
    ahead = deque(merged(spans))
    current: list[Message] = []
    used: set[int] = set()
    start, bytes_used = 0, 0
    for message in ordered:
        item = isolated.get(message.ts) or prepare(message)
        # Each message leaving a mixed window can publish independently.
        weight = UNIT + 1 if item.ts in isolated else size(item)
        last, begun = current[-1].ts if current else 0, 0
        while ahead and ahead[0][1] < item.ts:
            begun = ahead.popleft()[0]
        anchor = ahead[0][0] if ahead and ahead[0][0] <= item.ts else None
        if current and (
            item.ts - last > WINDOW_GAP_SECONDS * 1_000_000
            or bytes_used + weight > UNIT
            or max(begun, anchor or 0) > last  # Another span began in between.
        ):
            yield Window(start, tuple(current))
            current, bytes_used = [], 0
        if not current:
            start = item.ts if anchor is None or anchor in used else anchor
            used.add(start)
        current.append(item)
        bytes_used += weight
    if current:
        yield Window(start, tuple(current))
