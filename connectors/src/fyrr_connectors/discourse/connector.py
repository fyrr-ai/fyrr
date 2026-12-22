"""Anonymous reads of regular posts in selected Discourse topics."""

from collections.abc import Iterator
from datetime import datetime
from http.cookiejar import DefaultCookiePolicy

from .._delegated import PublicSnapshot
from .._html import text
from .._http import MAX_ENTRIES, entries
from .._snapshot import Document
from .._snapshot_http import client
from .config import Scope, Settings

BATCH_SIZE = 20


class Discourse(PublicSnapshot[Settings, Scope]):
    Settings = Settings
    Scope = Scope

    def documents(self) -> Iterator[Document]:
        # Keep requests anonymous even if an earlier response set a session cookie.
        with client(self.context.settings.api_endpoint, {}) as api:
            api.session.cookies.set_policy(DefaultCookiePolicy(allowed_domains=()))
            seen: set[int] = set()
            for topic in self.context.scope.topic_ids:
                yield from _topic(api, topic, seen)


def _posts(data) -> list[dict]:
    error = ValueError("discourse_stream_invalid")
    match data:
        case {"post_stream": {"posts": posts} as stream}:
            items = entries(posts, error)
            if any(
                row.keys() & {"error", "errors", "partial", "truncated"}
                for row in (data, stream, *items)
            ):
                raise error
            return items
        case _:
            raise error


def _topic(client, topic: int, seen: set[int]) -> Iterator[Document]:
    data = client.get(f"/t/{topic}.json", params={})
    error = ValueError("discourse_topic_invalid")
    match data:
        case {
            "id": identity,
            "archetype": "regular",
            "visible": True,
            "deleted_at": None,
            "title": str(title),
            "post_stream": {"stream": list(stream)},
        } if type(identity) is int and identity == topic and title.strip():
            posts = _posts(data)
        case _:
            raise error
    count = len(stream)
    if not 0 < len(posts) <= count <= MAX_ENTRIES or any(
        type(i) is not int or not 0 < i < 2**63 for i in stream
    ):
        raise error

    # Post numbers can have gaps, and `posts_count` leaves out the notes that a topic
    # was closed, pinned or split. Only the stream gives the complete set of IDs.
    pending = set(stream)
    if len(pending) != count or not pending.isdisjoint(seen) or len(seen) + count > MAX_ENTRIES:
        raise error
    seen.update(pending)
    yield from _documents(posts, pending, topic, title, client.origin)
    remaining = [i for i in stream if i in pending]
    for start in range(0, len(remaining), BATCH_SIZE):
        batch = remaining[start : start + BATCH_SIZE]
        data = client.get(f"/t/{topic}/posts.json", params={"post_ids[]": batch})
        posts = _posts(data)
        if len(posts) != len(batch):
            raise ValueError("discourse_stream_invalid")
        yield from _documents(posts, set(batch), topic, title, client.origin)


def _timestamp(value) -> datetime:
    try:
        stamp = datetime.fromisoformat(value)
    except (TypeError, ValueError):
        raise ValueError("discourse_post_invalid") from None
    if stamp.tzinfo is None:
        raise ValueError("discourse_post_invalid")
    return stamp


def _documents(posts, pending: set[int], topic: int, title: str, origin: str) -> Iterator[Document]:
    error = ValueError("discourse_post_invalid")
    for post in posts:
        identity, number = post.get("id"), post.get("post_number")
        if (
            type(identity) is not int
            or identity not in pending
            or type(post.get("topic_id")) is not int
            or post["topic_id"] != topic
            or type(number) is not int
            or not 0 < number < 2**63
            or type(post.get("post_type")) is not int
            or post["post_type"] not in (1, 2, 3, 4)
            or type(post.get("hidden")) is not bool
            or type(post.get("user_deleted")) is not bool
            or "deleted_at" not in post
        ):
            raise error
        pending.remove(identity)
        if post["post_type"] != 1 or post["hidden"] or post["user_deleted"]:
            continue
        if post["deleted_at"] is not None:
            _timestamp(post["deleted_at"])
            continue
        if not isinstance(post.get("cooked"), str) or not post["cooked"].strip():
            raise error
        yield Document(
            root_id=f"discourse:post:{identity}",
            source_type="discourse-post",
            source_uri=f"{origin}/t/-/{topic}/{number}",
            title=title,
            text=text(post["cooked"]),
            updated_at=_timestamp(post.get("updated_at")),
        )
