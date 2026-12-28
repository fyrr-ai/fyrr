"""Anonymous reads of regular posts in selected Discourse topics."""

from collections.abc import Iterator
from datetime import UTC, datetime
from http.cookiejar import DefaultCookiePolicy

from .._delegated import PublicSnapshot
from .._html import text
from .._http import MAX_ENTRIES, entries
from .._snapshot import Document
from .._snapshot_http import client
from ..arrow import Delete
from ..connector import ListingBatch
from .config import Scope, Settings

BATCH_SIZE = 20


class Discourse(PublicSnapshot[Settings, Scope]):
    Settings = Settings
    Scope = Scope

    # A post ID does not say which topic it belongs to. If a topic supplied no
    # stream, no unseen post can safely be deleted by either kind of scan.
    _missing_stream = False

    def _deletes(self, known: dict[str, str], seen: set[str]) -> Iterator[Delete]:
        if not self._missing_stream:
            yield from super()._deletes(known, seen)

    def _deletable(self, missing: set[str]) -> Iterator[str]:
        # The confirmation walk can lose a topic too.
        if not self._missing_stream:
            yield from super()._deletable(missing)

    def listing(self, cursor: str | None) -> Iterator[ListingBatch]:
        roots = self._roots({}) | self._roots({})
        yield from self.listing_batches(cursor, sorted(roots), lambda: not self._missing_stream)

    def documents(self) -> Iterator[Document]:
        # Keep requests anonymous even if an earlier response set a session cookie.
        with client(self.context.settings.api_endpoint, {}) as api:
            api.session.cookies.set_policy(DefaultCookiePolicy(allowed_domains=()))
            seen: set[int] = set()
            readable: bool | None = None
            for topic in self.context.scope.topic_ids:
                for doc in _topic(api, topic, seen):
                    if doc is None:
                        self._missing_stream = True
                        doc = Document(
                            f"discourse:topic:{topic}",
                            "discourse-topic",
                            f"{api.origin}/t/{topic}",
                            "",
                            "\0",
                        )
                    readable = readable or self._readable(doc)
                    yield doc
            if readable is False:
                raise ValueError("discourse_topic_invalid")


def _get(api, path, params, *, single=True):
    try:
        return api.get(path, params=params)
    except ValueError as exc:
        if not single:
            raise
        if getattr(exc, "status", None) in (301, 302, 303, 307, 308, 403, 404, 410) or str(exc) in (
            "response_invalid",
            "response_limit",
        ):
            return None
        raise


def _unreadable(origin: str, topic: int, identity: int) -> Document:
    return Document(f"discourse:post:{identity}", "discourse-post", f"{origin}/t/{topic}", "", "\0")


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


def _topic(client, topic: int, seen: set[int]) -> Iterator[Document | None]:
    data = _get(client, f"/t/{topic}.json", {})
    if data is None:
        yield None
        return
    error = ValueError("discourse_topic_invalid")
    if not isinstance(data, dict) or data.keys() & {"error", "errors", "partial", "truncated"}:
        raise error
    hidden = (
        data.get("visible") is False
        or data.get("deleted_at") is not None
        or data.get("archetype") == "private_message"
    )
    identity = data.get("id", topic if hidden else None)
    if type(identity) is not int or identity != topic:
        raise error
    if hidden and "post_stream" not in data:
        yield None
        return
    if not hidden and not (
        data.get("archetype") == "regular" and data.get("visible") is True and "deleted_at" in data
    ):
        raise error
    posts = _posts(data)
    stream = data["post_stream"].get("stream")
    if not isinstance(stream, list):
        raise error
    title = data.get("title")
    if not isinstance(title, str) or not title.strip():
        title = "\0"
    count = len(stream)
    if count > MAX_ENTRIES:
        raise ValueError("document_limit")
    if not 0 < len(posts) <= count or any(type(i) is not int or not 0 < i < 2**63 for i in stream):
        raise error

    # Post numbers can have gaps, and `posts_count` leaves out the notes that a topic
    # was closed, pinned or split. Only the stream gives the complete set of IDs.
    pending = set(stream)
    if len(pending) != count or not pending.isdisjoint(seen):
        raise error
    if len(seen) + count > MAX_ENTRIES:
        raise ValueError("document_limit")
    seen.update(pending)
    yield from _documents(posts, pending, topic, None if hidden else title, client.origin)
    if hidden:
        yield None
        return
    remaining = [i for i in stream if i in pending]
    for start in range(0, len(remaining), BATCH_SIZE):
        batch = remaining[start : start + BATCH_SIZE]
        data = _get(client, f"/t/{topic}/posts.json", {"post_ids[]": batch}, single=len(batch) == 1)
        if data is None and len(batch) == 1:
            yield _unreadable(client.origin, topic, batch[0])
            continue
        posts = _posts(data)
        if len(posts) != len(batch):
            raise ValueError("discourse_stream_invalid")
        yield from _documents(posts, set(batch), topic, title, client.origin)


def _timestamp(value) -> datetime:
    try:
        stamp = datetime.fromisoformat(value)
        if stamp.tzinfo is not None:
            return stamp.astimezone(UTC)
    except (TypeError, ValueError, OverflowError):
        pass
    raise ValueError("discourse_post_invalid")


def _documents(
    posts, pending: set[int], topic: int, title: str | None, origin: str
) -> Iterator[Document]:
    error = ValueError("discourse_post_invalid")
    for post in posts:
        identity, number = post.get("id"), post.get("post_number")
        if (
            type(identity) is not int
            or identity not in pending
            or type(post.get("topic_id")) is not int
            or post["topic_id"] != topic
        ):
            raise error
        pending.remove(identity)
        if title is None:
            # Check supplied IDs even for hidden topics, without reading their content.
            continue
        if (
            type(number) is not int
            or not 0 < number < 2**63
            or type(post.get("post_type")) is not int
            or post["post_type"] not in (1, 2, 3, 4)
            or type(post.get("hidden")) is not bool
            or type(post.get("user_deleted")) is not bool
            or "deleted_at" not in post
        ):
            yield _unreadable(origin, topic, identity)
            continue
        if post["post_type"] != 1 or post["hidden"] or post["user_deleted"]:
            continue
        try:
            if post["deleted_at"] is not None:
                _timestamp(post["deleted_at"])
                continue
            updated = _timestamp(post.get("updated_at"))
            if not isinstance(post.get("cooked"), str) or not post["cooked"].strip():
                raise error
        except ValueError:
            yield _unreadable(origin, topic, identity)
            continue
        yield Document(
            root_id=f"discourse:post:{identity}",
            source_type="discourse-post",
            source_uri=f"{origin}/t/-/{topic}/{number}",
            title=title,
            text=text(post["cooked"]),
            updated_at=updated,
        )
