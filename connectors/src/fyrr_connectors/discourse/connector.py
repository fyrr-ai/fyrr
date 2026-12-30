"""Regular posts in selected Discourse topics or categories."""

from collections.abc import Iterator
from contextlib import contextmanager
from datetime import UTC, datetime
from http.cookiejar import DefaultCookiePolicy
from typing import TypeVar

from .._delegated import PublicSnapshot
from .._html import text
from .._http import MAX_ENTRIES, entries
from .._snapshot import Document, Snapshot
from .._snapshot_http import client
from ..arrow import Delete
from ..connector import ListingBatch
from .categories import categories, positive_id, uncategorized
from .config import Scope, Settings

BATCH_SIZE = 20
ForumSettings = TypeVar("ForumSettings", bound=Settings)


class Forum(Snapshot[ForumSettings, Scope]):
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

    @contextmanager
    def _client(self):
        with client(self.context.settings.api_endpoint, {}) as api:
            # A session cookie must never supply or override the configured identity.
            api.session.cookies.set_policy(DefaultCookiePolicy(allowed_domains=()))
            yield api

    def documents(self) -> Iterator[Document]:
        with self._client() as api:
            scope = self.context.scope
            if scope.categories is not None:
                docs = _latest(api, scope.categories)
            else:
                assert scope.topic_ids is not None
                docs = self._topics(api, scope.topic_ids)
            readable: bool | None = None
            for doc in docs:
                readable = readable or self._readable(doc)
                yield doc
            if readable is False:
                raise ValueError("discourse_topic_invalid")

    def _topics(self, api, topics: list[int]) -> Iterator[Document]:
        seen: set[int] = set()
        for topic in topics:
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
                yield doc


class Discourse(Forum[Settings], PublicSnapshot[Settings, Scope]):
    Settings = Settings


def _latest(api, paths: list[str]) -> Iterator[Document]:
    selected = categories(api, paths, authenticated="Api-Key" in api.session.headers)
    checked_site = False
    before = None
    while True:
        params: dict[str, int] = {} if before is None else {"before": before}
        data = api.get("/posts.json", params=params)
        error = ValueError("invalid_page")
        if not isinstance(data, dict) or data.keys() != {"latest_posts"}:
            raise error
        posts = entries(data["latest_posts"], error)
        if len(posts) > 50 or (not posts and before is None):
            raise error
        # Even a short page needs an explicit end before we can confirm deletions.
        if not posts:
            return
        for post in posts:
            identity = positive_id(post.get("id"))
            if before is not None and identity >= before:
                raise error
            before = identity
            # Discourse sets truncated on the excerpt. We read the full cooked body.
            if post.keys() & {"error", "errors", "partial"}:
                raise error
            if (
                post.get("archetype", "regular") != "regular"
                or post.get("topic_archetype", "regular") != "regular"
            ):
                continue
            category = positive_id(post.get("category_id"))
            if category not in selected:
                if checked_site:
                    raise error
                selected[category] = uncategorized(api, category, "*" in paths)
                checked_site = True
            if selected[category]:
                topic = positive_id(post.get("topic_id"))
                title = _title(post.get("topic_title"))
                yield from _documents([post], {identity}, topic, title, api.origin)


def _get(api, path, params, *, single=True):
    try:
        return api.get(path, params=params)
    except ValueError as exc:
        if not single or "Api-Key" in api.session.headers:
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


def _title(value) -> str:
    return value if isinstance(value, str) and value.strip() else "\0"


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
    title = _title(data.get("title"))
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
