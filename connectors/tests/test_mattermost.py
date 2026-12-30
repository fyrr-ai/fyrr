"""Installed provider against a local Mattermost v4 API."""

import json
import sys
from contextlib import contextmanager
from dataclasses import asdict
from types import SimpleNamespace
from urllib.parse import parse_qs, urlsplit

import jsonschema
import pytest
from fake_http import JsonHandler, Serving

from fyrr_connectors import ConfigError, _http, _snapshot, runtime, testkit
from fyrr_connectors.mattermost.config import Scope

CHANNEL, TEAM = "c" * 26, "t" * 26
PATH = "/api/v4/channels/" + CHANNEL
CATALOG = f"/api/v4/teams/{TEAM}/channels"


def post(n, message, root="", replies=0):
    return dict(
        id=f"{n:026d}",
        channel_id=CHANNEL,
        create_at=n,
        update_at=n,
        delete_at=0,
        message=message,
        root_id=root,
        reply_count=replies,
        type="",
    )


def page(*posts, prev="", following=""):
    return dict(
        order=[p["id"] for p in posts],
        posts={p["id"]: p for p in posts},
        prev_post_id=prev,
        next_post_id=following,
        first_inaccessible_post_time=0,
    )


@pytest.fixture
def api(monkeypatch):
    monkeypatch.setenv("MM_TOKEN", "test-token")
    with serve() as state:
        yield state


@contextmanager
def serve():
    state = SimpleNamespace(
        channel=dict(id=CHANNEL, team_id=TEAM, type="O", name="ops", delete_at=0),
        pages=[page()],
        calls=[],
        gone={},
        statuses=[],
        second=None,
        next_catalog=None,
    )

    state.channels = {CHANNEL: state.channel}
    state.catalog = [state.channel]
    state.histories = {}

    def add(key, name, kind="O"):
        channel = dict(state.channel, id=key, name=name, type=kind)
        state.channels[key] = channel
        state.catalog.append(channel)
        state.histories[key] = [page(dict(post(1, name), channel_id=key))]
        return channel

    state.add = add

    class Handler(JsonHandler):
        def do_POST(self):
            assert self.path == "/fake/request_log"
            self.send_json(200, {"result": state.calls})

        def do_GET(self):
            url = urlsplit(self.path)
            state.calls.append(self.path)
            if self.headers.get("Authorization") != "Bearer test-token":
                return self.send_json(401, {})
            if url.path == CATALOG:
                query = parse_qs(url.query)
                start = int(query["page"][0]) * 200
                assert query["per_page"] == ["200"]
                channels = state.catalog[start : start + 200]
                if state.next_catalog is not None:
                    state.catalog, state.next_catalog = state.next_catalog, None
                return self.send_json(200, channels)
            key = url.path.split("/")[4]
            if url.path == "/api/v4/channels/" + key:
                if key not in state.channels:
                    return self.send_json(404, {})
                return self.send_json(200, state.channels[key])
            if url.path == "/api/v4/teams/" + TEAM:
                return self.send_json(200, dict(id=TEAM, name="demo"))
            if url.path == f"/api/v4/channels/{key}/posts":
                query = parse_qs(url.query)
                number = int(query.pop("page")[0])
                if query == {"per_page": ["200"], "skipFetchThreads": ["true"]}:
                    result = state.histories.get(key, state.pages)[number]
                    if isinstance(result, int):
                        return self.send_json(result, {}, {"Retry-After": "0"})
                    if key == CHANNEL and state.second is not None:
                        state.pages, state.second = state.second, None
                    return self.send_json(403 if result is None else 200, result)
            if url.path.startswith("/api/v4/posts/"):
                if state.statuses:
                    return self.send_json(state.statuses.pop(0), {}, {"Retry-After": "0"})
                return self.send_json(404, state.gone.get(url.path.split("/")[-1], {}))
            self.send_json(400, {})

    with Serving(Handler) as server:
        state.origin = server.endpoint
        state.config = dict(
            settings={"api_endpoint": server.endpoint, "token": {"env": "MM_TOKEN"}},
            scope={"channel_id": CHANNEL},
            readers=["grp:ops"],
        )
        yield state


def run(api, known, kind="content"):
    chunks = iter([list(known.items())])
    api.connector = runtime.open_connector(
        dict(
            source_id="chat",
            provider="mattermost",
            permissions="fixed",
            limits=asdict(testkit.DEFAULT_LIMITS),
            **api.config,
        ),
        revision_view=(lambda roots: known, lambda: next(chunks, [])),
    )
    return api.connector.run(kind, "previous")


def test_channel(api):
    parent = post(2, "修正", replies=1)
    reply = post(900000, "🦊", parent["id"])
    other = post(600003, "gone")
    api.pages = [page(reply, other, post(300001, "pět"), parent, post(1, "start"))]
    result = testkit.run_sync("mattermost", "content", **api.config)
    docs = result.documents[0]["body"]["changes"]
    assert len(docs) == 3
    window, last, thread = sorted(docs, key=lambda row: row["metadata"]["updated_at"])
    assert window["sections"][0]["text"].endswith("start\n\npět")
    assert thread["sections"][0]["text"].endswith("修正\n\n🦊")
    for doc, anchor, kind in [(thread, parent, "thread"), (last, other, "window")]:
        assert doc["readers"] == ["grp:ops"]
        assert doc["metadata"]["source_type"] == "mattermost-" + kind
        assert doc["metadata"]["source_uri"] == api.origin + "/demo/pl/" + anchor["id"]
    known = {row["root_id"]: row["source_revision"] for row in docs}
    api.calls.clear()
    assert not [r for batch in run(api, known) for r in batch.changes.to_pylist()]
    assert len(api.calls) == 4
    reply.update(message="edited", update_at=910000)
    api.pages = [page(reply, post(300001, "pět"), parent, post(1, "start"))]
    api.gone[other["id"]] = {"id": "app.post.get.app_error", "status_code": 404}
    api.calls.clear()
    edit, delete = [r for batch in run(api, known) for r in batch.changes.to_pylist()]
    assert len(api.calls) == 9
    assert edit["root_id"] == thread["root_id"] and edit["sections"][0]["text"].endswith("edited")
    assert (delete["op"], delete["root_id"]) == ("delete", last["root_id"])
    [listing] = run(api, known, "reconcile")
    assert listing.complete and set(listing.root_ids) == known.keys() - {last["root_id"]}


def test_paged_history(api):
    parent = post(2, "parent", replies=1)
    reply = post(20001, "reply", parent["id"])
    posts = [reply, *(post(n, "字" * 100) for n in range(20000, 2, -1)), parent]
    api.pages = [
        page(
            *posts[i : i + 200],
            prev=posts[i + 200]["id"] if i + 200 < len(posts) else "",
            following=posts[i - 1]["id"] if i else "",
        )
        for i in range(0, len(posts), 200)
    ]
    api.pages.append(page())
    api.pages[0]["posts"][parent["id"]] = parent  # Parent included outside the page's order.
    rows = [r for batch in run(api, {}) for r in batch.changes.to_pylist()]
    assert sum(r["sections"][0]["text"].count("字") for r in rows) == 1999800
    assert sum(r["source_type"] == "mattermost-thread" for r in rows) == 1
    assert all(len(r["sections"][0]["text"].encode()) < 17000 for r in rows)
    assert sum(path.startswith(PATH + "/posts?") for path in api.calls) == 101
    assert any(r["sections"][0]["text"].endswith("parent\n\nreply") for r in rows)
    api.config["scope"] = dict(team_id=TEAM, include=["*"])
    assert [r for batch in run(api, {}) for r in batch.changes.to_pylist()] == rows
    api.config["scope"] = dict(channel_id=CHANNEL)
    api.pages[0]["prev_post_id"] = ""
    with pytest.raises(ValueError, match="mattermost_page_invalid"):
        next(run(api, {}))
    api.pages[0]["prev_post_id"] = posts[200]["id"]
    api.pages[1]["order"].pop()
    with pytest.raises(ValueError, match="mattermost_page_invalid"):
        next(run(api, {}, "reconcile"))

    posts = {n: post(n, str(n)) for n in range(204, 0, -1)}
    first = page(*list(posts.values())[:200], prev=posts[4]["id"])
    api.pages = [first, page(posts[4], posts[3], posts[2], posts[1], following=posts[5]["id"])]
    [batch] = run(api, {})
    [window] = batch.changes.to_pylist()
    known = {window["root_id"]: window["source_revision"]}
    # Post 4 is missing and one cursor skips a neighbour with a distinct timestamp.
    for older, newer in ((2, 5), (3, 6)):
        first["prev_post_id"] = posts[older]["id"]
        api.pages[1] = page(posts[3], posts[2], posts[1], following=posts[newer]["id"])
        with pytest.raises(ValueError, match="mattermost_page_invalid"):
            next(run(api, known))


def test_scope_and_history_fail_closed(api):
    with pytest.raises(ValueError, match="fixed_readers_required"):
        testkit.run_sync("mattermost", "content", permissions="sync", **api.config)
    for channel_type, deleted in (("D", 0), ("G", 0), ("P", 0), (None, 0), ("O", 1)):
        api.channel.update(type=channel_type, delete_at=deleted)
        with pytest.raises(ValueError, match="mattermost_public_channel_required"):
            next(run(api, {}))
    assert set(api.calls) == {PATH}
    api.channel.update(type="O", delete_at=0)
    item = post(1, "hello")
    api.pages = [page(item)]
    [batch] = run(api, {})
    [row] = batch.changes.to_pylist()
    known = {row["root_id"]: row["source_revision"]}
    for kind in ("content", "reconcile"):
        for bad, error in [
            (None, "http_failure"),
            (page(), "mattermost_deletion_unverified"),
            (dict(page(), first_inaccessible_post_time=False), "mattermost_page_invalid"),
            (dict(page(), first_inaccessible_post_time=1), "mattermost_page_invalid"),
            (dict(page(), prev_post_id=item["id"]), "mattermost_page_invalid"),
            (dict(page(item), posts={}), "mattermost_page_invalid"),
            (page(item, item), "mattermost_page_invalid"),
            (page(dict(item, channel_id=TEAM)), "mattermost_post_invalid"),
            (page(dict(item, message=None)), "mattermost_post_invalid"),
            (page(dict(item, reply_count=1)), "mattermost_thread_incomplete"),
            (page(post(2, "orphan", item["id"])), "mattermost_thread_incomplete"),
        ]:
            api.pages = [bad]
            with pytest.raises(ValueError, match=f"^{error}$"):
                next(run(api, known, kind))
        api.pages, api.second = [page()], [None]
        with pytest.raises(ValueError, match="http_failure"):
            next(run(api, known, kind))
    api.pages = [page()]
    api.gone[item["id"]] = {"id": "other", "status_code": 404}
    with pytest.raises(ValueError, match="mattermost_deletion_unverified"):
        next(run(api, known))
    api.gone[item["id"]] = b'{"id":"other","id":"app.post.get.app_error","status_code":404}'
    with pytest.raises(ValueError, match="mattermost_deletion_unverified"):
        next(run(api, known))
    api.gone[item["id"]] = {"id": "app.post.get.app_error", "status_code": 404}
    api.statuses = [429]
    [delete] = run(api, known)
    assert delete.changes.to_pylist()[0]["op"] == "delete"


def test_post_types(api):
    types = ("", "me", "slack_attachment", "system_join_channel", "burn_on_read")
    messages = [dict(post(i, kind or "plain"), type=kind) for i, kind in enumerate(types, 1)]
    api.pages = [page(*reversed(messages))]
    [batch] = run(api, {})
    [window] = batch.changes.to_pylist()
    assert window["sections"][0]["text"].split("\n\n")[1:] == ["plain", "me", "slack_attachment"]
    messages[0]["reply_count"] = 4
    for message in messages[1:]:
        message["root_id"] = messages[0]["id"]
    [batch] = run(api, {})
    [thread] = batch.changes.to_pylist()
    assert thread["sections"][0]["text"].split("\n\n")[1:] == ["plain", "me", "slack_attachment"]


def test_equal_timestamps_across_pages(api):
    posts = [post(n, "字") for n in range(210, 0, -1)]
    # Cursor lookups use strictly earlier/later timestamps, skipping all three ties.
    for i in (198, 199):
        posts[i]["create_at"] = posts[200]["create_at"]
    api.pages = [
        page(*posts[:200], prev=posts[201]["id"]),
        page(*posts[200:], following=posts[197]["id"]),
    ]
    [batch] = run(api, {})
    [window] = batch.changes.to_pylist()
    assert window["sections"][0]["text"].count("字") == 210
    # When all remaining posts are tied there is no strictly older cursor.
    api.pages = [page(*posts[:200]), page(posts[200], following=posts[197]["id"])]
    [batch] = run(api, {})
    [window] = batch.changes.to_pylist()
    assert window["sections"][0]["text"].count("字") == 201


@pytest.mark.parametrize("failure", ["forbidden", "inconsistent", "duplicate"])
def test_failed_read_emits_no_partial_window(api, failure):
    first, second, last = post(1, "amber"), post(2, "blue"), post(500000, "green")
    api.pages = [page(last, second, first)]
    [batch] = run(api, {})
    known = {r["root_id"]: r["source_revision"] for r in batch.changes.to_pylist()}
    if failure == "forbidden":
        api.pages, api.statuses = [page(first)], [403]
        error = "http_failure"
    elif failure == "inconsistent":
        api.pages, api.second = [page(last, first)], [page(last, second, first)]
        error = "mattermost_history_changed"
    else:
        raw = json.dumps(page(last, second, first)).replace('"amber"', '"amber","message":""')
        api.pages = [raw.encode()]
        error = "response_invalid"
    with pytest.raises(ValueError, match=f"^{error}$"):
        next(run(api, known))
    assert not api.statuses
    if failure == "duplicate":
        with pytest.raises(ValueError, match="response_invalid"):
            next(run(api, known, "reconcile"))


def test_team_channels(api):
    private, direct, group = ("p" * 26, "d" * 26, "g" * 26)
    api.pages = [page(post(1, "ops"))]
    api.add(private, "ops-private", "P")
    api.add(direct, "ops-direct", "D")
    api.add(group, "ops-group", "G")
    api.add("r" * 26, "random")
    api.add("s" * 26, "social-lunch")
    api.add("a" * 26, "archived")["delete_at"] = 1
    scope = api.config["scope"] = dict(team_id=TEAM, include=["*"], exclude=["random", "social-*"])

    [first] = run(api, {})
    [row] = first.changes.to_pylist()
    assert row["project"] == "ops"
    known = {row["root_id"]: row["source_revision"]}
    assert [urlsplit(p).path for p in api.calls if "/posts?" in p] == [PATH + "/posts"]

    # The new channel is on the second page, after excluded public channels.
    for index in range(200 - len(api.catalog)):
        api.add(f"{index:026d}", f"social-{index}")
    new = "n" * 26
    api.add(new, "ops-new")
    [batch] = run(api, known)
    assert [r["project"] for r in batch.changes.to_pylist()] == ["ops-new"]
    scope.update(include=["ops*", CHANNEL], exclude=[new])
    [batch] = run(api, {})
    assert [r["project"] for r in batch.changes.to_pylist()] == ["ops"]
    api.catalog.remove(api.channels[private])
    scope.update(include=[private, CHANNEL], exclude=["ops"])
    [batch] = run(api, {})
    [secret] = batch.changes.to_pylist()
    assert secret["project"] == "ops-private"
    api.channels[private]["team_id"] = CHANNEL
    with pytest.raises(ValueError, match="mattermost_channels_invalid"):
        next(run(api, known))
    # A formerly readable private ID can now be hidden by a 404.
    del api.channels[private]
    scope.update(exclude=[])
    [batch] = run(api, {secret["root_id"]: secret["source_revision"]})
    assert [r["project"] for r in batch.changes.to_pylist()] == ["ops"]
    assert api.connector._unread_counts() == {"not_found": 1}

    for key in (direct, group, "ops-private", "typo*", "x" * 26):
        scope.update(include=["*", key], exclude=[])
        with pytest.raises(ValueError, match="mattermost_channels_invalid"):
            next(run(api, known))
        assert not any(f"/api/v4/channels/{key}/posts?" in p for p in api.calls)


def test_private_id_matches_public_name(api):
    private = "p" * 26
    api.catalog.remove(api.add(private, "staff", "P"))
    api.config["scope"] = dict(team_id=TEAM, include=["*", private])
    [batch] = run(api, {})
    [secret] = batch.changes.to_pylist()
    known = {secret["root_id"]: secret["source_revision"]}

    api.add("n" * 26, private)
    rows = [r for batch in run(api, known) for r in batch.changes.to_pylist()]
    assert [(r["op"], r["project"]) for r in rows] == [("upsert", private)]
    [public] = rows
    [listing] = run(api, known, "reconcile")
    assert listing.complete and set(listing.root_ids) == {*known, public["root_id"]}


def test_team_fail_closed(api, monkeypatch):
    known = {f"mattermost:{CHANNEL}:window:{1:026d}": "old"}
    team = dict(team_id=TEAM, include=["*"])
    monkeypatch.setattr(_http.time, "sleep", lambda _: None)
    for bad in (
        {},
        {"team_id": TEAM},
        {"include": ["*"]},
        dict(team, include=[]),
        dict(team, channel_id=CHANNEL),
        dict(team, team_id=TEAM + "\n"),
        dict(team, include=[""]),
        dict(team, include=["[abc]"]),
        dict(team, exclude=["x" * 129]),
        dict(team, exclude=["ops/foo"]),
    ):
        with pytest.raises(ConfigError):
            Scope.parse(bad)
        with pytest.raises(jsonschema.ValidationError):
            jsonschema.validate(bad, Scope.json_schema())
    jsonschema.validate(dict(team, include=["ops-pět"]), Scope.json_schema())
    for kind in ("content", "reconcile"):
        for bad in ("unknown", "*"):
            api.config["scope"] = dict(team, exclude=[bad])
            with pytest.raises(ValueError, match="mattermost_channels_invalid"):
                next(run(api, known, kind))
        api.config["scope"] = team
        for catalog in (
            [],
            [api.channel] * 2,
            [dict(api.channel, team_id=CHANNEL)],
            [dict(api.channel, type=None)],
            [dict(api.channel, delete_at=False)],
        ):
            api.catalog = catalog
            with pytest.raises(ValueError, match="mattermost_channels_invalid"):
                next(run(api, known, kind))
        api.catalog = [api.channel]
        for status, error in (
            (401, "http_failure"),
            (429, "rate_limited"),
            (503, "transient_failure"),
        ):
            api.pages = [status]
            with pytest.raises(ValueError, match=error):
                next(run(api, known, kind))

    news = api.add("n" * 26, "news")
    for kind in ("content", "reconcile"):
        # An empty channel disappears between walks. Document IDs alone agree.
        api.pages = [page()]
        api.catalog, api.next_catalog = [api.channel, news], [news]
        with pytest.raises(ValueError, match="mattermost_history_changed"):
            next(run(api, known, kind))
        api.catalog, api.pages = [api.channel, news], [page(post(1, "edited"))]
        with monkeypatch.context() as patch:
            patch.setattr(_snapshot, "MAX_ENTRIES", 1)
            with pytest.raises(ValueError, match="document_limit"):
                next(run(api, known, kind))
        with monkeypatch.context() as patch:
            patch.setattr(_http, "MAX_PAGES", 6)  # One walk fits, confirmation does not.
            with pytest.raises(ValueError, match="request_limit"):
                next(run(api, known, kind))


@pytest.mark.parametrize(
    "failure,reason",
    [
        (403, "forbidden"),
        (404, "not_found"),
        (500, "transient_failure"),
        ("shift", "transient_failure"),
        ("same-window", "transient_failure"),
        ("new-window", "transient_failure"),
    ],
)
def test_unread_channel(api, monkeypatch, failure, reason):
    monkeypatch.setattr(_http.time, "sleep", lambda _: None)
    api.config["scope"] = dict(team_id=TEAM, include=["*"])
    api.pages = [page(post(500000, "keep"), post(1, "old"))]
    live = api.add("l" * 26, "live")["id"]
    old = dict(post(400000, "delete"), channel_id=live)
    api.histories[live] = [page(old, dict(post(1, "original"), channel_id=live))]
    gone = api.add("x" * 26, "gone")
    [initial] = run(api, {})
    known = {r["root_id"]: r["source_revision"] for r in initial.changes.to_pylist()}
    stale, keep, healthy, deleted, removed = sorted(known)
    api.catalog.remove(gone)
    api.gone[old["id"]] = {"id": "app.post.get.app_error", "status_code": 404}
    new = dict(post(900000, "added"), channel_id=live)
    added = f"mattermost:{live}:window:{new['id']}"
    api.histories[live] = [page(new, dict(post(1, "edited"), channel_id=live))]
    full = page(*(post(n, "partial") for n in range(201, 1, -1)), prev=post(1, "")["id"])
    changed = post(1, "changed")
    if isinstance(failure, int):
        cases = [([failure], None), ([full, failure], None), ([page(changed)], [full, failure])]
    elif failure == "shift":
        # A new post pushed the last post of the first page onto the next.
        shifted = page(post(2, "partial"), changed, following=post(3, "")["id"])
        cases = [([full, shifted], None), ([page(changed)], [full, shifted])]
    else:
        late = post(2 if failure == "same-window" else 600000, "late")
        cases = [([page(changed)], [page(late, changed)])]
    for pages, second in cases:
        for kind in ("content", "reconcile"):
            api.pages, api.second = pages, second
            api.calls.clear()
            batches = list(run(api, known, kind))
            assert api.connector._unread_counts() == {reason: 1}
            assert sum(p.startswith(CATALOG) for p in api.calls) == 2
            if kind == "content":
                assert [
                    (r["op"], r["root_id"]) for b in batches for r in b.changes.to_pylist()
                ] == [
                    ("upsert", healthy),
                    ("upsert", added),
                    ("delete", deleted),
                    ("delete", removed),
                ]
            else:
                [listing] = batches
                assert listing.complete and set(listing.root_ids) == {stale, keep, healthy, added}


if __name__ == "__main__":
    with serve() as state:
        parent = post(1, "question", replies=1)
        state.pages = [page(post(3, "update"), post(2, "reply", parent["id"]), parent)]
        print(json.dumps({"endpoint": state.origin}), flush=True)
        sys.stdin.read()
