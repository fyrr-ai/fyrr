"""Installed provider against a local Mattermost v4 API."""

from dataclasses import asdict
from types import SimpleNamespace
from urllib.parse import parse_qs, urlsplit

import pytest
from fake_http import JsonHandler, Serving

from fyrr_connectors import runtime, testkit

CHANNEL, TEAM = "c" * 26, "t" * 26
PATH = "/api/v4/channels/" + CHANNEL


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
    state = SimpleNamespace(
        channel=dict(id=CHANNEL, team_id=TEAM, type="O", name="ops", delete_at=0),
        pages=[page()],
        calls=[],
        gone={},
        second=None,
    )

    class Handler(JsonHandler):
        def do_GET(self):
            url = urlsplit(self.path)
            state.calls.append(url.path)
            if self.headers.get("Authorization") != "Bearer test-token":
                return self.send_json(401, {})
            if url.path == PATH:
                return self.send_json(200, state.channel)
            if url.path == "/api/v4/teams/" + TEAM:
                return self.send_json(200, dict(id=TEAM, name="demo"))
            if url.path == PATH + "/posts":
                query = parse_qs(url.query)
                number = int(query.pop("page")[0])
                if query == {"per_page": ["200"], "skipFetchThreads": ["true"]}:
                    result = state.pages[number]
                    if state.second is not None:
                        state.pages, state.second = state.second, None
                    return self.send_json(403 if result is None else 200, result)
            if url.path.startswith("/api/v4/posts/"):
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
    return runtime.open_connector(
        dict(
            source_id="chat",
            provider="mattermost",
            permissions="fixed",
            limits=asdict(testkit.DEFAULT_LIMITS),
            **api.config,
        ),
        revision_view=(lambda roots: known, lambda: next(chunks, [])),
    ).run(kind, "previous")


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
    parent = post(1, "parent", replies=1)
    reply = post(1002, "reply", parent["id"])
    posts = [reply, *(post(n, "字" * 100) for n in range(1001, 1, -1)), parent]
    api.pages = [
        page(
            *posts[i : i + 200],
            prev=posts[i + 200]["id"] if i + 200 < len(posts) else "",
            following=posts[i - 1]["id"] if i else "",
        )
        for i in range(0, len(posts), 200)
    ]
    api.pages[0]["posts"][parent["id"]] = parent  # Parent included outside the page's order.
    rows = [r for batch in run(api, {}) for r in batch.changes.to_pylist()]
    assert sum(r["sections"][0]["text"].count("字") for r in rows) == 100000
    assert sum(r["source_type"] == "mattermost-thread" for r in rows) == 1
    assert all(len(r["sections"][0]["text"].encode()) < 17000 for r in rows)
    api.pages[0]["prev_post_id"] = ""
    with pytest.raises(ValueError, match="mattermost_page_invalid"):
        next(run(api, {}))
    api.pages[0]["prev_post_id"] = posts[200]["id"]
    api.pages[1]["order"].pop()
    with pytest.raises(ValueError, match="mattermost_page_invalid"):
        next(run(api, {}, "reconcile"))


def test_scope_and_history_fail_closed(api):
    with pytest.raises(ValueError, match="fixed_readers_required"):
        testkit.run_sync("mattermost", "content", permissions="sync", **api.config)
    for channel_type in ("D", "G", "P", None):
        api.channel.update(type=channel_type)
        with pytest.raises(ValueError, match="mattermost_public_channel_required"):
            next(run(api, {}))
    assert set(api.calls) == {PATH}
    api.channel.update(type="O")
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
    api.gone[item["id"]] = b'{"id":"other","id":"app.post.get.app_error","status_code":404}'
    with pytest.raises(ValueError, match="mattermost_deletion_unverified"):
        next(run(api, known))
    api.gone[item["id"]] = {"id": "app.post.get.app_error", "status_code": 404}
    [delete] = run(api, known)
    assert delete.changes.to_pylist()[0]["op"] == "delete"
