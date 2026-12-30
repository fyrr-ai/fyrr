"""The fake Notion over HTTP: what `fyrr writer sync` talks to on real S3.

Nothing replaces `client.session` here: the connector's own session, token
and headers go over a socket.
"""

import socket
import threading
from collections.abc import Iterator
from datetime import timedelta
from typing import Any

import pytest
import requests
from fake_http import check_source
from fake_notion import FakeNotion, FakeServer, block, ident
from notion_kit import Index, text

from fyrr_connectors import _http
from fyrr_connectors.config import ConfigError
from fyrr_connectors.notion import client
from fyrr_connectors.notion.client import ApiError
from fyrr_connectors.notion.config import Settings


@pytest.fixture
def server(monkeypatch: pytest.MonkeyPatch) -> Iterator[FakeServer]:
    world = FakeNotion()
    world.user("ada", "Ada Example")
    world.page("root", title="Handbook")
    monkeypatch.setattr(client.time, "sleep", world.sleeps.append)
    monkeypatch.setattr(client, "MIN_INTERVAL_SECONDS", 0.0)
    with FakeServer(world) as served:
        monkeypatch.setenv("FYRR_TEST_NOTION_TOKEN", world.token)
        yield served


@pytest.fixture
def remote(server: FakeServer) -> Index:
    index = Index(server.world)
    index.settings["api_endpoint"] = server.endpoint
    return index


def _call(server: FakeServer, call: str, /, **arguments: Any) -> Any:
    response = requests.post(f"{server.endpoint}/fake/{call}", json=arguments, timeout=10)
    assert response.status_code == 200, response.text
    return response.json()["result"]


def test_a_sync_runs_over_http_with_the_connectors_own_session(
    server: FakeServer, remote: Index
) -> None:
    world = server.world
    world.page("plan", "root", blocks=[block("heading_1", "Plan"), block("paragraph", "Ship.")])
    world.database("tasks", "root")
    for number in range(3):
        world.row(f"task-{number}", "tasks", title=f"Task {number}")
    seen = remote.sync()
    assert sorted(seen) == ["plan", "task-0", "task-1", "task-2"]
    assert text(seen["plan"]) == "plan\n\n# Plan\n\nShip."
    assert seen["plan"]["metadata"]["author"] == "Ada Example"
    assert remote.listing() == ["plan", "root", "task-0", "task-1", "task-2"]
    assert remote.sync() == {}


@pytest.mark.parametrize("capped_search", [False, True])
def test_query_windows_keep_every_row_at_the_cutoff(
    server: FakeServer, remote: Index, capped_search: bool
) -> None:
    world = server.world
    world.database("tasks", "root")
    rows = [world.row(f"task-{i}", "tasks") for i in range(9)]
    world.hidden.update(world.pages)
    for i in (3, 6):
        world.pages[rows[i + 1]]["created"] = world.pages[rows[i]]["created"]

    # The same two-entry pages without a cutoff give the reference revisions.
    reference = Index(world, settings=remote.settings)
    reference.sync()
    assert list(reference.revisions) == rows
    assert len(world.requests) == 29
    query = {"sorts": [{"timestamp": "created_time", "direction": "ascending"}], "page_size": 100}
    assert [body for _, path, body in world.requests if path.endswith("/query")] == [
        query,
        *(query | {"start_cursor": str(i)} for i in (2, 4, 6, 8)),
    ]
    world.requests.clear()
    if capped_search:
        # Search sees only four hints, in opposite orders for content and reconcile.
        world.hidden.clear()
    world.query_limit = 4
    remote.limits["max_rows"] = 1
    remote.sync()
    assert [change["root_id"] for batch in remote.batches for change in batch.values()] == rows
    assert remote.revisions == reference.revisions
    assert world.count("/query$") == 6
    assert world.count("/search$") == (3 if capped_search else 2)
    world.requests.clear()
    assert remote.listing() == ["root", *(f"task-{i}" for i in range(9))]
    assert world.count("/search$") == (2 if capped_search else 1)
    assert world.count("/pages/") == 2  # Only the root needed a lookup by ID.


def test_workspace_discovery_and_deletion_checks(server: FakeServer, remote: Index) -> None:
    world = server.world
    remote.roots = ["*"]
    world.page("later", blocks=[block("paragraph", "Shared later.")])
    world.unshare("later")
    world._clock += 600  # Sharing an old page does not advance its edit stamp.
    world.page("root", blocks=[block("paragraph", "Keep me.")])
    world.page("gone", blocks=[block("paragraph", "Withdraw me.")])
    world.page("trash", blocks=[block("paragraph", "Trash me.")])
    assert sorted(remote.sync()) == ["gone", "root", "trash"]
    world.share("later")
    assert list(remote.sync()) == ["later"]
    world.unshare("gone")
    world.trash("trash")
    before = remote.revisions.copy()
    remote.limits["max_rows"] = 1
    for kind in ("content", "reconcile"):
        world.fail(lambda path, args: path == "/v1/search" and "start_cursor" in args, 400)
        parts = []
        with pytest.raises(ApiError):
            parts.extend(remote.run(kind, remote.cursor))
        assert not parts and remote.revisions == before

    world.hidden.update(world.pages)
    world.requests.clear()
    world.fail(lambda path, _: path == f"/v1/blocks/{ident('root')}/children", 404)
    assert remote.sync() == {}
    assert remote.listing() == ["later", "root"]
    for page_id in before:
        assert f"/v1/pages/{page_id}" in world.paths()

    # A directly shared child can be opened even when its parent cannot.
    world.page("parent")
    world.hidden.add(ident("parent"))
    world.fail(lambda path, _: path == f"/v1/pages/{ident('parent')}", 404, times=10)
    world.page("shared", "parent", blocks=[block("paragraph", "Shared.")])
    assert remote.sync()["shared"]["metadata"]["project"] == "shared"


def test_workspace_excludes_subtrees_on_walk_search_and_recheck(
    server: FakeServer, remote: Index
) -> None:
    world = server.world
    remote.roots = ["*"]
    secret = world.page("secret", "root", blocks=[block("paragraph", "Private.")])
    world.page("child", "secret", blocks=[block("paragraph", "Private too.")])
    world.database("wiki", "child")
    world.database("nested", "wiki")
    world.row("record", "nested")
    world.page("leaf", "record", blocks=[block("paragraph", "Private leaf.")])
    world.page("outside", blocks=[block("paragraph", "Separate root.")])
    world.database("public", "root")
    world.row("visible", "public")
    world.row("hidden", "public")
    world.page("below-row", "hidden", blocks=[block("paragraph", "Hidden.")])
    remote.exclude = [
        f"https://app.notion.com/p/HR-{secret.replace('-', '')}",
        ident("hidden"),
        ident("outside"),
    ]
    world.hidden.add(ident("root"))  # Follow the row up to an unlisted root.
    world.page_size = 100
    assert check_source(
        "notion", remote.settings, {"root_pages": ["*"], "exclude": remote.exclude}
    ) == {"t": "done", "count": 1}
    seen = remote.sync()
    assert list(seen) == ["visible"]
    assert seen["visible"]["metadata"]["project"] == "Handbook"
    world.page("leaf", blocks=[block("paragraph", "Edited.")])
    world.page("visible", blocks=[block("paragraph", "Also edited.")])
    assert list(remote.sync()) == ["visible"]
    remote.revisions.update({node: "published" for node in world.pages})
    assert remote.listing() == ["root", "visible"]
    assert world.count(f"/data_sources/{ident('wiki#0')}/query$") == 0
    for name in ("secret", "child", "record", "leaf", "hidden", "below-row", "outside"):
        assert not world.count(f"/blocks/{ident(name)}/children$")


def test_a_wrong_token_is_refused_and_fails_the_sync(server: FakeServer, remote: Index) -> None:
    server.world.token = "rotated"
    with pytest.raises(ApiError) as caught:
        remote.sync()
    assert caught.value.status == 401
    assert server.world.requests == [] and remote.cursor is None
    headers = {"Authorization": "Bearer rotated"}
    plain = requests.get(f"{server.endpoint}/v1/pages/{ident('root')}", headers=headers, timeout=10)
    assert plain.json()["code"] == "missing_version"


def test_an_injected_fault_reaches_the_connector(server: FakeServer, remote: Index) -> None:
    server.world.page("plan", "root", blocks=[block("paragraph", "Ship it.")])
    children = f"/blocks/{ident('plan')}/children$"
    _call(server, "fail", match={"path": "/search$"}, status=429, times=2, retry_after="0")
    _call(server, "fail", match={"path": children}, status=400, code="validation_error")
    assert remote.sync()["plan"]["sections"] == [{"text": "\0"}]
    assert len(server.world.sleeps) == 2
    paged = {"path": "/search$", "arguments": {"sort": "descending"}}
    assert len(_call(server, "requests", match=paged)) >= 2
    assert _call(server, "requests", match={"path": "/search$", "arguments": {"no": "x"}}) == []


def test_check_refused_connection(remote: Index) -> None:
    with socket.socket() as unused:
        unused.bind(("127.0.0.1", 0))
        remote.settings["api_endpoint"] = f"http://127.0.0.1:{unused.getsockname()[1]}"
        assert check_source("notion", remote.settings, {"root_pages": [ident("root")]}) == {
            "t": "failed",
            "cause": "other",
            "code": "transport_failure",
        }


@pytest.mark.parametrize("progress", [False, True])
def test_check_timeout(server: FakeServer, remote: Index, monkeypatch, progress) -> None:
    monkeypatch.setattr(_http, "CHECK_SECONDS", 0.5)
    server.holds.hold(lambda path, _: ident("stalled") in path)
    roots = [ident("root"), ident("stalled")] if progress else [ident("stalled")]
    reply = check_source("notion", remote.settings, {"root_pages": roots})
    assert server.holds.parked() == 1
    assert reply == (
        {"t": "limited", "count": 1}
        if progress
        else {
            "t": "failed",
            "cause": "other",
            "code": "source_check_timeout",
        }
    )


def test_a_parked_request_waits_for_its_release(server: FakeServer, remote: Index) -> None:
    server.world.page("plan", "root", blocks=[block("paragraph", "Ship it.")])
    _call(server, "hold", match={"path": f"/blocks/{ident('plan')}/children$"})
    done: list[dict[str, Any]] = []
    sync = threading.Thread(target=lambda: done.append(remote.sync()))
    sync.start()
    while not _call(server, "parked"):
        sync.join(0.01)
        assert sync.is_alive()
    # Notion changes while the page is being read: the watermark is older.
    _call(server, "page", name="later", parent="root", blocks=[block("paragraph", "Later.")])
    assert not done
    _call(server, "release")
    sync.join(30)
    assert sorted(done[0]) == ["later", "plan"] and _call(server, "parked") == 0
    assert remote.sync() == {}


def test_verified_personal_pages(
    server: FakeServer, remote: Index, monkeypatch: pytest.MonkeyPatch
) -> None:
    personal = FakeNotion()
    personal.token = "synthetic-personal"
    personal.user("ada", "Ada Example")
    personal.page("root", title="Handbook")
    other = FakeNotion()
    other.token = "synthetic-other"
    other.user("ada", "Ada Example")
    other.page("root", title="Handbook")
    for world in (server.world, personal, other):
        for name in ("bonus", "plan"):
            world.page(name, "root", blocks=[block("paragraph", "Příliš 🦊" * 300)])
    personal.unshare("bonus")
    other.unshare("plan")
    owner = {"type": "user", "user": {"id": ident("ada")}}
    original = server.api
    owner_checks = []

    def serve(method, path, arguments, headers):
        if path == "/v1/users/me":
            owner_checks.append(path)
        if headers["Authorization"] == f"Bearer {other.token}":
            account = {"type": "user", "user": {"id": ident("bob")}}
            world = other
        elif headers["Authorization"] == f"Bearer {personal.token}":
            account = owner
            world = personal
        else:
            return original(method, path, arguments, headers)
        if path == "/v1/users/me":
            return 200, {"object": "user", "type": "bot", "bot": {"owner": account}}, {}
        return world.handle(method, path, arguments, headers)

    monkeypatch.setattr(server, "api", serve)
    monkeypatch.setenv("FYRR_PERSONAL", personal.token)
    remote.settings["profiles"] = [{"user_id": ident("ada"), "token": {"env": "FYRR_PERSONAL"}}]
    principal = "notion:" + ident("ada")
    [ada] = remote.settings["profiles"]
    bob = {"user_id": ident("bob"), "token": {"env": "FYRR_BOB"}}
    for overrides, error in (
        ({"profiles": [ada, {**bob, "user_id": ada["user_id"]}]}, "duplicate user ID"),
        ({"profiles": [ada, {**bob, "token": ada["token"]}]}, "dedicated token"),
        ({"profiles": [{**ada, "token": remote.settings["token"]}]}, "dedicated token"),
    ):
        with pytest.raises(ConfigError, match=error):
            Settings.parse({**remote.settings, **overrides})

    def grants():
        return {
            server.world.names[doc.root_id]: doc.readers
            for batch in remote.run("permissions", permissions="sync")
            for doc in batch.documents
        }

    def sync():
        return {
            k: v
            for batch in remote.run(cursor=remote.cursor, permissions="sync")
            for k, v in remote.apply(batch).items()
        }

    server.world.lead = timedelta(0)
    plan = sync()["plan"]
    assert not plan["readers"]
    assert plan["permission_revision"] == "fyrr:require-proof:v1"
    # Crossing the stabilization window does not change the rendered page.
    server.world.lead = timedelta(minutes=10)
    remote.roots = ["https://workspace.notion.so/Plan-" + ident("root").replace("-", "")]
    assert not sync()
    assert grants() == {"plan": ("usr:" + principal,), "bonus": ()}
    assert [u.id for batch in remote.run("members", permissions="sync") for u in batch.users] == [
        principal
    ]
    with monkeypatch.context() as patch:
        patch.setenv("FYRR_BOB", other.token)
        patch.setitem(remote.settings, "profiles", [ada, bob])
        assert grants() == {"plan": ("usr:" + principal,), "bonus": ("usr:notion:" + ident("bob"),)}
    with monkeypatch.context() as patch:
        owner_checks.clear()
        for suffix in ("", " ", "\t"):
            patch.setenv("FYRR_PERSONAL", server.world.token + suffix)
            assert not any(grants().values())
        assert not owner_checks
    with monkeypatch.context() as patch:
        patch.setitem(remote.limits, "max_bytes", 4096)
        assert not grants()["plan"]
        for world in (server.world, personal):
            world.scribble("plan", [block("paragraph", "Updated 🦊" * 400)])
        assert sync()["plan"]["sections"] == [{"text": "\0"}]
        assert not sync()
    assert not grants()["plan"]
    assert text(sync()["plan"]).startswith("plan\n\nUpdated")
    server.world.unshare("plan")
    assert not grants()["plan"]
    server.world.share("plan")
    owner["user"] = {"id": ident("bob")}
    assert not grants()["plan"]
    owner["user"] = {"id": ident("ada")}
    # Different visible text at exactly the same Notion edit stamp.
    personal.scribble("plan", [block("paragraph", "Redacted")])
    assert not grants()["plan"]
    server.world.scribble("plan", [block("paragraph", "Redacted")])
    assert not grants()["plan"]
    assert text(sync()["plan"]).endswith("Redacted")
    assert grants()["plan"] == ("usr:" + principal,)
    for world in (server.world, personal):
        world.scribble("root", [block("paragraph", "New introduction")])
    assert text(sync()["root"]).endswith("New introduction")
    assert grants()["root"] == ("usr:" + principal,)
    personal.unshare("root")
    assert not any(grants().values())
    assert not any(batch.users for batch in remote.run("members", permissions="sync"))
    personal.share("root")
    # Rendering a copy first must not hide children of the original.
    for world in (server.world, personal):
        world.page(
            "guide",
            "root",
            blocks=[
                block("synced_block", synced_from="guide/original"),
                block("synced_block", "", block("toggle", "Open", name="tg"), name="original"),
            ],
        )
        world.page("nested", "guide", under="tg", blocks=[block("paragraph", "Nested")])
        world.database("tasks", "root")
        world.row("ticket", "tasks", title="Ticket")
        for name in ("open", "closed"):
            world.database(name, "tasks")
            world.row(f"{name}-row", name, title=name)
    personal.unshare("closed")
    assert {"nested", "ticket", "open-row", "closed-row"} <= sync().keys()
    visible = grants()
    assert not visible["closed-row"]
    for name in ("guide", "nested", "ticket", "open-row"):
        assert visible[name] == ("usr:" + principal,)
    monkeypatch.setenv("FYRR_PERSONAL", "rotated")
    assert not any(grants().values())
    monkeypatch.setenv("FYRR_TEST_NOTION_TOKEN", "rotated")
    with pytest.raises(ApiError):
        grants()


def test_page_links(server: FakeServer, remote: Index) -> None:
    remote.roots = ["*"]
    with pytest.raises(ValueError, match="fixed_readers_required"):
        list(remote.run(permissions="sync"))
    remote.roots.append("root")
    with pytest.raises(ConfigError, match=r"use .* alone"):
        remote.sync()
    remote.roots = ["root"]
    remote.exclude = [ident("plan")]
    with pytest.raises(ConfigError, match=r"scope\.exclude"):
        remote.sync()
    remote.exclude = []
    root = ident("root")
    page_id = root.replace("-", "")
    link = f"https://www.notion.so/workspace/Příručka-{page_id}?source=copy_link#{ident('block')}"
    app = f"https://app.notion.com/p/Avocado-{page_id}?source=copy_link"
    scope = {
        "root_pages": [
            link,
            app,
            f"https://app.notion.com/p/{page_id}",
            f"https://docs.notion.site/{page_id.upper()}",
            root,
        ]
    }
    assert check_source("notion", remote.settings, scope) == {"t": "done", "count": 1}
    assert len(server.world.requests) == 1
    server.world.page("plan", "root", blocks=[block("paragraph", "Ship it.")])
    remote.roots = [app]
    assert remote.sync()["plan"]["root_id"] == ident("plan")
    assert remote.listing() == ["plan", "root"]
    for bad in (
        f"https://app.notion.com.evil.example/p/{page_id}",
        f"https://evil.notion.com/p/{page_id}",
        f"https://notion.so.example/Secret-{page_id}",
        f"https://user@notion.so/{page_id}",
        f"https://notion.so/{page_id}/Secret-{page_id}",
        f"https://notion.so/Secret-{page_id}x",
        f"https://notion.so/Secret?p={page_id}",
        f"https://notion.so/{page_id}?p={ident('plan')}",
        f"https://notion.so/{'x' * 100000}",
        "",
    ):
        remote.roots = ["*"]
        remote.exclude = [bad]
        with pytest.raises(ValueError, match="notion_id_invalid"):
            remote.sync()
        assert check_source("notion", remote.settings, {"root_pages": [bad]}) == {
            "t": "failed",
            "cause": "other",
            "code": "notion_id_invalid",
        }
