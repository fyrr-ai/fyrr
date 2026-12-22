"""ClickUp List reads over HTTP through the installed provider and Arrow contract."""

from dataclasses import asdict
from urllib.parse import parse_qs, urlsplit

import pytest
from fake_http import JsonHandler, Serving

from fyrr_connectors import runtime, testkit

TASK = {
    "id": "9hx",
    "list": {"id": "42", "access": True},
    "name": "Přehled",
    "status": {"status": "closed"},
    "description": "修正",
    "date_updated": "1704067200123",
    "archived": False,
}


@pytest.fixture
def clickup(monkeypatch):
    monkeypatch.setenv("FYRR_TEST_CLICKUP", "synthetic-token")
    responses: dict[tuple[str, ...], dict] = {}
    expected = {
        "include_closed": ["true"],
        "include_timl": ["false"],
        "subtasks": ["true"],
        "archived": ["false"],
        "include_markdown_description": ["true"],
        "order_by": ["id"],
    }

    resets: list[str] = []

    class Handler(JsonHandler):
        def do_GET(self):
            url = urlsplit(self.path)
            query = parse_qs(url.query, keep_blank_values=True)
            page = tuple(query.pop("page", []))
            if (
                url.path != "/api/v2/list/42/task"
                or self.headers.get("Authorization") != "synthetic-token"
                or page not in responses
                or query != expected
            ):
                return self.send_json(400, {})
            if page == ("1",) and resets:
                return self.send_json(429, {}, {"X-RateLimit-Reset": resets.pop()})
            self.send_json(200, responses[page])

    with Serving(Handler) as server:

        def run(kind, *pages, reset=None):
            if reset is not None:
                resets.append(reset)
            responses.clear()
            responses.update({(str(i),): page for i, page in enumerate(pages)})
            return testkit.run_sync(
                "clickup",
                kind,
                settings={"token": {"env": "FYRR_TEST_CLICKUP"}, "api_endpoint": server.endpoint},
                scope={"list_id": 42},
                readers=["grp:ops"],
            )

        yield run


def test_list_tasks(clickup, monkeypatch):
    waits = []
    monkeypatch.setattr("time.sleep", waits.append)
    monkeypatch.setattr("time.time", lambda: 1700000000.5)
    pages = [
        {"tasks": [{**TASK, "markdown_description": "**修正**"}], "last_page": False},
        {
            "tasks": [
                {**TASK, "id": "9hz", "parent": "9hx", "markdown_description": None},
                {**TASK, "id": "9h0", "description": None, "markdown_description": None},
            ],
            "last_page": True,
        },
    ]
    first, second, empty_desc = clickup("content", *pages, reset="1700000010").documents[0]["body"][
        "changes"
    ]
    assert waits == [9.5]
    for reset in ("not-a-time", "1700000900"):
        with pytest.raises(ValueError, match="rate_header_invalid"):
            clickup("content", *pages, reset=reset)
    assert waits == [9.5]
    assert first["root_id"] == "clickup:task:9hx"
    assert first["readers"] == second["readers"] == empty_desc["readers"] == ["grp:ops"]
    assert first["sections"][0]["text"] == "Přehled\n\n**修正**"
    assert second["sections"][0]["text"] == "Přehled\n\n修正"
    assert empty_desc["sections"][0]["text"] == "Přehled"
    assert first["metadata"] == {
        "source_uri": "https://app.clickup.com/t/9hx",
        "source_type": "clickup-task",
        "title": "Přehled",
        "status": "closed",
        "project": "42",
        "updated_at": "2024-01-01T00:00:00.123Z",
        "labels": [],
    }
    listing = clickup("reconcile", *pages).documents[-1]["body"]
    assert listing["complete"] and listing["root_ids"] == [
        "clickup:task:9h0",
        "clickup:task:9hx",
        "clickup:task:9hz",
    ]
    empty = clickup("reconcile", {"tasks": [], "last_page": True}).documents[-1]["body"]
    assert empty["complete"] and empty["root_ids"] == []
    with pytest.raises(ValueError, match="clickup_page_invalid"):
        clickup("reconcile", pages[0], {"tasks": [], "last_page": True})


@pytest.mark.parametrize(
    ("page", "reason"),
    [
        ({"tasks": [TASK], "last_page": True, "err": "denied"}, "page_invalid"),
        ({"tasks": []}, "page_invalid"),
        ({"tasks": [], "last_page": 1}, "page_invalid"),
        ({"tasks": [], "last_page": False}, "page_invalid"),
        ({"tasks": [TASK] * 101, "last_page": True}, "page_invalid"),
        (
            {"tasks": [{**TASK, "list": {"id": "43", "access": True}}], "last_page": True},
            "scope_mismatch",
        ),
        (
            {"tasks": [{**TASK, "list": {"id": "42", "access": False}}], "last_page": True},
            "scope_mismatch",
        ),
        ({"tasks": [{**TASK, "list": {"id": "42"}}], "last_page": True}, "scope_mismatch"),
        ({"tasks": [{**TASK, "archived": True}], "last_page": True}, "scope_mismatch"),
        ({"tasks": [{**TASK, "date_updated": "bad"}], "last_page": True}, "task_invalid"),
        ({"tasks": [{**TASK, "description": 123}], "last_page": True}, "task_invalid"),
        ({"tasks": [{**TASK, "markdown_description": 123}], "last_page": True}, "task_invalid"),
    ],
)
def test_incomplete_listing_fails(clickup, page, reason):
    with pytest.raises(ValueError, match=f"^clickup_{reason}$"):
        clickup("reconcile", page)


def test_delegated_tasks(monkeypatch):
    profiles = []
    for user in ("alice", "partial", "redacted"):
        env = "FYRR_TEST_CLICKUP_" + user.upper()
        monkeypatch.setenv(env, user)
        profiles.append({"user_id": user, "token": {"env": env}})
    monkeypatch.setenv("FYRR_TEST_CLICKUP", "primary")
    seen = []
    alice = [TASK, TASK]

    class Handler(JsonHandler):
        def do_GET(self):
            auth = self.headers["Authorization"]
            page = parse_qs(urlsplit(self.path).query)["page"]
            seen.append(auth)
            if page != ["0"]:
                return self.send_json(403, {})
            task = TASK
            if auth == "redacted":
                task = {**TASK, "description": "redacted"}
            if auth == "alice":
                task = alice[(seen.count(auth) - 1) % 2]
            self.send_json(200, {"tasks": [task], "last_page": auth != "partial"})

    with Serving(Handler) as server:
        source = {
            "source_id": "ops",
            "provider": "clickup",
            "permissions": "sync",
            "settings": {
                "api_endpoint": server.endpoint,
                "profiles": profiles,
                "token": {"env": "FYRR_TEST_CLICKUP"},
            },
            "scope": {"list_id": 42},
            "limits": asdict(testkit.DEFAULT_LIMITS),
        }
        [content] = runtime.open_connector(source).content(None)
        [row] = content.changes.to_pylist()
        assert seen == ["primary"]
        assert not row["readers"] and row["permission_revision"] == "fyrr:require-proof:v1"
        revision = row["source_revision"]

        def scan(published=revision):
            pages = iter([[(row["root_id"], published)]])
            return runtime.open_connector(source, revision_view=(None, lambda: next(pages, [])))

        seen.clear()
        [grant] = next(scan().permissions(None)).documents
        assert grant.readers == ("usr:profile:ops:alice",)
        assert grant.permission_revision.startswith(f"fyrr:proof:v1:{revision}:")
        assert seen == ["primary", "alice", "partial", "partial", "redacted"] * 2
        assert [user.id for user in next(scan().members(None)).users] == ["profile:ops:alice"]
        [stale] = next(scan("older").permissions(None)).documents
        assert not stale.readers
        assert not next(scan("older").members(None)).users
        alice[1] = {**TASK, "name": "Changed on the second pass"}
        with pytest.raises(ValueError, match="unstable_permissions"):
            next(scan().permissions(None))

        seen.clear()
        for shared in ("FYRR_TEST_CLICKUP", "FYRR_TEST_CLICKUP_PARTIAL"):
            with monkeypatch.context() as patch:
                patch.setitem(profiles[0]["token"], "env", shared)
                with pytest.raises(ValueError, match="dedicated token"):
                    scan()
        with monkeypatch.context() as patch:
            patch.setenv("FYRR_TEST_CLICKUP_ALICE", "primary ")
            with pytest.raises(ValueError, match="dedicated token"):
                next(scan().permissions(None))
        profiles.append(profiles[0])
        with pytest.raises(ValueError, match="duplicate user ID"):
            scan()
        assert not seen
