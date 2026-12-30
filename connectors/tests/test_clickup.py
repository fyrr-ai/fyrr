"""ClickUp reads over HTTP through the installed provider and Arrow contract."""

from dataclasses import asdict
from urllib.parse import parse_qs, urlsplit

import pytest
from fake_http import JsonHandler, Serving
from jsonschema import Draft202012Validator

from fyrr_connectors import ConfigError, _http, _snapshot, runtime, testkit
from fyrr_connectors.clickup.config import Scope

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
    assert (
        first["source_revision"]
        == "8e93ee39d88113e2fd759c119f4570a843065191fd71dd7b4b59c037dbe862f3"
    )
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


WORKSPACE = {"workspace_id": "9", "spaces": ["*"], "exclude": ["3"]}
PUBLIC = [{"id": "1", "private": False}, {"id": "2", "private": False}]
ONE = {**TASK, "id": "one", "space": {"id": "1"}}
TWO = {**TASK, "id": "two", "space": {"id": "2"}, "list": {"id": "43", "access": True}}


def test_workspace_scope():
    schema = Draft202012Validator(Scope.json_schema())
    for scope in ({"list_id": 42}, WORKSPACE, {**WORKSPACE, "spaces": ["1", "2"]}):
        schema.validate(scope)
        Scope.parse(scope)
    for scope in (
        {},
        {"list_id": 42, "exclude": ["3"]},
        {"list_id": 42, "workspace_id": "9"},
        {"list_id": 42, "spaces": ["*"]},
        {"list_id": 42, **WORKSPACE},
        {"workspace_id": "9"},
        {"spaces": ["1"]},
        {**WORKSPACE, "workspace_id": "0"},
        {**WORKSPACE, "workspace_id": "9\n"},
        {**WORKSPACE, "spaces": []},
        {**WORKSPACE, "spaces": ["*", "2"]},
        {**WORKSPACE, "spaces": ["1", "1"]},
        {**WORKSPACE, "spaces": ["abc"]},
        {**WORKSPACE, "exclude": ["*"]},
        {**WORKSPACE, "exclude": ["-1"]},
    ):
        assert not schema.is_valid(scope)
        with pytest.raises(ConfigError):
            Scope.parse(scope)
    with pytest.raises(ConfigError, match="overlap"):
        Scope.parse({**WORKSPACE, "spaces": ["1", "3"]})


@pytest.fixture
def workspace(monkeypatch):
    monkeypatch.setenv("FYRR_TEST_CLICKUP", "primary")
    monkeypatch.setenv("FYRR_TEST_READER", "alice")
    spaces = {
        "primary": {"spaces": [*PUBLIC, {"id": "3", "private": False}]},
        "alice": {"spaces": PUBLIC[:1]},
    }
    pages = {
        "primary": [{"tasks": [ONE, TWO], "last_page": True}],
        "alice": [{"tasks": [ONE, TWO], "last_page": True}],
    }
    requests = []

    class Handler(JsonHandler):
        def do_GET(self):
            auth = self.headers["Authorization"]
            url = urlsplit(self.path)
            query = parse_qs(url.query)
            if url.path == "/api/v2/team/9/space" and query == {"archived": ["false"]}:
                response = spaces[auth]
            elif url.path == "/api/v2/list/42/task" and query["page"] == ["0"]:
                response = pages[auth][0]
            elif url.path == "/api/v2/team/9/task":
                page = int(query.pop("page")[0])
                requests.append((auth, page, query.pop("space_ids[]")))
                if query != {
                    "subtasks": ["true"],
                    "include_closed": ["true"],
                    "include_markdown_description": ["true"],
                    "order_by": ["id"],
                } or page >= len(pages[auth]):
                    return self.send_json(400, {})
                response = pages[auth][page]
            else:
                return self.send_json(400, {})
            if isinstance(response, tuple):
                return self.send_json(*response)
            if isinstance(response, int):
                return self.send_json(response, {})
            self.send_json(200, response)

    with Serving(Handler) as server:
        source = {
            "source_id": "ops",
            "provider": "clickup",
            "permissions": "sync",
            "settings": {
                "api_endpoint": server.endpoint,
                "profiles": [{"user_id": "alice", "token": {"env": "FYRR_TEST_READER"}}],
                "token": {"env": "FYRR_TEST_CLICKUP"},
            },
            "scope": dict(WORKSPACE),
            "limits": asdict(testkit.DEFAULT_LIMITS),
        }

        def scan(known=None):
            revisions = iter([known or {}])
            return runtime.open_connector(
                source, revision_view=(lambda roots: known, lambda: next(revisions, []))
            )

        yield source, spaces, pages, requests, scan


def test_workspace_tasks(workspace):
    source, spaces, pages, requests, _ = workspace
    spaces["primary"]["spaces"].extend(
        [{"id": "4", "private": True}, {"id": "5", "private": False, "archived": True}]
    )
    visible = dict(ONE)
    del visible["archived"]
    pages["primary"] = [
        {
            "tasks": [
                {**ONE, "id": "mismatch", "list_id": "43"},
                {**ONE, "id": "other", "list": {**ONE["list"], "space_id": "4"}},
                {**ONE, "id": "denied", "list": {"id": "42", "access": False}},
                {**ONE, "id": "archived", "archived": True},
                *({**ONE, "id": s, "space": {"id": s}} for s in ("3", "4", "5", "7")),
            ],
            "last_page": False,
        },
        {"tasks": [visible]},
        {"tasks": [TWO]},
        {"tasks": []},
    ]

    def read():
        result = testkit.run_sync(
            "clickup", "content", settings=source["settings"], scope=source["scope"]
        )
        return [
            (r["root_id"], r["metadata"]["project"]) for r in result.documents[0]["body"]["changes"]
        ]

    both = [("clickup:task:one", "42"), ("clickup:task:two", "43")]
    assert read() == both
    assert requests == [("primary", n, ["1", "2"]) for n in range(4)]
    spaces["primary"]["spaces"].append({"id": "6", "private": False})
    pages["primary"][-1] = {
        "tasks": [{**ONE, "id": "six", "space": {"id": "6"}}],
        "last_page": True,
    }
    assert read() == [*both, ("clickup:task:six", "42")]
    assert requests[-1] == ("primary", 3, ["1", "2", "6"])
    source["scope"]["spaces"] = ["1", "2", "4", "5"]
    assert read() == both
    assert requests[-1] == ("primary", 3, ["1", "2"])


def test_uncertain_workspace(workspace):
    source, spaces, _, requests, scan = workspace
    source["settings"]["profiles"] = []
    complete = spaces["primary"]
    for response, reason in (
        (403, "http_failure"),
        ((200, complete, {"Content-Range": "items 0-2/4"}), "clickup_page_invalid"),
    ):
        spaces["primary"] = response
        with pytest.raises(ValueError, match=reason):
            next(scan().permissions(None))
    for response in (
        {"spaces": []},
        {"spaces": PUBLIC},  # The excluded ID disappeared.
        {"spaces": [{"id": "3", "private": False}]},
        {"spaces": [*PUBLIC, {"id": "3"}]},
        {**complete, "last_page": False},
        {**complete, "next": "more"},
        {**complete, "err": "denied"},
        {"spaces": [*complete["spaces"], PUBLIC[0]]},
        complete,
    ):
        if response is complete:
            source["scope"]["spaces"] = ["1", "99"]
        spaces["primary"] = response
        for kind in ("content", "listing", "permissions", "members"):
            with pytest.raises(ValueError, match="clickup_spaces_invalid"):
                next(getattr(scan({"clickup:task:old": "rev"}), kind)(None))
    assert not requests


@pytest.mark.parametrize(
    "task",
    [
        TASK,
        {k: v for k, v in ONE.items() if k != "list"},
        {**ONE, "list": None},
        {**ONE, "list": {"access": True}},
        {**ONE, "space": {"id": 1}},
    ],
)
def test_damaged_workspace_task(workspace, task):
    _, _, pages, _, scan = workspace
    pages["primary"] = [{"tasks": [task], "last_page": True}]
    for kind in ("content", "listing"):
        with pytest.raises(ValueError, match="clickup_task_invalid"):
            next(getattr(scan({"clickup:task:old": "rev"}), kind)(None))


def test_failed_workspace_page(workspace):
    _, _, pages, _, scan = workspace
    known = {"clickup:task:old": "rev"}
    for failure, reason in ((403, "http_failure"), ({"tasks": []}, "clickup_page_invalid")):
        pages["primary"] = [{"tasks": [ONE], "last_page": False}, failure]
        batches = scan(known).content(None)
        [upsert] = next(batches).changes.to_pylist()
        assert upsert["op"] == "upsert"
        with pytest.raises(ValueError, match=reason):
            next(batches)
        with pytest.raises(ValueError, match=reason):
            next(scan(known).listing(None))


@pytest.mark.parametrize("scope", [WORKSPACE, {"list_id": 42}], ids=["workspace", "list"])
@pytest.mark.parametrize("status", [401, 404])
@pytest.mark.parametrize("kind", ["permissions", "members"])
def test_reader_denial(workspace, monkeypatch, scope, status, kind):
    source, spaces, pages, _, scan = workspace
    source["scope"] = scope
    monkeypatch.setenv("FYRR_TEST_BOB", "bob")
    source["settings"]["profiles"].append({"user_id": "bob", "token": {"env": "FYRR_TEST_BOB"}})
    spaces["bob"] = spaces["alice"]
    for account in ("primary", "alice", "bob"):
        pages[account] = [{"tasks": [ONE], "last_page": True}]
    [batch] = scan().content(None)
    [row] = batch.changes.to_pylist()
    known = {row["root_id"]: row["source_revision"]}

    def readers():
        connector = scan(known)
        if kind == "members":
            return [user.id for user in next(connector.members(None)).users]
        [grant] = next(connector.permissions(None)).documents
        assert grant.root_id == row["root_id"]
        return [reader.removeprefix("usr:") for reader in grant.readers]

    assert readers() == ["profile:ops:alice", "profile:ops:bob"]
    if "workspace_id" in scope:
        spaces["bob"] = status
    else:
        pages["bob"] = [status]
    assert readers() == ["profile:ops:alice"]
    pages["primary"] = [status]
    with pytest.raises(ValueError, match="http_failure"):
        readers()


def test_workspace_reader(workspace, monkeypatch):
    source, spaces, pages, requests, scan = workspace
    source["scope"]["spaces"] = ["1", "2"]
    [batch] = scan().content(None)
    known = {row["root_id"]: row["source_revision"] for row in batch.changes.to_pylist()}
    grants = next(scan(known).permissions(None)).documents
    assert {g.root_id: g.readers for g in grants} == {
        "clickup:task:one": ("usr:profile:ops:alice",),
        "clickup:task:two": (),
    }
    assert requests[-1] == ("alice", 0, ["1"])
    assert [u.id for u in next(scan(known).members(None)).users] == ["profile:ops:alice"]

    spaces["alice"] = {"spaces": []}
    assert not next(scan(known).members(None)).users
    assert requests[-1][0] == "primary"
    spaces["alice"] = {"spaces": PUBLIC[:1]}
    monkeypatch.setattr("time.sleep", lambda _: None)
    for kind in ("permissions", "members"):
        for failure, reason in (
            (400, "http_failure"),
            ({"tasks": [TASK], "last_page": True}, "clickup_task_invalid"),
            (500, "transient_failure"),
            (429, "rate_header_invalid"),
            ((429, {}, {"X-RateLimit-Reset": "0"}), "rate_limited"),
        ):
            pages["alice"] = [failure]
            with pytest.raises(ValueError, match=reason):
                next(getattr(scan(known), kind)(None))
        extra = {**ONE, "id": "extra"}
        with monkeypatch.context() as patch:
            patch.setattr(_snapshot, "MAX_ENTRIES", 2)
            pages["alice"] = [{"tasks": [ONE, extra, {**extra, "id": "third"}], "last_page": True}]
            with pytest.raises(ValueError, match="document_limit"):
                next(getattr(scan(known), kind)(None))
        with monkeypatch.context() as patch:
            patch.setattr(_http, "MAX_PAGES", 2)
            pages["alice"] = [{"tasks": [ONE], "last_page": False}, {"tasks": [extra]}]
            with pytest.raises(ValueError, match="request_limit"):
                next(getattr(scan(known), kind)(None))
