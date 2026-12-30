"""Asana project scans through the installed provider and a loopback API."""

from dataclasses import asdict, replace
from itertools import product
from urllib.parse import parse_qs, urlsplit

import pytest
from fake_http import JsonHandler, Serving

from fyrr_connectors import SourceContext, _http, _snapshot, runtime, testkit
from fyrr_connectors.config import ConfigError

TASK = {
    "gid": "81",
    "name": "Přehled",
    "notes": "修正 🦊",
    "completed": False,
    "modified_at": "2026-03-01T10:00:00Z",
    "permalink_url": "https://app.asana.com/0/42/81",
    "projects": [{"gid": "13"}, {"gid": "42"}],
}
SECOND = {
    **TASK,
    "gid": "82",
    "name": "",
    "notes": "",
    "completed": True,
    "permalink_url": "https://app.asana.com/0/42/82",
}
NEXT = {"offset": "opaque+/=", "uri": "https://other.invalid/tasks"}


@pytest.fixture
def asana(monkeypatch):
    monkeypatch.setenv("FYRR_ASANA_TOKEN", "test-token")
    last_page = None

    class Handler(JsonHandler):
        def do_GET(self):
            url = urlsplit(self.path)
            query = parse_qs(url.query, keep_blank_values=True)
            offset = query.pop("offset", [])
            expected = {
                "limit": ["100"],
                "opt_fields": ["name,notes,completed,modified_at,permalink_url,projects,offset"],
            }
            if (
                url.path != "/api/1.0/projects/42/tasks"
                or self.headers.get("Authorization") != "Bearer test-token"
                or query != expected
                or offset not in ([], [NEXT["offset"]])
            ):
                return self.send_json(400, {})
            self.send_json(200, last_page if offset else {"data": [TASK], "next_page": NEXT})

    with Serving(Handler) as server:

        def sync(kind, page):
            nonlocal last_page
            last_page = page
            return testkit.run_sync(
                "asana",
                kind,
                settings={"token": {"env": "FYRR_ASANA_TOKEN"}, "api_endpoint": server.endpoint},
                scope={"project_gid": "42"},
                readers=["grp:ops"],
            )

        yield sync


def test_project_tasks(asana):
    page = {"data": [SECOND], "next_page": None}
    first, second = asana("content", page).documents[0]["body"]["changes"]
    assert first["root_id"] == "asana:task:81"
    assert (
        first["source_revision"]
        == "338d82e68263781a199ec6c06919259c4063e85355823cc8e117f1db32899473"
    )
    assert first["readers"] == second["readers"] == ["grp:ops"]
    assert first["sections"][0]["text"] == "Přehled\n\n修正 🦊"
    assert first["metadata"] == {
        "source_type": "asana-task",
        "source_uri": TASK["permalink_url"],
        "title": "Přehled",
        "project": "42",
        "status": "incomplete",
        "updated_at": TASK["modified_at"],
        "labels": [],
    }
    assert second["metadata"]["status"] == "completed"
    assert second["sections"][0]["text"] == "Task 82"
    listing = asana("reconcile", page).documents[-1]["body"]
    assert listing["complete"] and listing["root_ids"] == ["asana:task:81", "asana:task:82"]


@pytest.mark.parametrize(
    ("page", "error"),
    [
        ({"data": [SECOND]}, "page_invalid"),
        ({"data": [SECOND], "next_page": NEXT}, "offset_invalid"),
        ({"data": [SECOND], "next_page": {}}, "offset_invalid"),
        (
            {"data": [{**SECOND, "projects": [{"gid": "13"}]}], "next_page": None},
            "project_mismatch",
        ),
        ({"data": [{**SECOND, "completed": 0}], "next_page": None}, "task_invalid"),
    ],
)
def test_incomplete_listing_fails(asana, page, error):
    with pytest.raises(ValueError, match=f"^asana_{error}$"):
        asana("reconcile", page)


def test_delegated_tasks(monkeypatch):
    profiles = []
    for user in ("alice", "bob", "partial", "redacted"):
        env = "FYRR_TEST_" + user.upper()
        monkeypatch.setenv(env, user)
        profiles.append({"user_id": user, "token": {"env": env}})
    monkeypatch.setenv("FYRR_TEST_MAIN", "main")
    seen = []

    class Handler(JsonHandler):
        def do_GET(self):
            auth = self.headers["Authorization"]
            seen.append(auth)
            if auth == "Bearer partial" and "offset=" in self.path:
                return self.send_json(403, {})
            task = {**TASK, "notes": "different"} if auth == "Bearer redacted" else TASK
            self.send_json(
                200,
                {
                    "data": [SECOND, task] if auth == "Bearer main" else [task],
                    "next_page": NEXT if auth == "Bearer partial" else None,
                },
            )

    with Serving(Handler) as server:

        def run(kind="permissions"):
            return testkit.run_sync(
                "asana",
                kind,
                permissions="sync",
                readers=[],
                settings={
                    "api_endpoint": server.endpoint,
                    "profiles": profiles,
                    "token": {"env": "FYRR_TEST_MAIN"},
                },
                scope={"project_gid": "42"},
            ).documents[-1]["body"]

        assert all(
            not c.get("readers") and c.get("permission_revision") == "fyrr:require-proof:v1"
            for c in run("content")["changes"]
        )
        assert seen == ["Bearer main"]
        [grant] = run()["documents"]
        assert grant["root_id"] == "asana:task:81"
        assert grant["readers"] == [
            "usr:profile:testkit-source:alice",
            "usr:profile:testkit-source:bob",
        ]
        assert seen.count("Bearer partial") == 4
        assert [user["id"] for user in run("members")["users"]] == [
            "profile:testkit-source:alice",
            "profile:testkit-source:bob",
        ]
        with monkeypatch.context() as patch:
            patch.delenv("FYRR_TEST_ALICE")
            assert run()["documents"][0]["readers"] == ["usr:profile:testkit-source:bob"]
        seen.clear()
        for shared in ("main", "bob", "main ", "bob\t", " main"):
            with monkeypatch.context() as patch:
                patch.setenv("FYRR_TEST_ALICE", shared)
                with pytest.raises(ValueError, match="dedicated token"):
                    run()
        assert not seen
        for shared_env in ("FYRR_TEST_MAIN", "FYRR_TEST_BOB"):
            with monkeypatch.context() as patch:
                patch.setitem(profiles[0]["token"], "env", shared_env)
                with pytest.raises(ValueError, match="dedicated token"):
                    run("content")
        profiles.append(profiles[0])
        with pytest.raises(ValueError, match="duplicate user ID"):
            run()
        profiles.clear()
        assert not run().get("documents")


def test_two_pass_grants_match_the_intersection_for_each_reader(monkeypatch):
    from fyrr_connectors._delegated import DelegatedSnapshot
    from fyrr_connectors._snapshot import Document
    from fyrr_connectors.asana.config import Scope, Settings

    for key in ("PRIMARY", "A", "B"):
        monkeypatch.setenv(key, key)
    doc = Document("a", "page", "https://example.org/a", "Úvod", "🦊")
    revision = doc.upsert((), 4096).source_revision
    settings = Settings.parse(
        {
            "token": {"env": "PRIMARY"},
            "profiles": [{"user_id": k, "token": {"env": k}} for k in ("A", "B")],
        }
    )

    class Access(DelegatedSnapshot):
        def documents(self):
            view = next(views[self.context.settings.token.env])
            if view != "absent":
                yield replace(doc, text="redacted") if view == "other" else doc
            if view == "partial":
                raise ValueError("lost_page")

    scope = Scope.parse({"project_gid": "42"})
    # Two passes, each with a primary read and two independent principals.
    passes = list(product(("same", "other", "absent", "partial"), repeat=3))
    for first, second in product(passes, repeat=2):
        views = dict(
            zip(("PRIMARY", "A", "B"), map(iter, zip(first, second, strict=True)), strict=True)
        )
        pages = iter([[("a", revision)]])
        scan = Access(
            SourceContext(
                source_id="docs",
                permissions="sync",
                readers=(),
                settings=settings,
                scope=scope,
                limits=testkit.DEFAULT_LIMITS,
                next_revisions=lambda pages=pages: next(pages, []),
            )
        )
        expected = [
            tuple(f"usr:profile:docs:{k}" for k, v in zip("AB", pair, strict=True) if v == "same")
            if primary == "same"
            else ()
            for primary, *pair in (first, second)
        ]
        failed = "partial" in (first[0], second[0]) or expected[0] != expected[1]
        try:
            grants = list(scan.permissions(None))
        except ValueError as exc:
            assert failed and str(exc) in ("lost_page", "unstable_permissions")
        else:
            assert not failed
            [grant] = grants[0].documents
            assert grant.readers == expected[0]
            assert grant.permission_revision.startswith(f"fyrr:proof:v1:{revision}:") == bool(
                grant.readers
            )


ALL = {"workspace_gid": "99", "projects": ["*"]}
PUBLIC = {"gid": "42", "archived": False, "public": True}
OTHER = {"gid": "13", "archived": False, "privacy_setting": "public_to_workspace"}
ONLY_42 = {**SECOND, "projects": [{"gid": "42"}]}
ONLY_13 = {**TASK, "gid": "83", "projects": [{"gid": "13"}]}
PROJECTS = "workspaces/99/projects"


def page(*items, more=False):
    return {"data": items, "next_page": NEXT if more else None}


@pytest.fixture
def workspace(monkeypatch):
    monkeypatch.setenv("FYRR_ASANA_TOKEN", "main")
    monkeypatch.setenv("FYRR_ASANA_READER", "reader")
    monkeypatch.setattr(_http.time, "sleep", lambda delay: None)
    calls = []
    replies = {
        PROJECTS: page(PUBLIC, OTHER),
        "projects/42/tasks": page(TASK, ONLY_42),
        "projects/13/tasks": page(TASK, ONLY_13),
    }

    class Handler(JsonHandler):
        def do_GET(self):
            url = urlsplit(self.path)
            query = parse_qs(url.query)
            path = url.path.removeprefix("/api/1.0/")
            fields = {"archived", "public", "privacy_setting"}
            if path == PROJECTS and (
                query.get("limit") != ["100"]
                or not fields <= set(query["opt_fields"][0].split(","))
            ):
                return self.send_json(400, {})
            if "offset" in query:
                if query["offset"] != [NEXT["offset"]]:
                    return self.send_json(400, {})
                path += "+"
            if self.headers["Authorization"] == "Bearer reader":
                path = "reader/" + path
            if self.headers["Authorization"] == "Bearer bob":
                path = "bob/" + path
            calls.append(path)
            reply = replies.get(path, 400)
            if isinstance(reply, tuple):
                reply = reply[calls.count(PROJECTS) - 1]
            if isinstance(reply, int):
                return self.send_json(reply, {}, {"Retry-After": "0"} if reply == 429 else {})
            self.send_json(200, reply)

    with Serving(Handler) as server:

        def source(scope=ALL, known=None, sync=False, *, bob=False):
            settings = {"token": {"env": "FYRR_ASANA_TOKEN"}, "api_endpoint": server.endpoint}
            if sync:
                settings["profiles"] = [{"user_id": "alice", "token": {"env": "FYRR_ASANA_READER"}}]
                if bob:
                    settings["profiles"].append(
                        {"user_id": "bob", "token": {"env": "FYRR_ASANA_BOB"}}
                    )
            data = {
                "provider": "asana",
                "source_id": "docs",
                "scope": scope,
                "settings": settings,
                "permissions": "sync" if sync else "fixed",
                "readers": [] if sync else ["grp:ops"],
                "limits": asdict(testkit.DEFAULT_LIMITS),
            }
            chunks = iter([list(known.items())]) if known is not None else iter([])
            return runtime.open_connector(
                data,
                revision_view=(lambda roots: known, lambda: next(chunks, []))
                if known is not None
                else None,
            )

        yield source, replies, calls


def changes(source):
    return [row for batch in source.content(None) for row in batch.changes.to_pylist()]


def test_single_project_reader_outage_keeps_revocations(workspace, monkeypatch):
    source, replies, calls = workspace
    monkeypatch.setenv("FYRR_ASANA_BOB", "bob")
    scope = {"project_gid": "42"}
    known = {r["root_id"]: r["source_revision"] for r in changes(source(scope, sync=True))}
    replies["reader/projects/42/tasks"] = 500
    replies["bob/projects/42/tasks"] = 403
    grants = next(source(scope, known, sync=True, bob=True).permissions(None)).documents
    assert {g.root_id: g.readers for g in grants} == dict.fromkeys(known, ())
    assert calls.count("bob/projects/42/tasks") == 2


def test_workspace_projects(workspace):
    from fyrr_connectors.asana.config import Scope

    source, replies, calls = workspace
    for invalid in (
        {},
        {"workspace_gid": "99"},
        {"projects": ["42"]},
        {**ALL, "project_gid": "42"},
        {"project_gid": "42", "exclude": ["13"]},
        {**ALL, "workspace_gid": "0"},
        {**ALL, "workspace_gid": "99\n"},
        {**ALL, "projects": []},
        {**ALL, "projects": ["*", "13"]},
        {**ALL, "projects": ["13", "13"]},
        {**ALL, "projects": [""]},
        {**ALL, "exclude": ["*", "42"]},
        {**ALL, "exclude": ["13", "13"]},
    ):
        with pytest.raises(ConfigError):
            Scope.parse(invalid)
    replies[PROJECTS] = page(
        PUBLIC,
        {**PUBLIC, "gid": "14", "archived": True},
        {**PUBLIC, "gid": "15", "public": False},
        {**OTHER, "gid": "16", "privacy_setting": "private_to_team"},
        {**PUBLIC, "gid": "17"},
    )
    scope = {**ALL, "exclude": ["17"]}
    assert len(changes(source(scope))) == 2
    assert calls == [PROJECTS, "projects/42/tasks"]
    replies[PROJECTS]["next_page"] = NEXT
    replies[PROJECTS + "+"] = page(OTHER)
    for select in (scope, {**scope, "projects": ["13", "42", "17"]}):
        rows = changes(source(select))
        assert [r["root_id"] for r in rows] == ["asana:task:81", "asana:task:82", "asana:task:83"]
        assert {r["project"] for r in rows} == {"99"}


def test_workspace_requires_complete_selection(workspace):
    source, replies, calls = workspace
    for selection, answer in (
        (ALL, page()),
        (ALL, page(PUBLIC, PUBLIC)),
        (ALL, page({**PUBLIC, "public": False})),
        (ALL, page(PUBLIC, {"gid": "13", "public": True})),
        (ALL, page(PUBLIC, {"gid": "13", "archived": False})),
        (ALL, page(PUBLIC, {**OTHER, "privacy_setting": "unknown"})),
        (ALL, page(PUBLIC, {**OTHER, "archived": 0})),
        ({**ALL, "exclude": ["42"]}, page(PUBLIC)),
        ({**ALL, "exclude": ["77"]}, page(PUBLIC)),
        ({**ALL, "projects": ["42", "77"]}, page(PUBLIC)),
        (ALL, page(PUBLIC, more=True)),
    ):
        replies[PROJECTS] = answer
        replies[PROJECTS + "+"] = 500
        for method in ("content", "listing", "permissions"):
            calls.clear()
            scan = source(selection, {"asana:task:81": "old"}, sync=True)
            with pytest.raises(ValueError, match=r"asana_projects_invalid|transient_failure"):
                next(getattr(scan, method)(None))
            assert set(calls) <= {PROJECTS, PROJECTS + "+"}


def test_workspace_personal_access(workspace, monkeypatch):
    source, replies, _ = workspace
    scope = {**ALL, "projects": ["42", "13"]}
    known = {r["root_id"]: r["source_revision"] for r in changes(source(scope, sync=True))}
    replies["reader/projects/13/tasks"] = page({**TASK, "projects": [{"gid": "13"}]}, ONLY_13)
    for denial in (403, 404, "continuation", "main"):
        if denial == "continuation":
            replies["reader/projects/42/tasks"] = page(ONLY_42, more=True)
            replies["reader/projects/42/tasks+"] = 403
        elif denial == "main":
            replies["projects/42/tasks"] = 403
        else:
            replies["reader/projects/42/tasks"] = denial
        grants = next(source(scope, known, sync=True).permissions(None)).documents
        reader = ("usr:profile:docs:alice",)
        assert {g.root_id: g.readers for g in grants} == {
            "asana:task:81": reader,
            "asana:task:82": (),
            "asana:task:83": reader,
        }
    # A stale task in an incomplete project cannot mask a healthy copy.
    for first in (500, page({**TASK, "notes": "old"}, ONLY_42, more=True)):
        replies["projects/42/tasks"] = first
        replies["projects/42/tasks+"] = 500
        grants = next(source(scope, known, sync=True).permissions(None)).documents
        assert {g.root_id: g.readers for g in grants} == {
            "asana:task:81": reader,
            "asana:task:83": reader,
        }
    for status in (401, 503):
        replies["projects/42/tasks"] = status
        with pytest.raises(ValueError, match=r"http_failure|transient_failure"):
            next(source(scope, known, sync=True).permissions(None))
    monkeypatch.setattr(_http, "MAX_PAGES", 1)
    with pytest.raises(ValueError, match="request_limit"):
        next(source(scope, known, sync=True).permissions(None))


@pytest.mark.parametrize(
    ("suffix", "status", "reason"),
    [
        ("", 404, "not_found"),
        ("", 500, "transient_failure"),
        ("", (500, 404), "not_found"),
        ("+", 403, "forbidden"),
        ("+", 404, "not_found"),
        ("+", 500, "transient_failure"),
        ("+", (page({**ONLY_42, "gid": "84"}), 404), "not_found"),
        ("+", (page({**ONLY_42, "gid": "84"}), 500), "transient_failure"),
    ],
)
def test_workspace_primary_failure_keeps_other_revocations(workspace, suffix, status, reason):
    source, replies, calls = workspace
    path = "projects/42/tasks"
    replies[path] = page(TASK, ONLY_42, more=True)
    replies[path + "+"] = page({**ONLY_42, "gid": "84"})
    known = {r["root_id"]: r["source_revision"] for r in changes(source(sync=True))}
    for key in (path, path + "+", "projects/13/tasks"):
        replies["reader/" + key] = replies[key]
    grants = next(source(ALL, known, sync=True).permissions(None)).documents
    assert len(grants) == 4 and all(g.readers for g in grants)
    calls.clear()
    replies[path + suffix] = status
    replies["reader/projects/13/tasks"] = 403
    scan = source(ALL, known, sync=True)
    grants = next(scan.permissions(None)).documents
    expected = {"asana:task:81": (), "asana:task:83": ()}
    if reason != "transient_failure":
        expected["asana:task:82"] = ()
        expected["asana:task:84"] = ()
    assert {g.root_id: g.readers for g in grants} == expected
    assert scan._unread_counts() == {reason: 1}
    calls.clear()
    members = list(source(ALL, known, sync=True).members(None))
    if reason == "transient_failure":
        assert not members
    else:
        assert not members[0].users
    if suffix and isinstance(status, int):
        for method in ("content", "listing"):
            with pytest.raises(ValueError, match=r"http_failure|transient_failure"):
                list(getattr(source(ALL, known, sync=True), method)(None))


@pytest.mark.parametrize("method", ["permissions", "members"])
@pytest.mark.parametrize(
    ("failure", "code"),
    [
        ("first_pass", "transient_failure"),
        (500, "transient_failure"),
        (503, "transient_failure"),
        (429, "rate_limited"),
        ("requests", "request_limit"),
        ("documents", "document_limit"),
    ],
)
def test_workspace_reader_failure_stops_publication(workspace, monkeypatch, method, failure, code):
    source, replies, calls = workspace
    known = {r["root_id"]: r["source_revision"] for r in changes(source(sync=True))}
    calls.clear()
    replies["reader/projects/13/tasks"] = page(TASK, ONLY_13)
    path = "reader/projects/42/tasks"
    if failure == "first_pass":
        replies[path] = (500, page(TASK, ONLY_42))
    elif failure == "requests":
        monkeypatch.setattr(_http, "MAX_PAGES", 3)
        replies[path] = page(TASK, more=True)
        replies[path + "+"] = page(ONLY_42)
        replies["reader/projects/13/tasks"] = page(TASK, more=True)
        replies["reader/projects/13/tasks+"] = page(ONLY_13)
    elif failure == "documents":
        monkeypatch.setattr(_snapshot, "MAX_ENTRIES", 3)
        replies[path] = page(TASK, ONLY_42, {**ONLY_42, "gid": "84"})
    else:
        replies[path] = failure
    with pytest.raises(ValueError, match=code):
        next(getattr(source(ALL, known, sync=True), method)(None))
    assert path in calls


def test_workspace_partial_and_confirmed_deletes(workspace):
    source, replies, calls = workspace
    known = {r["root_id"]: r["source_revision"] for r in changes(source())}
    replies["projects/13/tasks"] = page({**ONLY_13, "notes": "změna"})
    replies["tasks/81"] = {"data": TASK}
    replies["tasks/82"] = 403
    for status, reason in ((403, "forbidden"), (404, "not_found"), (500, "transient_failure")):
        replies["projects/42/tasks"] = status
        scan = source(known=known)
        assert [(r["op"], r["root_id"]) for r in changes(scan)] == [("upsert", "asana:task:83")]
        assert scan._unread_counts() == {reason: 1}
        assert next(source(known=known).listing(None)).root_ids == sorted(known)
        assert not next(source().listing(None)).complete
    # A missing task that no longer belongs to any project can still leave.
    replies["tasks/82"] = {"data": {**ONLY_42, "projects": []}}
    assert [(r["op"], r["root_id"]) for r in changes(source(known=known))] == [
        ("upsert", "asana:task:83"),
        ("delete", "asana:task:82"),
    ]
    replies["projects/42/tasks"] = page(TASK)
    for projects in (page(PUBLIC, OTHER), page(OTHER)):
        replies[PROJECTS] = projects
        replies["projects/13/tasks"] = page(TASK, ONLY_13)
        calls.clear()
        assert [(r["op"], r["root_id"]) for r in changes(source(known=known))] == [
            ("delete", "asana:task:82")
        ]
        assert calls.count(PROJECTS) == calls.count("projects/13/tasks") == 2
