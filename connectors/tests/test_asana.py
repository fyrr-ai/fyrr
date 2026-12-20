"""Asana project scans through the installed provider and a loopback API."""

from dataclasses import replace
from itertools import product
from urllib.parse import parse_qs, urlsplit

import pytest
from fake_http import JsonHandler, Serving

from fyrr_connectors import SourceContext, testkit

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
