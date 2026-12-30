"""YouTrack project scans through the installed provider and a loopback server."""

from dataclasses import asdict
from itertools import product
from urllib.parse import parse_qs, urlsplit

import pytest
from fake_http import JsonHandler, Serving

from fyrr_connectors import runtime, testkit
from fyrr_connectors.config import ConfigError
from fyrr_connectors.youtrack.config import Scope, Settings

ISSUE = {
    "id": "2-8",
    "idReadable": "ENG-8",
    "summary": "Hledání",
    "description": "修正 🦊",
    "updated": 1700000000123,
    "project": {"id": "0-7", "name": "Engineering"},
    "isDraft": False,
    "visibility": {"$type": "UnlimitedVisibility"},
}
LIMITED = {"$type": "LimitedVisibility"}
ENG = {"id": "0-7", "shortName": "ENG", "archived": False}
OPS = {"id": "0-8", "shortName": "OPS", "archived": False}
OLD = {"id": "0-9", "shortName": "OLD", "archived": True}
HR = {"id": "0-10", "shortName": "HR", "archived": False}


def issue(project, number):
    return {
        **ISSUE,
        "id": f"2-{number}",
        "idReadable": f"{project['shortName']}-{number}",
        "project": {"id": project["id"], "name": project["shortName"]},
    }


@pytest.fixture
def youtrack(monkeypatch):
    monkeypatch.setenv("FYRR_TEST_YOUTRACK", "primary")
    views = {"Bearer primary": {}}
    calls = []

    class Handler(JsonHandler):
        def do_GET(self):
            auth = self.headers.get("Authorization")
            calls.append(auth)
            pages = views.get(auth, {})
            url = urlsplit(self.path)
            query = parse_qs(url.query)
            skip = query.pop("$skip", [])
            fields = "id,idReadable,summary,description,updated,project(id,name),isDraft,visibility"
            if url.path == "/api/admin/projects":
                pages = pages.get("projects", {})
                fields = "id,shortName,archived"
            elif url.path == "/api/issues":
                order = query.pop("query", None)
                if order == ["project: {ENG} sort by: created asc"]:
                    pages = pages["ENG"]
                elif order == ["project: {OPS} sort by: created asc"]:
                    pages = pages["OPS"]
                else:
                    pages = pages.get("issues", {})
                    if callable(pages):
                        return self.send_json(200, pages(int(skip[0]), order))
                    if order != ["sort by: created asc"]:
                        return self.send_json(400, {})
            elif url.path != "/api/admin/projects/0-7/issues":
                return self.send_json(400, {})
            if (
                query != {"fields": [fields], "$top": ["100"]}
                or len(skip) != 1
                or skip[0] not in pages
            ):
                return self.send_json(400, {})
            page = pages[skip[0]]
            if isinstance(page, int):
                return self.send_json(page, {}, {"Retry-After": "0"} if page == 429 else {})
            self.send_json(200, page() if callable(page) else page)

    with Serving(Handler) as server:
        settings = {"api_endpoint": server.endpoint, "token": {"env": "FYRR_TEST_YOUTRACK"}}

        def sync(kind, **scope):
            return testkit.run_sync(
                "youtrack",
                kind,
                settings=settings,
                scope=scope or {"project_id": "0-7"},
                readers=["grp:eng"],
            )

        yield sync, views, settings, calls


def test_project_issues(youtrack):
    sync, views, settings, _ = youtrack
    origin = settings["api_endpoint"]
    pages = views["Bearer primary"]
    pages["0"] = [
        {**ISSUE, "id": "2-1", "visibility": LIMITED},
        {**ISSUE, "id": "2-2", "isDraft": True},
    ]
    pages["2"] = [
        ISSUE,
        {**ISSUE, "id": "2-9", "idReadable": "ENG-9", "summary": None, "description": None},
    ]
    pages["4"] = []
    first, second = sync("content").documents[0]["body"]["changes"]
    assert first["root_id"] == "youtrack:issue:2-8"
    assert first["readers"] == ["grp:eng"]
    assert first["sections"][0]["text"] == "ENG-8 Hledání\n\n修正 🦊"
    assert first["metadata"] == {
        "source_type": "youtrack-issue",
        "source_uri": f"{origin}/issue/ENG-8",
        "title": "ENG-8 Hledání",
        "project": "Engineering",
        "updated_at": "2023-11-14T22:13:20.123Z",
        "labels": [],
    }
    assert second["sections"][0]["text"] == "ENG-9"
    pages["2"][0] = {**ISSUE, "visibility": LIMITED}
    listing = sync("reconcile").documents[-1]["body"]
    assert listing["complete"] and listing["root_ids"] == ["youtrack:issue:2-9"]


@pytest.mark.parametrize(
    ("page", "reason"),
    [
        ([{**ISSUE, "project": {"id": "0-8"}, "visibility": LIMITED}], "project_mismatch"),
        (
            [{key: value for key, value in ISSUE.items() if key != "visibility"}],
            "visibility_invalid",
        ),
        ([{**ISSUE, "visibility": None}], "visibility_invalid"),
        ([{**ISSUE, "visibility": {"$type": "Unknown"}}], "visibility_invalid"),
        (
            [{**ISSUE, "visibility": {**ISSUE["visibility"], "permittedUsers": ["a"]}}],
            "visibility_invalid",
        ),
        ([{**ISSUE, "isDraft": 0}], "visibility_invalid"),
        ([{**ISSUE, "summary": True}], "issue_invalid"),
        ([{**ISSUE, "id": "ENG-8"}], "issue_invalid"),
        ([{**ISSUE, "updated": True}], "timestamp_invalid"),
        ([{**ISSUE, "description": {}}], "issue_invalid"),
        ([{**ISSUE, "id": "2-1", "visibility": LIMITED}], "page_invalid"),
        ([{**ISSUE, "id": f"2-{i}"} for i in range(100, 201)], "page_invalid"),
        ({"error": "partial"}, "page_invalid"),
    ],
)
def test_incomplete_listing_fails(youtrack, page, reason):
    sync, views, *_ = youtrack
    pages = views["Bearer primary"]
    pages["0"] = [{**ISSUE, "id": "2-1", "visibility": LIMITED}]
    pages["1"] = page
    with pytest.raises(ValueError, match=f"^youtrack_{reason}$"):
        sync("reconcile")


def test_project_scope(youtrack):
    _, _, settings, _ = youtrack
    with pytest.raises(ConfigError, match="api_endpoint"):
        Settings.parse({**settings, "api_endpoint": settings["api_endpoint"] + "\n"})
    for project in ("ENG", "0-7/issues", "0-7,0-8", "0-7\n"):
        with pytest.raises(ConfigError, match="project_id"):
            Scope.parse({"project_id": project})

    for scope in (
        {},
        {"project_id": "0-7", "projects": ["ENG"]},
        {"project_id": "0-7", "exclude": ["HR"]},
        {"exclude": ["HR"]},
        {"projects": ["*", "ENG"]},
        {"projects": ["*"], "exclude": ["*"]},
    ):
        with pytest.raises(ConfigError):
            Scope.parse(scope)
    for keys in ([], [""], ["ENG", "ENG"], ["0-7"], ["123"], ["ENG "], ["a/b"], [1]):
        for scope in ({"projects": keys}, {"projects": ["*"], "exclude": keys}):
            with pytest.raises(ConfigError):
                Scope.parse(scope)


def test_discovery(youtrack):
    sync, views, _, calls = youtrack
    pages = views["Bearer primary"]
    pages.update({"0": [ISSUE], "1": []})
    [legacy] = sync("content").documents[0]["body"]["changes"]
    assert calls == ["Bearer primary"] * 2

    projects = {"0": [ENG, OLD], "2": [HR, OPS], "4": []}
    issues = {
        "0": [ISSUE, issue(OLD, 9), issue(HR, 10)],
        "3": [{**issue(ENG, 11), "visibility": LIMITED}, issue(OPS, 12)],
        "5": [],
    }
    pages.update(projects=projects, issues=issues)

    def changes(**scope):
        return sync("content", **scope).documents[0]["body"]["changes"]

    first, second = changes(projects=["*"], exclude=["HR"])
    assert first == legacy
    assert second["root_id"] == "youtrack:issue:2-12"
    assert second["metadata"]["project"] == "OPS"
    assert changes(projects=["ENG", "OPS"]) == [first, second]
    assert changes(projects=["ENG", "OPS"], exclude=["ENG"]) == [second]

    new = {"id": "0-11", "shortName": "VÝVOJ", "archived": False}
    projects.update({"4": [new], "5": []})
    issues.update({"5": [issue(new, 13)], "6": []})
    assert [row["metadata"]["project"] for row in changes(projects=["*"], exclude=["HR"])] == [
        "Engineering",
        "OPS",
        "VÝVOJ",
    ]


def test_project_selection_fails_closed(youtrack):
    sync, views, settings, calls = youtrack
    pages = views["Bearer primary"]
    pages.update(projects={"0": [ENG, OLD], "2": []}, issues={"0": []})
    for keys, excluded in (
        (["ENG", "UNKNOWN"], ["OLD"]),
        (["ENG", "OLD"], ["OLD"]),
        (["*"], ["ENG"]),
    ):
        with pytest.raises(ValueError, match="youtrack_project_mismatch"):
            sync("content", projects=keys, exclude=excluded)
    with pytest.raises(ValueError, match="youtrack_project_mismatch"):
        testkit.run_sync(
            "youtrack",
            "permissions",
            settings=settings,
            permissions="sync",
            scope={"projects": ["OLD"]},
        )
    for page in ([ENG], [{**OPS, "shortName": "ENG"}], [{**OPS, "archived": 0}], {}):
        pages["projects"]["2"] = page
        with pytest.raises(ValueError, match="youtrack_page_invalid"):
            sync("content", projects=["*"])

    for project, excluded in ((HR, "HRR"), (HR, "hr"), ({**HR, "shortName": "PEOPLE"}, "HR")):
        calls.clear()
        pages.update(
            projects={"0": [ENG, project], "2": []}, issues={"0": [issue(project, 3)], "1": []}
        )
        with pytest.raises(ValueError, match="youtrack_project_mismatch"):
            sync("content", projects=["*"], exclude=[excluded])
        assert len(calls) == 2  # Stop before the issue listing.


def test_archived_exclusion(youtrack):
    sync, views, *_ = youtrack
    views["Bearer primary"].update(
        projects={"0": [ENG, {**HR, "archived": True}, {**OLD, "shortName": "R & D"}], "3": []},
        issues={"0": [ISSUE, issue(HR, 3)], "2": []},
    )
    [row] = sync("content", projects=["*"], exclude=["HR"]).documents[0]["body"]["changes"]
    assert row["root_id"] == "youtrack:issue:2-8"


def test_edit_between_pages(youtrack):
    sync, views, *_ = youtrack
    created = [ISSUE, {**issue(OPS, 9), "updated": ISSUE["updated"] - 1}]

    def issues(skip, order):
        if skip == 1:
            created[1]["updated"] = ISSUE["updated"] + 1
        # The default updated-desc order moves the second issue ahead of the first.
        rows = (
            created
            if order == ["sort by: created asc"]
            else sorted(created, key=lambda row: row["updated"], reverse=True)
        )
        return rows[skip : skip + 1]

    views["Bearer primary"].update(projects={"0": [ENG, OPS], "2": []}, issues=issues)
    first, second = sync("content", projects=["*"]).documents[0]["body"]["changes"]
    assert first["root_id"] == "youtrack:issue:2-8"
    assert second["metadata"]["updated_at"] == "2023-11-14T22:13:20.124Z"


@pytest.fixture
def workspace(youtrack, monkeypatch):
    _, views, settings, _ = youtrack
    monkeypatch.setenv("FYRR_TEST_YOUTRACK_ALICE", "alice")
    settings["profiles"] = [{"user_id": "alice", "token": {"env": "FYRR_TEST_YOUTRACK_ALICE"}}]
    source = {
        "source_id": "work",
        "provider": "youtrack",
        "permissions": "sync",
        "settings": settings,
        "scope": {"projects": ["ENG", "OPS"]},
        "limits": asdict(testkit.DEFAULT_LIMITS),
    }
    pages = views["Bearer primary"]
    ops = issue(OPS, 9)
    pages.update(projects={"0": [ENG, OPS, HR], "3": []}, issues={"0": [ISSUE, ops], "2": []})
    [content] = runtime.open_connector(source).content(None)
    known = {row["root_id"]: row["source_revision"] for row in content.changes.to_pylist()}

    def scan():
        revisions = iter([list(known.items())])
        return runtime.open_connector(
            source, revision_view=(lambda roots: known, lambda: next(revisions, []))
        )

    return source, scan, content, known


@pytest.mark.parametrize("kind", ["permissions", "members"])
@pytest.mark.parametrize("limit", ["document_limit", "request_limit"])
def test_selected_reader_limit(youtrack, workspace, monkeypatch, kind, limit):
    _, views, *_ = youtrack
    source, scan, *_ = workspace
    source["scope"] = {"projects": ["ENG"]}
    # Four one-issue pages and an empty page. The primary needs only four requests.
    pages = {str(i): [issue(ENG, i)] for i in range(4)}
    pages["4"] = []
    views["Bearer alice"] = {"ENG": pages, "issues": pages}
    if limit == "document_limit":
        monkeypatch.setattr("fyrr_connectors.youtrack.connector.MAX_ENTRIES", 3)
    else:
        monkeypatch.setattr("fyrr_connectors._http.MAX_PAGES", 4)
    with pytest.raises(ValueError, match=f"^{limit}$"):
        next(getattr(scan(), kind)(None))


@pytest.mark.parametrize("hit", ["name-collision", "moved-issue"])
def test_foreign_reader_hit(youtrack, workspace, hit):
    _, views, *_ = youtrack
    source, scan, _, known = workspace
    primary = views["Bearer primary"]
    if hit == "name-collision":
        # The display name of E2 matches the short name of ENG.
        other = {**HR, "shortName": "E2"}
        primary["projects"]["0"] = [ENG, OPS, other]
        foreign = {**issue(other, 10), "project": {"id": other["id"], "name": "ENG"}}
    else:
        # The moved issue is still in the ENG search, but only OPS can prove access.
        foreign = issue(OPS, 10)
    ops = issue(OPS, 9)
    primary["issues"] = {"0": [ISSUE, ops, foreign], "3": []}
    [content] = runtime.open_connector(source).content(None)
    known.update({row["root_id"]: row["source_revision"] for row in content.changes.to_pylist()})
    views["Bearer alice"] = {
        "ENG": {"0": [foreign], "1": [ISSUE], "2": []},
        "OPS": {"0": [ops], "1": []},
    }
    grants = next(scan().permissions(None)).documents
    reader = ("usr:profile:work:alice",)
    expected = {"youtrack:issue:2-8": reader, "youtrack:issue:2-9": reader}
    if hit == "moved-issue":
        expected["youtrack:issue:2-10"] = ()
    assert {grant.root_id: grant.readers for grant in grants} == expected
    assert [user.id for user in next(scan().members(None)).users] == ["profile:work:alice"]


@pytest.mark.parametrize(
    ("status", "reason"),
    [(500, "transient_failure"), (503, "transient_failure"), (429, "rate_limited")],
)
def test_reader_search_outage(youtrack, workspace, monkeypatch, status, reason):
    _, views, *_ = youtrack
    _, scan, *_ = workspace
    monkeypatch.setattr("fyrr_connectors._http.time.sleep", lambda _: None)
    views["Bearer alice"] = {"ENG": {"0": [ISSUE], "1": []}, "OPS": {"0": status}}
    for read in (scan().permissions, scan().members):
        with pytest.raises(ValueError, match=f"^{reason}$"):
            next(read(None))


def test_workspace_permissions_and_deletes(youtrack, workspace, monkeypatch):
    _, views, _, calls = youtrack
    source, scan, content, known = workspace
    monkeypatch.setattr("fyrr_connectors.youtrack.connector.MAX_ENTRIES", 3)
    pages = views["Bearer primary"]
    ops = issue(OPS, 9)
    # Alice can read many unrelated issues. OPS denies access even after a partial page.
    views["Bearer alice"] = {
        "issues": {"0": [ISSUE, *(issue(HR, i) for i in range(4))], "5": []},
        "ENG": {"0": [ISSUE], "1": []},
        "OPS": {"0": [ops], "1": 403},
    }
    for keys in (["ENG", "OPS"], ["*"]):
        calls.clear()
        source["scope"] = {"projects": keys, "exclude": ["HR"]}
        grants = next(scan().permissions(None)).documents
        assert {grant.root_id: grant.readers for grant in grants} == {
            "youtrack:issue:2-8": ("usr:profile:work:alice",),
            "youtrack:issue:2-9": (),
        }
        assert calls.count("Bearer alice") == 8  # Two pages per project per pass.

    # The issue is gone and OPS disappears. A failed confirmation cannot delete either.
    pages["projects"] = {"0": [ENG, HR], "2": []}
    for confirmation in ({"error": "partial"}, [ISSUE], []):
        # Even a stale search hit for OPS no longer belongs to the source.
        walks = iter([[], confirmation])
        pages["issues"] = {"0": [ops], "1": walks.__next__, "2": []}
        if isinstance(confirmation, dict):
            with pytest.raises(ValueError, match="youtrack_page_invalid"):
                next(scan().content(content.cursor))
            continue
        [batch] = scan().content(content.cursor)
        deleted = batch.changes.to_pylist()
        assert all(row["op"] == "delete" for row in deleted)
        assert [row["root_id"] for row in deleted] == (
            ["youtrack:issue:2-9"] if confirmation else sorted(known)
        )


def test_delegated_issues(youtrack, monkeypatch):
    _, views, settings, calls = youtrack
    profiles = []
    for user in ("alice", "bob", "missing"):
        env = "FYRR_TEST_YOUTRACK_" + user.upper()
        if user == "missing":
            monkeypatch.delenv(env, raising=False)
        else:
            monkeypatch.setenv(env, user)
        profiles.append({"user_id": user, "token": {"env": env}})
    settings["profiles"] = profiles
    source = {
        "source_id": "eng",
        "provider": "youtrack",
        "permissions": "sync",
        "settings": settings,
        "scope": {"project_id": "0-7"},
        "limits": asdict(testkit.DEFAULT_LIMITS),
    }
    states = {
        "same": {"0": [ISSUE], "1": []},
        "no summary": {"0": [{**ISSUE, "summary": None}], "1": []},
        "changed": {"0": [{**ISSUE, "description": None}], "1": []},
        "retimed": {"0": [{**ISSUE, "updated": ISSUE["updated"] + 1}], "1": []},
        "restricted": {"0": [{**ISSUE, "visibility": LIMITED}], "1": []},
        "draft": {"0": [{**ISSUE, "isDraft": True}], "1": []},
        "absent": {"0": []},
        "partial": {"0": [ISSUE], "1": [{"id": "2-9", "project": ISSUE["project"]}]},
    }
    revisions = {}
    for state in ("same", "no summary"):
        calls.clear()
        views["Bearer primary"] = states[state]
        [content] = runtime.open_connector(source).content(None)
        [row] = content.changes.to_pylist()
        assert not row["readers"] and row["permission_revision"] == "fyrr:require-proof:v1"
        assert calls == ["Bearer primary"] * 2
        revisions[state] = row["source_revision"]
    assert revisions["same"] != revisions["no summary"]

    def scan(published=revisions["same"]):
        known = {row["root_id"]: published}
        pages = iter([list(known.items())])
        return runtime.open_connector(
            source, revision_view=(lambda roots: known, lambda: next(pages, []))
        )

    # Bob always sees the original issue. Alice's failed read must not revoke Bob.
    views["Bearer bob"] = states["same"]
    for primary, alice, published in product(
        sorted(states.keys() - {"partial"}), states, (*revisions.values(), "older")
    ):
        calls.clear()
        views["Bearer primary"] = states[primary]
        views["Bearer alice"] = states[alice]
        [grant] = next(scan(published).permissions(None)).documents
        expected = tuple(
            f"usr:profile:eng:{user}"
            for user, state in (("alice", alice), ("bob", "same"))
            if state == primary and published == revisions.get(state)
        )
        assert grant.root_id == row["root_id"]
        assert grant.readers == expected
        assert grant.permission_revision.startswith(f"fyrr:proof:v1:{published}:") == bool(expected)
        one_pass = (
            ["Bearer primary"] * len(states[primary])
            + ["Bearer alice"] * len(states[alice])
            + ["Bearer bob"] * 2
        )
        assert calls == one_pass * 2

    views["Bearer primary"] = states["partial"]
    with pytest.raises(ValueError, match="youtrack_visibility_invalid"):
        next(scan().permissions(None))
    views["Bearer primary"] = states["same"]
    views["Bearer alice"] = states["partial"]
    assert [user.id for user in next(scan().members(None)).users] == ["profile:eng:bob"]
    views["Bearer primary"] = states["restricted"]
    [change] = next(scan().content(None)).changes.to_pylist()
    assert change["root_id"] == row["root_id"] and change["op"] == "delete"

    calls.clear()
    with monkeypatch.context() as patch:
        patch.delitem(profiles[0], "token")
        with pytest.raises(ConfigError, match="token"):
            scan()
    for shared in ("FYRR_TEST_YOUTRACK", "FYRR_TEST_YOUTRACK_BOB"):
        with monkeypatch.context() as patch:
            patch.setitem(profiles[0]["token"], "env", shared)
            with pytest.raises(ConfigError, match="dedicated token"):
                scan()
    with monkeypatch.context() as patch:
        patch.setenv("FYRR_TEST_YOUTRACK_ALICE", "primary ")
        with pytest.raises(ConfigError, match="dedicated token"):
            next(scan().permissions(None))
    profiles[1]["user_id"] = "alice"
    with pytest.raises(ConfigError, match="duplicate user ID"):
        scan()
    assert not calls
