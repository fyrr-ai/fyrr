"""Installed provider against a local Shortcut REST API v4."""

import json
import re
from copy import deepcopy
from dataclasses import replace
from pathlib import Path
from types import SimpleNamespace
from urllib.parse import parse_qs, urlsplit

import pytest
from fake_http import JsonHandler, Serving
from file_scans import scan
from jsonschema import Draft7Validator

from fyrr_connectors import testkit
from fyrr_connectors.config import ConfigError
from fyrr_connectors.shortcut.config import Scope

APP = "https://app.shortcut.com/acme"
API = "/api/v4/acme"
STAMP = "2026-03-01T10:00:00Z"
ORDER = {"stories": "created_at", "epics": "updated_at"}


def nullable(field):
    return {"anyOf": [field, {"type": "null"}]} if field.pop("nullable", False) else field


SPEC = json.loads(
    (Path(__file__).parent / "specs/shortcut/responses.json").read_text(), object_hook=nullable
)
ROUTES = {
    re.compile(re.sub(r"\{[^}]+\}", "[^/]+", path)): name
    for path, name in SPEC["responses"].items()
}


def validate(path, body):
    [name] = [name for route, name in ROUTES.items() if route.fullmatch(path)]
    schema = SPEC["components"]["schemas"][name]
    Draft7Validator(SPEC).evolve(schema=schema).validate(body)


def wrap(rows, total=None, **extra):
    total = len(rows) if total is None else total
    return {
        "$schema": "https://api.app.shortcut.com/schema",
        "current_items": len(rows),
        "current_page": 1,
        "entities": rows,
        "total_items": total,
        "total_pages": max(1, -(-total // 100)),
        **extra,
    }


def comment(identity, text, kind="story", entity="comment:slim"):
    return {
        "entity_type": entity,
        "id": identity,
        "text": text,
        "deleted": False,
        "app_url": f"{APP}/{kind}/7#activity-{identity}",
        "uri": f"https://api.app.shortcut.com{API}/comments/{identity}",
    }


def nested(*rows, total=None):
    return {
        "current_items": len(rows),
        "entities": list(rows),
        "list_url": f"https://api.app.shortcut.com{API}/comments",
        "total_items": len(rows) if total is None else total,
    }


def item(kind, identity, *comments, **changes):
    state = {"entity_type": "epic-state:slim", "id": 5, "name": "Hotovo", "type": "done"}
    if kind == "story":
        state = {
            "entity_type": "workflow-state:slim",
            "id": 5,
            "name": "Hotovo",
            "uri": "https://api.app.shortcut.com/state",
            "workflow_name": "Vývoj",
        }
    return {
        "entity_type": kind,
        "id": identity,
        "name": f"Úkol {identity}",
        "description": "修正 🦊",
        "archived": False,
        "app_url": f"{APP}/{kind}/{identity}",
        "updated_at": STAMP,
        "comments": nested(*comments),
        "requester": {
            "entity_type": "member:slim",
            "id": "11111111-1111-4111-8111-111111111111",
            "name": "Jiří",
            "uri": "https://api.app.shortcut.com/member",
        },
        "epic_state" if kind == "epic" else "workflow_state": state,
        **changes,
    }


@pytest.fixture
def shortcut(monkeypatch):
    monkeypatch.setenv("FYRR_TEST_SHORTCUT", "synthetic")
    state = SimpleNamespace(
        slug="acme", stories=[], epics=[], comments={}, size=100, calls=[], answers={}, valid=True
    )

    class Handler(JsonHandler):
        def do_GET(self):
            url = urlsplit(self.path)
            query = {key: value for key, [value] in parse_qs(url.query).items()}
            state.calls.append(url.path)
            if self.headers.get("Authorization") != "Bearer synthetic":
                return self.send_json(401, {"message": "Unauthorized"})
            if url.path in state.answers:
                answer = state.answers[url.path]
                body = answer.pop(0) if isinstance(answer, list) else answer
            elif url.path == "/api/v4/whoami":
                body = {
                    "$schema": "https://api.app.shortcut.com/schema",
                    "entity": {"entity_type": "whoami", "workspace": {"slug": state.slug}},
                }
            else:
                resource = url.path.removeprefix(API + "/")
                rows = state.comments.get(resource)
                if rows is None:
                    rows = getattr(state, resource)
                    if "cursor" not in query:
                        archived = query.pop("filter") == "include_archived"
                        assert query.pop("order_by") == ORDER[resource]
                        assert query.pop("order_dir") == "asc"
                        state.archived = archived
                    rows = [row for row in rows if state.archived or not row["archived"]]
                start = int(query.pop("cursor", 0))
                assert query == ({} if start else {"limit": "100"})
                end = start + state.size
                more = {}
                if end < len(rows):
                    link = f"https://api.app.shortcut.com{url.path}?cursor={end}"
                    more = {"next_page_url": link}
                body = wrap(rows[start:end], len(rows), **more)
            if state.valid:
                validate(url.path, body)
            self.send_json(200, body)

    with Serving(Handler) as server:
        state.settings = {
            "api_endpoint": server.endpoint,
            "api_token": {"env": "FYRR_TEST_SHORTCUT"},
        }
        state.scope = {"workspace": "acme"}

        def sync(known=None, **kwargs):
            state.calls.clear()
            source = scan("shortcut", state.settings, state.scope, known or {}, **kwargs)
            for batch in source.content(None):
                yield from batch.changes.to_pylist()

        def content(**limits):
            result = testkit.run_sync(
                "shortcut",
                "content",
                settings=state.settings,
                scope=state.scope,
                limits=replace(testkit.DEFAULT_LIMITS, **limits),
            )
            return [row for batch in result.documents for row in batch["body"]["changes"]]

        state.sync, state.content = sync, content
        yield state


def texts(row):
    return [section["text"] for section in row["sections"]]


def test_stories_and_epics_with_comments(shortcut):
    deleted = {**comment(None, None), "deleted": True, "app_url": None, "uri": None}
    shortcut.stories = [
        item("story", 7, comment(82, "Druhý"), deleted, comment(81, "<OK> & 🦊"), comment(83, " ")),
        item("story", 8, description="", name=" "),
    ]
    shortcut.epics = [item("epic", 7, comment(9, "Epik", "epic", "threaded-comment:slim"))]
    story, blank, epic = shortcut.content()
    assert story["root_id"] == "shortcut:acme:story:7"
    assert epic["root_id"] == "shortcut:acme:epic:7"
    assert story["readers"] == ["grp:testkit"]
    assert story["metadata"] == {
        "source_type": "shortcut-story",
        "source_uri": APP + "/story/7",
        "title": "Úkol 7",
        "project": "acme",
        "status": "Hotovo",
        "author": "Jiří",
        "updated_at": STAMP,
        "labels": [],
    }
    first, second = (f"{APP}/story/7#activity-{n}" for n in (81, 82))
    assert texts(story) == [
        "Úkol 7\n\n修正 🦊",
        f"Comment on Úkol 7:\n<OK> & 🦊\n{first}",
        f"Comment on Úkol 7:\nDruhý\n{second}",
    ]
    assert [s["location"]["label"] for s in story["sections"][1:]] == [first, second]
    assert texts(blank) == ["Story 8"]
    assert texts(epic)[1] == f"Comment on Úkol 7:\nEpik\n{APP}/epic/7#activity-9"
    assert shortcut.calls == ["/api/v4/whoami", API + "/stories", API + "/epics"]


def test_paging_and_long_discussions(shortcut):
    shortcut.size = 2
    shortcut.stories = [item("story", n) for n in range(1, 6)]
    shortcut.epics = [item("epic", 1, comment(1, "short", "epic", "threaded-comment:slim"))]
    shortcut.epics[0]["comments"]["total_items"] = 3
    long = "slovo " * 5000
    shortcut.comments["epics/1/comments"] = [
        comment(n, text, "epic", "threaded-comment") for n, text in ((1, "a"), (2, long), (3, "c"))
    ]
    *stories, epic = shortcut.content()
    assert [row["root_id"] for row in stories] == [f"shortcut:acme:story:{n}" for n in range(1, 6)]
    parts = [s for s in epic["sections"][1:] if s["location"]["label"].endswith("-2")]
    assert len(parts) == 2 and all(len(s["text"].encode()) <= 16384 for s in parts)
    assert all(s["text"].endswith("\n" + s["location"]["label"]) for s in parts)
    assert len(epic["sections"]) == 5
    assert shortcut.calls.count(API + "/stories") == 3
    assert shortcut.calls.count(API + "/epics/1/comments") == 2
    assert texts(shortcut.content(document_max_bytes=len(long))[-1]) == ["\0"]
    shortcut.comments["epics/1/comments"][2]["text"] = "\0"
    assert texts(shortcut.content()[-1]) == ["\0"]


def test_missing_comments_change_nothing(shortcut):
    shortcut.stories = [item("story", 7, *(comment(n, "text") for n in (1, 2, 3)))]
    known = {row["root_id"]: row["source_revision"] for row in shortcut.sync()}
    shortcut.stories[0]["comments"] = nested(comment(1, "text"), total=3)
    for rows in ([], [comment(1, "text", entity="comment")]):
        shortcut.comments["stories/7/comments"] = rows
        with pytest.raises(ValueError, match="shortcut_comment_invalid"):
            list(shortcut.sync(known))
    shortcut.comments["stories/7/comments"] = [
        comment(n, "text", entity="comment") for n in (1, 2, 3)
    ]
    assert not list(shortcut.sync(known))


def test_archived(shortcut):
    shortcut.stories = [item("story", 1), item("story", 2, archived=True)]
    shortcut.epics = [item("epic", 3, archived=True)]
    [row] = shortcut.sync()
    assert row["root_id"].endswith(":1")
    # The connector checks the flag too, in case the filter is not applied.
    shortcut.answers[API + "/epics"] = wrap(shortcut.epics)
    assert len(list(shortcut.sync())) == 1
    shortcut.scope["include_archived"] = True
    assert len(list(shortcut.sync())) == 3


def test_changes_and_deletions(shortcut):
    shortcut.stories = [item("story", n, comment(n, "before")) for n in (1, 2, 3)]
    known = {row["root_id"]: row["source_revision"] for row in shortcut.sync()}
    assert not list(shortcut.sync(known)) and len(shortcut.calls) == 3
    shortcut.stories[1]["comments"]["entities"][0]["text"] = "after"
    [change] = shortcut.sync(known)
    assert change["root_id"].endswith(":2") and "after" in texts(change)[1]
    known[change["root_id"]] = change["source_revision"]
    # A story that only one of two reads misses stays.
    shortcut.answers[API + "/stories"] = [wrap(shortcut.stories[1:]), wrap(shortcut.stories)]
    assert not list(shortcut.sync(known)) and len(shortcut.calls) == 6
    shortcut.answers.clear()
    del shortcut.stories[0]
    [gone] = shortcut.sync(known)
    assert gone["op"] == "delete" and gone["root_id"].endswith(":1")
    assert len(shortcut.calls) == 6


def test_epic_changed_during_the_read(shortcut):
    first, second = item("epic", 1), item("epic", 2)
    link = f"https://api.app.shortcut.com{API}/epics?cursor=x"
    page = wrap([first], 2, next_page_url=link)
    shortcut.answers[API + "/epics"] = [page, wrap([second, first], 2)]
    assert [row["root_id"][-1] for row in shortcut.sync()] == ["1", "2"]
    # The last page must not hide what an earlier one announced.
    for last in (wrap([first], 2), wrap([first], 1), wrap([], 0)):
        shortcut.answers[API + "/epics"] = [page, last]
        with pytest.raises(ValueError, match="shortcut_page_invalid"):
            list(shortcut.sync())


LINK = f"https://api.app.shortcut.com{API}/stories"


@pytest.mark.parametrize(
    ("change", "error"),
    [
        ({"total_items": 3}, "page"),
        ({"total_items": -1}, "page"),
        ({"current_items": 1}, "page"),
        ({"entities": {}}, "page"),
        ({"entities": None}, "page"),
        ({"total_items": None}, "page"),
        ({"next_page_url": LINK}, "page"),
        ({"next_page_url": LINK + "?cursor="}, "page"),
        ({"next_page_url": LINK + "?cursor=x&limit=5"}, "page"),
        ({"next_page_url": LINK + "?cursor=x&cursor=y"}, "page"),
        ({"next_page_url": LINK + "?cursor=x#y"}, "page"),
        ({"next_page_url": LINK.replace("stories", "epics") + "?cursor=x"}, "page"),
        ({"next_page_url": LINK + "?cursor=x"}, "page"),
        ({"next_page_url": 7}, "page"),
    ],
)
def test_incomplete_lists_delete_nothing(shortcut, change, error):
    shortcut.valid = False
    shortcut.stories = [item("story", 1), item("story", 2)]
    known = {row["root_id"]: row["source_revision"] for row in shortcut.sync()}
    known["shortcut:acme:story:3"] = "old"
    shortcut.answers[API + "/stories"] = wrap(shortcut.stories) | change
    rows = []
    with pytest.raises(ValueError, match=f"^shortcut_{error}_invalid$"):
        rows.extend(shortcut.sync(known))
    assert not rows
    followed = change.get("next_page_url") == LINK + "?cursor=x"
    assert shortcut.calls.count(API + "/stories") == 1 + followed


def test_unknown_answers_delete_nothing(shortcut, subtests):
    shortcut.valid = False
    kinds = {"stories": "story", "epics": "epic"}
    for resource, kind in kinds.items():
        complete = item(kind, 1, comment(1, "text", kind))
        setattr(shortcut, resource, [complete])
        known = {row["root_id"]: row["source_revision"] for row in shortcut.sync()}
        known[f"shortcut:acme:{kind}:2"] = "old"
        changes = [((key,), value) for key in complete for value in ("omit", None, 1.5)]
        changes += [(("comments", key), "omit") for key in ("current_items", "entities")]
        changes += [(("comments", "total_items"), value) for value in ("omit", None, -1)]
        state = "workflow_state" if kind == "story" else "epic_state"
        changes += [((key, "name"), value) for key in (state, "requester") for value in ("omit", 7)]
        changes += [
            (("comments", "entities", 0, key), value)
            for key in ("id", "text", "deleted", "app_url")
            for value in ("omit", None, 1.5)
        ]
        changes += [
            (("app_url",), url)
            for url in ("http://app.shortcut.com/acme/story/1", "https://x.test/acme/", f"{APP} /1")
        ]
        changes += [(("app_url",), APP + "x/story/1"), (("updated_at",), "2026-03-01T10:00:00")]
        for keys, value in changes:
            with subtests.test(kind=kind, field=keys, value=value):
                answer = deepcopy(complete)
                target = answer
                for key in keys[:-1]:
                    target = target[key]
                if value == "omit":
                    del target[keys[-1]]
                else:
                    target[keys[-1]] = value
                shortcut.answers = {f"{API}/{resource}": wrap([answer])}
                rows = []
                if keys in (("description",), ("requester",)) and value is None:
                    rows.extend(shortcut.sync(known))
                    assert rows[-1]["op"] == "delete"
                    continue
                # The types make a field optional because the `fields` parameter can leave it
                # out. The connector never sends it, so a missing one is an unknown answer.
                with pytest.raises(ValueError, match=r"^shortcut_(item|comment|page)_invalid$"):
                    rows.extend(shortcut.sync(known))
                assert all(row["op"] != "delete" for row in rows)
        shortcut.answers = {}


def test_wrong_workspace_or_token(shortcut, monkeypatch):
    shortcut.stories = [item("story", 1)]
    known = {row["root_id"]: row["source_revision"] for row in shortcut.sync()}
    shortcut.stories = []
    shortcut.slug = "other"
    with pytest.raises(ValueError, match="shortcut_workspace_mismatch"):
        list(shortcut.sync(known))
    assert shortcut.calls == ["/api/v4/whoami"]
    monkeypatch.setenv("FYRR_TEST_SHORTCUT", "v3-token")
    with pytest.raises(ValueError, match="http_failure"):
        list(shortcut.sync(known))


def test_fixed_readers_only(shortcut):
    with pytest.raises(ValueError, match="fixed"):
        list(shortcut.sync(readers=()))
    for workspace in ("", "a/b", "../x", "acme\n", "-x"):
        with pytest.raises(ConfigError):
            Scope.parse({"workspace": workspace})
