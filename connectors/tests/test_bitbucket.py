"""One real HTTP and Arrow scan of Bitbucket Cloud pull requests and comments."""

from dataclasses import asdict
from itertools import product
from urllib.parse import parse_qs, urlsplit

import pytest
from fake_http import JsonHandler, Serving

from fyrr_connectors import runtime, testkit
from fyrr_connectors.bitbucket.config import Scope, Settings
from fyrr_connectors.config import ConfigError

_PATH = "/2.0/repositories/fyrr/docs/pullrequests"
_QUERY = "state=OPEN&state=MERGED&state=DECLINED&state=SUPERSEDED&pagelen=50"


@pytest.fixture
def bitbucket(monkeypatch):
    monkeypatch.setenv("FYRR_TEST_BITBUCKET", "test-token")
    pr = {
        "id": 7,
        "title": "Čas",
        "summary": {"raw": "修正"},
        "state": "MERGED",
        "draft": False,
        "destination": {"repository": {"full_name": "fyrr/docs"}},
        "updated_on": "2026-03-01T10:00:00Z",
    }
    comment = {
        "id": 1,
        "pullrequest": {"id": 7},
        "content": {"raw": "řešení"},
        "deleted": False,
        "pending": False,
        "inline": {"path": "docs.md"},
        "updated_on": pr["updated_on"],
    }
    drafts = [{**pr, "id": i, "draft": True} for i in range(10, 60)]
    first = {"values": drafts, "page": 1, "pagelen": 50, "size": 51}
    second = {"values": [pr], "page": 2, "pagelen": 50, "size": 51}
    comments = {
        "values": [
            comment,
            {**comment, "id": 2, "pending": True},
            {"id": 3, "pullrequest": {"id": 7}, "deleted": True},
        ],
        "page": 1,
        "pagelen": 50,
        "size": 3,
    }

    views = {"Bearer test-token": (first, comments)}

    class Handler(JsonHandler):
        def do_GET(self):
            url = urlsplit(self.path)
            query = parse_qs(url.query)
            if view := views.get(self.headers.get("Authorization")):
                if url.path == _PATH and query == parse_qs(_QUERY):
                    return self.send_json(200, view[0])
                if url.path == _PATH and query == parse_qs(_QUERY + "&page=2"):
                    return self.send_json(200, second)
                if url.path == _PATH + "/7/comments" and query == {"pagelen": ["50"]}:
                    return self.send_json(200, view[1])
            self.send_json(400, {})

    with Serving(Handler) as server:
        first["next"] = f"{server.endpoint}{_PATH}?{_QUERY}&page=2"

        settings = {
            "api_endpoint": server.endpoint,
            "access_token": {"env": "FYRR_TEST_BITBUCKET"},
        }
        scope = {"workspace": "fyrr", "repository": "docs"}

        def sync(kind):
            return testkit.run_sync(
                "bitbucket",
                kind,
                settings=settings,
                scope=scope,
                readers=["grp:dev"],
            )

        items = dict(first=first, second=second, pr=pr, comments=comments, comment=comment)
        yield sync, items, views, settings, scope


def test_pr_and_published_comments(bitbucket):
    sync, items, *_ = bitbucket
    pr, row = [r for part in sync("content").documents for r in part["body"]["changes"]]
    assert pr["root_id"] == "bitbucket:fyrr/docs:pr:7"
    assert pr["sections"][0]["text"] == "Čas\n\n修正"
    assert pr["metadata"]["status"] == "MERGED"
    assert row["root_id"] == pr["root_id"] + ":comment:1"
    assert (
        row["metadata"]["source_uri"]
        == "https://bitbucket.org/fyrr/docs/pull-requests/7/_/diff#comment-1"
    )
    assert row["sections"][0]["text"] == "Čas\n\nřešení"
    assert pr["readers"] == row["readers"] == ["grp:dev"]

    # Only the integer 0 skips the comments request; its answer here would add a document.
    for count, roots in ((0, 1), (3, 2), (None, 2), (False, 2), ("0", 2)):
        items["pr"]["comment_count"] = count
        assert len(sync("reconcile").documents[-1]["body"]["root_ids"]) == roots
    del items["pr"]["comment_count"]

    items["comment"]["deleted"] = True
    listing = sync("reconcile").documents[-1]["body"]
    assert listing["complete"] and listing["root_ids"] == [pr["root_id"]]


@pytest.mark.parametrize(
    ("target", "update", "reason"),
    [
        ("first", {"next": None}, "pagination"),
        ("first", {"next": "https://example.org" + _PATH + "?" + _QUERY + "&page=2"}, "pagination"),
        ("second", {"size": 52}, "pagination"),
        ("second", {"error": {}}, "pagination"),
        ("pr", {"id": 10}, "pagination"),
        ("pr", {"destination": {"repository": {"full_name": "fyrr/other"}}}, "repository"),
        ("pr", {"draft": None}, "draft"),
        ("pr", {"state": "unknown"}, "pull_request"),
        ("pr", {"summary": {}}, "text"),
        ("comments", {"size": 4}, "pagination"),
        ("comment", {"updated_on": "2026-03-01"}, "timestamp"),
        ("comment", {"pending": None}, "visibility"),
        ("comment", {"pullrequest": {"id": 8}}, "parent"),
    ],
)
def test_incomplete_listing_fails(bitbucket, target, update, reason):
    sync, items, *_ = bitbucket
    items[target].update(update)
    with pytest.raises(ValueError, match=f"bitbucket_{reason}"):
        sync("reconcile")


def test_delegated_revisions(bitbucket, monkeypatch):
    _, items, views, settings, scope = bitbucket
    profiles = []
    for user in ("alice", "bob", "missing"):
        env = "FYRR_TEST_BITBUCKET_" + user.upper()
        if user == "missing":
            monkeypatch.delenv(env, raising=False)
        else:
            monkeypatch.setenv(env, user)
        profiles.append({"user_id": user, "access_token": {"env": env}})
    settings["profiles"] = profiles
    source = {
        "source_id": "docs",
        "provider": "bitbucket",
        "permissions": "sync",
        "settings": settings,
        "scope": scope,
        "limits": asdict(testkit.DEFAULT_LIMITS),
    }

    def page(*rows):
        return {"values": rows, "page": 1, "pagelen": 50, "size": len(rows)}

    pr, comment = items["pr"], items["comment"]
    edited_pr = {**pr, "summary": {"raw": "new"}}
    edited_comment = {**comment, "content": {"raw": "new"}}
    # Each pair models the PR and comment editions independently. A failed
    # comment listing also invalidates the PR that the profile already read.
    states = {
        "original": (page(pr), page(comment), (0, 0)),
        "edited": (page(edited_pr), page(edited_comment), (1, 1)),
        "summary": (page(edited_pr), page(comment), (1, 0)),
        "retimed": (page(pr), page({**comment, "updated_on": "2026-03-02T00:00Z"}), (0, 2)),
        "pending": (page(pr), page({**comment, "pending": True}), (0, None)),
        "draft": (page({**pr, "draft": True}), page(), (None, None)),
        "absent": (page(), page(), (None, None)),
        "partial": (page(pr), {**page(comment), "size": 2}, (None, None)),
    }
    revisions = []
    for state in ("original", "edited"):
        views["Bearer test-token"] = states[state][:2]
        [batch] = runtime.open_connector(source).content(None)
        rows = batch.changes.to_pylist()
        assert all(
            not r["readers"] and r["permission_revision"] == "fyrr:require-proof:v1" for r in rows
        )
        revisions.append({r["root_id"]: r["source_revision"] for r in rows})
    roots = list(revisions[0])
    assert len(roots) == 2 and all(revisions[0][r] != revisions[1][r] for r in roots)

    def scan(published=(0, 0)):
        known = {root: revisions[i][root] for root, i in zip(roots, published, strict=True)}
        pages = iter([list(known.items())])
        return runtime.open_connector(
            source, revision_view=(lambda ids: known, lambda: next(pages, []))
        )

    views["Bearer bob"] = states["original"][:2]
    for primary, alice, published in product(
        sorted(states.keys() - {"partial"}), states, product(range(2), repeat=2)
    ):
        views["Bearer test-token"] = states[primary][:2]
        views["Bearer alice"] = states[alice][:2]
        [permissions] = scan(published).permissions(None)
        for i, grant in enumerate(permissions.documents):
            expected = tuple(
                f"usr:profile:docs:{user}"
                for user, state in (("alice", alice), ("bob", "original"))
                if states[state][2][i] == states[primary][2][i] == published[i]
            )
            assert grant.root_id == roots[i] and grant.readers == expected
            revision = revisions[published[i]][grant.root_id]
            assert grant.permission_revision.startswith(f"fyrr:proof:v1:{revision}:") == bool(
                expected
            )
        assert len(permissions.documents) == 2

    views["Bearer test-token"] = states["partial"][:2]
    with pytest.raises(ValueError, match="bitbucket_pagination_invalid"):
        next(scan().permissions(None))
    views["Bearer test-token"] = states["original"][:2]
    views["Bearer alice"] = states["partial"][:2]
    assert [user.id for user in next(scan().members(None)).users] == ["profile:docs:bob"]
    views["Bearer test-token"] = states["pending"][:2]
    [change] = next(scan().content(None)).changes.to_pylist()
    assert change["op"] == "delete" and change["root_id"] == roots[1]


def test_account_and_scope_validation(bitbucket, monkeypatch):
    _, _, _, settings, scope = bitbucket

    for key in scope:
        for suffix in ("/other", "\n"):
            with pytest.raises(ConfigError, match=key):
                Scope.parse({**scope, key: scope[key] + suffix})
    with pytest.raises(ConfigError, match="api_endpoint"):
        Settings.parse({**settings, "api_endpoint": settings["api_endpoint"] + "\n"})
    alice = {"user_id": "alice", "access_token": {"env": "FYRR_TEST_BITBUCKET_ALICE"}}
    bob = {"user_id": "bob", "access_token": {"env": "FYRR_TEST_BITBUCKET_BOB"}}
    settings["profiles"] = [alice, bob]
    for update, reason in [
        ({"user_id": "bob"}, "duplicate user ID"),
        ({"user_id": "alice\n"}, "user_id"),
        ({"access_token": settings["access_token"]}, "dedicated token"),
        ({"access_token": bob["access_token"]}, "dedicated token"),
    ]:
        with monkeypatch.context() as patch:
            for key, value in update.items():
                patch.setitem(alice, key, value)
            with pytest.raises(ConfigError, match=reason):
                Settings.parse(settings)
