"""Team keys over the same loopback GraphQL service as UUID scopes."""

import sys
from dataclasses import asdict
from pathlib import Path

import pytest

from fyrr_connectors import runtime, testkit

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from fake_http import check_source
from test_linear import ISSUE, OTHER, TEAM, page
from test_linear import linear as linear


def teams(*ids, more=False):
    return {
        "data": {
            "teams": {
                "nodes": [{"id": team, "key": "ENG"} for team in ids],
                "pageInfo": {"hasNextPage": more, "endCursor": "next" if more else None},
            }
        }
    }


def issues():
    result = page(ISSUE)
    result["data"]["team"]["key"] = "ENG"
    return result


def test_key_check_and_listing(linear):
    run, calls, settings, replies = linear
    scope = {"team_ids": ["ENG", OTHER]}
    replies.extend([teams(TEAM), page(team=OTHER)])
    assert check_source("linear", settings, scope) == {"t": "done", "count": 2}
    assert all("issues" not in request["query"] for _, _, request in calls)
    assert calls[0][2]["variables"]["keys"] == ["ENG"]
    assert calls[1][2]["variables"] == {"team": OTHER}
    replies.append({"errors": [{"message": "private-title", "extensions": {"code": "FORBIDDEN"}}]})
    assert check_source("linear", settings, scope) == {
        "t": "failed",
        "cause": "permission_missing",
        "code": "http_failure",
    }
    for pages, code in [
        ([teams()], "linear_team_ids_invalid"),
        ([teams(TEAM, more=True), teams(OTHER)], "linear_team_ids_invalid"),
        ([teams(OTHER)], "linear_team_ids_invalid"),
        ([teams("private-title")], "linear_page_invalid"),
        ([{**teams(TEAM), "errors": [{"message": "private-title"}]}], "linear_graphql_error"),
    ]:
        replies.extend(pages)
        assert check_source("linear", settings, scope) == {
            "t": "failed",
            "cause": "other",
            "code": code,
        }
        with pytest.raises(ValueError, match=f"^{code}$"):
            run("reconcile", *pages, teams=scope["team_ids"])
    result = run("reconcile", *[teams(TEAM), issues()] * 2, teams=["ENG"])
    assert result.documents[-1]["body"]["root_ids"] == ["linear:issue:" + ISSUE["id"]]
    with pytest.raises(ValueError, match=r"^linear_team_ids_invalid$"):
        run("reconcile", teams(TEAM), issues(), teams(OTHER), teams=["ENG"])
    with pytest.raises(ValueError, match=r"^linear_team_ids_invalid$"):
        run("content", teams(TEAM), page(ISSUE), teams=["ENG"])


@pytest.fixture
def keyed(linear, monkeypatch):
    _, calls, settings, replies = linear
    monkeypatch.setenv("FYRR_PERSONAL", "personal")
    settings["profiles"] = [{"user_id": "reader", "api_key": {"env": "FYRR_PERSONAL"}}]
    source = dict(
        source_id="eng",
        provider="linear",
        permissions="sync",
        settings=settings,
        scope={"team_ids": ["ENG"]},
        limits=asdict(testkit.DEFAULT_LIMITS),
    )
    known = {}

    def scan(*, profiles=True, **options):
        if not profiles:
            options["settings"] = settings | {"profiles": []}
        pages = iter([list(known.items())])
        return runtime.open_connector(
            source | options, revision_view=(lambda _: known, lambda: next(pages, []))
        )

    return calls, replies, known, scan


def test_key_binds_reader_proofs_and_later_scans_to_team_id(keyed):
    calls, replies, known, scan = keyed
    replies.extend([teams(TEAM), issues()])
    [batch] = scan().content(None)
    [row] = batch.changes.to_pylist()
    known[row["root_id"]] = row["source_revision"]
    assert "ENG" not in row["source_revision"]

    replies.extend([teams(TEAM), issues()])
    assert not list(scan().content(batch.cursor))
    replies.extend([teams(TEAM), issues()])
    [reset] = scan(full=True).content(None)
    assert reset.cursor == batch.cursor and not reset.changes.num_rows
    for kind in ("permissions", "members"):
        calls.clear()
        replies.extend([teams(TEAM), issues(), issues()] * 2)
        [access] = scan().run(kind, None)
        if kind == "permissions":
            assert access.documents[0].readers == ("usr:profile:eng:reader",)
        else:
            assert [user.id for user in access.users] == ["profile:eng:reader"]
        assert [req["variables"] for _, auth, req in calls if auth == "personal"] == [
            {"team": TEAM, "after": None, "first": 50}
        ] * 2
    replies.extend([teams(TEAM), issues(), page(ISSUE, team=OTHER)] * 2)
    assert not next(scan().permissions(None)).documents[0].readers
    for kind in ("content", "reconcile", "permissions", "members"):
        for changed in (teams(OTHER), teams(), teams(TEAM, OTHER)):
            replies.append(changed)
            with pytest.raises(ValueError, match=r"^linear_team_ids_invalid$"):
                next(scan().run(kind, None))


def test_team_order_does_not_change_the_cursor(keyed):
    _, replies, _, scan = keyed
    scope = {"team_ids": ["ENG", "OPS"]}
    result = teams(TEAM, OTHER)
    nodes = result["data"]["teams"]["nodes"]
    nodes[1]["key"] = "OPS"
    eng, ops = page(), page(team=OTHER)
    eng["data"]["team"]["key"] = "ENG"
    ops["data"]["team"]["key"] = "OPS"
    replies.extend([result, eng, ops])
    [first] = scan(scope=scope).content(None)
    nodes.reverse()
    replies.extend([result, eng, ops])
    assert not list(scan(scope=scope).content(first.cursor))


@pytest.mark.parametrize("kind", ["permissions", "members"])
def test_removed_profile_retains_empty_team_binding(keyed, kind):
    calls, replies, _, scan = keyed
    empty = page()
    empty["data"]["team"]["key"] = "ENG"
    replies.extend([teams(TEAM), empty, empty] * 2)
    [first] = scan().run(kind, None)
    calls.clear()
    [removed] = scan(profiles=False).run(kind, first.cursor)
    [reset] = scan(profiles=False, full=True, related_cursors=[first.cursor]).run(kind, None)
    assert not calls
    assert removed.cursor == reset.cursor == first.cursor
    replies.append(teams(OTHER))
    with pytest.raises(ValueError, match=r"^linear_team_ids_invalid$"):
        list(scan().run(kind, removed.cursor))
    assert len(calls) == 1 and "issues" not in calls[0][2]["query"]


@pytest.mark.parametrize("initial", ["empty", "pending", "committed"])
def test_empty_team_keeps_its_identity(keyed, initial):
    calls, replies, known, scan = keyed
    empty = page()
    empty["data"]["team"]["key"] = "ENG"
    cursor = None
    if initial != "empty":
        replies.extend([teams(TEAM), issues()])
        [batch] = scan().content(None)
        [row] = batch.changes.to_pylist()
        known[row["root_id"]] = row["source_revision"]
        cursor = batch.cursor
    replies.extend([teams(TEAM), empty] * (2 if known else 1))
    [content] = scan().content(cursor)
    if known:
        [change] = content.changes.to_pylist()
        assert change["op"] == "delete"
        # Pending deletes mask the last revision. It stays absent after commit.
        known.clear()
        if initial == "committed":
            # A complete, unchanged rescan must not discard the saved binding.
            replies.extend([teams(TEAM), empty])
            assert not list(scan().content(content.cursor))
    else:
        assert not content.changes.num_rows
    replies.extend([teams(TEAM), empty] * 2)
    [listing] = scan().listing(None)
    cursors = {"content": content.cursor, "reconcile": listing.cursor}
    for kind in ("permissions", "members"):
        replies.extend([teams(TEAM), empty, empty] * 2)
        [batch] = scan().run(kind, None)
        cursors[kind] = batch.cursor

    for kind, saved in cursors.items():
        assert "ENG" not in saved
        calls.clear()
        replies.append(teams(OTHER))
        with pytest.raises(ValueError, match=r"^linear_team_ids_invalid$"):
            list(scan().run(kind, saved))
        assert len(calls) == 1 and "issues" not in calls[0][2]["query"]
    replies.append(teams(OTHER))
    with pytest.raises(ValueError, match=r"^linear_team_ids_invalid$"):
        list(scan(full=True).content(None))
