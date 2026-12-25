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


def test_key_binds_reader_proofs_and_later_scans_to_team_id(linear, monkeypatch):
    _, calls, settings, replies = linear
    monkeypatch.setenv("FYRR_PERSONAL", "personal")
    settings["profiles"] = [{"user_id": "reader", "api_key": {"env": "FYRR_PERSONAL"}}]
    source = {
        "source_id": "eng",
        "provider": "linear",
        "permissions": "sync",
        "scope": {"team_ids": ["ENG"]},
        "settings": settings,
        "limits": asdict(testkit.DEFAULT_LIMITS),
    }
    replies.extend([teams(TEAM), issues()])
    [batch] = runtime.open_connector(source).content(None)
    [row] = batch.changes.to_pylist()
    known = [(row["root_id"], row["source_revision"])]
    assert "ENG" not in row["source_revision"]

    def scan():
        pages = iter([known])
        return runtime.open_connector(
            source, revision_view=(lambda _: dict(known), lambda: next(pages, []))
        )

    replies.extend([teams(TEAM), issues()])
    assert not list(scan().content(batch.cursor))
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
