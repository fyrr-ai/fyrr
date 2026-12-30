"""Team keys over the same loopback GraphQL service as UUID scopes."""

import sys
from dataclasses import asdict
from pathlib import Path

import pytest

from fyrr_connectors import runtime, testkit

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from fake_http import check_source
from test_linear import ISSUE, OTHER, SECOND, TEAM, page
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


ORG = "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa"
ENG = {"id": TEAM, "key": "ENG", "private": False, "visibility": "public"}
OPS = {**ENG, "id": OTHER, "key": "OPS"}
ALL = {"team_ids": ["*"]}


def workspace(*nodes, org=ORG, more=False):
    data = teams(more=more)["data"]
    data["organization"] = {"id": org}
    data["teams"]["nodes"] = nodes
    return {"data": data}


def team_page(team, *nodes):
    result = page(*({**node, "team": {"id": team["id"]}} for node in nodes), team=team["id"])
    result["data"]["team"].update(team)
    return result


def test_discovery_follows_public_teams_and_confirms_removals(keyed, linear):
    calls, replies, known, scan = keyed
    secret = {"id": ISSUE["id"], "key": "HR", "private": True, "visibility": "private"}
    skip = {**ENG, "id": SECOND["id"], "key": "SKIP"}
    scope = {**ALL, "exclude": ["SKIP", ORG]}
    hidden = {**ENG, "id": ORG, "key": "OMIT"}
    restricted = {
        **ENG,
        "id": "bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb",
        "key": "SUB",
        "visibility": "restricted",
    }
    first = workspace(secret, restricted, skip, more=True)
    last = workspace(hidden, ENG)
    replies.extend([first, last])
    assert check_source("linear", linear[2], scope) == {"t": "done", "count": 1}
    assert [req["variables"] for _, _, req in calls] == [{"after": None}, {"after": "next"}]
    assert all(
        "organization { id }" in req["query"] and "id key private visibility" in req["query"]
        for _, _, req in calls
    )
    eng, ops = team_page(ENG, ISSUE), team_page(OPS, SECOND)
    replies.extend([first, last, eng])
    [initial] = scan(scope=scope).content(None)
    [row] = initial.changes.to_pylist()
    known[row["root_id"]] = row["source_revision"]
    replies.extend([first, workspace(hidden, ENG, OPS), eng, ops])
    [added] = scan(scope=scope).content(initial.cursor)
    [new] = added.changes.to_pylist()
    assert new["root_id"] == "linear:issue:" + SECOND["id"]
    known[new["root_id"]] = new["source_revision"]
    assert [r["variables"]["team"] for _, _, r in calls if "issues(" in r["query"]] == [
        TEAM,
        TEAM,
        OTHER,
    ]
    calls.clear()
    walk = [first, last, eng]
    replies.extend([*walk, first, {"errors": [{"message": "failed"}]}])
    with pytest.raises(ValueError, match="linear_graphql_error"):
        next(scan(scope=scope).content(added.cursor))
    replies.extend(walk * 2)
    [removed] = scan(scope=scope).content(added.cursor)
    [change] = removed.changes.to_pylist()
    assert change["op"] == "delete" and change["root_id"] == new["root_id"]
    assert "priorityLabel" not in calls[-1][2]["query"]
    assert "key private visibility" in calls[-1][2]["query"]
    known.clear()
    replies.extend([teams(TEAM), team_page({**ENG, "private": True}, ISSUE)])
    assert next(scan().content(None)).changes.num_rows == 1


def test_uncertain_team_selection_cannot_delete(keyed):
    calls, replies, known, scan = keyed
    known["linear:issue:" + ISSUE["id"]] = "workspace:" + ORG + ":old"
    more = workspace(ENG, more=True)
    for pages, extra in [
        ([workspace()], {}),
        ([workspace({**ENG, "private": True})], {}),
        ([workspace(ENG)], {"exclude": ["UNKNOWN"]}),
        ([workspace(ENG)], {"exclude": [TEAM]}),
        ([workspace(ENG, OPS, ENG)], {}),
        ([workspace(ENG, {"key": "OPS", "id": OTHER})], {}),
        ([workspace(ENG, {**OPS, "private": 0})], {}),
        ([workspace(ENG, {"key": "OPS", "id": OTHER, "private": False})], {}),
        ([workspace(ENG, {**OPS, "visibility": "unknown"})], {}),
        ([workspace(ENG), issues()], {}),
        ([workspace(ENG), team_page({**ENG, "visibility": "restricted"}, ISSUE)], {}),
        ([workspace(ENG), team_page({**ENG, "private": True}, ISSUE)], {}),
        ([workspace(ENG, org=None)], {}),
        ([more, workspace()], {}),
        ([more, workspace(OPS, more=True)], {}),
        ([more, {"data": {"teams": None}}], {}),
    ]:
        calls.clear()
        replies.extend(pages)
        with pytest.raises(ValueError, match=r"^linear_(page|pagination|team_ids)_invalid$"):
            next(scan(scope=ALL | extra).content(None))
        assert not replies and len(calls) == len(pages)


@pytest.mark.parametrize("kind", ["content", "reconcile", "permissions", "members"])
def test_workspace_is_bound_even_without_issues(keyed, kind):
    calls, replies, known, scan = keyed
    empty = [workspace(ENG), team_page(ENG)]
    replies.extend(empty * {"content": 1, "reconcile": 2}.get(kind, 4))
    [first] = scan(scope=ALL).run(kind, None)
    wrong = workspace(ENG, org=OTHER)
    for cursor, options in [(first.cursor, {}), (None, {"related_cursors": [first.cursor]})]:
        calls.clear()
        replies.append(wrong)
        with pytest.raises(ValueError) as failure:
            next(scan(scope=ALL, **options).run(kind, cursor))
        assert runtime.failure_code(failure.value) == "linear_workspace_mismatch"
        assert len(calls) == 1
    if kind in ("permissions", "members"):
        replies.append(wrong)
        with pytest.raises(ValueError, match="linear_workspace_mismatch"):
            next(scan(scope=ALL, profiles=False).run(kind, first.cursor))
    replies.extend([workspace(ENG), team_page(ENG, ISSUE)])
    [row] = next(scan(scope=ALL).content(None)).changes.to_pylist()
    known[row["root_id"]] = row["source_revision"]
    replies.append(wrong)
    with pytest.raises(ValueError, match="linear_workspace_mismatch"):
        next(scan(scope=ALL, full=True).run(kind, None))


def test_workspace_reader_keeps_only_accessible_teams(keyed, linear, monkeypatch):
    calls, replies, known, scan = keyed
    monkeypatch.setenv("FYRR_BOB", "bob")
    linear[2]["profiles"].append({"user_id": "bob", "api_key": {"env": "FYRR_BOB"}})
    eng = team_page(ENG, ISSUE)
    primary = [workspace(ENG, OPS), eng, team_page(OPS, SECOND)]
    replies.extend(primary)
    [content] = scan(scope=ALL).content(None)
    for row in content.changes.to_pylist():
        known[row["root_id"]] = row["source_revision"]
    reader = [workspace(ENG), eng]
    wrong = workspace(ENG, org=OTHER)
    replies.extend([*primary, *reader, wrong] * 2)
    assert [user.id for user in next(scan(scope=ALL).members(content.cursor)).users] == [
        "profile:eng:reader"
    ]
    for denied in [wrong, 401, 403, {"errors": [{"extensions": {"code": "FORBIDDEN"}}]}]:
        calls.clear()
        replies.extend([*primary, *reader, denied] * 2)
        [access] = scan(scope=ALL).permissions(content.cursor)
        assert [grant.readers for grant in access.documents] == [("usr:profile:eng:reader",), ()]
        proofs = [req for _, key, req in calls if key == "personal" and "issues(" in req["query"]]
        assert len(proofs) == 2
        assert all(
            req["variables"]["team"] == TEAM and "priorityLabel" not in req["query"]
            for req in proofs
        )
    replies.extend([*primary, workspace(ENG, OPS), eng, 403, 401] * 2)
    [access] = scan(scope=ALL).permissions(content.cursor)
    assert [grant.readers for grant in access.documents] == [("usr:profile:eng:reader",), ()]
    replies.extend([*primary, *reader, 401, workspace(ENG)])
    with pytest.raises(ValueError, match="linear_team_ids_invalid"):
        next(scan(scope=ALL).permissions(content.cursor))
    monkeypatch.setattr("fyrr_connectors._http.time.sleep", lambda _: None)
    for failed, error in [
        ([500] * 6, "transient_failure"),
        ([429], "rate_header_invalid"),
        ([workspace(ENG), {}], "linear_page_invalid"),
        ([{"errors": [{"message": "failed"}]}], "linear_graphql_error"),
    ]:
        replies.extend([*primary, *reader, *failed])
        with pytest.raises(ValueError, match=f"^{error}$"):
            next(scan(scope=ALL).permissions(content.cursor))
        assert not replies


@pytest.mark.parametrize("full", [False, True])
@pytest.mark.parametrize("selected", ["ENG", TEAM])
def test_switch_to_workspace_verifies_explicit_source(keyed, selected, full):
    calls, replies, known, scan = keyed
    if selected == "ENG":
        replies.extend([teams(TEAM), issues()])
    else:
        replies.append(page(ISSUE))
    [original] = scan(scope={"team_ids": [selected]}).content(None)
    [row] = original.changes.to_pylist()
    known[row["root_id"]] = row["source_revision"]
    cursor = None if full else original.cursor

    calls.clear()
    replies.append(workspace(OPS, org=OTHER))
    if selected == TEAM:
        replies.append({"errors": [{"extensions": {"code": "INPUT_ERROR"}}]})
    with pytest.raises(ValueError, match="linear_workspace_mismatch"):
        next(scan(scope=ALL, full=full).content(cursor))
    assert not replies and all("issues(" not in req["query"] for _, _, req in calls)

    replies.extend([workspace(OPS, more=True), workspace(ENG)])
    if selected == TEAM:
        replies.append({"data": {"issue": {"id": ISSUE["id"], "team": {"id": TEAM}}}})
    replies.extend([team_page(ENG, ISSUE), team_page(OPS)])
    [upgraded] = scan(scope=ALL, full=full).content(cursor)
    [change] = upgraded.changes.to_pylist()
    assert change["root_id"] == row["root_id"]
    assert change["source_revision"].startswith(f"workspace:{ORG}:")


def test_empty_explicit_team_must_belong_to_workspace(keyed):
    _, replies, _, scan = keyed
    replies.extend([teams(TEAM), team_page(ENG)])
    [original] = scan().content(None)
    for cursor, related in [(original.cursor, []), (None, [original.cursor])]:
        replies.append(workspace(OPS, org=OTHER))
        with pytest.raises(ValueError, match="linear_workspace_mismatch"):
            next(scan(scope=ALL, related_cursors=related).content(cursor))
