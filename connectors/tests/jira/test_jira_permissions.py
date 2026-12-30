"""Permission layer proofs at the batch boundary, with the stateful transport."""

import json

import pytest

from fyrr_connectors.arrow import rows_to_json


def test_jira_static_browse_and_secured_comment_intersections(jira, jira_index):
    jira_index.mode = "sync"
    jira.user("U002")
    jira.group("g1", ["U001", "U002"])
    jira.group("g2", ["U001"])
    jira.levels[1][20] = [{"type": "group", "value": "g2"}]
    jira.issue(101, security={"id": "20"})
    jira.comment(101, 201, "Restricted.", visibility={"type": "group", "identifier": "g1"})
    permissions = list(jira_index.run("permissions"))
    grants = [d for b in permissions for d in b.documents]
    assert len(grants) == 1 and not grants[0].containers
    members = list(jira_index.run("members"))
    groups = {g.id: set(g.members) for b in members for g in b.groups}
    assert any(v == {"usr:atlassian.net:" + jira.cloud + ":U001"} for v in groups.values())
    content = [r for b in jira_index.run() for r in rows_to_json(b.changes)]
    restricted = next(s for s in content[0]["sections"] if s["text"].endswith("\nRestricted."))
    assert not content[0]["readers"]
    assert len(restricted["readers"]) == 1 and restricted["readers"][0].startswith("grp:")
    assert restricted["readers"][0] in grants[0].readers


def readers(index, cursor=None):
    batches = list(index.run("permissions", cursor))
    return {d.root_id: d for b in batches for d in b.documents}, batches[-1].cursor


def tokens(index):
    return {g.id: set(g.members) for b in index.run("members") for g in b.groups}


def allowed(record, groups, cloud, user):
    principal = "usr:atlassian.net:" + cloud + ":" + user
    owned = {principal} | {"grp:" + g for g, m in groups.items() if principal in m}
    if record.containers:
        owned.update(
            {
                "container:" + c
                for c in record.containers
                if principal in groups.get("atlassian.net:" + cloud + ":policy:1:none:none", set())
            }
        )
    return bool(set(record.readers) & owned) or bool(
        record.containers and "container:" + record.containers[0] in owned
    )


@pytest.mark.parametrize(
    "holder", [{"type": "anyone"}, {"type": "public"}, {"type": "unknown_portal_holder"}]
)
def test_jira_skips_public_projects_and_grants_nothing_for_unknown_holders(
    jira, jira_index, holder
):
    jira_index.mode = "sync"
    jira.schemes[1] = [{"permission": "BROWSE_PROJECTS", "holder": holder}]
    jira.issue(101)
    if holder["type"] != "unknown_portal_holder":
        assert not jira_index.sync()
        assert not jira_index.listing()
        records, cursor = readers(jira_index)
        assert not any(d.readers or d.containers for d in records.values())
        skipped = json.loads(cursor)["skipped_projects"]
        assert skipped["public_browse"] == 1 and skipped["configuration_error"]
    else:
        records, _ = readers(jira_index)
        assert not allowed(next(iter(records.values())), tokens(jira_index), jira.cloud, "U001")


def test_jira_dynamic_only_browse_gets_fields_but_never_restricted_usr(jira, jira_index):
    jira_index.mode = "sync"
    jira.schemes[1] = [{"permission": "BROWSE_PROJECTS", "holder": {"type": "reporter"}}]
    jira.issue(101)
    jira.comment(101, 201, "Restricted.", visibility={"type": "role", "identifier": "10"})
    records, _ = readers(jira_index)
    assert allowed(next(iter(records.values())), tokens(jira_index), jira.cloud, "U001")
    content = [r for b in jira_index.run() for r in rows_to_json(b.changes)]
    own = content[0]["sections"][-1]["readers"]
    assert len(own) == 1 and own[0].startswith("grp:")
    assert tokens(jira_index)[own[0][4:]] == set()


@pytest.mark.parametrize("scope", ["level", "browse"])
def test_jira_secured_dynamic_usr_revoked_in_same_permission_pass(jira, jira_index, scope):
    jira_index.mode = "sync"
    jira.user("U002")
    jira.group("g2", ["U001"])
    jira.schemes[1] = [{"permission": "BROWSE_PROJECTS", "holder": {"type": "reporter"}}]
    jira.levels[1][20] = [{"type": "group", "value": "g2"}]
    jira.issue(101, security={"id": "20"})
    jira_index.sync()
    first, cursor = readers(jira_index)
    assert next(iter(first.values())).readers[-1].startswith("usr:")
    jira.clock += 1500
    if scope == "level":
        jira.groups["g2"]["members"] = ["U002"]
    else:
        jira.schemes[1] = []
    latest, _ = readers(jira_index, cursor)
    assert next(iter(first)) in latest
    assert not any(t.startswith("usr:") for t in latest[next(iter(first))].readers)


def test_jira_unsecured_group_picker_usr_revoked_without_issue_update(jira, jira_index):
    jira_index.mode = "sync"
    jira.user("U002")
    jira.group("g2", ["U001"])
    jira.schemes[1] = [
        {
            "permission": "BROWSE_PROJECTS",
            "holder": {"type": "groupCF", "value": "customfield_10000"},
        }
    ]
    jira.issue(101, customfield_10000={"groupId": "g2"})
    jira_index.sync()
    first, cursor = readers(jira_index)
    assert any(t.endswith(":U001") for t in next(iter(first.values())).readers)
    jira.groups["g2"]["members"] = ["U002"]
    jira.clock += 1500
    latest, _ = readers(jira_index, cursor)
    row = latest[next(iter(first))]
    assert not any(t.endswith(":U001") for t in row.readers)
    assert any(t.endswith(":U002") for t in row.readers)


def test_jira_membership_exception_never_reads_static_unsecured_issue(jira, jira_index):
    jira_index.mode = "sync"
    jira.user("U002")
    jira.groups["g1"]["members"] = ["U002"]
    jira.group("g2", ["U001"])
    jira.schemes[1].append({"permission": "BROWSE_PROJECTS", "holder": {"type": "reporter"}})
    jira.levels[1][20] = [{"type": "group", "value": "g2"}]
    jira.issue(101, security={"id": "20"})
    jira.issue(102, security={"id": "20"})
    jira.issue(103, security={"id": "20"})
    jira.issue(202, reporter=None)
    jira_index.sync()
    _, cursor = readers(jira_index)
    jira.clock += 1500
    _, cursor = readers(jira_index, cursor)
    jira.clock += 1500
    jira.groups["g2"]["members"] = ["U002"]
    jira.requests.clear()
    _, _ = readers(jira_index, cursor)
    assert not any(path == "/issue/202" for _, path, _ in jira.requests)


@pytest.mark.parametrize(
    "scope", [{"projects": [1, 2]}, {"project_keys": ["*"]}, {"project_keys": ["OPS", "ENG"]}]
)
@pytest.mark.parametrize("change", ["removed", "archived", "service", "public_browse"])
def test_jira_project_is_emptied_without_failing_other_project(jira, jira_index, scope, change):
    jira_index.mode = "sync"
    jira.project(1, key="OPS")
    jira.project(2, key="ENG")
    jira.browse(1, {"type": "reporter"})
    jira.issue(101)
    jira.issue(202, project=2)
    jira_index.scope = scope
    jira_index.sync()
    first, cursor = readers(jira_index)
    assert any(t.startswith("usr:") for t in first[f"jira:{jira.cloud}:issue:101"].readers)
    jira.clock += 900
    if change == "removed":
        if "project_keys" in scope:
            # Browse is gone even when an administrator can still see the project.
            jira.project_search = lambda params: jira.page([jira.projects[2]], params)
        else:
            del jira.projects[1]
    elif change == "archived":
        jira.projects[1]["archived"] = True
    elif change == "service":
        jira.projects[1]["projectTypeKey"] = "service_desk"
    else:
        jira.browse(1, {"type": "public"})
    batches = list(jira_index.run("permissions", cursor))
    grants = {g.container_id: g.readers for b in batches for g in b.container_grants}
    assert grants["jira:" + jira.cloud + ":project:1"] == ()
    assert grants["jira:" + jira.cloud + ":project:2"]
    old = next(d for b in batches for d in b.documents if d.root_id.endswith(":101"))
    assert not old.readers and not old.containers
    assert jira_index.listing() == {f"jira:{jira.cloud}:issue:202"}


@pytest.mark.parametrize("scope", [{"projects": [1, 2]}, {"jql": "status != Closed"}])
@pytest.mark.parametrize("change", ["service", "public_browse"])
@pytest.mark.parametrize("selection", ["present", "missing", "missing_full"])
def test_jira_moved_issue_loses_direct_readers_before_content(
    jira, jira_index, scope, change, selection
):
    jira_index.mode = "sync"
    jira_index.scope = scope
    jira.project(2)
    jira.user("U002")
    jira.browse(1, {"type": "reporter"})
    jira.browse(2, {"type": "assignee"})
    for identity in (101, 202, 303):
        jira.issue(identity, assignee=jira.users["U002"])
    jira_index.sync()
    jira.edit(303, project={"id": "2"})
    jira.clock += 901
    first, cursor = readers(jira_index)
    root = f"jira:{jira.cloud}:issue:303"
    assert any(t.endswith(":U002") for t in first[root].readers)
    if selection != "present":
        if "jql" in scope:
            jira.edit(303, status={"name": "Closed"})
        else:
            jira.archive(303)
    if change == "service":
        jira.projects[2]["projectTypeKey"] = "service_desk"
    else:
        jira.browse(2, {"type": "public"})
    jira.clock += 901
    latest, cursor = readers(jira_index, None if selection == "missing_full" else cursor)
    assert not latest[root].readers and not latest[root].containers
    if "projects" in scope or selection != "missing_full":
        assert json.loads(cursor)["skipped_projects"][change] == 1


def test_jira_permission_rotation_does_not_mask_membership_revocation(jira, jira_index):
    jira_index.mode = "sync"
    jira.user("U002")
    jira.groups["g1"]["members"] = ["U002"]
    jira.group("g2", ["U001"])
    jira.schemes[1].append({"permission": "BROWSE_PROJECTS", "holder": {"type": "reporter"}})
    jira.levels[1][20] = [{"type": "group", "value": "g2"}]
    for identity in (101, 102, 103):
        jira.issue(identity, reporter=None)
    jira.issue(300, security={"id": "20"})
    jira_index.sync()
    _, cursor = readers(jira_index)
    jira.clock += 1500
    _, cursor = readers(jira_index, cursor)
    jira.clock += 1500
    jira.groups["g2"]["members"] = ["U002"]
    records, _ = readers(jira_index, cursor)
    root = next(k for k in jira_index.published if k.endswith(":300"))
    assert root in records
    assert not any(t.endswith(":U001") for t in records[root].readers)


def test_jira_permission_records_replay_without_advancing_partial_cursor(jira, jira_index):
    jira_index.mode = "sync"
    for identity in range(101, 205):
        jira.issue(identity)
    batches = list(jira_index.run("permissions"))
    from fyrr_connectors.jira.feeds import Cursor

    initial = Cursor.decode(batches[0].cursor, __import__("json").loads(batches[0].cursor)["scope"])
    assert initial.updated == 0
    assert all(b.cursor == batches[0].cursor for b in batches[:-1])
    replay = list(jira_index.run("permissions"))
    assert replay == batches


def test_jira_unknown_security_and_comment_visibility_are_denied(jira, jira_index):
    jira_index.mode = "sync"
    jira.issue(101, security={"id": "999"})
    jira.comment(101, 201, visibility={"type": "unknown"})
    record = next(d for b in jira_index.run("permissions") for d in b.documents)
    assert not allowed(record, tokens(jira_index), jira.cloud, "U001")
    row = next(r for b in jira_index.run() for r in rows_to_json(b.changes))
    assert row["sections"][-1]["readers"] == []


@pytest.mark.parametrize("absent", ["404", "empty", "null_id", "empty_levels"])
def test_jira_project_without_security_scheme_syncs_and_fails_closed(jira, jira_index, absent):
    jira_index.mode = "sync"
    jira.issue(101)
    jira.issue(102, security={"id": "20"})
    original = jira.answer
    if absent == "404":
        jira.levels[1] = None
    else:
        payloads = {"empty": {}, "null_id": {"id": None}, "empty_levels": {"levels": []}}
        payload = payloads[absent]
        jira.answer = lambda path, params, body: (
            payload
            if path == "/project/1/issuesecuritylevelscheme"
            else original(path, params, body)
        )
    content = jira_index.sync()
    assert len(content) == 2
    records, _ = readers(jira_index)
    groups = tokens(jira_index)
    prefix = f"jira:{jira.cloud}:issue:"
    assert allowed(records[prefix + "101"], groups, jira.cloud, "U001")
    assert not allowed(records[prefix + "102"], groups, jira.cloud, "U001")


def test_jira_missing_security_scheme_errors_fail_closed(jira, jira_index):
    from fyrr_connectors.jira.client import ApiError

    jira_index.mode = "sync"
    jira.issue(101)
    jira.levels[1] = None
    # Mid-run attachment of a security scheme fails finish().
    jira.after(
        lambda _m, p, _a, _b: p == "/search/jql",
        lambda: jira.levels.__setitem__(1, {}),
    )
    with pytest.raises(ValueError, match="jira_policy_association_changed"):
        readers(jira_index)
    # Losing project access right before finish()'s security-scheme 404 fails closed.
    jira.levels[1] = None
    seen_scheme_reads = 0

    def drop_project_on_finish_scheme(method, path, params, body):
        nonlocal seen_scheme_reads
        if path == "/project/1/permissionscheme":
            seen_scheme_reads += 1
            return seen_scheme_reads == 2
        return False

    jira.after(drop_project_on_finish_scheme, lambda: jira.projects.pop(1))
    with pytest.raises(ApiError) as gone:
        readers(jira_index)
    assert gone.value.status == 404
    jira.project(1)
    jira.levels[1] = None
    # Malformed payload (levels without an id) and non-404 errors still fail closed.
    original = jira.answer
    jira.answer = lambda path, params, body: (
        {"levels": [{"id": "20"}]}
        if path == "/project/1/issuesecuritylevelscheme"
        else original(path, params, body)
    )
    with pytest.raises(ValueError, match="jira_policy_catalog_invalid"):
        readers(jira_index)
    jira.answer = original
    jira.fail("/project/1/issuesecuritylevelscheme", status=403)
    with pytest.raises(ApiError) as failure:
        readers(jira_index)
    assert failure.value.status == 403


def test_jira_failed_secured_enumeration_yields_no_permission_heartbeat(jira, jira_index):
    jira_index.mode = "sync"
    jira.levels[1][20] = [{"type": "group", "value": "g1"}]
    for identity in range(101, 105):
        jira.issue(identity, security={"id": "20"})
    jira_index.sync()
    _, cursor = readers(jira_index)
    jira.users["U001"]["active"] = False
    jira.after(
        lambda m, p, a, b: p == "/search/jql" and b and "level = 20" in b["jql"],
        lambda: jira.fail("/search/jql", 503, times=6),
    )
    from fyrr_connectors.jira.client import ApiError

    with pytest.raises(ApiError):
        next(jira_index.run("permissions", cursor))


def test_jira_permission_envelope_is_checked_before_first_yield(jira, jira_index):
    from dataclasses import replace

    jira_index.mode = "sync"
    jira.issue(101)
    jira_index.limits = replace(jira_index.limits, max_bytes=100)
    with pytest.raises(ValueError, match="snapshot_envelope_limit"):
        next(jira_index.run("permissions"))


def test_jira_member_envelope_is_checked_before_first_yield(jira, jira_index):
    from dataclasses import replace

    jira_index.mode = "sync"
    jira.issue(101)
    jira_index.limits = replace(jira_index.limits, max_bytes=100)
    with pytest.raises(ValueError, match="snapshot_envelope_limit"):
        next(jira_index.run("members"))


@pytest.mark.parametrize("kind", ["permissions", "members"])
@pytest.mark.parametrize("indexed", ["plain", "restricted", "under fixed"])
def test_jira_changed_comment_visibility_cannot_refresh_stale_content(
    jira, jira_index, kind, indexed
):
    jira_index.mode = "fixed" if indexed == "under fixed" else "sync"
    jira.issue(101)
    jira.comment(101, 201, "Initially plain.")
    if indexed == "restricted":
        jira.comment(101, 202, visibility={"type": "group", "identifier": "g1"})
    jira_index.sync()
    jira_index.mode = "sync"
    cursor = list(jira_index.run(kind))[-1].cursor
    jira.edit_comment(101, 201, visibility={"type": "group", "identifier": "g1"})
    stream = jira_index.run(kind, cursor)
    with pytest.raises(ValueError, match="jira_published_visibility_stale"):
        next(stream)
    jira_index.sync()
    assert list(jira_index.run(kind, cursor))


def test_jira_permission_cursor_without_holder_type_evidence_is_refused(jira, jira_index):
    import json

    jira_index.mode = "sync"
    jira.issue(101)
    jira_index.sync()
    _, cursor = readers(jira_index)
    incomplete = json.loads(cursor)
    del incomplete["holder_types"]
    with pytest.raises(ValueError, match="jira_cursor_invalid"):
        readers(jira_index, json.dumps(incomplete))


@pytest.mark.parametrize("scope", [{"projects": [1]}, {"project_keys": ["*"]}])
def test_jira_custom_field_holder_replacement_revisits_erased_dynamic_bindings(
    jira, jira_index, scope
):
    jira_index.mode = "sync"
    jira_index.scope = scope
    holder = {"type": "groupCF", "value": "customfield_10000"}
    jira.schemes[1] = [{"permission": "BROWSE_PROJECTS", "holder": holder}]
    for identity in range(101, 111):
        jira.issue(identity, customfield_10000={"groupId": "g1"})
    jira_index.sync()
    original, cursor = readers(jira_index)
    assert any(t.endswith(":U001") for t in next(iter(original.values())).readers)
    jira.clock += 1500
    _, cursor = readers(jira_index, cursor)
    jira.clock += 1500
    # A new project must not hide a policy change in an existing one.
    jira.project(2)
    holder["value"] = "customfield_10001"
    jira_index.sync()
    latest, _ = readers(jira_index, cursor)
    assert set(latest) == set(original)
    assert all(not any(t.startswith("usr:") for t in d.readers) for d in latest.values())


def test_jira_team_and_company_projects_share_a_source(jira, jira_index):
    jira_index.mode = "sync"
    jira_index.scope = {"project_keys": ["*"]}
    jira.user("U002")
    jira.user("app", accountType="app")
    jira.user("former", active=False)
    jira.project(2, simplified=True)  # Open
    jira.project(3, style="next-gen")  # Limited
    jira.project(4, simplified=True)  # Private
    jira.project(5, simplified=True, projectTypeKey="service_desk")
    jira.project(6, simplified=True)
    jira.anonymous.add(6)
    for project in range(1, 7):
        jira.issue(100 + project, project=project)
    jira.issue(202, project=2)
    jira.access = {
        "U001": ({2, 3, 4}, {102, 202, 103, 104}),
        # A returned issue without its project is insufficient, as is the reverse.
        "U002": ({2, 3}, {102, 103, 104}),
    }
    jira.comment(102, 301, "Role", visibility={"type": "role", "identifier": "10"})
    jira.comment(102, 302, "Unknown", visibility={"type": "other"})
    jira.comment(102, 303, "Missing", visibility={"type": "group", "value": "missing"})
    jira.group("g2", ["U001", "U002"])
    jira.comment(202, 304, "Group", visibility={"type": "group", "identifier": "g2"})
    root = f"jira:{jira.cloud}:issue:"
    content = jira_index.sync()
    assert (
        set(content) == jira_index.listing() == {root + str(i) for i in (101, 102, 103, 104, 202)}
    )
    records, cursor = readers(jira_index)
    assert json.loads(cursor)["skipped_projects"] == {
        "team_managed": 0,
        "public_browse": 1,
        "service": 1,
        "configuration_error": False,
    }
    groups = tokens(jira_index)
    assert records[root + "101"].containers == (f"jira:{jira.cloud}:project:1",)
    for user, expected in (("U001", {101, 102, 103, 104, 202}), ("U002", {102, 103})):
        assert {
            int(k.split(":")[-1])
            for k, d in records.items()
            if allowed(d, groups, jira.cloud, user)
        } == expected
        for i in ("102", "202"):
            row = content[root + i]
            for section in row["sections"]:
                if section["location"]["kind"] != "comment":
                    continue
                own = set(section["readers"]) & set(records[root + i].readers)
                visible = any(
                    "usr:atlassian.net:" + jira.cloud + ":" + user in groups[t[4:]] for t in own
                )
                assert visible == (user == "U001" and section["text"].endswith(("Role", "Group")))
    checks = [b for m, p, b in jira.requests if m == "POST" and p == "/permissions/check"]
    assert [b["accountId"] for b in checks] == ["U001", "U002"] * 2
    for check in checks:
        assert check["projectPermissions"] == [
            {
                "permissions": ["BROWSE_PROJECTS"],
                "projects": [2, 3, 4],
                "issues": [102, 103, 104, 202],
            }
        ]
    assert all(p.startswith("/project/1/") for _, p, _ in jira.requests if p.endswith("scheme"))


@pytest.mark.parametrize("loss", ["issue", "project", "role"])
def test_jira_team_revocation_with_the_other_snapshot_unchanged(jira, jira_index, loss):
    jira_index.mode = "sync"
    jira.project(1, simplified=True)
    jira.user("U002")
    for identity in (101, 102, 103):
        jira.issue(identity)
    jira.comment(103, 201, visibility={"type": "role", "identifier": "10"})
    jira.access = {user: ({1}, {101, 102, 103}) for user in jira.users}
    root = f"jira:{jira.cloud}:issue:103"
    section = jira_index.sync()[root]["sections"][-1]
    jira.clock += 901
    old, cursor = readers(jira_index)
    before = list(jira_index.run("members"))
    groups = {g.id: g.members for b in before for g in b.groups}
    assert allowed(old[root], groups, jira.cloud, "U001")
    jira.clock += 901
    if loss == "role":
        jira.roles[1][10]["actors"].clear()
    elif loss == "project":
        jira.access["U001"][0].clear()
    else:
        jira.access["U001"][1].remove(103)
    jira.requests.clear()
    fresh, _ = readers(jira_index, cursor)
    after = {
        g.id: g.members for b in jira_index.run("members", before[-1].cursor) for g in b.groups
    }
    assert not any(p == "/issue/103" for _, p, _ in jira.requests)
    for record, snapshot in ((old[root], after), (fresh[root], groups)):
        assert allowed(record, snapshot, jira.cloud, "U001") == (loss == "role")
        assert allowed(record, snapshot, jira.cloud, "U002")
        assert not any(
            "usr:atlassian.net:" + jira.cloud + ":U001" in snapshot.get(t[4:], ())
            for t in set(section["readers"]) & set(record.readers)
        )


def test_jira_ambiguous_anonymous_answer_stops_the_read(jira, jira_index):
    jira_index.mode = "sync"
    jira.project(1, simplified=True)
    jira.issue(101)
    answer = jira.answer

    def ambiguous(path, params, body):
        if path == "/mypermissions":
            return (
                b'{"permissions":{"BROWSE_PROJECTS":'
                b'{"havePermission":true,"havePermission":false}}}'
            )
        return answer(path, params, body)

    jira.answer = ambiguous
    with pytest.raises(ValueError, match="jira_response_invalid"):
        next(jira_index.run())


@pytest.mark.parametrize("status", [401, 403, 404])
def test_jira_anonymous_denial_still_requires_both_team_grants(jira, jira_index, status):
    jira_index.mode = "sync"
    jira.project(1, simplified=True)
    jira.issue(101)
    jira.issue(102)
    jira.access["U001"] = ({1}, {101})
    jira.fail("/mypermissions", status, times=4)
    content = jira_index.sync()
    assert set(content) == jira_index.listing()
    records, _ = readers(jira_index)
    groups = tokens(jira_index)
    assert [r for r, d in records.items() if allowed(d, groups, jira.cloud, "U001")] == [
        f"jira:{jira.cloud}:issue:101"
    ]
    assert sum(path == "/mypermissions" for _, path, _ in jira.requests) == 4


@pytest.mark.parametrize("kind", ["permissions", "members"])
@pytest.mark.parametrize(
    "fault", [401, 403, 404, 503, "network", "missing", "foreign", "boolean", "wrong", "duplicate"]
)
def test_jira_team_failed_second_check_yields_nothing(jira, jira_index, kind, fault):
    import requests

    from fyrr_connectors.jira.client import ApiError

    jira_index.mode = "sync"
    jira.project(1, simplified=True)
    jira.user("U002")
    jira.issue(101)
    jira.access = {user: ({1}, {101}) for user in jira.users}
    jira_index.sync()
    path = "/permissions/check"
    answer = jira.answer

    def broken(route, params, body):
        response = answer(route, params, body)
        if route == path and body["accountId"] == "U002":
            if fault == "network":
                raise requests.ConnectionError
            if fault == "duplicate":
                return b'{"projectPermissions":[],' + json.dumps(response).encode()[1:]
            row = response["projectPermissions"][0]
            if fault == "missing":
                del row["issues"]
            elif fault == "wrong":
                row["permission"] = "EDIT_ISSUES"
            else:
                row["projects"] = [True if fault == "boolean" else 999]
        return response

    if isinstance(fault, int):
        jira.after(lambda m, p, *_: p == path, lambda: jira.fail(path, fault, times=6))
    else:
        jira.answer = broken
    with pytest.raises((ApiError, ValueError)):
        next(jira_index.run(kind))
    checks = [b for _, p, b in jira.requests if p == path]
    attempts = 6 if fault in (503, "network") else 1
    assert [b["accountId"] for b in checks] == ["U001"] + ["U002"] * attempts
    assert checks[1:] == [checks[1]] * attempts


def test_jira_team_bulk_checks_across_project_and_issue_boundaries(jira, jira_index):
    from fyrr_connectors.jira.client import Client
    from fyrr_connectors.jira.config import Settings
    from fyrr_connectors.jira.feeds import IssueBinding
    from fyrr_connectors.jira.members import Directory
    from fyrr_connectors.jira.permissions import PolicyGraph, team_readers

    settings = Settings.parse(jira_index.settings)
    graph = PolicyGraph(Client(settings), settings, Directory(jira.users))
    projects = range(1, 1002)
    bindings = {10000 + p: IssueBinding(p) for p in projects}
    # Each project and its issue can be in different requests.
    bindings[10001], bindings[11001] = bindings[11001], bindings[10001]
    jira.access["U001"] = ({1001}, {10001, 11001})
    granted = team_readers(graph, projects, bindings)
    checks = [
        b["projectPermissions"][0] for _, path, b in jira.requests if path == "/permissions/check"
    ]
    assert [(len(c["projects"]), len(c["issues"])) for c in checks] == [(1000, 1000), (1, 1)]
    assert checks[-1]["issues"] == [11001] and checks[-1]["projects"] == [1001]
    assert [i for i in granted if granted[i]] == [10001]


def test_jira_team_rechecks_the_project_before_reusing_an_old_binding(jira, jira_index):
    jira_index.mode = "sync"
    jira_index.scope = {"projects": [1, 2]}
    jira.project(1, simplified=True)
    jira.project(2, simplified=True)
    for i in range(101, 105):
        jira.issue(i)
    jira.access["U001"] = ({1}, {101, 102, 103, 104})
    jira_index.sync()
    jira.clock += 901
    old, cursor = readers(jira_index)
    before = list(jira_index.run("members"))
    jira.clock += 901
    jira.archive(103)
    jira.issues[104]["fields"]["project"] = {"id": "2"}
    fresh, _ = readers(jira_index, cursor)
    after = {
        g.id: g.members for b in jira_index.run("members", before[-1].cursor) for g in b.groups
    }
    for i in range(101, 105):
        root = f"jira:{jira.cloud}:issue:{i}"
        assert allowed(fresh[root], after, jira.cloud, "U001") == (i <= 102)
        if i > 102:
            assert not allowed(old[root], after, jira.cloud, "U001")
