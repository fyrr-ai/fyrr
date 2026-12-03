"""Changes between two passes that a pass must not miss: a published visibility
that is out of date, an issue moved between levels without its `updated` time
moving, a member removed while a group is read, an edit that search shows
late, and the removal of a static holder of every kind."""

from datetime import UTC, datetime

import pytest
from test_jira_permissions import allowed, readers, tokens


def test_members_refuses_a_stale_visibility_before_a_group_grows(jira, jira_index):
    """A published comment is restricted, then a user outside the restriction
    joins the Browse group: until content republishes the comment, members
    refuses instead of letting that user read the unrestricted copy."""
    jira_index.mode = "sync"
    jira.user("U002")
    jira.group("g2", ["U001"])
    jira.issue(101)
    jira.comment(101, 201, "Text.")
    jira.comment(101, 202, "Restricted.", visibility={"type": "group", "identifier": "g2"})
    jira_index.sync()
    records, _ = readers(jira_index)
    root = next(iter(records))
    assert not allowed(records[root], tokens(jira_index), jira.cloud, "U002")
    jira.edit_comment(101, 201, visibility={"type": "group", "identifier": "g2"})
    jira.group("g1", ["U001", "U002"])
    with pytest.raises(ValueError, match="jira_published_visibility_stale"):
        tokens(jira_index)


@pytest.mark.parametrize("cause", ["rescan", "membership"])
def test_an_issue_moved_between_levels_without_its_time_moving_is_read(jira, jira_index, cause):
    """Issue 110 moves to a narrower level and its `updated` does not move;
    then the permissions rescan, or a membership change, runs."""
    jira_index.mode = "sync"
    jira.user("U002")
    jira.user("U003")
    jira.group("g1", ["U001", "U002"])
    jira.group("restricted", ["U001"])
    jira.levels[1][10] = [{"type": "group", "value": "g1"}]
    jira.levels[1][20] = [{"type": "group", "value": "restricted"}]
    for identity in range(101, 121):
        jira.issue(identity, security={"id": "10"})
    jira.clock += 1000
    jira_index.sync()
    records, cursor = readers(jira_index)
    root = f"jira:{jira.cloud}:issue:110"
    assert allowed(records[root], tokens(jira_index), jira.cloud, "U002")
    if cause == "rescan":
        jira.clock += 43_000
        _, cursor = readers(jira_index, cursor)
    else:
        jira.group("g1", ["U001", "U002", "U003"])
    jira.clock += 300
    jira.issues[110]["fields"]["security"] = {"id": "20"}
    delta, _ = readers(jira_index, cursor)
    records.update(delta)
    assert not allowed(records[root], tokens(jira_index), jira.cloud, "U002")


def test_a_member_removed_while_a_one_page_group_is_read_is_gone_in_that_pass(jira, jira_index):
    jira_index.mode = "sync"
    jira.issue(101)
    jira_index.sync()
    assert any(group for group in tokens(jira_index).values())
    jira.after(
        lambda m, p, a, b: p == "/group/member" and a.get("groupId") == "g1",
        lambda: jira.group("g1", []),
    )
    assert not any(group for group in tokens(jira_index).values())


def test_an_edit_search_shows_late_within_the_windows_first_minute_is_read(jira, jira_index):
    """The edit first appears in search after the pass before; its time is
    inside the minute the next incremental search starts at."""
    for identity in range(101, 121):
        jira.issue(identity)
    jira.clock += 1000
    jira_index.sync()
    jira.clock += 43_000
    jira.clock = jira.clock // 60 * 60 + 50
    jira_index.sync()
    edit = jira.clock - 160
    jira.issues[110]["fields"].update(
        summary="Late edit", updated=datetime.fromtimestamp(edit, UTC).isoformat()
    )
    jira.clock += 300
    jira_index.sync()
    assert jira_index.published[f"jira:{jira.cloud}:issue:110"]["metadata"]["title"] == (
        "Late edit"
    )


ALL = ["U001", "U002", "U003", "U004", "U005"]


class State:
    """What fyrr holds for the source: permission documents, grants, groups."""

    def __init__(self, index):
        self.index = index
        self.documents, self.grants, self.groups = {}, {}, {}
        self.cursor = None

    def permissions(self, fresh=False):
        batches = list(self.index.run("permissions", None if fresh else self.cursor))
        emitted = {d.root_id: d for b in batches for d in b.documents}
        self.documents.update(emitted)
        self.grants.update({g.container_id: g.readers for b in batches for g in b.container_grants})
        self.cursor = batches[-1].cursor
        return emitted

    def members(self):
        self.groups = {g.id: set(g.members) for b in self.index.run("members") for g in b.groups}

    def holds(self, readers):
        users = set()
        for token in readers:
            if token.startswith("usr:"):
                users.add(token.rsplit(":", 1)[1])
            elif token.startswith("grp:"):
                users.update(m.rsplit(":", 1)[1] for m in self.groups.get(token[4:], ()))
        return users

    def effective(self):
        result = {}
        for root, document in self.documents.items():
            users = self.holds(document.readers)
            for held in document.containers:
                users |= self.holds(self.grants.get(held, ()))
            result[root.rsplit(":", 1)[1]] = sorted(users)
        return result


STATIC = {
    "group": {"type": "group", "value": "gx"},
    "group_name": {"type": "group", "parameter": "Group gx"},
    "user": {"type": "user", "value": "U004"},
    "role_user": {"type": "projectRole", "value": "11"},
    "role_group": {"type": "projectRole", "value": "12"},
    "lead": {"type": "projectLead"},
    "application": {"type": "applicationRole", "parameter": "jira-software"},
    "logged_in": {"type": "applicationRole", "parameter": ""},
}


def _static_world(jira, kind, place):
    for name in ALL[1:]:
        jira.user(name)
    jira.group("gall", ALL)
    jira.group("gx", ["U001", "U004"])
    jira.roles[1][11] = {
        "id": 11,
        "name": "Direct",
        "actors": [
            {"type": "atlassian-user-role-actor", "actorUser": {"accountId": "U001"}},
            {"type": "atlassian-user-role-actor", "actorUser": {"accountId": "U004"}},
        ],
    }
    jira.roles[1][12] = {
        "id": 12,
        "name": "Grouped",
        "actors": [{"type": "atlassian-group-role-actor", "actorGroup": {"groupId": "gx"}}],
    }
    jira.applications = [{"key": "jira-software", "groupDetails": [{"groupId": "gx"}]}]
    if kind == "lead":
        jira.projects[1]["lead"] = jira.users["U004"]
    wide = {"type": "group", "value": "gall"}
    rule, level = ([STATIC[kind]], [wide]) if place == "browse" else ([wide], [STATIC[kind]])
    jira.schemes[1] = [{"permission": "BROWSE_PROJECTS", "holder": h} for h in rule]
    jira.levels[1][20] = level
    jira.levels[1][21] = [wide]
    for identity in range(101, 121):
        jira.issue(identity, security={"id": "20"})
    for identity in range(121, 124):
        jira.issue(identity, security={"id": "21"})
    for identity in range(124, 126):
        jira.issue(identity)
    jira.comment(105, 9005, "By role.", visibility={"type": "role", "identifier": "11"})
    jira.comment(106, 9006, "By group.", visibility={"type": "group", "identifier": "gx"})

    def revoke():
        if kind in ("group", "group_name", "role_group", "application", "logged_in"):
            jira.groups["gx"]["members"] = ["U001"]
        elif kind == "user":
            jira.users["U004"]["active"] = False
        elif kind == "role_user":
            jira.roles[1][11]["actors"].pop()
        elif kind == "lead":
            jira.projects[1]["lead"] = jira.users["U001"]

    return revoke


@pytest.mark.parametrize("place", ["browse", "level"])
@pytest.mark.parametrize("kind", sorted(STATIC))
def test_removing_a_static_holder_reaches_every_document_in_that_pass(
    jira, jira_index, kind, place
):
    """U004 reads issue 110 through one static holder in the Browse rule or
    the level; the holder loses U004. After that pass's permissions and
    members, every document reads as a full recompute does."""
    jira_index.mode = "sync"
    revoke = _static_world(jira, kind, place)
    jira.clock += 1000
    jira_index.sync()
    state = State(jira_index)
    state.permissions()
    state.members()
    assert "U004" in state.effective()["110"]
    jira.clock += 1000
    revoke()
    state.permissions()
    state.members()
    after = state.effective()
    fresh = State(jira_index)
    fresh.permissions(fresh=True)
    fresh.members()
    assert after == fresh.effective()
    assert "U004" not in after["110"]
    assert {r: (d.readers, d.containers) for r, d in state.documents.items()} == {
        r: (d.readers, d.containers) for r, d in fresh.documents.items()
    }
