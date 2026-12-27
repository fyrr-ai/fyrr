"""Completeness is evidence, never successful traversal alone."""

import pytest

from fyrr_connectors._http import RetryPolicy
from fyrr_connectors.github.client import ApiError


def test_narrowing_and_branch_switch_remove_old_roots(github, index):
    github.topic()
    github.topic(kind="pr", number=2)
    github.branch(1, {"old.md": "Old."})
    before = index.sync()
    index.scope["repositories"][0].update(issues=False, prose=False)
    remaining = index.listing()
    assert len(remaining) == 1 and remaining < set(before)
    github.branch(1, {"other.md": "Other."}, branch="other")
    index.scope["repositories"][0].update(branch="other", prose=True)
    assert not {root for root in before if ":file:" in root} & index.listing()


@pytest.mark.parametrize("status", [401, 403, 404, 410, 429, 503])
def test_failed_page_never_completes(github, index, status):
    github.topic()
    github.fail("/repos/synthetic/repo-1/issues", status, times=RetryPolicy.attempts)
    parts = []
    with pytest.raises((ApiError, ValueError)):
        for part in index.run("reconcile"):
            parts.append(part)
    assert not any(part.complete for part in parts)


@pytest.mark.parametrize("issues", ["on", "off", "off-during-the-run", "off-after-a-check"])
def test_an_issue_that_answers_410_is_gone_only_with_issues_on(github, index, issues):
    """GitHub answers 410 for a deleted issue, and for every issue of a
    repository whose Issues are off: those are not deleted."""
    index.mode = "sync"
    github.collaborator(1, 41)
    for number in (1, 2):
        github.topic(number=number)
    kept, deleted = sorted(index.sync())
    del github.topics[1, "issue", 2]
    github.fail("/repos/synthetic/repo-1/issues/2", 410, times=1000)

    def switch(value):
        github.repos[1]["has_issues"] = value

    if issues == "on":
        assert index.listing() == {kept}
        assert list(index.run("permissions"))
        assert index.sync()[deleted]["op"] == "delete"
        return
    for kind in ("reconcile", "permissions", "content"):
        switch(issues != "off")
        if issues == "off-during-the-run":
            github.after(
                lambda method, path, params: path.endswith("/issues"), lambda: switch(False)
            )
        if issues == "off-after-a-check":
            github.after(
                lambda method, path, params: path.endswith("/issues/2"),
                lambda: github.after(
                    lambda method, path, params: path == "/repositories/1", lambda: switch(False)
                ),
            )
        with pytest.raises((ApiError, ValueError)):
            list(index.run(kind, index.cursor if kind == "content" else None))
        assert not github._hooks


def test_an_issue_that_answers_410_only_while_issues_are_off_stays(github, index):
    """Issues go off after the last check of the repository and on again right
    after the 410: the check that follows finds them on."""
    github.topic()
    index.sync()
    github.fail("/repos/synthetic/repo-1/issues/1", 410, times=1)
    assert index.sync() == {}


@pytest.mark.parametrize(("during", "seen"), [("/branches/", True), ("/git/trees/", False)])
def test_a_push_during_a_listing_is_for_the_next(github, index, during, seen):
    """One right after the first answer about the branch shows in the second."""
    github.branch(1, {"old.md": "Old."})
    before = index.listing()
    github.after(
        lambda method, path, params: during in path,
        lambda: github.branch(1, {"new.md": "New."}),
    )
    assert (index.listing() != before) == seen
    assert not index.listing() & before


@pytest.mark.parametrize("during", ["/repo-1/issues", "/git/trees/"])
def test_changed_repository_locator_never_completes(github, index, during):
    github.topic()
    github.after(
        lambda method, path, params: during in path,
        lambda: github.repos[1].update(full_name="synthetic/renamed"),
    )
    with pytest.raises((ApiError, ValueError)):
        list(index.run("reconcile"))


def test_proven_repository_removal_omits_old_roots(github, index):
    github.topic()
    index.sync()
    github.repos[1]["installed"] = False
    assert index.listing() == set()


def test_initially_uninstalled_repository_fails(github, index):
    github.repos[1]["installed"] = False
    with pytest.raises(ValueError, match="repository_not_installed"):
        index.sync()


def test_missing_branch_fails_instead_of_empty_tree(github, index):
    index.scope["repositories"][0]["branch"] = "missing"
    with pytest.raises(ApiError):
        index.listing()


@pytest.mark.parametrize("status", [301, 404])
def test_pattern_with_pinned_branch_keeps_reading_other_repositories(github, index, status):
    index.mode = "sync"
    index.scope = {"repositories": [{"pattern": "*", "branch": "main"}]}
    github.collaborator(1, 7)
    github.branch(1, {"notes.md": "Notes."})

    def readers():
        grants = {
            g.container_id: g.readers
            for batch in index.run("permissions")
            for g in batch.container_grants
        }
        return grants["github:repo:1"]

    assert readers() == ("usr:github.com:7",)
    github.acls[1].clear()
    github.repo(2)
    github.repo(3)
    github.branch(3, {"other.md": "Other."}, branch="release")
    github.fail("/repos/synthetic/repo-3/branches/main", status, times=100)
    github.topic(3)
    roots = set(index.sync())
    assert len(roots) == 2 and roots == index.listing()
    assert "github:repo:3:issue:101:1" in roots
    assert list(index.run("members"))[-1].users == ()
    assert readers() == ()
    github.page_size = 1
    github.branch(3, {}, branch="main")
    with pytest.raises(ApiError, match=str(status)):
        next(index.run("reconcile"))


def test_fetched_issue_parent_is_verified(github, index, monkeypatch):
    github.topic()
    original = github._topic

    def changed(*args):
        result = original(*args)
        result["repository_url"] = "https://api.github.com/repos/other/private"
        return result

    monkeypatch.setattr(github, "_topic", changed)
    with pytest.raises(ValueError, match="parent_changed"):
        index.sync()
    assert not index.published


def test_fetched_pr_parent_is_verified(github, index, monkeypatch):
    github.topic(kind="pr")
    original = github._topic

    def changed(*args):
        result = original(*args)
        result["base"]["repo"]["id"] = 999
        return result

    monkeypatch.setattr(github, "_topic", changed)
    with pytest.raises(ValueError, match="parent_changed"):
        index.sync()


def test_fetched_comment_parent_is_verified(github, index, monkeypatch):
    github.topic()
    github.comment()
    original = github._parts

    def changed(*args):
        result = original(*args)
        for part in result:
            part["issue_url"] = "https://api.github.com/repos/other/private/issues/1"
        return result

    monkeypatch.setattr(github, "_parts", changed)
    with pytest.raises(ValueError, match="child_parent_changed"):
        index.sync()


@pytest.mark.parametrize("gone", [0, 1])
def test_offset_race_does_not_delete_missing_published_issue(github, index, monkeypatch, gone):
    for ordinal in range(1, 5):
        github.topic(number=ordinal)
    original_roots = set(index.sync())
    github.fail("/repos/synthetic/repo-1/issues/2", 410, times=gone)
    original = github._answer

    def answer(method, path, params):
        status, body, headers = original(method, path, params)
        if path.endswith("/issues"):
            # Apply the synthetic omission before paging so both offset and
            # key-seeking clients see the same valid filtered collection.
            entries = [github._topic(1, "issue", n) for n in (1, 3, 4)]
            entries = [entry for entry in entries if entry["updated_at"] >= params.get("since", "")]
            body, headers = github._page(entries, path, params)
        return status, body, headers

    monkeypatch.setattr(github, "_answer", answer)
    assert index.listing() == original_roots


def test_truncated_nonrecursive_tree_fails(github, index, monkeypatch):
    original = github._answer

    def answer(method, path, params):
        status, body, headers = original(method, path, params)
        if "/git/trees/" in path:
            body["truncated"] = True
        return status, body, headers

    monkeypatch.setattr(github, "_answer", answer)
    with pytest.raises(ValueError, match="tree_incomplete"):
        index.listing()


def test_installation_selection_tracks_numeric_roots_across_pages(github, index):
    github.page_size = 100
    index.scope = {"repositories": [{"pattern": "*", "exclude": ["synthetic/repo-2"]}]}
    index.mode = "sync"
    for repo in range(2, 202):
        github.repo(repo)
        if repo != 3:
            github.branch(repo, {})
    github.repos[4]["has_issues"] = False
    github.fail("/repos/synthetic/repo-4/issues", 410, times=100)
    github.topic(4, kind="pr")
    github.collaborator(201, 7)
    github.topic(2)
    github.topic(201)
    github.comment(201)
    github.repos[1]["default_branch"] = "větve/hlavní"
    github.branch(1, {"Café notes.md": "Přehled."}, branch="větve/hlavní")
    before = index.sync()
    assert len(before) == 3 and set(before) == index.listing()

    def readers(cursor=None):
        batches = list(index.run("permissions", cursor))
        grant = next(
            g for b in batches for g in b.container_grants if g.container_id == "github:repo:201"
        )
        return grant.readers, batches[-1].cursor

    users, cursor = readers()
    assert users == ("usr:github.com:7",)
    github.acls[201].clear()
    assert readers(cursor)[0] == ()
    github.fail("/repos/synthetic/repo-4/branches/main", 404)
    with pytest.raises(ApiError, match="404"):
        next(index.run("reconcile"))
    github.repos[1]["full_name"] = "synthetic/renamed"
    github.repos[201]["full_name"] = "synthetic/new"
    github.requests.clear()
    assert index.sync() == {}
    assert not any("/git/blobs/" in path for _, path, _ in github.requests)
    assert any(
        path.endswith("/new/issues") and "since" in params for _, path, params in github.requests
    )
    github.repos[201]["installed"] = False
    github.repo(202)
    github.branch(202, {})
    github.topic(202)
    assert list(index.sync()) == ["github:repo:202:issue:101:1"]
    assert {root.split(":")[2] for root in index.listing()} == {"1", "4", "202"}
    github.after(
        lambda _, path, __: path == "/installation/repositories",
        lambda: github.repos[1].update(full_name="synthetic/replaced"),
    )
    with pytest.raises(ValueError, match=r"inventory_changed|repository_moved"):
        next(index.run("reconcile"))
    index.scope = {"repositories": [{"name": "SYNTHETIC/REPO-202"}]}
    assert index.listing() == {"github:repo:202:issue:101:1"}
    index.scope = {"repositories": [{"id": 1}]}
    assert index.listing() == {root for root in before if ":file:" in root}

    github.repo(203)
    index.scope = {"repositories": [{"pattern": "*", "exclude": ["synthetic/repo-2"]}]}
    github.requests.clear()
    with pytest.raises(ValueError, match="github_repository_limit"):
        index.sync()
    assert not any(path.startswith("/repos/") for _, path, _ in github.requests)


@pytest.mark.parametrize("previous", ["outside", "files", "issues", "uninstalled"])
def test_old_conversations_return_with_the_repository_or_feed(github, index, previous):
    index.scope = {
        "repositories": [
            {"pattern": "synthetic/repo-*"},
            {"pattern": "synthetic/files", "issues": False, "pull_requests": False},
            {"pattern": "synthetic/issues", "pull_requests": False},
        ]
    }
    github.topic()
    github.topic(kind="pr", number=2)
    github._tick += 180
    name = github.repos[1]["full_name"]
    if previous == "uninstalled":
        index.scope = {"repositories": [{"id": 1}]}
    elif previous != "outside":
        github.repos[1]["full_name"] = "synthetic/" + previous
    index.sync()
    if previous in ("outside", "uninstalled"):
        if previous == "outside":
            github.repos[1]["full_name"] = "synthetic/outside"
        else:
            github.repos[1]["installed"] = False
        assert not index.listing()
        index.revisions.clear()
        index.published.clear()
        github.repos[1]["installed"] = True
    github.repos[1]["full_name"] = name
    index.sync()
    assert set(index.published) == {"github:repo:1:issue:101:1", "github:repo:1:pr:1002:2"}


def test_history_needs_complete_pinned_pages_and_confirmed_branch_absence(github, index):
    index.mode = "sync"
    index.scope["repositories"][0].update(
        history_depth=3, prose=False, issues=False, pull_requests=False
    )
    before = index.sync()
    assert len(before) == 1
    base = github.branch(1, {})
    middle = github.branch(1, {}, parents=[base])
    head = github.branch(1, {}, parents=[middle])
    path = "/repos/synthetic/repo-1/commits"
    for kind in ("content", "reconcile", "permissions"):
        github.after(
            lambda m, p, q: p == path,
            lambda: github.fail(path, 429, headers={"Retry-After": "9999"}),
        )
        with pytest.raises(ValueError, match="rate_wait_budget"):
            for batch in index.run(kind):
                if kind != "content":
                    pytest.fail("partial history was published")
                assert not index.apply(batch)
        github.next_url = lambda url: url.replace(head, base)
        with pytest.raises(ValueError, match="paging_invalid"):
            list(index.run(kind))
        github.next_url = lambda url: None
        with pytest.raises(ValueError, match="listing_incomplete"):
            list(index.run(kind))
        github.next_url = None
    assert index.listing() == {f"github:repo:1:commit:{sha}" for sha in (head, middle, base)}
    github.details[head]["sha"] = base
    with pytest.raises(ValueError, match="sha_invalid"):
        index.sync()
    assert set(index.published) == set(before)
    github.details[head]["sha"] = head
    github.fail(path + "/" + middle, 404)
    with pytest.raises(ApiError):
        index.sync()
    assert set(before) <= index.published.keys()
    index.sync()
    github.fail("/repos/synthetic/repo-1/branches/main", 404)
    with pytest.raises(ApiError):
        index.listing()
    del github.heads[1, "main"]
    github.fail("/repos/synthetic/repo-1/branches", 403)
    with pytest.raises(ApiError):
        index.sync()
    assert len(index.published) == 3
    assert not index.listing()
    assert all(not d.containers for b in index.run("permissions") for d in b.documents)
    assert len(index.sync()) == 3 and not index.published


@pytest.mark.parametrize("kind", ["content", "permissions", "reconcile"])
def test_full_branch_page_without_next_cannot_prove_absence(github, index, kind):
    index.mode = "sync"
    index.scope["repositories"][0].update(history_depth=3)
    github.collaborator(1, 7)
    github.page_size = 100
    for n in range(100):
        github.branch(1, {}, f"branch-{n}")
    del github.heads[1, "main"]
    github.branch(1, {"README.md": "Keep me."})
    before = index.sync()
    assert len(before) == 2
    permissions = list(index.run("permissions"))
    assert permissions[0].container_grants[0].readers == ("usr:github.com:7",)
    github.fail("/repos/synthetic/repo-1/branches/main", 404, times=2)
    github.next_url = lambda url: None
    with pytest.raises(ApiError, match="404"):
        for batch in index.run(kind):
            assert kind == "content" and not index.apply(batch)
    assert set(index.published) == set(before)
    # Exactly 100 remaining branches can be confirmed by an empty second page.
    del github.heads[1, "main"]
    assert not index.listing()
