"""Revision callbacks of the content entry point: a root the effective view
does not hold is asked for once, until the run changes it."""

import json
from dataclasses import replace

import pytest

from fyrr_connectors.github import connector
from fyrr_connectors.github.client import ApiError


def counted(index, *, lookup_only=False):
    """The roots of each `lookup_revisions` call the next runs make."""
    calls: list[list[str]] = []
    original = index.connector

    def connector():
        made = original()
        lookup = made.context.lookup_revisions
        made.context = replace(
            made.context,
            lookup_revisions=lambda roots: (calls.append(list(roots)), lookup(roots))[1],
            next_revisions=None if lookup_only else made.context.next_revisions,
        )
        return made

    index.connector = connector
    return calls


@pytest.mark.parametrize("lookup_only", [False, True])
def test_a_new_file_is_looked_up_once(github, index, lookup_only):
    calls = counted(index, lookup_only=lookup_only)
    files = {f"docs/note{n:02}.md": f"# Note {n}\n\nBody {n}." for n in range(16)}
    github.branch(1, files)
    changes = index.sync()
    roots = [root for call in calls for root in call]
    assert len(changes) == 16
    assert sorted(roots) == sorted(changes) and len(set(roots)) == len(roots)

    # Unchanged: the published revisions answer, from the view or one lookup each.
    calls.clear()
    assert index.sync() == {}
    assert len(calls) == (16 if lookup_only else 0)

    # Ten files go and four come: each new one is asked for once. The six kept
    # files are not published again.
    calls.clear()
    moved = {k: v for k, v in files.items() if not k.startswith("docs/note0")}
    github.branch(1, moved | {f"docs/extra{n}.md": f"# Extra {n}" for n in range(4)})
    changes = index.sync()
    ops = sorted(change["op"] for change in changes.values())
    # Only the view lists the files that went.
    assert ops == ["delete"] * (0 if lookup_only else 10) + ["upsert"] * 4
    new = sorted(root for root, change in changes.items() if change["op"] == "upsert")
    asked = [root for call in calls for root in call]
    assert len(set(asked)) == len(asked) and set(new) <= set(asked)
    # Without the view the six kept files are asked for too.
    assert len(asked) == (10 if lookup_only else 4)


def test_a_transient_404_does_not_delete_an_issue_read_again(github, index):
    """A one-shot 404 is no delete. It would stand if the run hands it over
    before it reads the issue again: the issue is then no longer refreshed, nor
    listed once its update is older than the listing's overlap. An issue that
    stays 404 is deleted."""
    github.topic(body="Issue body.")
    github.comment(body="A comment.")
    github.topic(number=2, body="Other issue.")
    first = index.sync()
    issue = next(root for root in first if root.endswith(":1"))
    published = index.published[issue]

    def later(run: int):
        # Hours pass upstream, more than the listing's one-hour overlap.
        github._tick += 180
        github.topic(number=10 + run, body=f"Unrelated {run}.")
        return index.sync()

    github.fail("/repos/synthetic/repo-1/issues/1", 404, times=1)
    changes = later(1)
    assert issue not in changes
    assert index.published[issue] == published
    for run in (2, 3):
        later(run)
        assert index.published[issue] == published

    github.fail("/repos/synthetic/repo-1/issues/1", 404, times=1000)
    # The refresh, which still knows it, reads it again within its rotation.
    deleted = [run for run in range(4, 12) if later(run).get(issue, {}).get("op") == "delete"]
    assert len(deleted) == 1
    assert issue not in index.published


@pytest.mark.parametrize("times", [1, 2])
def test_a_repository_check_that_answers_404_fails_the_run(github, index, times):
    """The issue answers; the repository checks after it answer 404. That
    is no evidence the issue is gone: the run fails and keeps it."""
    github.topic(body="Issue body.")
    index.sync()
    issue = "github:repo:1:issue:101:1"
    github._tick += 15
    github.topic(body="Issue body.")
    github.after(
        lambda method, path, params: path == "/repos/synthetic/repo-1/issues/1",
        lambda: github.fail("/repositories/1", 404, times=times),
    )
    with pytest.raises(ApiError):
        index.sync()
    assert issue in index.published
    github._faults.clear()
    for _ in range(3):
        github._tick += 15
        index.sync()
        assert issue in index.published


def test_two_transient_404s_keep_an_issue_the_listing_and_a_comment_name(github, index):
    """The first read takes both 404s for a delete; the one the comment asks for
    finds the issue and takes the delete back."""
    github.topic(body="Issue body.")
    index.sync()
    issue = "github:repo:1:issue:101:1"
    github._tick += 15
    github.topic(body="Issue body.")
    github.comment(body="New comment.")
    github.fail("/repos/synthetic/repo-1/issues/1", 404, times=2)
    assert index.sync()[issue]["op"] == "upsert"


@pytest.mark.parametrize(
    ("path", "denied"),
    [
        ("repo-1/issues/5/comments", [2, 3]),
        ("repo-1/branches/main", [2, 3, 1]),
        ("repo-2/branches/main", [2, 3, 1]),
        ("repo-1/issues/6/comments", [2, 3, 1, 4]),
    ],
)
def test_what_a_run_that_fails_was_denied_is_asked_for_first(
    github, index, monkeypatch, path, denied
):
    """Once: a new issue, a known one, one named by a comment that is deleted since, and one that
    only the rotation reads."""
    monkeypatch.setattr(connector, "refresh_budget", lambda count, elapsed: count)
    github.page_size = 100
    index.scope["repositories"].append({"id": 2, "branch": "main"})
    github.repo(2)
    github.branch(2, {})
    for number in (1, 3, 4, 6):
        github.topic(number=number)
    comment = github.comment(number=1)
    index.sync()
    github._tick += 180
    second = github.stamp()
    for number in (2, 3, 5):
        github.topic(number=number, body="Edited.", updated_at=second)
    comment.update(updated_at=github.stamp())
    github._tick += 180

    def failed(*paths, times=1000):
        for gone in paths:
            github.fail("/repos/synthetic/" + gone, 404, times=times)
        with pytest.raises(ApiError, match="404"):
            index.sync()
        state = json.loads(index.cursor)
        # The next run begins with the first repository again.
        index.cursor = json.dumps({key: state[key] for key in state if key != "turn"})
        return [int(root.split(":")[-1]) for root in state.get("denied", [])]

    # The run that is denied issue 2 begins where this one stopped, right before it.
    assert failed("repo-1/issues/2/comments", times=1) == []
    issue = "/repos/synthetic/repo-1/issues/1"
    # Not when the walk asks for the comment's parent.
    github.after(lambda _, path, __: path == issue, lambda: github.fail(issue, 404, times=1000))
    assert failed("repo-1/issues/2", "repo-1/issues/3", "repo-1/issues/4", path) == denied
    # Denied again they are gone, and the runs that fail get on. If the repository's Issues are
    # off by now, they get on too, but that says nothing of an issue.
    cursor, faults, github._hooks = index.cursor, github._faults, []
    for status in (410, 404):
        index.cursor, github.repos[1]["has_issues"] = cursor, status == 404
        for fault in faults:
            fault["status"] = 404 if fault["path"].endswith(path) else status
        assert failed() == (denied if status == 410 else [])
    index.cursor, github._faults = cursor, []
    github.comments[1, "issue", 1].clear()
    # A run that fails at one of them keeps it, and so does one that passes without an answer.
    assert failed("repo-1/issues/3/comments", times=1) == denied[1:]
    github.repos[1]["has_issues"] = False
    github.fail("/repos/synthetic/repo-1/issues/3", 410)
    index.sync()
    assert json.loads(index.cursor)["denied"] == ["github:repo:1:issue:103:3"]
    # The answer may come later in the run, from the feed.
    github.fail("/repos/synthetic/repo-1/issues/3", 410)
    github.topic(number=3, body="Edited again.", updated_at=github.stamp())
    index.sync()
    assert len(index.published) == 6 and "denied" not in index.cursor
    # The cursor has room for one here: it stays while another repository is denied one.
    monkeypatch.setattr(connector, "DENIED", 1)
    github._tick += 180
    assert failed("repo-1/issues/2", "repo-1/issues/3", "repo-1/issues/5/comments") == [3]
    github._faults = []
    github.topic(2)
    github.fail("/repos/synthetic/repo-2/issues/1", 404, times=2)
    index.cursor = json.dumps({**json.loads(index.cursor), "turn": 1})
    index.sync()
    assert "github:repo:1:issue:103:3" in index.published


@pytest.mark.parametrize("status", [301, 404, 410])
@pytest.mark.parametrize(
    ("path", "outcome"),
    [
        ("comment", "fails"),
        ("listed-issue", "deleted"),
        ("listed-pull-request", "fails"),
        ("refresh", "deleted"),
    ],
)
def test_a_404_or_410_means_the_same_at_each_read_path(github, index, path, outcome, status):
    """A conversation that answers 404 or 410, or 301 to another repository, from then on, named
    once in a run:
    a comment on it, the listing (as an issue or a pull request), or only
    its refresh. A run that read it at each mention fails or deletes it the
    same way."""
    for number in (1, 2, 3):
        github.topic(number=number)
    github.topic(kind="pr", number=4)
    index.sync()
    github._tick += 180
    moved = {"Location": f"{github.origin}/repos/synthetic/repo-2/issues/9"}
    # The refresh reads issue 2 in the next run, and nothing else.
    target = {
        "comment": "/issues/1",
        "listed-issue": "/issues/1",
        "listed-pull-request": "/pulls/4",
        "refresh": "/issues/2",
    }[path]
    root = {
        "/issues/1": "github:repo:1:issue:101:1",
        "/pulls/4": "github:repo:1:pr:1004:4",
        "/issues/2": "github:repo:1:issue:102:2",
    }[target]
    if path == "comment":
        # Past the listing's overlap, which names the issue too.
        index.sync()
        github._tick += 180
        github.comment(number=1, body="New.")
    elif path == "listed-issue":
        github.topic(number=1)
    elif path == "listed-pull-request":
        github.topic(kind="pr", number=4)
    github.fail("/repos/synthetic/repo-1" + target, status, times=1000, headers=moved)
    github.requests.clear()
    if outcome == "fails":
        with pytest.raises(ApiError):
            index.sync()
        assert root in index.published
    else:
        assert index.sync()[root]["op"] == "delete" and "denied" not in index.cursor
        asked = [path for _, path, _ in github.requests]
        assert asked.count("/repos/synthetic/repo-1" + target) == (1 if status == 301 else 2)


def test_a_404_on_the_check_after_the_comments_fails_the_run(github, index):
    """The issue answers its first canonical read and then 404 on the read
    after its comments: the run fails, and the issue stays through five
    clean syncs."""
    github.topic(body="Issue body.")
    index.sync()
    issue = "github:repo:1:issue:101:1"
    github._tick += 180
    github.topic(body="Issue body.")
    github.after(
        lambda method, path, params: path == "/repos/synthetic/repo-1/issues/1",
        lambda: github.fail("/repos/synthetic/repo-1/issues/1", 404, times=1),
    )
    with pytest.raises(ApiError):
        index.sync()
    assert issue in index.published
    for _ in range(5):
        github._tick += 180
        index.sync()
        assert issue in index.published
