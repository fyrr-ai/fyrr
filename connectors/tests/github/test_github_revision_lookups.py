"""Revision callbacks of the content entry point: a root the effective view
does not hold is asked for once, until the run changes it."""

import contextlib
import json
from dataclasses import replace

import pytest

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
    # files are published again, their latest commit having changed.
    calls.clear()
    moved = {k: v for k, v in files.items() if not k.startswith("docs/note0")}
    github.branch(1, moved | {f"docs/extra{n}.md": f"# Extra {n}" for n in range(4)})
    changes = index.sync()
    ops = sorted(change["op"] for change in changes.values())
    # Only the view lists the files that went.
    assert ops == ["delete"] * (0 if lookup_only else 10) + ["upsert"] * 10
    new = sorted(
        root
        for root, change in changes.items()
        if change["op"] == "upsert" and change["metadata"]["title"].startswith("docs/extra")
    )
    asked = [root for call in calls for root in call]
    assert len(set(asked)) == len(asked) and set(new) <= set(asked)
    # Without the view the six kept files are asked for too.
    assert len(asked) == (10 if lookup_only else 4)


def test_a_transient_404_does_not_delete_an_issue_read_again(github, index):
    """A one-shot 404 queues a delete; a later read in the same run that finds
    the issue unchanged publishes it again. The delete would stand otherwise:
    the issue is then no longer refreshed, nor listed once its update is older
    than the listing's overlap. An issue that stays 404 is deleted."""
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
    assert issue not in changes or changes[issue]["op"] == "upsert"
    assert index.published[issue] == published
    for run in (2, 3):
        later(run)
        assert index.published[issue] == published

    github.fail("/repos/synthetic/repo-1/issues/1", 404, times=1000)
    # The refresh, which still knows it, reads it again within its rotation.
    deleted = [run for run in range(4, 12) if later(run).get(issue, {}).get("op") == "delete"]
    assert len(deleted) == 1
    assert issue not in index.published


def test_a_repository_check_that_answers_404_fails_the_run(github, index):
    """The issue answers; the repository checks after it answer 404. That
    is no evidence the issue is gone: the run fails and keeps it."""
    github.topic(body="Issue body.")
    index.sync()
    issue = "github:repo:1:issue:101:1"
    github._tick += 15
    github.topic(body="Issue body.")
    github.after(
        lambda method, path, params: path == "/repos/synthetic/repo-1/issues/1",
        lambda: github.fail("/repositories/1", 404, times=2),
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
    """The comment's read of its parent answers 404 and fails the run: two
    transient 404s delete nothing."""
    github.topic(body="Issue body.")
    index.sync()
    issue = "github:repo:1:issue:101:1"
    github._tick += 15
    github.topic(body="Issue body.")
    github.comment(body="New comment.")
    github.fail("/repos/synthetic/repo-1/issues/1", 404, times=2)
    # A run that fails keeps the issue too.
    with contextlib.suppress(ApiError):
        index.sync()
    assert issue in index.published


@pytest.mark.parametrize(
    ("path", "outcome"),
    [
        ("comment", "kept"),
        ("listed-issue", "deleted"),
        ("listed-pull-request", "kept"),
        ("refresh", "deleted"),
    ],
)
def test_a_404_means_at_each_read_path_what_it_did_before(github, index, path, outcome):
    """A conversation that answers 404 from then on, named once in a run:
    a comment on it, the listing (as an issue or a pull request), or only
    its refresh. Where the parent of a hint answers 404, the run used to fail
    at the same cursor every time (N81): it now completes, keeps the
    conversation and the hint for the next run, and deletes nothing that a
    404 shows, as the failed run did not. Elsewhere it deletes as before."""
    for number in (1, 2, 3):
        github.topic(number=number)
    github.topic(kind="pr", number=4)
    index.sync()
    github._tick += 180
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
        github.comment(number=1, body="New.")
    elif path == "listed-issue":
        github.topic(number=1)
    elif path == "listed-pull-request":
        github.topic(kind="pr", number=4)
    github.fail("/repos/synthetic/repo-1" + target, 404, times=1000)
    if outcome == "kept":
        for _ in range(2):
            changes = index.sync()
            assert root in index.published
            assert changes.get(root, {}).get("op") != "delete"
            assert '"unresolved"' in index.cursor
    else:
        assert index.sync()[root]["op"] == "delete"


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


def test_a_pull_request_whose_hint_answers_404_once_is_read_by_the_next_run(github, index):
    """The listing names a new pull request whose read answers 404 once: the run
    completes with what else it read, and a later run, whose feeds no longer
    name it, reads the pull request from the kept hint."""
    github.topic(number=1, body="Issue body.")
    index.sync()
    github._tick += 180
    github.topic(kind="pr", number=4, body="New pull request.")
    github.topic(number=1, body="Issue body, edited.")
    # The run comes over an hour later: the next one's feeds start after them.
    github._tick += 120
    github.fail("/repos/synthetic/repo-1/pulls/4", 404, times=1)
    changes = index.sync()
    assert "Issue body, edited." in json.dumps(changes)
    pr = "github:repo:1:pr:1004:4"
    assert pr not in index.published
    assert '"unresolved"' in index.cursor
    github._tick += 15
    changes = index.sync()
    assert pr in changes and pr in index.published
    assert '"unresolved"' not in index.cursor


def test_only_the_parent_reads_own_404_is_kept_for_the_next_run():
    """A 404 of another call on the way, such as a token refresh, is no answer
    of the parent: it fails the run as before."""
    from fyrr_connectors.github.feeds import missing

    parent = "/repos/synthetic/repo-1/issues/1"
    assert missing(ApiError(404, path=parent), parent)
    assert not missing(ApiError(404, path="/app/installations/20/access_tokens"), parent)
    assert not missing(ApiError(404), parent)
    assert not missing(ApiError(301, moved=True, path=parent), parent)
    assert not missing(ApiError(410, path=parent), parent)
