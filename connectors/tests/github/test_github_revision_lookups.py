"""Revision callbacks of the content entry point: the effective view, drained
when the run opens, answers every root; no root is asked for alone."""

import contextlib
from dataclasses import replace

import pytest

from fyrr_connectors.github.client import ApiError


def counted(index):
    """The roots of each `lookup_revisions` call the next runs make."""
    calls: list[list[str]] = []
    original = index.connector

    def connector():
        made = original()
        lookup = made.context.lookup_revisions
        made.context = replace(
            made.context,
            lookup_revisions=lambda roots: (calls.append(list(roots)), lookup(roots))[1],
        )
        return made

    index.connector = connector
    return calls


def blobs(github, start):
    return sum("/git/blobs/" in path for _, path, _ in github.requests[start:])


def test_the_view_answers_every_root(github, index):
    calls = counted(index)
    files = {f"docs/note{n:02}.md": f"# Note {n}\n\nBody {n}." for n in range(16)}
    github.branch(1, files)
    start = len(github.requests)
    changes = index.sync()
    assert len(changes) == 16 and blobs(github, start) == 16
    assert calls == []

    # Unchanged: the published revisions answer and no file is read.
    start = len(github.requests)
    assert index.sync() == {}
    assert calls == [] and blobs(github, start) == 0

    # Ten files go and four come. The six kept files are read and published
    # again, their latest commit having changed.
    moved = {k: v for k, v in files.items() if not k.startswith("docs/note0")}
    github.branch(1, moved | {f"docs/extra{n}.md": f"# Extra {n}" for n in range(4)})
    start = len(github.requests)
    changes = index.sync()
    ops = sorted(change["op"] for change in changes.values())
    assert ops == ["delete"] * 10 + ["upsert"] * 10
    assert calls == [] and blobs(github, start) == 10


def test_a_transient_404_does_not_delete_an_issue_read_again(github, index):
    """A one-shot 404 deletes nothing. The issue is named by the listing and
    by a comment; the comment's read of its parent, made while the feeds are
    paged, answers 404 and fails the run, which keeps the issue. A delete
    would stand: the issue is then no longer refreshed, nor listed once its
    update is older than the listing's overlap. An issue that stays 404 is
    deleted by its refresh."""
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
    changes: dict = {}
    with contextlib.suppress(ApiError):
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
    """The comment's read of its parent answers 404 and fails the run, as it
    did before reads were merged: two transient 404s delete nothing."""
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
        ("comment", "fails"),
        ("listed-issue", "deleted"),
        ("listed-pull-request", "fails"),
        ("refresh", "deleted"),
    ],
)
def test_a_404_means_at_each_read_path_what_it_did_before(github, index, path, outcome):
    """A conversation that answers 404 from then on, named once in a run:
    a comment on it, the listing (as an issue or a pull request), or only
    its refresh. A run that read it at each mention fails or deletes it the
    same way."""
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
    if outcome == "fails":
        with pytest.raises(ApiError):
            index.sync()
        assert root in index.published
    else:
        assert index.sync()[root]["op"] == "delete"
