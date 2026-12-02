"""Revision callbacks of the content entry point: a root the effective view
does not hold is asked for once, until the run changes it."""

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


@pytest.mark.parametrize(
    ("path", "setup"),
    [
        # The issue listing names pull request 5, whose own resource is gone.
        ("/repos/synthetic/repo-1/pulls/5", lambda github: github.topic(kind="pr", number=5)),
        # A comment hint names issue 3, whose own resource is gone.
        (
            "/repos/synthetic/repo-1/issues/3",
            lambda github: (github.topic(number=3), github.comment(number=3, body="Hint.")),
        ),
    ],
    ids=["pull-request", "comment"],
)
def test_a_hint_whose_parent_stays_404_is_skipped_and_the_run_moves_on(github, index, path, setup):
    """A stale hint (its issue or pull request deleted or transferred) answered
    404 on every read and failed every run at the same cursor. It is skipped:
    the run publishes the rest and moves on, and deletes nothing for it (#399, N81)."""
    github.topic(body="Issue body.")
    index.sync()
    github._tick += 180
    setup(github)
    github.topic(number=2, body="Healthy.")
    github.fail(path, 404, times=1000)
    for _ in range(2):
        before = index.cursor
        changes = index.sync()
        assert index.cursor != before
        assert all(change["op"] == "upsert" for change in changes.values())
    assert any(root.endswith(":2") for root in index.published)


@pytest.mark.parametrize("status", [500, 403])
def test_a_hint_parent_that_fails_otherwise_still_fails_the_run(github, index, status):
    github.topic(body="Issue body.")
    index.sync()
    github._tick += 180
    github.topic(kind="pr", number=5)
    github.fail("/repos/synthetic/repo-1/pulls/5", status, times=1000)
    before = index.cursor
    with pytest.raises(ApiError):
        index.sync()
    assert index.cursor == before
