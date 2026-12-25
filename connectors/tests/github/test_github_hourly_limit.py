"""A content sync that GitHub's hourly limit or the worker's timeout stops goes on where it was."""

import contextlib
import json
import re
import time
from dataclasses import replace
from random import Random
from types import SimpleNamespace

import pytest
from github_kit import Index

from fyrr_connectors.github import connector
from fyrr_connectors.github.client import ApiError
from fyrr_connectors.github.feeds import Cursor, RepoCursor
from fyrr_connectors.validate import MAX_CURSOR_BYTES

COUNT = 20
ISSUE = "github:repo:1:issue:{}:{}"


class Killed(BaseException):
    """The worker is gone: nothing in it runs any more."""


def stopping(github, monkeypatch, how="limit"):
    """Every call of the returned function leaves that many of 2,000 requests for the hour, or
    for that many seconds. After them GitHub names its limit, or refuses without a word of
    it, or the worker is killed; each request takes it six seconds. Some answers are without
    the headers, and the time of the reset is not always the same second."""
    left, reset = [0], [0]
    answer = github._answer
    if how == "killed":
        clock = SimpleNamespace(monotonic=lambda: 6 * len(github.requests))
        monkeypatch.setattr(connector, "time", clock)

    def counted(method, path, params):
        # The App that asks for the token has a limit and an hour of its own.
        app = path.startswith("/app/")
        left[0] -= not app
        if left[0] < 0 and how == "killed":
            raise Killed
        quota = {
            "X-RateLimit-Limit": "2000",
            "X-RateLimit-Remaining": str(2000 if app else max(0, left[0])),
            "X-RateLimit-Reset": str(int(time.time()) + reset[0] + left[0] % 2 + 900 * app),
        }
        if left[0] < 0 and not app:
            return 403, {}, quota if how == "limit" else {}
        status, body, headers = answer(method, path, params)
        return status, body, {**headers, **(quota if how == "limit" and left[0] % 50 else {})}

    def start(requests, seconds=3600):
        left[0], reset[0] = requests, seconds

    monkeypatch.setattr(github, "_answer", counted)
    return start


def _edited(github, comments):
    """Every conversation but the last, then a comment of each."""
    conversations = list(github.topics.values())[:-1]
    for entry in [*conversations, *(entries[0] for entries in comments.values())]:
        entry.update(body=f"Edited {github._tick}.", updated_at=github.stamp())


def _others(github):
    github.topic(kind="pr", number=100)
    for _ in range(130):
        github.comment(kind="pr", number=100)


# Runs of 100 requests: beyond what the permission reads keep, or to the last one.
@pytest.mark.parametrize(
    ("mode", "how", "requests"),
    [
        ("sync", "limit", 200),
        ("fixed", "limit", 100),
        ("fixed", "refused", 100),
        ("sync", "killed", 100),
    ],
    ids=["reserve", "limit", "refused", "killed"],
)
@pytest.mark.parametrize(
    ("kind", "change"),
    [
        ("issue", None),
        ("issue", lambda github: _edited(github, github.comments)),
        ("pr", lambda github: _edited(github, github.inline)),
        ("issue", _others),
        ("issue", lambda github: github.branch(1, {f"{n}.md": "Prose." for n in range(70)})),
    ],
    ids=["first", "comments", "review-comments", "other-comments", "files"],
)
def test_a_stopped_sync_goes_on_where_it_was(
    github, index, monkeypatch, kind, change, mode, how, requests
):
    github.page_size = 100
    index.mode = mode
    index.scope["repositories"][0]["pull_requests"] = kind == "pr"
    github.collaborator(1, 7)
    for number in range(1, COUNT + 1):
        github.topic(kind=kind, number=number)
        github.comment(kind=kind, number=number)
        if kind == "pr":
            github.comment(kind=kind, number=number, state="COMMENTED")
            github.comment(kind=kind, number=number, review_id=1)
        # A bulk edit: what shares a second has only its ID to go on from.
        github.topics[1, kind, number]["updated_at"] = "2026-01-01T03:00:00+00:00"
    github._tick += 180
    if change:
        index.sync()
        change(github)
    github._tick += 12 * 60
    # Reading unchanged conversations again would find what a feed misses.
    monkeypatch.setattr(connector, "refresh_budget", lambda count, elapsed: 0)
    before = len(github.requests)
    replace(index, revisions=dict(index.revisions), published=dict(index.published)).sync()
    needed = len(github.requests) - before
    start = stopping(github, monkeypatch, how)
    # Each run repeats few requests of what the ones before it did.
    for runs in range(needed // 60 + 1):
        # Beyond the overlap of two walks.
        github._tick += 61
        start(requests, 1800)
        try:
            index.sync()
            break
        except (Killed, ApiError):
            pass
        except ValueError as error:
            assert str(error) == "github_rate_wait_budget"
            # The permission read that follows still has its requests.
            assert mode == "fixed" or list(index.run("permissions"))
        if not runs:
            # On a conversation that the first run has read.
            github.comments[1, kind, 1][0].update(body="Later.", updated_at=github.stamp())
    else:
        pytest.fail("the runs do not get to the end")
    assert runs
    # The run that ends has all that had changed when it began.
    start(10_000)
    fresh = Index(github, mode=mode, scope=index.scope)
    fresh.sync()
    assert index.published == fresh.published
    # Nothing of the pauses stays in the cursor, so an older version reads it.
    ended = json.loads(index.cursor)
    assert not {"walk", "file", "turn"} & {*ended, *ended["repos"]["1"]}


def test_a_cursor_of_200_repositories_fits():
    rng = Random(1)
    large = (1 << 63) - 1
    scope = connector.Scope.parse({"repositories": [{"pattern": "*"}]})
    for walk, file in ((False, 0), (True, 0), (False, 100_000), (True, 100_000)):
        state = Cursor(
            Cursor.decode(None, scope).fingerprint,
            observed=set(rng.sample(range(1, large), 199)) | {large},
            turn=large,
            spent=large,
        )
        for repo in state.observed:
            state.repos[repo] = RepoCursor(
                f"2026-01-{rng.randrange(1, 29):02d}T00:00:00+00:00",
                rng.randbytes(32).hex(),
                (rng.randrange(1, large), 1),
                refresh_step=rng.randrange(1, large),
                rotation_start=large - rng.randrange(3600),
                walk=(
                    rng.randrange(1, 1 << 37),
                    2,
                    rng.randrange(1, 1 << 37),
                    rng.randrange(1, large),
                )
                if walk
                else (),
                file=file,
                coverage=15,
            )
        state.denied = [
            f"github:repo:{large}:issue:{rng.randrange(1, large)}:{rng.randrange(1, large)}"
            for _ in range(connector.DENIED)
        ]
        state.blank = [rng.randbytes(32).hex() for _ in range(128)]
        assert len(state.encode()) <= MAX_CURSOR_BYTES
        resumed = Cursor.decode(state.encode(), scope)
        assert resumed.observed == state.observed and resumed.denied == state.denied
        assert resumed.turn == state.turn and resumed.spent == state.spent
        for repo, place in state.repos.items():
            assert resumed.repos[repo] == replace(
                place, commit=None, rotation_start=resumed.repos[repo].rotation_start
            )


def test_a_walk_that_goes_on_lists_the_rest_and_then_what_changed_since(github, index):
    index.sync()
    state = json.loads(index.cursor)
    state["repos"]["1"]["walk"] = [1767225600, 2, 1767225600, 1]
    github.requests.clear()
    index.cursor = json.dumps(state)
    index.sync()
    feeds = [(path, params) for _, path, params in github.requests if "since" in params]
    assert [(path.split("repo-1")[1], params["since"]) for path, params in feeds] == [
        ("/pulls/comments", "2025-12-31T23:59:59+00:00"),
        ("/issues", "2025-12-31T23:00:00+00:00"),
        ("/issues/comments", "2025-12-31T23:00:00+00:00"),
        ("/pulls/comments", "2025-12-31T23:00:00+00:00"),
    ]
    # The run after it lists only what changed since that one began.
    github._tick += 180
    github.requests.clear()
    index.sync()
    assert {params["since"] for _, _, params in github.requests if "since" in params} == {
        "2025-12-31T23:01:30+00:00"
    }


def test_only_a_source_that_used_the_limit_leaves_some_of_it(github, index, monkeypatch):
    """Under what the permission reads keep, a run goes on as long as it can if others used the
    requests, and reads one document if this source did, for the rest of the hour."""
    index.mode = "sync"
    for number in range(1, 5):
        github.topic(number=number)
        github.comment(number=number)
    github._tick += 180
    index.sync()
    # The rotation reads this one next, after the new issue and before the new file.
    github.comments[1, "issue", 2].clear()
    github.topic(number=5)
    github.branch(1, {"a.md": "Prose."})
    github._tick += 180
    start = stopping(github, monkeypatch)
    start(450)
    github.after(lambda method, path, params: path.endswith("/issues/5"), lambda: start(80))
    changes = index.sync()
    assert len(changes) == 3 and len(changes[ISSUE.format(102, 2)]["sections"]) == 1
    for number in range(6, 100):
        github.topic(number=number)
    counts = []
    # In the middle the token expires.
    github.fail("/repos/synthetic/repo-1/issues/25", 401)
    for requests, seconds in ((450, 3600), (80, 3590), (80, 3590)):
        start(requests, seconds)
        with pytest.raises(ValueError, match="github_rate_wait_budget"):
            index.sync()
        counts.append(len(index.published))
    assert (
        20 < counts[0] < 40 and counts[0] < counts[1] == counts[0] + 1 < counts[2] == counts[1] + 1
    )
    # What a run was denied is read under the same limit.
    denied = [ISSUE.format(102, 2), ISSUE.format(103, 3)]
    index.cursor = json.dumps({**json.loads(index.cursor), "denied": denied})
    start(80, 3590)
    with pytest.raises(ValueError, match="github_rate_wait_budget"):
        index.sync()
    assert json.loads(index.cursor)["denied"] == denied[1:]
    # In the next hour, which begins during the run, it is again others who left so little.
    clock = [time.time() + 3590]
    monkeypatch.setattr(time, "time", lambda: clock[0])

    def reset():
        clock[0] += 20
        start(80)

    github.after(lambda method, path, params: path.endswith("/issues/70"), reset)
    start(450, 10)
    with pytest.raises(ValueError, match="github_rate_wait_budget"):
        index.sync()
    assert len(index.published) > 70 + 2


def test_a_long_run_hands_over_a_few_times(github, index, monkeypatch):
    for number in range(1, COUNT + 1):
        github.topic(number=number)
    clock = SimpleNamespace(monotonic=lambda: 60 * len(github.requests))
    monkeypatch.setattr(connector, "time", clock)
    batches = [index.apply(batch) for batch in index.run()]
    # Not before it has something, though it is a minute old by then.
    assert batches[0] and 4 < len(batches) < 10


def test_files_that_leave_no_revision_do_not_keep_a_run_from_the_others(github, index, monkeypatch):
    """They are read in every run, and more than one has requests for come first."""
    github.branch(1, {"old.md": "Old."})
    index.sync()
    # Quarantined files must still be retried. Identical blank blobs need only one read.
    commit = github.branch(
        1,
        {f"{n:02}.md": "\0" for n in range(50)}
        | {"new.md": "New.", "blank.md": "\n", "blank2.md": "\n"},
    )
    start = stopping(github, monkeypatch)
    for _ in range(2):
        start(100)
        with pytest.raises(ValueError, match="github_rate_wait_budget"):
            index.sync()
        assert all(row["metadata"]["title"] != "old.md" for row in index.published.values())
    blank = github.commits[commit]["blank.md"]
    assert sum(path.endswith("/git/blobs/" + blank) for _, path, _ in github.requests) == 1
    assert [change["sections"][0]["text"] for change in index.published.values()] == [
        "new.md\n\nNew."
    ]


def test_a_worker_that_is_killed_before_it_has_eight_files_gets_on(github, index, monkeypatch):
    github.branch(1, {f"{n}.md": "Prose." for n in range(8)})
    start = stopping(github, monkeypatch, "killed")
    for _ in range(8):
        github._tick += 15
        # Two minutes.
        start(20)
        with contextlib.suppress(Killed):
            index.sync()
    assert len(index.published) == 8


def test_reading_unchanged_conversations_again_stops_before_the_limit(github, index, monkeypatch):
    """What is left is for what changes in the rest of the hour, less towards its end. The next
    run goes on with the conversation after them, and has all that were due."""
    for number in range(1, COUNT + 1):
        github._tick += 120
        github.topic(number=number)
    github._tick += 120
    index.sync()
    start = stopping(github, monkeypatch)
    read = []
    for minutes, *limit in ((12 * 60, 200, 1800), (15, 160, 900)):
        github._tick += minutes
        github.requests.clear()
        start(*limit)
        assert index.sync() == {}
        found = (re.search(r"/issues/(\d+)/comments", path) for _, path, _ in github.requests)
        read.append(list(dict.fromkeys(int(match[1]) for match in found if match)))
    first, second = read
    # The run without a limit read the first conversation.
    order = [*range(2, COUNT + 1), *range(1, COUNT + 1)]
    assert first + second == order[: len(first + second)]
    # The second has what was left, and what fell due since, but not everything again.
    assert COUNT / 2 < len(first) < COUNT <= len(first + second) and len(second) <= COUNT / 2


def test_each_repository_has_its_part_near_the_limit(github, index, monkeypatch):
    """A comment is deleted in each of three repositories: only reading them again finds it. One
    run finds all, though it does not have the requests for one of them."""
    index.scope["repositories"] = [{"id": repo, "branch": "main"} for repo in (1, 2, 3)]
    for repo in (1, 2, 3):
        github.repo(repo)
        github.branch(repo, {})
        for number in range(1, 7):
            github.topic(repo, number=number)
            github.comment(repo, number=number)
    github._tick += 120
    index.sync()
    start = stopping(github, monkeypatch)

    def without(number, outcome):
        for repo in (1, 2, 3):
            github.comments[repo, "issue", number].clear()
        github._tick += 12 * 60
        start(125, 900)
        with outcome:
            index.sync()
        roots = [f"github:repo:{repo}:issue:{100 + number}:{number}" for repo in (1, 2, 3)]
        return [len(index.published[root]["sections"]) == 1 for root in roots]

    assert without(2, contextlib.nullcontext()) == [True, True, True]
    # A run that fails in one of them leaves the next run to the others.
    github.fail("/repos/synthetic/repo-1/branches/main", 404, times=2)
    github.topic(3, number=7)
    start(10_000)
    for _ in range(2):
        with pytest.raises(ApiError):
            index.sync()
    assert "github:repo:3:issue:107:7" in index.published
    # The first walk through one of them, which can take hours, comes after the others.
    index.sync()
    state = json.loads(index.cursor)
    assert "turn" not in state
    del state["repos"]["1"]
    index.cursor = json.dumps(state)
    stopped = pytest.raises(ValueError, match="github_rate_wait_budget")
    assert without(5, stopped) == [False, True, True]
    # With requests for one conversation a run they take turns, also one that had none yet.
    start(10_000)
    index.sync()
    state = json.loads(index.cursor)
    state["repos"]["3"]["refresh_step"] = None
    index.cursor = json.dumps(state)
    read = []
    for _ in range(3):
        github._tick += 60
        github.requests.clear()
        start(80, 720)
        index.sync()
        paths = " ".join(path for _, path, _ in github.requests)
        read.append(set(re.findall(r"repo-(\d)/issues/\d+/comments", paths)))
    assert read == [{"1"}, {"2"}, {"3"}]


def test_a_limit_that_resets_soon_does_not_stop_a_sync(github, index, monkeypatch):
    """It waits for the next hour's requests, and leaves some of those."""
    index.mode = "sync"
    for number in (1, 2, 3):
        github.topic(number=number)
    start = stopping(github, monkeypatch)
    waits = []
    monkeypatch.setattr(time, "sleep", lambda seconds: (waits.append(seconds), start(450)))
    start(36, 290)
    assert len(index.sync()) == 3 and waits
    for number in range(4, 90):
        github.topic(number=number)
    github.requests.clear()
    start(36, 290)
    with pytest.raises(ValueError, match="github_rate_wait_budget"):
        index.sync()
    assert len(github.requests) < 36 + 300
