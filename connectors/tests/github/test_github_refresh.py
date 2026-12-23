"""The observed polling cadence determines the bounded 12-hour rotation budget."""

import math
import re

import pytest

from fyrr_connectors.github.feeds import REFRESH_TARGET, refresh_budget


@pytest.mark.parametrize("elapsed", [1, 60, 900, 1800, 17_000, 25_200, REFRESH_TARGET])
def test_budget_completes_a_rotation_within_target_at_observed_cadence(elapsed):
    count = 10_000
    budget = refresh_budget(count, elapsed)
    assert math.ceil(count / budget) * elapsed <= REFRESH_TARGET
    assert 1 <= budget <= count


def test_the_time_that_a_repository_takes_itself_does_not_count(github, index):
    index.scope["repositories"].append({"id": 2, "branch": "main"})
    github.repo(2)
    github.branch(2, {})
    for repo in (1, 2):
        for number in range(1, 7):
            github.topic(repo, number=number)

    def run(hours, *slow):
        """Each request to these paths takes two hours."""

        def two_hours():
            github._tick += 120

        github._tick += hours * 60
        github.requests.clear()
        for path in slow:
            github.after(lambda _, asked, __, path=path: re.search(path, asked), two_hours)
        index.sync()

    run(2)
    run(4, r"repo-1/issues/\d", "repo-2/branches/main")
    run(2, "repo-1/issues$", "repo-1/branches/main")
    # Of twelve hours six are due in the first: the run before took it two, and its feeds count.
    # In the other eight, as this run came to it later.
    paths = {path for _, path, _ in github.requests if re.search(r"issues/\d+/comments", path)}
    assert [sum(f"repo-{repo}/" in path for path in paths) for repo in (1, 2)] == [3, 6]
