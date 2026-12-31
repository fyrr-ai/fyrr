"""Freeze a synthetic repository and independent review and CI inputs for local replay."""

import json
import subprocess
import sys
from pathlib import Path
from typing import Any

OLD, NEW = "účtuj.py", "nové platby.py"
PROJECT = "demo/shop"
Revision = tuple[str, str, str]


def freeze(directory: Path) -> dict[str, Any]:
    """Create a fresh Git checkout. No network, repository hooks or user configuration."""
    directory.mkdir()
    rows = []

    def git(day: int, *args: str) -> str:
        # The rename's commit clock predates its parent.
        date = f"2026-01-{1 if day == 4 else day:02}T00:00:00Z"
        return subprocess.check_output(
            ["git", "-c", "user.name=Fixture", "-c", "user.email=fixture@example.test", *args],
            cwd=directory,
            env={
                "GIT_CONFIG_NOSYSTEM": "1",
                "GIT_CONFIG_GLOBAL": "/dev/null",
                "GIT_AUTHOR_DATE": date,
                "GIT_COMMITTER_DATE": date,
            },
            text=True,
            timeout=10,
        ).strip()

    def event(
        key: str, kind: str, day: int, revision: Revision, status: str, text: str, **fields: object
    ) -> None:
        commit, path, branch = revision
        data = dict(path=path, branch=branch, commit=commit, status=status, text=text, **fields)
        rows.append(
            dict(
                id=key,
                project=PROJECT,
                source_type=kind,
                source_uri=f"https://example.test/{key}",
                updated_at=f"2026-01-{day:02}T00:00:00Z",
                readers=["usr:ann", "usr:bob"],
                text=json.dumps(data, ensure_ascii=False),
            )
        )

    def land(key: str, day: int, path: str, message: str, value: int, **fields: str) -> Revision:
        (directory / path).write_text(f"def účtuj():\n    return {value}\n", encoding="utf-8")
        git(day, "add", "-A")
        git(day, "commit", "-qm", message)
        revision = git(day, "rev-parse", "HEAD"), path, git(day, "branch", "--show-current")
        if day > 1:
            fields["parent"] = git(day, "rev-parse", "HEAD^")
        status = "rename" if "previous_path" in fields else "edit"
        event(key, "git-change", day, revision, status, message, **fields)
        event(f"pr-{day}", "review", day, revision, "merged", message, pr=day)
        return revision

    git(1, "init", "-q", "--template=", "-b", "main", "--object-format=sha1")
    good = land("base", 1, OLD, "Initial payment", 1)
    retry = land("retry", 3, OLD, "Retry payment", 2)
    (directory / OLD).rename(directory / NEW)
    move = land("move", 4, NEW, "Move handler", 2, previous_path=OLD)
    undo = land("undo", 5, NEW, f"This reverts commit {retry[0]}.", 1)
    bad = land("again", 6, NEW, f"Retry again\n\n(cherry picked from commit {retry[0]})", 2)
    git(2, "switch", "-qc", "stable", good[0])
    stable = land("parallel", 2, OLD, "Separate release", 3)
    git(6, "switch", "-q", "main")

    # Synthetic artifact records. A successful lint job produced no build.
    event("early", "check", 2, retry, "built", "Before merge", build="v1")
    event("parallel-ci", "check", 3, stable, "built", "Stable", build="v2")
    event("base-ci", "check", 4, good, "built", "Older tree", build="v3")
    event("lint", "check", 4, move, "success", "Lint passed")
    event("carrier", "check", 5, move, "built", "Package", build="v4")
    event("later", "check", 7, undo, "built", "Package", build="v5")
    event("direct", "check", 8, retry, "built", "Rebuild", build="v6")
    event("failure", "check", 9, bad, "failed", "Double charge")
    return dict(
        request=dict(project=PROJECT, path=NEW, branch="main", good=good[0], bad=bad[0]),
        rows=rows,
    )


if __name__ == "__main__":
    print(json.dumps(freeze(Path(sys.argv[1])), ensure_ascii=False, indent=2))
