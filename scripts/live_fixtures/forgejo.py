"""Forgejo with fixed readers."""

from pathlib import Path

from ._gitea import repository

IMAGE = (
    "codeberg.org/forgejo/forgejo:17.0.5@sha256:"
    "f9b2824c98d77bbd65cc1c59e21d1534e6781f51dfdea0122414f44aa23401a5"
)


def fixture(work: Path, marker: str):
    return repository(work, marker, "forgejo", IMAGE)
