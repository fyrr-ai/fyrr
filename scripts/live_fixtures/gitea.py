"""Gitea with fixed readers."""

from pathlib import Path

from ._gitea import repository

IMAGE = "gitea/gitea:28.5.0@sha256:8eb9c08f8a29370b597563737e58525fcd593486381068c653f003ab14990375"


def fixture(work: Path, marker: str):
    return repository(work, marker, "gitea", IMAGE)
