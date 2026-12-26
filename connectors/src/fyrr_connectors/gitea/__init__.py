"""Bundled Gitea provider. Discovery does not load the HTTP client."""

__all__ = ["Gitea"]


def __getattr__(name: str):
    if name == "Gitea":
        from .connector import Gitea

        return Gitea
    raise AttributeError(name)
