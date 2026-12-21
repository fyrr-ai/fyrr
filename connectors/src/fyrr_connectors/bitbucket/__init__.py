"""Bundled Bitbucket provider. Discovery does not load the HTTP client."""

__all__ = ["Bitbucket"]


def __getattr__(name):
    if name == "Bitbucket":
        from .connector import Bitbucket

        return Bitbucket
    raise AttributeError(name)
