"""Bundled Monday provider. Discovery does not load the HTTP client."""

__all__ = ["Monday"]


def __getattr__(name):
    if name == "Monday":
        from .connector import Monday

        return Monday
    raise AttributeError(name)
