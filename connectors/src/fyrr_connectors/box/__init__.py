"""Discover Box settings without importing the HTTP client."""

__all__ = ["Box"]


def __getattr__(name):
    if name == "Box":
        from .connector import Box

        return Box
    raise AttributeError(name)
