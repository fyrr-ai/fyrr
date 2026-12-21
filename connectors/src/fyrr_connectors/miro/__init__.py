"""Discover Miro settings without importing the HTTP client."""

__all__ = ["Miro"]


def __getattr__(name):
    if name == "Miro":
        from .connector import Miro

        return Miro
    raise AttributeError(name)
