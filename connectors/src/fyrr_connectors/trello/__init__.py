"""Discover Trello settings without importing the HTTP client."""

__all__ = ["Trello"]


def __getattr__(name):
    if name == "Trello":
        from .connector import Trello

        return Trello
    raise AttributeError(name)
