"""Discover OneNote settings without importing the Graph client."""

__all__ = ["OneNote"]


def __getattr__(name):
    if name == "OneNote":
        from .connector import OneNote

        return OneNote
    raise AttributeError(name)
