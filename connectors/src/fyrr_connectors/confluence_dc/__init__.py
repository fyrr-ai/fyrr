"""Bundled ConfluenceDC provider. Discovery does not load the HTTP client."""

__all__ = ["ConfluenceDC"]


def __getattr__(name):
    if name == "ConfluenceDC":
        from .connector import ConfluenceDC

        return ConfluenceDC
    raise AttributeError(name)
