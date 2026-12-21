"""Discover SharePoint settings without importing the HTTP client."""

__all__ = ["SharePoint"]


def __getattr__(name):
    if name == "SharePoint":
        from .connector import SharePoint

        return SharePoint
    raise AttributeError(name)
