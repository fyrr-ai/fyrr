"""Confluence Cloud configuration discovery does not load the HTTP client."""

__all__ = ["Confluence"]


def __getattr__(name):
    if name == "Confluence":
        from .connector import Confluence

        return Confluence
    raise AttributeError(name)
