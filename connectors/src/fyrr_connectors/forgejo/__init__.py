"""Bundled Forgejo provider. Discovery does not load the HTTP client."""

__all__ = ["Forgejo"]


def __getattr__(name: str):
    if name == "Forgejo":
        from .connector import Forgejo

        return Forgejo
    raise AttributeError(name)
