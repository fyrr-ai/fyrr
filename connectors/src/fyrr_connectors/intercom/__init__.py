"""Bundled Intercom provider. Discovery does not load the HTTP client."""

__all__ = ["Intercom"]


def __getattr__(name):
    if name == "Intercom":
        from .connector import Intercom

        return Intercom
    raise AttributeError(name)
