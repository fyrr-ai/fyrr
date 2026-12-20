"""Bundled JiraDC provider. Discovery does not load the HTTP client."""

__all__ = ["JiraDC"]


def __getattr__(name):
    if name == "JiraDC":
        from .connector import JiraDC

        return JiraDC
    raise AttributeError(name)
